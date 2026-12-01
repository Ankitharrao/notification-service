import { Consumer, EachMessagePayload } from 'kafkajs'
import { kafka } from '../kafka/client'
import { prisma } from '../config/database'
import { redis } from '../config/redis'
import { NotificationMessage, NotificationStatus, DeliveryStatus } from '../types/index'
import { SESv2Client, SendEmailCommand } from '@aws-sdk/client-sesv2'
import { env } from '../config/env'
import { renderTemplate } from '../utils/renderTemplate'
import { sleepWithBackoff } from '../utils/backoff'
import { createTokenBucket } from '../rate-limit/token-bucket'

// ── Email Worker ──────────────────────────────
// Consumes messages from notifications.email topic
// Applies rate limiting, delivers email, updates DB
// Retries with exponential backoff on failure
// Sends to DLQ after max retries exceeded

const TOPIC = 'notifications.email'
const GROUP_ID = 'email-workers'
const MAX_RETRIES = 3
const DLQ_TOPIC = 'notifications.email.dlq'

// Rate limit: token bucket, 5 per user per hour, burst of 5
// Atomic in Redis via Lua; fails open if Redis is down (ADR 003, 005)
const rateLimiter = createTokenBucket(redis, {
  name: 'email',
  capacity: 5,
  refillPerSecond: 5 / 3600,
})

let consumer: Consumer | null = null

// ── Email delivery ────────────────────────────
// Real delivery via AWS SES v2.
// Resolves on success, throws on failure (caller retries).

async function deliverEmail(message: NotificationMessage): Promise<void> {
  const user = await prisma.user.findUnique({
    where: { id: message.userId },
  })

  if (!user) {
    throw new Error(`User ${message.userId} not found`)
  }

  // Step 2: get the template (subject + body)
  const template = await prisma.template.findUnique({
    where: { id: message.templateId },
  })

  if (!template) {
    throw new Error(`Template ${message.templateId} not found`)
  }

  // Step 3: fill in {{variables}} with real values
  const renderedSubject = template.subject
    ? renderTemplate(template.subject, message.payload)
    : 'Notification'
  const renderedBody = renderTemplate(template.body, message.payload)

  // Step 4: actually send via SES
  const ses = new SESv2Client({
    region: env.AWS_REGION,
    credentials: {
      accessKeyId: env.AWS_ACCESS_KEY_ID,
      secretAccessKey: env.AWS_SECRET_ACCESS_KEY,
    },
  })

  const command = new SendEmailCommand({
    FromEmailAddress: env.SES_FROM_EMAIL,
    Destination: {
      ToAddresses: [user.email],
    },
    Content: {
      Simple: {
        Subject: { Data: renderedSubject },
        Body: { Text: { Data: renderedBody } },
      },
    },
  })

  await ses.send(command)

  console.log(`   Email delivered to ${user.email}`)

  console.log(`   Delivering email to user ${message.userId}`)
  console.log(`   Template: ${message.templateId}`)
  console.log(`   Payload: ${JSON.stringify(message.payload)}`)
}

// ── Message handler ───────────────────────────
// Core logic — called for every Kafka message

async function handleMessage(payload: EachMessagePayload): Promise<void> {
  const { message, heartbeat } = payload

  // Parse message from Kafka
  const raw = message.value?.toString()
  if (!raw) return

  const notification: NotificationMessage = JSON.parse(raw)

  console.log(`Processing notification ${notification.notificationId}`)

  // ── Step 1: Check rate limit ──────────────
  const limit = await rateLimiter.consume(notification.userId)

  if (!limit.allowed) {
    console.warn(`Rate limited: user ${notification.userId} exceeded email limit`)

    // Log rate limit to delivery logs
    await prisma.deliveryLog.create({
      data: {
        notificationId: notification.notificationId,
        attempt: notification.attempt,
        status: DeliveryStatus.RATE_LIMITED,
        provider: 'ses',
        errorMessage: `Rate limit exceeded (retry after ${Math.ceil(limit.retryAfterMs / 1000)}s)`,
      }
    })

    // Update notification status
    await prisma.notification.update({
      where: { id: notification.notificationId },
      data: { status: NotificationStatus.FAILED }
    })

    return
  }

  // ── Step 2: Attempt delivery with retries ──
  let lastError: Error | null = null

  for (let attempt = notification.attempt; attempt <= MAX_RETRIES; attempt++) {

    try {
      // Heartbeat keeps Kafka consumer alive during long operations
      await heartbeat()

      await deliverEmail(notification)

      // ── Success ───────────────────────────
      await prisma.deliveryLog.create({
        data: {
          notificationId: notification.notificationId,
          attempt,
          status: DeliveryStatus.SUCCESS,
          provider: 'ses',
          deliveredAt: new Date(),
        }
      })

      await prisma.notification.update({
        where: { id: notification.notificationId },
        data: { status: NotificationStatus.SENT }
      })

      console.log(` Email delivered: ${notification.notificationId}`)
      return

    } catch (err) {
      lastError = err as Error
      console.error(`Attempt ${attempt} failed:`, lastError.message)

      // Log failed attempt
      await prisma.deliveryLog.create({
        data: {
          notificationId: notification.notificationId,
          attempt,
          status: DeliveryStatus.FAILED,
          provider: 'ses',
          errorMessage: lastError.message,
        }
      })

      // Wait before next retry (except last attempt)
      if (attempt < MAX_RETRIES) {
        await sleepWithBackoff(attempt)
      }
    }
  }

  // ── Step 3: Max retries exceeded → DLQ ────
  console.error(`Max retries exceeded for ${notification.notificationId} — sending to DLQ`)

  // Publish to dead letter queue
  const { kafka: kafkaClient } = await import('../kafka/client')
  const producer = kafkaClient.producer()
  await producer.connect()
  await producer.send({
    topic: DLQ_TOPIC,
    messages: [{
      key: notification.userId,
      value: JSON.stringify({
        ...notification,
        failedAt: new Date(),
        lastError: lastError?.message,
      })
    }]
  })
  await producer.disconnect()

  // Update final status
  await prisma.notification.update({
    where: { id: notification.notificationId },
    data: { status: NotificationStatus.FAILED }
  })
}

// ── Worker lifecycle ──────────────────────────

export async function startEmailWorker(): Promise<void> {
  consumer = kafka.consumer({ groupId: GROUP_ID })

  await consumer.connect()
  console.log('Email worker connected to Kafka')

  await consumer.subscribe({
    topic: TOPIC,
    fromBeginning: false  // only process new messages
  })

  await consumer.run({
    // Process one message at a time per partition
    // Ensures ordered processing
    eachMessage: handleMessage,
  })

  console.log(`Email worker listening on ${TOPIC}`)
}

export async function stopEmailWorker(): Promise<void> {
  if (!consumer) return
  await consumer.disconnect()
  consumer = null
  console.log('Email worker disconnected')
}
