import { Consumer, EachMessagePayload } from 'kafkajs'
import { kafka } from '../kafka/client'
import { prisma } from '../config/database'
import { redis } from '../config/redis'
import { NotificationMessage, NotificationStatus, DeliveryStatus } from '../types/index'
import { SESv2Client, SendEmailCommand } from '@aws-sdk/client-sesv2'
import { env } from '../config/env'
import { renderTemplate } from '../utils/renderTemplate'

// ── Email Worker ──────────────────────────────
// Consumes messages from notifications.email topic
// Applies rate limiting, delivers email, updates DB
// Retries with exponential backoff on failure
// Sends to DLQ after max retries exceeded

const TOPIC = 'notifications.email'
const GROUP_ID = 'email-workers'
const MAX_RETRIES = 3
const DLQ_TOPIC = 'notifications.email.dlq'

// Rate limit config
// Max 5 emails per user per hour
const RATE_LIMIT_MAX = 5
const RATE_LIMIT_WINDOW = 3600  // 1 hour in seconds

let consumer: Consumer | null = null

// ── Rate limiter ──────────────────────────────
// Token bucket per user using Redis
// Returns true if allowed, false if rate limited

async function checkRateLimit(userId: string): Promise<boolean> {
  const key = `rate_limit:email:${userId}`

  // Atomic increment — thread safe across multiple workers
  const current = await redis.incr(key)

  if (current === 1) {
    // First request in window — set expiry
    await redis.expire(key, RATE_LIMIT_WINDOW)
  }

  return current <= RATE_LIMIT_MAX
}

// ── Email delivery ────────────────────────────
// Simulated for now — replace with AWS SES later
// Returns true on success, throws on failure

async function deliverEmail(message: NotificationMessage): Promise<void> {
  // TODO: replace with real SES call
  // const ses = new SESClient({ region: env.AWS_REGION })
  // await ses.send(new SendEmailCommand({...}))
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

  // const ses = new SESClient({ region: env.AWS_REGION })
  // await ses.send(new SendEmailCommand({
  //   Source: 'noreply@yourapp.com',
  //   Destination: { ToAddresses: [userEmail] },
  //   Message: {
  //     Subject: { Data: renderedSubject },
  //     Body: { Text: { Data: renderedBody } }
  //   }
  // }))

  // Simulate occasional failure for testing retry logic
  // Remove this in production
  // if (Math.random() < 0.1) {
  //   throw new Error('Simulated delivery failure')
  // }
}

// ── Exponential backoff ───────────────────────
// Waits before retry — doubles each attempt
// Jitter prevents thundering herd

async function sleep(attempt: number): Promise<void> {
  // Base delay: 1s, 2s, 4s for attempts 1, 2, 3
  const base = Math.pow(2, attempt - 1) * 1000

  // Add ±20% jitter to spread retries out
  const jitter = base * 0.2 * (Math.random() * 2 - 1)

  const delay = Math.floor(base + jitter)
  console.log(`Retrying in ${delay}ms (attempt ${attempt})`)

  await new Promise(resolve => setTimeout(resolve, delay))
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
  const allowed = await checkRateLimit(notification.userId)

  if (!allowed) {
    console.warn(`Rate limited: user ${notification.userId} exceeded email limit`)

    // Log rate limit to delivery logs
    await prisma.deliveryLog.create({
      data: {
        notificationId: notification.notificationId,
        attempt: notification.attempt,
        status: DeliveryStatus.RATE_LIMITED,
        provider: 'ses',
        errorMessage: 'Rate limit exceeded',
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
        await sleep(attempt)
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
