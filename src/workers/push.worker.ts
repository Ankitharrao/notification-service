import { Consumer, EachMessagePayload } from 'kafkajs'
import { kafka } from '../kafka/client'
import { prisma } from '../config/database'
import { redis } from '../config/redis'
import { NotificationMessage, NotificationStatus, DeliveryStatus } from '../types/index'
import { renderTemplate } from '../utils/renderTemplate'
import { sleepWithBackoff } from '../utils/backoff'
import { createTokenBucket } from '../rate-limit/token-bucket'

// ── Push Worker ───────────────────────────────
// Same architecture as email.worker.ts / sms.worker.ts:
// consume -> rate limit -> render template -> deliver -> log -> retry/DLQ
// deliverPush() is STUBBED — no real FCM call yet.
// Real version would use firebase-admin's messaging().send({ token, notification })

const TOPIC = 'notifications.push'
const GROUP_ID = 'push-workers'
const MAX_RETRIES = 3
const DLQ_TOPIC = 'notifications.push.dlq'

// Rate limit: token bucket, 5 per user per hour, burst of 5
// Atomic in Redis via Lua; fails open if Redis is down (ADR 003, 005)
const rateLimiter = createTokenBucket(redis, {
  name: 'push',
  capacity: 5,
  refillPerSecond: 5 / 3600,
})

let consumer: Consumer | null = null

// ── Push delivery (STUBBED) ───────────────────
// Real version:
// import { getMessaging } from 'firebase-admin/messaging'
// await getMessaging().send({ token: user.fcmToken, notification: { title, body: renderedBody } })

async function deliverPush(message: NotificationMessage): Promise<void> {
  const user = await prisma.user.findUnique({ where: { id: message.userId } })
  if (!user) throw new Error(`User ${message.userId} not found`)
  if (!user.fcmToken) throw new Error(`User ${message.userId} has no FCM token`)

  const template = await prisma.template.findUnique({ where: { id: message.templateId } })
  if (!template) throw new Error(`Template ${message.templateId} not found`)

  const renderedBody = renderTemplate(template.body, message.payload)

  console.log(`   [SIMULATED] Push to token ${user.fcmToken}: "${renderedBody}"`)
}

async function handleMessage(payload: EachMessagePayload): Promise<void> {
  const { message, heartbeat } = payload
  const raw = message.value?.toString()
  if (!raw) return

  const notification: NotificationMessage = JSON.parse(raw)
  console.log(`Processing push notification ${notification.notificationId}`)

  const limit = await rateLimiter.consume(notification.userId)

  if (!limit.allowed) {
    console.warn(`Rate limited: user ${notification.userId} exceeded push limit`)
    await prisma.deliveryLog.create({
      data: {
        notificationId: notification.notificationId,
        attempt: notification.attempt,
        status: DeliveryStatus.RATE_LIMITED,
        provider: 'fcm',
        errorMessage: `Rate limit exceeded (retry after ${Math.ceil(limit.retryAfterMs / 1000)}s)`,
      },
    })
    await prisma.notification.update({
      where: { id: notification.notificationId },
      data: { status: NotificationStatus.FAILED },
    })
    return
  }

  let lastError: Error | null = null

  for (let attempt = notification.attempt; attempt <= MAX_RETRIES; attempt++) {
    try {
      await heartbeat()
      await deliverPush(notification)

      await prisma.deliveryLog.create({
        data: {
          notificationId: notification.notificationId,
          attempt,
          status: DeliveryStatus.SUCCESS,
          provider: 'fcm',
          deliveredAt: new Date(),
        },
      })
      await prisma.notification.update({
        where: { id: notification.notificationId },
        data: { status: NotificationStatus.SENT },
      })

      console.log(` Push delivered: ${notification.notificationId}`)
      return
    } catch (err) {
      lastError = err as Error
      console.error(`Attempt ${attempt} failed:`, lastError.message)

      await prisma.deliveryLog.create({
        data: {
          notificationId: notification.notificationId,
          attempt,
          status: DeliveryStatus.FAILED,
          provider: 'fcm',
          errorMessage: lastError.message,
        },
      })

      if (attempt < MAX_RETRIES) {
        await sleepWithBackoff(attempt)
      }
    }
  }

  console.error(`Max retries exceeded for ${notification.notificationId} — sending to DLQ`)

  const { kafka: kafkaClient } = await import('../kafka/client')
  const producer = kafkaClient.producer()
  await producer.connect()
  await producer.send({
    topic: DLQ_TOPIC,
    messages: [
      {
        key: notification.userId,
        value: JSON.stringify({
          ...notification,
          failedAt: new Date(),
          lastError: lastError?.message,
        }),
      },
    ],
  })
  await producer.disconnect()

  await prisma.notification.update({
    where: { id: notification.notificationId },
    data: { status: NotificationStatus.FAILED },
  })
}

export async function startPushWorker(): Promise<void> {
  consumer = kafka.consumer({ groupId: GROUP_ID })
  await consumer.connect()
  console.log('Push worker connected to Kafka')

  await consumer.subscribe({ topic: TOPIC, fromBeginning: false })

  await consumer.run({ eachMessage: handleMessage })
  console.log(`Push worker listening on ${TOPIC}`)
}

export async function stopPushWorker(): Promise<void> {
  if (!consumer) return
  await consumer.disconnect()
  consumer = null
  console.log('Push worker disconnected')
}