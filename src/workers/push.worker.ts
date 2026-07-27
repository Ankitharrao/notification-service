import { Consumer, EachMessagePayload } from 'kafkajs'
import { kafka } from '../kafka/client'
import { prisma } from '../config/database'
import { redis } from '../config/redis'
import { NotificationMessage, NotificationStatus, DeliveryStatus } from '../types/index'
import { renderTemplate } from '../utils/renderTemplate'

// ── Push Worker ───────────────────────────────
// Same architecture as email.worker.ts / sms.worker.ts:
// consume -> rate limit -> render template -> deliver -> log -> retry/DLQ
// deliverPush() is STUBBED — no real FCM call yet.
// Real version would use firebase-admin's messaging().send({ token, notification })

const TOPIC = 'notifications.push'
const GROUP_ID = 'push-workers'
const MAX_RETRIES = 3
const DLQ_TOPIC = 'notifications.push.dlq'

const RATE_LIMIT_MAX = 5
const RATE_LIMIT_WINDOW = 3600

let consumer: Consumer | null = null

async function checkRateLimit(userId: string): Promise<boolean> {
  const key = `rate_limit:push:${userId}`
  const current = await redis.incr(key)
  if (current === 1) {
    await redis.expire(key, RATE_LIMIT_WINDOW)
  }
  return current <= RATE_LIMIT_MAX
}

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

async function sleep(attempt: number): Promise<void> {
  const base = Math.pow(2, attempt - 1) * 1000
  const jitter = base * 0.2 * (Math.random() * 2 - 1)
  const delay = Math.floor(base + jitter)
  console.log(`Retrying in ${delay}ms (attempt ${attempt})`)
  await new Promise((resolve) => setTimeout(resolve, delay))
}

async function handleMessage(payload: EachMessagePayload): Promise<void> {
  const { message, heartbeat } = payload
  const raw = message.value?.toString()
  if (!raw) return

  const notification: NotificationMessage = JSON.parse(raw)
  console.log(`Processing push notification ${notification.notificationId}`)

  const allowed = await checkRateLimit(notification.userId)
  if (!allowed) {
    console.warn(`Rate limited: user ${notification.userId} exceeded push limit`)
    await prisma.deliveryLog.create({
      data: {
        notificationId: notification.notificationId,
        attempt: notification.attempt,
        status: DeliveryStatus.RATE_LIMITED,
        provider: 'fcm',
        errorMessage: 'Rate limit exceeded',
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
        await sleep(attempt)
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