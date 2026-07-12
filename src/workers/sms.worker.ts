import { Consumer, EachMessagePayload } from 'kafkajs'
import { kafka } from '../kafka/client'
import { prisma } from '../config/database'
import { redis } from '../config/redis'
import { NotificationMessage, NotificationStatus, DeliveryStatus } from '../types/index'
import { renderTemplate } from '../utils/renderTemplate'

// ── SMS Worker ────────────────────────────────
// Same architecture as email.worker.ts:
// consume -> rate limit -> render template -> deliver -> log -> retry/DLQ
// deliverSMS() is STUBBED — no real Twilio call, no cost.
// Swap the stub for a real Twilio client later without touching
// anything else in this file.

const TOPIC = 'notifications.sms'
const GROUP_ID = 'sms-workers'
const MAX_RETRIES = 3
const DLQ_TOPIC = 'notifications.sms.dlq'

const RATE_LIMIT_MAX = 5
const RATE_LIMIT_WINDOW = 3600

let consumer: Consumer | null = null

async function checkRateLimit(userId: string): Promise<boolean> {
  const key = `rate_limit:sms:${userId}`
  const current = await redis.incr(key)
  if (current === 1) {
    await redis.expire(key, RATE_LIMIT_WINDOW)
  }
  return current <= RATE_LIMIT_MAX
}

// ── SMS delivery (STUBBED) ────────────────────
// Real version would call Twilio here, e.g.:
// const twilioClient = twilio(env.TWILIO_SID, env.TWILIO_AUTH_TOKEN)
// await twilioClient.messages.create({ to: user.phone, from: env.TWILIO_FROM, body: renderedBody })

async function deliverSMS(message: NotificationMessage): Promise<void> {
  const user = await prisma.user.findUnique({ where: { id: message.userId } })
  if (!user) throw new Error(`User ${message.userId} not found`)
  if (!user.phone) throw new Error(`User ${message.userId} has no phone number`)

  const template = await prisma.template.findUnique({ where: { id: message.templateId } })
  if (!template) throw new Error(`Template ${message.templateId} not found`)

  const renderedBody = renderTemplate(template.body, message.payload)

  // Simulated send — no real SMS provider called, no cost incurred
  console.log(`   [SIMULATED] SMS to ${user.phone}: "${renderedBody}"`)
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
  console.log(`Processing SMS notification ${notification.notificationId}`)

  const allowed = await checkRateLimit(notification.userId)
  if (!allowed) {
    console.warn(`Rate limited: user ${notification.userId} exceeded SMS limit`)
    await prisma.deliveryLog.create({
      data: {
        notificationId: notification.notificationId,
        attempt: notification.attempt,
        status: DeliveryStatus.RATE_LIMITED,
        provider: 'twilio',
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
      await deliverSMS(notification)

      await prisma.deliveryLog.create({
        data: {
          notificationId: notification.notificationId,
          attempt,
          status: DeliveryStatus.SUCCESS,
          provider: 'twilio',
          deliveredAt: new Date(),
        },
      })
      await prisma.notification.update({
        where: { id: notification.notificationId },
        data: { status: NotificationStatus.SENT },
      })

      console.log(` SMS delivered: ${notification.notificationId}`)
      return
    } catch (err) {
      lastError = err as Error
      console.error(`Attempt ${attempt} failed:`, lastError.message)

      await prisma.deliveryLog.create({
        data: {
          notificationId: notification.notificationId,
          attempt,
          status: DeliveryStatus.FAILED,
          provider: 'twilio',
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

export async function startSMSWorker(): Promise<void> {
  consumer = kafka.consumer({ groupId: GROUP_ID })
  await consumer.connect()
  console.log('SMS worker connected to Kafka')

  await consumer.subscribe({ topic: TOPIC, fromBeginning: false })

  await consumer.run({ eachMessage: handleMessage })
  console.log(`SMS worker listening on ${TOPIC}`)
}

export async function stopSMSWorker(): Promise<void> {
  if (!consumer) return
  await consumer.disconnect()
  consumer = null
  console.log('SMS worker disconnected')
}