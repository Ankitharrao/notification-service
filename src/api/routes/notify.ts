import { FastifyInstance } from 'fastify'
import { z } from 'zod'
import { prisma } from '../../config/database'
import { sendMessage } from '../../kafka/producer'
import { ApiResponse, NotificationResponse, Channel, Priority, NotificationStatus } from '../../types/index'

// ── Notify route ───────────────────────────────
// Accepts a notification request, fans it out to
// one row + one Kafka message PER channel requested
// Flow: validate → write PENDING → publish → return 202

const notifyBodySchema = z.object({
  userId: z.uuid(),
  channels: z.array(z.enum(Channel)).min(1),
  templateId: z.uuid(),
  payload: z.record(z.string(),z.string()),
  priority: z.enum(Priority).optional().default(Priority.NORMAL),
  scheduledAt: z.iso.datetime().optional(),
  idempotencyKey: z.string().optional(),
})

const TOPIC_BY_CHANNEL: Record<Channel, string> = {
  [Channel.EMAIL]: 'notifications.email',
  [Channel.SMS]: 'notifications.sms',
  [Channel.PUSH]: 'notifications.push',
  [Channel.INAPP]: 'notifications.inapp',
}

export default async function notifyRoutes(
  server: FastifyInstance
): Promise<void> {

  server.post<{ Reply: ApiResponse<NotificationResponse[]> }>(
    '/api/v1/notify',
    async (request, reply) => {
      const parsed = notifyBodySchema.safeParse(request.body)

      if (!parsed.success) {
        return reply.status(400).send({
          success: false,
          error: parsed.error.message,
          timestamp: new Date().toISOString(),
        })
      }

      const body = parsed.data
      const results: NotificationResponse[] = []

      // One row + one Kafka message per requested channel
      for (const channel of body.channels) {
        // Idempotency check — only meaningful per-channel,
        // so a compound key avoids one channel blocking another
        const key = body.idempotencyKey
          ? `${body.idempotencyKey}:${channel}`
          : undefined

        if (key) {
          const existing = await prisma.notification.findUnique({
            where: { idempotencyKey: key },
          })
          if (existing) {
            results.push({
              notificationId: existing.id,
              status: existing.status as NotificationStatus,
              message: 'Deduplicated — already exists',
            })
            continue
          }
        }

        // Write PENDING row first — durable record even if Kafka fails
        const notification = await prisma.notification.create({
          data: {
            userId: body.userId,
            templateId: body.templateId,
            channel,
            priority: body.priority,
            payload: body.payload,
            idempotencyKey: key,
            scheduledAt: body.scheduledAt ? new Date(body.scheduledAt) : null,
            status: 'PENDING',
          },
        })

        try {
          await sendMessage(TOPIC_BY_CHANNEL[channel], body.userId, {
            notificationId: notification.id,
            userId: notification.userId,
            channel: notification.channel,
            priority: notification.priority,
            templateId: notification.templateId,
            payload: body.payload,
            attempt: 1,
            createdAt: notification.createdAt,
          })

          await prisma.notification.update({
            where: { id: notification.id },
            data: { status: 'QUEUED' },
          })

          results.push({
            notificationId: notification.id,
            status: NotificationStatus.QUEUED,
            message: 'Accepted and queued',
          })
        } catch (err) {
          // Row stays PENDING — a retry sweeper (future work) can republish
          request.log.error({ err, notificationId: notification.id }, 'Kafka publish failed')
          results.push({
            notificationId: notification.id,
            status: NotificationStatus.PENDING,
            message: 'Accepted but queueing delayed — will retry',
          })
        }
      }

      return reply.status(202).send({
        success: true,
        data: results,
        timestamp: new Date().toISOString(),
      })
    }
  )
}