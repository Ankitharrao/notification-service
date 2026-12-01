import Fastify, { FastifyInstance } from 'fastify'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

// The route talks to Postgres (Prisma) and Kafka. Both are mocked
// here so these tests exercise only the route's own logic:
// validation, idempotency, and the write-PENDING-then-publish order.
const prisma = vi.hoisted(() => ({
  notification: {
    findUnique: vi.fn(),
    create: vi.fn(),
    update: vi.fn(),
  },
}))
const sendMessage = vi.hoisted(() => vi.fn())

vi.mock('../../src/config/database', () => ({ prisma }))
vi.mock('../../src/kafka/producer', () => ({ sendMessage }))

import notifyRoutes from '../../src/api/routes/notify'

const USER = '7b0c1f3e-2f55-4a8e-9a43-1d2f8c6e5a01'
const TEMPLATE = '3c9d2e71-6b4a-4f0e-8d5c-9a1b2c3d4e5f'

const validBody = (overrides: Record<string, unknown> = {}) => ({
  userId: USER,
  channels: ['EMAIL'],
  templateId: TEMPLATE,
  payload: { name: 'Asha' },
  ...overrides,
})

let server: FastifyInstance
let rowId = 0

beforeEach(async () => {
  rowId = 0
  prisma.notification.findUnique.mockResolvedValue(null)
  prisma.notification.create.mockImplementation(async ({ data }) => ({
    id: `notif-${++rowId}`,
    createdAt: new Date('2026-01-01T00:00:00Z'),
    ...data,
  }))
  prisma.notification.update.mockResolvedValue({})
  sendMessage.mockResolvedValue(undefined)

  server = Fastify()
  await server.register(notifyRoutes)
})

afterEach(async () => {
  await server.close()
  vi.clearAllMocks()
})

const post = (body: unknown) =>
  server.inject({ method: 'POST', url: '/api/v1/notify', payload: body as object })

describe('POST /api/v1/notify', () => {
  it('rejects an invalid body with 400 and touches nothing', async () => {
    const res = await post(validBody({ userId: 'not-a-uuid', channels: [] }))

    expect(res.statusCode).toBe(400)
    expect(prisma.notification.create).not.toHaveBeenCalled()
    expect(sendMessage).not.toHaveBeenCalled()
  })

  it('accepts with 202 and fans out one row + one message per channel', async () => {
    const res = await post(validBody({ channels: ['EMAIL', 'SMS'] }))

    expect(res.statusCode).toBe(202)
    const { data } = res.json()
    expect(data).toHaveLength(2)
    expect(data.every((r: { status: string }) => r.status === 'QUEUED')).toBe(true)

    expect(prisma.notification.create).toHaveBeenCalledTimes(2)
    expect(sendMessage.mock.calls.map(([topic]) => topic)).toEqual([
      'notifications.email',
      'notifications.sms',
    ])
    // Keyed by user so one user's messages stay ordered within a partition
    expect(sendMessage.mock.calls.every(([, key]) => key === USER)).toBe(true)
  })

  it('writes the PENDING row before publishing to Kafka', async () => {
    const order: string[] = []
    prisma.notification.create.mockImplementation(async ({ data }) => {
      order.push(`create:${data.status}`)
      return { id: 'notif-1', createdAt: new Date(), ...data }
    })
    sendMessage.mockImplementation(async () => { order.push('publish') })
    prisma.notification.update.mockImplementation(async ({ data }) => {
      order.push(`update:${data.status}`)
      return {}
    })

    await post(validBody())

    expect(order).toEqual(['create:PENDING', 'publish', 'update:QUEUED'])
  })

  it('scopes the idempotency key per channel', async () => {
    await post(validBody({ channels: ['EMAIL', 'PUSH'], idempotencyKey: 'order-42' }))

    const keys = prisma.notification.create.mock.calls.map(([{ data }]) => data.idempotencyKey)
    expect(keys).toEqual(['order-42:EMAIL', 'order-42:PUSH'])
  })

  it('returns the existing notification for a duplicate key without re-publishing', async () => {
    prisma.notification.findUnique.mockResolvedValue({ id: 'existing-1', status: 'SENT' })

    const res = await post(validBody({ idempotencyKey: 'order-42' }))

    expect(res.statusCode).toBe(202)
    expect(res.json().data[0]).toMatchObject({ notificationId: 'existing-1', status: 'SENT' })
    expect(prisma.notification.create).not.toHaveBeenCalled()
    expect(sendMessage).not.toHaveBeenCalled()
  })

  it('keeps the row PENDING (durable) when the Kafka publish fails', async () => {
    sendMessage.mockRejectedValue(new Error('broker unavailable'))

    const res = await post(validBody())

    expect(res.statusCode).toBe(202)
    expect(res.json().data[0].status).toBe('PENDING')
    expect(prisma.notification.create).toHaveBeenCalledTimes(1)
    // never promoted to QUEUED — left for a republish job to pick up
    expect(prisma.notification.update).not.toHaveBeenCalled()
  })
})
