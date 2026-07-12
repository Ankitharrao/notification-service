import Redis from 'ioredis'
import { env } from './env'

// ── Redis client ──────────────────────────────
// Single shared Redis instance
// Used for rate limiting across all workers
// ioredis auto-reconnects on connection loss

export const redis = new Redis(env.REDIS_URL, {
  maxRetriesPerRequest: 3,
  lazyConnect: true,
  enableReadyCheck: true,
})

redis.on('connect', () => {
  console.log('Redis connected')
})

redis.on('error', (err) => {
  console.error('Redis error:', err)
})

export async function connectRedis(): Promise<void> {
  await redis.connect()
}

export async function disconnectRedis(): Promise<void> {
  await redis.disconnect()
}
