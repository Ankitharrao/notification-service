import Redis from 'ioredis'
import { afterAll, describe, expect, it, vi } from 'vitest'
import { createTokenBucket } from '../../src/rate-limit/token-bucket'

// No Redis needed: these point the limiter at a Redis that can't
// be reached and check that it fails OPEN, per HLD §5.4 / ADR 005.

describe('token bucket when Redis is unavailable', () => {
  // Nothing listens on port 1; offline queue off → commands reject immediately.
  const deadRedis = new Redis('redis://127.0.0.1:1', {
    lazyConnect: true,
    enableOfflineQueue: false,
    maxRetriesPerRequest: 0,
    retryStrategy: () => null,
  })
  deadRedis.on('error', () => {})

  afterAll(() => deadRedis.disconnect())

  it('lets the notification through and reports that it failed open', async () => {
    const onFailOpen = vi.fn()
    const limiter = createTokenBucket(deadRedis, {
      name: 'email', capacity: 5, refillPerSecond: 5 / 3600, onFailOpen,
    })

    const result = await limiter.consume('user-1')

    expect(result).toEqual({ allowed: true, remaining: 0, retryAfterMs: 0, failedOpen: true })
    expect(onFailOpen).toHaveBeenCalledWith('email:user-1', expect.any(Error))
  })

  it('fails open on a slow Redis instead of stalling the worker', async () => {
    const hangingRedis = { defineCommand: vi.fn(), tokenBucket: () => new Promise(() => {}) }
    const limiter = createTokenBucket(hangingRedis as unknown as Redis, {
      name: 'sms', capacity: 5, refillPerSecond: 1, timeoutMs: 20, onFailOpen: () => {},
    })

    const started = Date.now()
    const result = await limiter.consume('user-1')

    expect(result.failedOpen).toBe(true)
    expect(Date.now() - started).toBeLessThan(500)
  })

  it('rejects nonsensical configuration up front', () => {
    expect(() => createTokenBucket(deadRedis, { name: 'x', capacity: 0, refillPerSecond: 1 })).toThrow()
    expect(() => createTokenBucket(deadRedis, { name: 'x', capacity: 1, refillPerSecond: 0 })).toThrow()
  })
})
