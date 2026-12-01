import type Redis from 'ioredis'

// ── Distributed token bucket ──────────────────
// One bucket per (channel, user), stored in Redis as a hash:
//   { tokens: <float>, ts: <last refill, ms> }
//
// The whole read → refill → consume → write cycle runs inside
// one Lua script, so Redis executes it atomically. Two workers
// consuming from the same bucket at the same moment can never
// both read "1 token left" and both send. (The previous
// INCR + EXPIRE version was two separate round trips, so a
// crash between them could leave a counter with no TTL.)
//
// Time comes from Redis (`TIME`), not from the worker, so
// clock skew between worker hosts can't refill a bucket early.
// Tests may pass an explicit `nowMs` to make refill deterministic.
//
// A full bucket is equivalent to "no key", so the key expires
// once it would have refilled completely — idle users cost
// no memory.
//
// See docs/adr/003-redis-token-bucket.md and
// docs/adr/005-fail-open-rate-limiting.md.

const TOKEN_BUCKET_LUA = `
local key           = KEYS[1]
local capacity      = tonumber(ARGV[1])
local refill_per_ms = tonumber(ARGV[2])
local cost          = tonumber(ARGV[3])
local now           = tonumber(ARGV[4])

if not now then
  local t = redis.call('TIME')
  now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local state  = redis.call('HMGET', key, 'tokens', 'ts')
local tokens = tonumber(state[1])
local ts     = tonumber(state[2])

if tokens == nil or ts == nil then
  tokens = capacity
  ts = now
end

local elapsed = math.max(0, now - ts)
tokens = math.min(capacity, tokens + elapsed * refill_per_ms)

-- Refill is fractional, so allow for floating-point error:
-- 720000ms * (5 / 3600000) is 0.9999999999999999, not 1.
local EPSILON = 1e-9

local allowed = 0
local retry_after_ms = 0

if tokens + EPSILON >= cost then
  tokens = math.max(0, tokens - cost)
  allowed = 1
else
  retry_after_ms = math.ceil((cost - tokens) / refill_per_ms)
end

-- %.17g round-trips a double exactly; tostring() keeps only 14
-- digits, which would let rounding error accumulate across calls.
local stored = string.format('%.17g', tokens)
redis.call('HSET', key, 'tokens', stored, 'ts', string.format('%d', now))
redis.call('PEXPIRE', key, math.ceil((capacity - tokens) / refill_per_ms) + 1000)

return { allowed, stored, retry_after_ms }
`

export interface TokenBucketOptions {
  /** Logical name, used in the Redis key, e.g. "email". */
  name: string
  /** Maximum tokens a bucket holds (the burst size). */
  capacity: number
  /** Tokens added per second. 5 per hour = 5 / 3600. */
  refillPerSecond: number
  /** Give up on Redis after this long and fail open. */
  timeoutMs?: number
  /** Called whenever the limiter fails open, for audit logging. */
  onFailOpen?: (subject: string, err: unknown) => void
}

export interface ConsumeOptions {
  cost?: number
  /** Override Redis server time (tests only). */
  nowMs?: number
}

export interface RateLimitResult {
  allowed: boolean
  /** Tokens left after this call (fractional). */
  remaining: number
  /** When denied: ms until enough tokens refill. 0 when allowed. */
  retryAfterMs: number
  /** True when Redis was unavailable and the request was let through. */
  failedOpen: boolean
}

export interface TokenBucket {
  consume(subject: string, options?: ConsumeOptions): Promise<RateLimitResult>
  key(subject: string): string
}

type TokenBucketRedis = Redis & {
  tokenBucket(
    key: string,
    capacity: string,
    refillPerMs: string,
    cost: string,
    nowMs: string
  ): Promise<[number, string, number]>
}

function withTimeout<T>(promise: Promise<T>, ms: number): Promise<T> {
  let timer: NodeJS.Timeout | undefined
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Rate limiter timed out after ${ms}ms`)), ms)
  })
  return Promise.race([promise, timeout]).finally(() => clearTimeout(timer))
}

const defaultOnFailOpen = (subject: string, err: unknown) => {
  const message = err instanceof Error ? err.message : String(err)
  console.warn(`[rate-limit] FAIL-OPEN for ${subject}: ${message}`)
}

export function createTokenBucket(redis: Redis, options: TokenBucketOptions): TokenBucket {
  const { name, capacity, refillPerSecond, timeoutMs = 250, onFailOpen = defaultOnFailOpen } = options

  if (!(capacity > 0)) throw new Error('capacity must be > 0')
  if (!(refillPerSecond > 0)) throw new Error('refillPerSecond must be > 0')

  // defineCommand sends EVALSHA and transparently falls back to
  // EVAL on NOSCRIPT, so the script body isn't resent every call.
  const client = redis as TokenBucketRedis
  if (typeof client.tokenBucket !== 'function') {
    redis.defineCommand('tokenBucket', { numberOfKeys: 1, lua: TOKEN_BUCKET_LUA })
  }

  const refillPerMs = refillPerSecond / 1000
  const key = (subject: string) => `ratelimit:tb:${name}:${subject}`

  async function consume(subject: string, { cost = 1, nowMs }: ConsumeOptions = {}): Promise<RateLimitResult> {
    try {
      const [allowed, remaining, retryAfterMs] = await withTimeout(
        client.tokenBucket(
          key(subject),
          String(capacity),
          String(refillPerMs),
          String(cost),
          nowMs === undefined ? '' : String(nowMs)
        ),
        timeoutMs
      )
      return {
        allowed: allowed === 1,
        remaining: Number(remaining),
        retryAfterMs: Number(retryAfterMs),
        failedOpen: false,
      }
    } catch (err) {
      // Fail open: a notification service's job is to deliver.
      // Blocking every send because Redis is down is worse than
      // briefly exceeding a per-user limit. (HLD §5.4, ADR 005)
      onFailOpen(`${name}:${subject}`, err)
      return { allowed: true, remaining: 0, retryAfterMs: 0, failedOpen: true }
    }
  }

  return { consume, key }
}
