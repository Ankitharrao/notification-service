import { describe, expect, it } from 'vitest'
import { backoffDelayMs } from '../../src/utils/backoff'

describe('backoffDelayMs', () => {
  const noJitter = () => 0.5 // random() = 0.5 → jitter factor 0

  it('doubles the delay on each attempt', () => {
    expect(backoffDelayMs(1, { random: noJitter })).toBe(1000)
    expect(backoffDelayMs(2, { random: noJitter })).toBe(2000)
    expect(backoffDelayMs(3, { random: noJitter })).toBe(4000)
  })

  it('keeps jitter within ±20% of the base delay', () => {
    expect(backoffDelayMs(2, { random: () => 0 })).toBe(1600)
    expect(backoffDelayMs(2, { random: () => 0.999999 })).toBe(2399)

    for (let i = 0; i < 1000; i++) {
      const d = backoffDelayMs(3)
      expect(d).toBeGreaterThanOrEqual(3200)
      expect(d).toBeLessThan(4800)
    }
  })

  it('spreads simultaneous retries instead of aligning them', () => {
    const delays = new Set(Array.from({ length: 200 }, () => backoffDelayMs(2)))
    expect(delays.size).toBeGreaterThan(100)
  })

  it('rejects invalid attempt numbers', () => {
    expect(() => backoffDelayMs(0)).toThrow()
    expect(() => backoffDelayMs(1.5)).toThrow()
  })
})
