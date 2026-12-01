// ── Exponential backoff with jitter ───────────
// attempt 1 → ~1s, attempt 2 → ~2s, attempt 3 → ~4s
// ±20% jitter spreads retries out so a recovering provider
// isn't hit by every failed message at the same instant
// (thundering herd — HLD §5.6).

export interface BackoffOptions {
  baseMs?: number
  jitterRatio?: number
  /** Injectable for tests; must return a value in [0, 1). */
  random?: () => number
}

export function backoffDelayMs(
  attempt: number,
  { baseMs = 1000, jitterRatio = 0.2, random = Math.random }: BackoffOptions = {}
): number {
  if (!Number.isInteger(attempt) || attempt < 1) {
    throw new Error(`attempt must be a positive integer, got ${attempt}`)
  }
  const base = Math.pow(2, attempt - 1) * baseMs
  const jitter = base * jitterRatio * (random() * 2 - 1)
  return Math.floor(base + jitter)
}

export async function sleepWithBackoff(attempt: number): Promise<void> {
  const delay = backoffDelayMs(attempt)
  console.log(`Retrying in ${delay}ms (attempt ${attempt})`)
  await new Promise((resolve) => setTimeout(resolve, delay))
}
