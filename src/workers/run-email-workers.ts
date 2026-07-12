import { startEmailWorker } from './email.worker'

// Runs the email worker as its own standalone process —
// separate from the main API server. This mirrors how
// real production workers run (separately scalable processes).

startEmailWorker().catch((err) => {
  console.error('Failed to start email worker:', err)
  process.exit(1)
})