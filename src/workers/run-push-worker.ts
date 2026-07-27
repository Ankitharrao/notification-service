import { startPushWorker } from './push.worker'

startPushWorker().catch((err) => {
  console.error('Failed to start push worker:', err)
  process.exit(1)
})