import { startSMSWorker } from './sms.worker'

startSMSWorker().catch((err) => {
  console.error('Failed to start SMS worker:', err)
  process.exit(1)
})
