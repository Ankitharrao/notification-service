import { sendMessage } from '../kafka/producer'
import { connectProducer, disconnectProducer } from '../kafka/producer'

// This publishes a fake notification straight to the notifications.email
// topic — your email worker (once running) will pick it up and process
// it exactly like a real request would, calling deliverEmail() for real.

const TEST_ID = 'e5e5595d-29cc-4f71-95ce-3a28b3f26413'

async function main() {
  await connectProducer()

  await sendMessage('notifications.email', TEST_ID, {
    notificationId: TEST_ID,
    userId: TEST_ID,
    channel: 'EMAIL',
    priority: 'NORMAL',
    templateId: TEST_ID,
    payload: { userName: 'Ankitha' },
    attempt: 1,
    createdAt: new Date(),
  })

  console.log('Test notification published to notifications.email')

  await disconnectProducer()
}

main()