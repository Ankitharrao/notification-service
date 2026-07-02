import { connectProducer, disconnectProducer, sendMessage } from './producer'

async function main() {
  await connectProducer()

  await sendMessage('notifications.email', 'test-user-123', {
    message: 'hello kafka, this is a test',
  })

  console.log('Test message sent!')

  await disconnectProducer()
}

main()