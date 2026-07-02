import { Producer } from 'kafkajs'
import { kafka } from './client'

let producer: Producer | null = null

export async function connectProducer(): Promise<void> {
  if (producer) return
  producer = kafka.producer()
  await producer.connect()
  console.log('Kafka producer connected')
}

export async function disconnectProducer(): Promise<void> {
  if (!producer) return
  await producer.disconnect()
  producer = null
  console.log('Kafka producer disconnected')
}

export async function sendMessage(topic: string, key: string, message: object): Promise<void> {
  if (!producer) {
    throw new Error('Kafka producer not connected. Call connectProducer() first.')
  }

  await producer.send({
    topic,
    messages: [
      {
        key,
        value: JSON.stringify(message),
      },
    ],
  })
}