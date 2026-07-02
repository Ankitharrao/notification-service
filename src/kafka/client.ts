import { Kafka, logLevel } from 'kafkajs';
import { env } from '../config/env'

export const kafka = new Kafka({
  clientId: 'notification-service',
  brokers: [env.KAFKA_BROKER],
  logLevel: logLevel.WARN,
});