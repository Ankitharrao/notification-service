import Fastify from 'fastify'
import cors from '@fastify/cors'
import jwt from '@fastify/jwt'

import { env } from './config/env'
import healthRoutes from './api/routes/health'
import { disconnectDatabase } from './config/database'
import { connectProducer, disconnectProducer } from './kafka/producer'
import notifyRoutes from './api/routes/notify'
import { connectRedis, disconnectRedis} from './config/redis'
import { startEmailWorker, stopEmailWorker } from './workers/email.worker'



const server = Fastify({
  logger: {
    transport: env.NODE_ENV === 'development' ? {
      target: 'pino-pretty',
      options: {
        translateTime: 'HH:MM:ss Z',
        ignore: 'pid,hostname'
      }
    } : undefined
  }
})

const start = async () => {
  try {
    
    // Plugins must be registered before routes
    // so they're available when routes execute
    await server.register(cors, {
      origin: env.ALLOWED_ORIGINS.length > 0 ? env.ALLOWED_ORIGINS : '*',
      methods: ['GET', 'POST', 'PUT', 'DELETE']
    })

    await server.register(jwt, {
      secret: env.JWT_SECRET 
    })

    
    await server.register(healthRoutes)
    await server.register(notifyRoutes)
    await connectProducer()  // Connect Kafka producer
    await connectRedis()     // Connect Redis     
    await startEmailWorker()  // Start email worker

    // ── Start listening
    const port = Number(env.PORT) 
    const host = env.HOST 

    await server.listen({ port, host })

  } catch (err) {
    server.log.error(err)
    process.exit(1)
  }
}
const shutdown = async () => {
  server.log.info('Shutting down gracefully...')
  await disconnectDatabase()
  await disconnectProducer()
  await disconnectRedis()
  await stopEmailWorker()
  await server.close()
  process.exit(0)
}

process.on('SIGINT', shutdown)   // Ctrl+C
process.on('SIGTERM', shutdown)  // Docker/Kubernetes stop signal

start()