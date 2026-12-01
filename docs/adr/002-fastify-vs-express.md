# ADR 002: Fastify over Express for the HTTP API

- **Status:** Accepted

## Context

The API surface is small: `POST /api/v1/notify` plus health checks. It is also on the hot path, because every notification enters through it. The framework needs:

- first-class TypeScript and `async` handlers,
- structured logging that is cheap enough to leave on,
- a clean way to split routes and infrastructure into modules.

## Decision

Use **Fastify** (v5).

- Routes are registered as plugins (`api/routes/health.ts`, `api/routes/notify.ts`).
- Logging uses Fastify's built-in pino logger (`pino-pretty` in development).
- Request bodies are validated with **Zod** inside the handler.

## Alternatives considered

- **Express:** the most familiar, and has the biggest middleware ecosystem. But async error handling and TypeScript types are bolted on, and there is no built-in structured logger.
- **NestJS:** more structure than a single-route service needs.

## Consequences

- ✅ Plugin encapsulation keeps each route's dependencies explicit and easy to test. The route tests register `notifyRoutes` on a bare Fastify instance and use `inject()` without opening a port.
- ✅ Structured JSON logs by default.
- ⚠️ Fastify's own benchmarks claim higher throughput than Express. **This service has not measured that.** The API isn't the bottleneck at the target load, so performance was not the deciding factor.
- ⚠️ Zod was chosen over Fastify's JSON-Schema validation for its TypeScript type inference. The cost is that Fastify's compiled validators and automatic schema docs aren't used. That could be revisited with `fastify-type-provider-zod`.
