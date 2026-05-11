# Rate Limiter Middleware

Small TypeScript-first rate limiting package for Express and Hono. It supports fixed-window, sliding-window, and token-bucket strategies with in-memory storage by default and Redis-compatible storage when an `ioredis`-style client is supplied.

## Install

```bash
npm install @codex-legion/rate-limiter-middleware
```

## Express

```ts
import express from "express";
import { createRateLimiter } from "@codex-legion/rate-limiter-middleware";

const app = express();

const limiter = createRateLimiter({
  limit: 100,
  windowMs: 60_000,
  strategy: "sliding-window",
  routes: {
    "POST /login": { limit: 5, windowMs: 60_000, identity: ["route", "ip"] }
  }
});

app.use(limiter.express());
```

## Hono

```ts
import { Hono } from "hono";
import { createRateLimiter } from "@codex-legion/rate-limiter-middleware";

const app = new Hono();

const limiter = createRateLimiter({
  strategy: "token-bucket",
  limit: 100,
  windowMs: 60_000
});

app.use("*", limiter.hono());
```

## Redis backend

```ts
import Redis from "ioredis";
import { createRateLimiter } from "@codex-legion/rate-limiter-middleware";

const redis = new Redis(process.env.REDIS_URL);

const limiter = createRateLimiter({
  redis,
  limit: 250,
  windowMs: 60_000
});
```

If no Redis client is passed, the package automatically uses an in-memory store.

## Configuration

```ts
createRateLimiter({
  limit: 100,
  windowMs: 60_000,
  strategy: "fixed-window",
  identity: ["route", "ip"],
  routes: {
    "GET /api/search": { limit: 30, strategy: "sliding-window" },
    "POST /api/payments": { limit: 10, identity: ["route", "user"] }
  }
});
```

Defaults:

- `limit`: `100`
- `windowMs`: `60000`
- `strategy`: `fixed-window`
- `identity`: `["route", "ip"]`

## Response headers

Every adapter sets:

- `X-RateLimit-Limit`
- `X-RateLimit-Remaining`
- `X-RateLimit-Reset`

Blocked responses return HTTP `429` with:

- `Retry-After`
- JSON body: `{ "error": "rate_limit_exceeded", "retryAfter": number }`

## Test

```bash
npm test
```

The test suite covers all three strategies, in-memory and Redis-compatible storage, Express/Hono adapters, route overrides, user/IP identities, concurrent requests, expiry, and 429 responses.
