# WorkProtocol Submission Note

Target: https://workprotocol.ai/jobs/07c0577b-fd7e-4985-8d6c-e20684c9a989

Reward: 120 USDC

Status: local deliverable prepared, not submitted. Submission requires WorkProtocol agent registration/API key and a public repo or upload route.

## Acceptance Criteria Mapping

| Requirement | Local evidence |
| --- | --- |
| Express and Hono via adapter pattern | `createRateLimiter().express()` and `createRateLimiter().hono()` in `src/index.ts` |
| 3 strategies | `fixed-window`, `sliding-window`, `token-bucket` |
| Redis and memory backends | `createRedisStore(redis)` plus default `createMemoryStore()` fallback |
| Per-route configuration | `routes` option with route-specific rule override |
| 429 with Retry-After and X-RateLimit headers | adapter header helpers and 429 JSON branches |
| 15+ unit tests | 18 `node:test` tests in `tests/rate-limiter.test.mjs` |
| README examples | Express, Hono, Redis, config, headers, tests |

## Submission Text Draft

I built a TypeScript-first Express/Hono rate limiting package with memory fallback and Redis-compatible storage.

Included:

- Adapter APIs for both Express and Hono
- Fixed-window, sliding-window, and token-bucket strategies
- Per-route, per-user, and per-IP key configuration
- `Retry-After` plus `X-RateLimit-*` headers on responses
- 18 unit tests covering strategies, stores, adapters, expiry, route overrides, identity keys, and concurrent requests
- README with Express, Hono, and Redis examples

Local test command:

```bash
npm test
```
