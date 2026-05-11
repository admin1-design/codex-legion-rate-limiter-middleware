import test from "node:test";
import assert from "node:assert/strict";
import { createMemoryStore, createRateLimiter, createRedisStore } from "../dist/index.mjs";

function clock(start = 1_000) {
  let value = start;
  return {
    now: () => value,
    advance: (ms) => {
      value += ms;
    }
  };
}

function fakeRedis() {
  const values = new Map();
  return {
    writes: [],
    async get(key) {
      return values.get(key) ?? null;
    },
    async set(key, value, ...args) {
      this.writes.push({ key, value, args });
      values.set(key, value);
    },
    async pexpire(key, ttlMs) {
      this.writes.push({ key, ttlMs });
    }
  };
}

test("fixed window allows requests under the default limit", async () => {
  const t = clock();
  const limiter = createRateLimiter({ limit: 2, windowMs: 1000, now: t.now });
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, true);
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, true);
});

test("fixed window blocks after the limit", async () => {
  const t = clock();
  const limiter = createRateLimiter({ limit: 1, windowMs: 1000, now: t.now });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  const result = await limiter.check({ ip: "1.1.1.1", path: "/a" });
  assert.equal(result.allowed, false);
  assert.equal(result.retryAfter, 1);
});

test("fixed window resets after expiry", async () => {
  const t = clock();
  const limiter = createRateLimiter({ limit: 1, windowMs: 1000, now: t.now });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  t.advance(1001);
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, true);
});

test("sliding window removes old hits", async () => {
  const t = clock();
  const limiter = createRateLimiter({ limit: 2, windowMs: 1000, strategy: "sliding-window", now: t.now });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  t.advance(500);
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  t.advance(501);
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, true);
});

test("sliding window blocks active-window overflow", async () => {
  const t = clock();
  const limiter = createRateLimiter({ limit: 2, windowMs: 1000, strategy: "sliding-window", now: t.now });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, false);
});

test("token bucket refills over time", async () => {
  const t = clock();
  const limiter = createRateLimiter({ limit: 2, windowMs: 1000, strategy: "token-bucket", now: t.now });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, false);
  t.advance(500);
  assert.equal((await limiter.check({ ip: "1.1.1.1", path: "/a" })).allowed, true);
});

test("per-route configuration overrides global defaults", async () => {
  const limiter = createRateLimiter({
    limit: 10,
    routes: { "GET /strict": { limit: 1 } }
  });
  await limiter.check({ ip: "1.1.1.1", method: "GET", path: "/strict" });
  assert.equal((await limiter.check({ ip: "1.1.1.1", method: "GET", path: "/strict" })).allowed, false);
  assert.equal((await limiter.check({ ip: "1.1.1.1", method: "GET", path: "/loose" })).allowed, true);
});

test("user identity isolates limits between authenticated users", async () => {
  const limiter = createRateLimiter({ limit: 1, identity: ["route", "user"] });
  await limiter.check({ userId: "a", path: "/a" });
  assert.equal((await limiter.check({ userId: "a", path: "/a" })).allowed, false);
  assert.equal((await limiter.check({ userId: "b", path: "/a" })).allowed, true);
});

test("IP identity falls back to x-forwarded-for", async () => {
  const limiter = createRateLimiter({ limit: 1 });
  const first = await limiter.check({ path: "/a", headers: { "x-forwarded-for": "2.2.2.2, 3.3.3.3" } });
  const second = await limiter.check({ path: "/a", headers: { "x-forwarded-for": "2.2.2.2" } });
  assert.equal(first.key, second.key);
  assert.equal(second.allowed, false);
});

test("custom identity function is supported", async () => {
  const limiter = createRateLimiter({ limit: 1, identity: (input) => `tenant:${input.headers?.tenant}` });
  await limiter.check({ path: "/a", headers: { tenant: "north" } });
  assert.equal((await limiter.check({ path: "/a", headers: { tenant: "south" } })).allowed, true);
});

test("memory store supports direct get and set", async () => {
  const store = createMemoryStore();
  await store.set("x", { ok: true }, 1000);
  assert.deepEqual(await store.get("x"), { ok: true });
});

test("redis-compatible store serializes state", async () => {
  const redis = fakeRedis();
  const store = createRedisStore(redis);
  await store.set("x", { count: 1 }, 1000);
  assert.deepEqual(await store.get("x"), { count: 1 });
  assert.ok(redis.writes.some((write) => write.args?.includes("PX")));
});

test("limiter auto-detects Redis when provided", async () => {
  const redis = fakeRedis();
  const limiter = createRateLimiter({ redis, limit: 1 });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  assert.ok(redis.writes.length > 0);
});

test("concurrent calls share one limit key", async () => {
  const limiter = createRateLimiter({ limit: 3, windowMs: 1000 });
  const results = await Promise.all(Array.from({ length: 5 }, () => limiter.check({ ip: "1.1.1.1", path: "/a" })));
  assert.equal(results.filter((entry) => entry.allowed).length, 3);
  assert.equal(results.filter((entry) => !entry.allowed).length, 2);
});

test("Express adapter writes success headers and calls next", async () => {
  const limiter = createRateLimiter({ limit: 1 });
  const headers = {};
  let nextCalled = false;
  await limiter.express()({ ip: "1.1.1.1", method: "GET", path: "/a", headers: {} }, {
    setHeader: (name, value) => {
      headers[name] = value;
    }
  }, () => {
    nextCalled = true;
  });
  assert.equal(nextCalled, true);
  assert.equal(headers["X-RateLimit-Limit"], "1");
});

test("Express adapter returns a 429 body when limited", async () => {
  const limiter = createRateLimiter({ limit: 1 });
  const req = { ip: "1.1.1.1", method: "GET", path: "/a", headers: {} };
  await limiter.express()(req, { setHeader() {}, json() {} }, () => {});
  const res = { statusCode: 200, body: null, setHeader() {}, json(body) { this.body = body; } };
  await limiter.express()(req, res, () => {});
  assert.equal(res.statusCode, 429);
  assert.equal(res.body.error, "rate_limit_exceeded");
});

test("Hono adapter calls next for allowed requests", async () => {
  const limiter = createRateLimiter({ limit: 1 });
  let nextCalled = false;
  const c = { header() {}, get() {}, req: { method: "GET", path: "/a", header() {} } };
  await limiter.hono()(c, async () => {
    nextCalled = true;
  });
  assert.equal(nextCalled, true);
});

test("Hono adapter returns 429 JSON when limited", async () => {
  const limiter = createRateLimiter({ limit: 1 });
  const c = {
    header() {},
    get() {},
    req: { method: "GET", path: "/a", header() {} },
    json(body, status) {
      return { body, status };
    }
  };
  await limiter.hono()(c, async () => {});
  const response = await limiter.hono()(c, async () => {});
  assert.equal(response.status, 429);
  assert.equal(response.body.error, "rate_limit_exceeded");
});

test("onLimitExceeded callback fires exactly when blocked", async () => {
  let calls = 0;
  const limiter = createRateLimiter({ limit: 1, onLimitExceeded: () => calls++ });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  await limiter.check({ ip: "1.1.1.1", path: "/a" });
  assert.equal(calls, 1);
});
