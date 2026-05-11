"use strict";

const DEFAULT_LIMIT = 100;
const DEFAULT_WINDOW_MS = 60000;
const DEFAULT_STRATEGY = "fixed-window";

function createMemoryStore() {
  const values = new Map();
  return {
    async get(key) {
      const entry = values.get(key);
      if (!entry) return undefined;
      if (entry.expiresAt <= Date.now()) {
        values.delete(key);
        return undefined;
      }
      return entry.value;
    },
    async set(key, value, ttlMs) {
      values.set(key, { value, expiresAt: Date.now() + Math.max(ttlMs, 1) });
    }
  };
}

function createRedisStore(redis) {
  return {
    async get(key) {
      const raw = await redis.get(key);
      if (!raw) return undefined;
      return JSON.parse(raw);
    },
    async set(key, value, ttlMs) {
      await redis.set(key, JSON.stringify(value), "PX", Math.max(ttlMs, 1));
      if (typeof redis.pexpire === "function") await redis.pexpire(key, Math.max(ttlMs, 1));
    }
  };
}

function createRateLimiter(options = {}) {
  const store = options.store ?? (options.redis ? createRedisStore(options.redis) : createMemoryStore());
  const now = options.now ?? Date.now;
  const locks = new Map();

  async function check(input) {
    const route = resolveRoute(input, options);
    const rule = { ...options, ...(route ? options.routes?.[route] : undefined) };
    const limit = positiveNumber(rule.limit, DEFAULT_LIMIT);
    const windowMs = positiveNumber(rule.windowMs, DEFAULT_WINDOW_MS);
    const strategy = rule.strategy ?? DEFAULT_STRATEGY;
    const key = buildKey(input, route, rule);
    const currentTime = now();
    const output = await withKeyLock(locks, key, () => evaluate(strategy, store, key, limit, windowMs, currentTime));
    if (!output.allowed && options.onLimitExceeded) await options.onLimitExceeded(output, input);
    return output;
  }

  function express() {
    return async function rateLimitExpress(req, res, next) {
      try {
        const output = await check(expressInput(req));
        writeNodeHeaders(res, output);
        if (!output.allowed) {
          res.statusCode = 429;
          if (typeof res.json === "function") return res.json({ error: "rate_limit_exceeded", retryAfter: output.retryAfter });
          return res.end(JSON.stringify({ error: "rate_limit_exceeded", retryAfter: output.retryAfter }));
        }
        return next();
      } catch (error) {
        return next(error);
      }
    };
  }

  function hono() {
    return async function rateLimitHono(c, next) {
      const output = await check(honoInput(c));
      writeHonoHeaders(c, output);
      if (!output.allowed) {
        if (typeof c.json === "function") return c.json({ error: "rate_limit_exceeded", retryAfter: output.retryAfter }, 429);
        return new Response(JSON.stringify({ error: "rate_limit_exceeded", retryAfter: output.retryAfter }), {
          status: 429,
          headers: { "content-type": "application/json" }
        });
      }
      return next();
    };
  }

  return { check, express, hono };
}

async function withKeyLock(locks, key, task) {
  const previous = locks.get(key) ?? Promise.resolve();
  let release;
  const current = new Promise((resolve) => {
    release = resolve;
  });
  const queued = previous.then(() => current);
  locks.set(key, queued);
  await previous;
  try {
    return await task();
  } finally {
    release();
    if (locks.get(key) === queued) locks.delete(key);
  }
}

async function evaluate(strategy, store, key, limit, windowMs, currentTime) {
  if (strategy === "sliding-window") return evaluateSlidingWindow(store, key, limit, windowMs, currentTime);
  if (strategy === "token-bucket") return evaluateTokenBucket(store, key, limit, windowMs, currentTime);
  return evaluateFixedWindow(store, key, limit, windowMs, currentTime);
}

async function evaluateFixedWindow(store, key, limit, windowMs, currentTime) {
  const existing = await store.get(key);
  const state = existing && existing.resetAt > currentTime ? existing : { count: 0, resetAt: currentTime + windowMs };
  state.count += 1;
  await store.set(key, state, state.resetAt - currentTime);
  const allowed = state.count <= limit;
  return result(key, "fixed-window", allowed, limit, Math.max(limit - state.count, 0), state.resetAt, currentTime);
}

async function evaluateSlidingWindow(store, key, limit, windowMs, currentTime) {
  const existing = await store.get(key);
  const hits = (existing?.hits ?? []).filter((hit) => hit > currentTime - windowMs);
  hits.push(currentTime);
  const resetAt = hits[0] + windowMs;
  await store.set(key, { hits, resetAt }, resetAt - currentTime);
  const allowed = hits.length <= limit;
  return result(key, "sliding-window", allowed, limit, Math.max(limit - hits.length, 0), resetAt, currentTime);
}

async function evaluateTokenBucket(store, key, limit, windowMs, currentTime) {
  const refillPerMs = limit / windowMs;
  const existing = await store.get(key);
  const state = existing ?? { tokens: limit, updatedAt: currentTime, resetAt: currentTime + windowMs };
  const elapsed = Math.max(currentTime - state.updatedAt, 0);
  const tokens = Math.min(limit, state.tokens + elapsed * refillPerMs);
  const allowed = tokens >= 1;
  const nextTokens = allowed ? tokens - 1 : tokens;
  const resetAt = currentTime + Math.ceil((limit - nextTokens) / refillPerMs);
  await store.set(key, { tokens: nextTokens, updatedAt: currentTime, resetAt }, windowMs);
  return result(key, "token-bucket", allowed, limit, Math.floor(nextTokens), resetAt, currentTime);
}

function result(key, strategy, allowed, limit, remaining, resetAt, currentTime) {
  return {
    allowed,
    limit,
    remaining,
    resetAt,
    retryAfter: Math.max(Math.ceil((resetAt - currentTime) / 1000), 0),
    key,
    strategy
  };
}

function resolveRoute(input, options) {
  if (options.routeResolver) return options.routeResolver(input);
  return input.route ?? `${input.method ?? "GET"} ${input.path ?? "/"}`;
}

function buildKey(input, route, rule) {
  const prefix = rule.keyPrefix ?? "rate-limit";
  const identity = rule.identity ?? ["route", "ip"];
  const identityValue = typeof identity === "function"
    ? identity(input)
    : [].concat(identity).map((source) => valueForSource(source, input, route)).join(":");
  return `${prefix}:${identityValue}`;
}

function valueForSource(source, input, route) {
  if (source === "user") return input.userId ?? "anonymous";
  if (source === "route") return route;
  return input.ip ?? firstHeader(input.headers, "x-forwarded-for") ?? "unknown";
}

function expressInput(req) {
  return {
    ip: req.ip ?? req.socket?.remoteAddress,
    userId: req.user?.id ?? req.userId,
    route: req.route?.path,
    method: req.method,
    path: req.path ?? req.url,
    headers: req.headers
  };
}

function honoInput(c) {
  const req = c.req;
  const headers = typeof req?.header === "function" ? Object.fromEntries(req.raw?.headers ?? []) : undefined;
  return {
    ip: c.get?.("ip") ?? req?.header?.("x-forwarded-for"),
    userId: c.get?.("userId"),
    route: req?.routePath,
    method: req?.method,
    path: req?.path,
    headers
  };
}

function writeNodeHeaders(res, output) {
  res.setHeader?.("X-RateLimit-Limit", String(output.limit));
  res.setHeader?.("X-RateLimit-Remaining", String(output.remaining));
  res.setHeader?.("X-RateLimit-Reset", String(Math.ceil(output.resetAt / 1000)));
  if (!output.allowed) res.setHeader?.("Retry-After", String(output.retryAfter));
}

function writeHonoHeaders(c, output) {
  c.header?.("X-RateLimit-Limit", String(output.limit));
  c.header?.("X-RateLimit-Remaining", String(output.remaining));
  c.header?.("X-RateLimit-Reset", String(Math.ceil(output.resetAt / 1000)));
  if (!output.allowed) c.header?.("Retry-After", String(output.retryAfter));
}

function firstHeader(headers, name) {
  const value = headers?.[name] ?? headers?.[name.toLowerCase()];
  if (Array.isArray(value)) return value[0];
  return value?.split(",")[0]?.trim();
}

function positiveNumber(value, fallback) {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : fallback;
}

module.exports = { createMemoryStore, createRedisStore, createRateLimiter };
