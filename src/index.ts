export type RateLimitStrategy = "fixed-window" | "sliding-window" | "token-bucket";

export type IdentitySource = "ip" | "user" | "route";

export interface RateLimitRule {
  limit?: number;
  windowMs?: number;
  strategy?: RateLimitStrategy;
  identity?: IdentitySource | IdentitySource[] | ((input: RateLimitInput) => string);
  keyPrefix?: string;
}

export interface RateLimitOptions extends RateLimitRule {
  redis?: RedisLike;
  store?: RateLimitStore;
  routes?: Record<string, RateLimitRule>;
  routeResolver?: (input: RateLimitInput) => string;
  now?: () => number;
  onLimitExceeded?: (result: RateLimitResult, input: RateLimitInput) => unknown;
}

export interface RateLimitInput {
  ip?: string;
  userId?: string;
  route?: string;
  method?: string;
  path?: string;
  headers?: Record<string, string | string[] | undefined>;
}

export interface RateLimitResult {
  allowed: boolean;
  limit: number;
  remaining: number;
  resetAt: number;
  retryAfter: number;
  key: string;
  strategy: RateLimitStrategy;
}

export interface RateLimitStore {
  get<T = unknown>(key: string): Promise<T | undefined>;
  set<T = unknown>(key: string, value: T, ttlMs: number): Promise<void>;
}

export interface RedisLike {
  get(key: string): Promise<string | null> | string | null;
  set(key: string, value: string, ...args: unknown[]): Promise<unknown> | unknown;
  pexpire?(key: string, ttlMs: number): Promise<unknown> | unknown;
}

type BucketState = { count: number; resetAt: number };
type SlidingState = { hits: number[]; resetAt: number };
type TokenState = { tokens: number; updatedAt: number; resetAt: number };

const DEFAULT_LIMIT = 100;
const DEFAULT_WINDOW_MS = 60_000;
const DEFAULT_STRATEGY: RateLimitStrategy = "fixed-window";

export function createMemoryStore(): RateLimitStore {
  const values = new Map<string, { value: unknown; expiresAt: number }>();

  return {
    async get<T>(key: string): Promise<T | undefined> {
      const entry = values.get(key);
      if (!entry) return undefined;
      if (entry.expiresAt <= Date.now()) {
        values.delete(key);
        return undefined;
      }
      return entry.value as T;
    },
    async set<T>(key: string, value: T, ttlMs: number): Promise<void> {
      values.set(key, { value, expiresAt: Date.now() + Math.max(ttlMs, 1) });
    }
  };
}

export function createRedisStore(redis: RedisLike): RateLimitStore {
  return {
    async get<T>(key: string): Promise<T | undefined> {
      const raw = await redis.get(key);
      if (!raw) return undefined;
      return JSON.parse(raw) as T;
    },
    async set<T>(key: string, value: T, ttlMs: number): Promise<void> {
      await redis.set(key, JSON.stringify(value), "PX", Math.max(ttlMs, 1));
      if (typeof redis.pexpire === "function") {
        await redis.pexpire(key, Math.max(ttlMs, 1));
      }
    }
  };
}

export function createRateLimiter(options: RateLimitOptions = {}) {
  const store = options.store ?? (options.redis ? createRedisStore(options.redis) : createMemoryStore());
  const now = options.now ?? Date.now;
  const locks = new Map<string, Promise<void>>();

  async function check(input: RateLimitInput): Promise<RateLimitResult> {
    const route = resolveRoute(input, options);
    const rule = { ...options, ...(route ? options.routes?.[route] : undefined) };
    const limit = positiveNumber(rule.limit, DEFAULT_LIMIT);
    const windowMs = positiveNumber(rule.windowMs, DEFAULT_WINDOW_MS);
    const strategy = rule.strategy ?? DEFAULT_STRATEGY;
    const key = buildKey(input, route, rule);
    const currentTime = now();
    const result = await withKeyLock(locks, key, () => evaluate(strategy, store, key, limit, windowMs, currentTime));

    if (!result.allowed && options.onLimitExceeded) {
      await options.onLimitExceeded(result, input);
    }

    return result;
  }

  function express() {
    return async function rateLimitExpress(req: any, res: any, next: (err?: unknown) => void) {
      try {
        const input = expressInput(req);
        const result = await check(input);
        writeNodeHeaders(res, result);
        if (!result.allowed) {
          res.statusCode = 429;
          if (typeof res.json === "function") {
            res.json({ error: "rate_limit_exceeded", retryAfter: result.retryAfter });
            return;
          }
          res.end(JSON.stringify({ error: "rate_limit_exceeded", retryAfter: result.retryAfter }));
          return;
        }
        next();
      } catch (error) {
        next(error);
      }
    };
  }

  function hono() {
    return async function rateLimitHono(c: any, next: () => Promise<void>) {
      const input = honoInput(c);
      const result = await check(input);
      writeHonoHeaders(c, result);
      if (!result.allowed) {
        if (typeof c.json === "function") {
          return c.json({ error: "rate_limit_exceeded", retryAfter: result.retryAfter }, 429);
        }
        return new Response(JSON.stringify({ error: "rate_limit_exceeded", retryAfter: result.retryAfter }), {
          status: 429,
          headers: { "content-type": "application/json" }
        });
      }
      return next();
    };
  }

  return { check, express, hono };
}

async function withKeyLock<T>(locks: Map<string, Promise<void>>, key: string, task: () => Promise<T>): Promise<T> {
  const previous = locks.get(key) ?? Promise.resolve();
  let release!: () => void;
  const current = new Promise<void>((resolve) => {
    release = resolve;
  });
  const queued = previous.then(() => current);
  locks.set(key, queued);
  await previous;
  try {
    return await task();
  } finally {
    release();
    if (locks.get(key) === queued) {
      locks.delete(key);
    }
  }
}

async function evaluate(
  strategy: RateLimitStrategy,
  store: RateLimitStore,
  key: string,
  limit: number,
  windowMs: number,
  currentTime: number
): Promise<RateLimitResult> {
  if (strategy === "sliding-window") {
    return evaluateSlidingWindow(store, key, limit, windowMs, currentTime);
  }
  if (strategy === "token-bucket") {
    return evaluateTokenBucket(store, key, limit, windowMs, currentTime);
  }
  return evaluateFixedWindow(store, key, limit, windowMs, currentTime);
}

async function evaluateFixedWindow(
  store: RateLimitStore,
  key: string,
  limit: number,
  windowMs: number,
  currentTime: number
): Promise<RateLimitResult> {
  const existing = await store.get<BucketState>(key);
  const state: BucketState =
    existing && existing.resetAt > currentTime ? existing : { count: 0, resetAt: currentTime + windowMs };
  state.count += 1;
  await store.set(key, state, state.resetAt - currentTime);
  const allowed = state.count <= limit;
  return result(key, "fixed-window", allowed, limit, Math.max(limit - state.count, 0), state.resetAt, currentTime);
}

async function evaluateSlidingWindow(
  store: RateLimitStore,
  key: string,
  limit: number,
  windowMs: number,
  currentTime: number
): Promise<RateLimitResult> {
  const existing = await store.get<SlidingState>(key);
  const hits = (existing?.hits ?? []).filter((hit) => hit > currentTime - windowMs);
  hits.push(currentTime);
  const resetAt = hits[0] + windowMs;
  await store.set(key, { hits, resetAt }, resetAt - currentTime);
  const allowed = hits.length <= limit;
  return result(key, "sliding-window", allowed, limit, Math.max(limit - hits.length, 0), resetAt, currentTime);
}

async function evaluateTokenBucket(
  store: RateLimitStore,
  key: string,
  limit: number,
  windowMs: number,
  currentTime: number
): Promise<RateLimitResult> {
  const refillPerMs = limit / windowMs;
  const existing = await store.get<TokenState>(key);
  const state: TokenState = existing ?? { tokens: limit, updatedAt: currentTime, resetAt: currentTime + windowMs };
  const elapsed = Math.max(currentTime - state.updatedAt, 0);
  const tokens = Math.min(limit, state.tokens + elapsed * refillPerMs);
  const allowed = tokens >= 1;
  const nextTokens = allowed ? tokens - 1 : tokens;
  const resetAt = currentTime + Math.ceil((limit - nextTokens) / refillPerMs);
  await store.set(key, { tokens: nextTokens, updatedAt: currentTime, resetAt }, windowMs);
  return result(key, "token-bucket", allowed, limit, Math.floor(nextTokens), resetAt, currentTime);
}

function result(
  key: string,
  strategy: RateLimitStrategy,
  allowed: boolean,
  limit: number,
  remaining: number,
  resetAt: number,
  currentTime: number
): RateLimitResult {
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

function resolveRoute(input: RateLimitInput, options: RateLimitOptions): string {
  if (options.routeResolver) return options.routeResolver(input);
  return input.route ?? `${input.method ?? "GET"} ${input.path ?? "/"}`;
}

function buildKey(input: RateLimitInput, route: string, rule: RateLimitRule): string {
  const prefix = rule.keyPrefix ?? "rate-limit";
  const identity = rule.identity ?? ["route", "ip"];
  const identityValue =
    typeof identity === "function"
      ? identity(input)
      : ([] as IdentitySource[]).concat(identity).map((source) => valueForSource(source, input, route)).join(":");
  return `${prefix}:${identityValue}`;
}

function valueForSource(source: IdentitySource, input: RateLimitInput, route: string): string {
  if (source === "user") return input.userId ?? "anonymous";
  if (source === "route") return route;
  return input.ip ?? firstHeader(input.headers, "x-forwarded-for") ?? "unknown";
}

function expressInput(req: any): RateLimitInput {
  return {
    ip: req.ip ?? req.socket?.remoteAddress,
    userId: req.user?.id ?? req.userId,
    route: req.route?.path,
    method: req.method,
    path: req.path ?? req.url,
    headers: req.headers
  };
}

function honoInput(c: any): RateLimitInput {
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

function writeNodeHeaders(res: any, result: RateLimitResult): void {
  res.setHeader?.("X-RateLimit-Limit", String(result.limit));
  res.setHeader?.("X-RateLimit-Remaining", String(result.remaining));
  res.setHeader?.("X-RateLimit-Reset", String(Math.ceil(result.resetAt / 1000)));
  if (!result.allowed) res.setHeader?.("Retry-After", String(result.retryAfter));
}

function writeHonoHeaders(c: any, result: RateLimitResult): void {
  c.header?.("X-RateLimit-Limit", String(result.limit));
  c.header?.("X-RateLimit-Remaining", String(result.remaining));
  c.header?.("X-RateLimit-Reset", String(Math.ceil(result.resetAt / 1000)));
  if (!result.allowed) c.header?.("Retry-After", String(result.retryAfter));
}

function firstHeader(headers: RateLimitInput["headers"], name: string): string | undefined {
  const value = headers?.[name] ?? headers?.[name.toLowerCase()];
  if (Array.isArray(value)) return value[0];
  return value?.split(",")[0]?.trim();
}

function positiveNumber(value: number | undefined, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) && value > 0 ? value : fallback;
}
