// What the package saw while it ran, for the checks in
// `@absolutejs/blob/health`: store operations, downloads that broke off, and
// malware scans.
//
// The log is per process and lives on `globalThis` under a registered symbol,
// so every bundled entry point shares one log. No keys, file names or error
// text are kept: those can hold customer data.
import type { BlobBody, BlobStore } from "./index";

export type BlobHealthSeries = "deletes" | "reads" | "scans" | "writes";

/** A failure's meaning. The first four last until someone acts. */
export type BlobFailureKind =
  | "credentials"
  | "missing-bucket"
  | "full"
  | "read-only"
  | "denied"
  | "unreachable"
  | "error";

export type BlobHealthEvent = {
  at: number;
  /** The store and operation, or the step of a scan. */
  key: string;
  kind: BlobFailureKind | "success";
  ok: boolean;
  store?: string;
};

type Waiting = { startedAt: number; store: string };

type BlobHealthLog = {
  lastSuccess: Map<string, number>;
  /** Directories local stores write to, for the free-space check. */
  roots: Set<string>;
  series: Map<BlobHealthSeries, BlobHealthEvent[]>;
  waiting: Map<symbol, Waiting>;
  watched: WeakSet<object>;
};

const RETENTION_MS = 60 * 60_000;
const MAX_EVENTS = 500;
const MAX_ROOTS = 200;
const SUCCESS_SPACING_MS = 1_000;
const HTTP_UNAUTHORIZED = 401;
const HTTP_FORBIDDEN = 403;
const HTTP_SERVER_ERROR = 500;
const STATE = Symbol.for("@absolutejs/blob/health-log");

const isLog = (value: unknown): value is BlobHealthLog =>
  value instanceof Object &&
  Reflect.get(value, "series") instanceof Map &&
  Reflect.get(value, "waiting") instanceof Map;

const sharedLog = () => {
  const existing: unknown = Reflect.get(globalThis, STATE);
  if (isLog(existing)) return existing;
  const fresh: BlobHealthLog = {
    lastSuccess: new Map(),
    roots: new Set(),
    series: new Map(),
    waiting: new Map(),
    watched: new WeakSet(),
  };
  Reflect.set(globalThis, STATE, fresh);

  return fresh;
};

const log = sharedLog();

const append = (series: BlobHealthSeries, event: BlobHealthEvent) => {
  const events = log.series.get(series) ?? [];
  events.push(event);
  if (events.length >= MAX_EVENTS * 2) events.splice(0, MAX_EVENTS);
  log.series.set(series, events);
};

/** Successes are spaced a second apart, but the first one after a failure is
 *  always kept: "in a row" must mean nothing worked in between. */
export const recordBlobSuccess = (
  series: BlobHealthSeries,
  key: string,
  store?: string,
  when = Date.now(),
) => {
  const name = `${series}:${key}`;
  const last = log.lastSuccess.get(name);
  if (last !== undefined && when - last < SUCCESS_SPACING_MS) return;
  log.lastSuccess.set(name, when);
  append(series, {
    at: when,
    key,
    kind: "success",
    ok: true,
    ...(store && { store }),
  });
};

export const recordBlobFailure = (
  series: BlobHealthSeries,
  key: string,
  kind: BlobFailureKind,
  store?: string,
  when = Date.now(),
) => {
  log.lastSuccess.delete(`${series}:${key}`);
  append(series, { at: when, key, kind, ok: false, ...(store && { store }) });
};

const read = (value: unknown, name: string): unknown =>
  value instanceof Object ? Reflect.get(value, name) : undefined;

const CREDENTIALS =
  /InvalidAccessKeyId|SignatureDoesNotMatch|ExpiredToken|InvalidToken|TokenRefreshRequired|CredentialsProviderError|UnrecognizedClient|AccountProblem|NotSignedUp|(?:invalid|missing|expired) (?:api key|token|credentials)|could not load credentials/iu;
/* The caller's own doing: an oversized body, an impossible key or range. */
const CALLER =
  /exceeds (?:\d+ bytes|configured byte limit)|EntityTooLarge|KeyTooLong|InvalidRange|EISDIR|ENOTDIR|ENOTEMPTY|ENAMETOOLONG|EPERM: operation not permitted, unlink/u;
const UNREACHABLE =
  /ECONNREFUSED|ECONNRESET|ETIMEDOUT|ENOTFOUND|EAI_AGAIN|EPIPE|EIO|ESTALE|ConnectionRefused|ConnectionClosed|TimeoutError|RequestTimeout|SlowDown|ServiceUnavailable|InternalError|fetch failed|unable to connect|socket (?:hang up|connection was closed)|timed out/iu;

/** What a failed store operation means, or null when the store did nothing
 *  wrong. Follows `cause`, where adapters put the provider's answer. */
export const blobFailureKind = (error: unknown): BlobFailureKind | null => {
  const code = read(error, "code");
  if (
    read(error, "name") === "BlobError" &&
    (code === "INVALID_KEY" || code === "UNSUPPORTED")
  )
    return null;
  const text = ["name", "code", "Code", "message"]
    .map((name) => read(error, name))
    .filter((part) => typeof part === "string")
    .join(" ");
  if (CALLER.test(text)) return null;
  if (/NoSuchBucket/u.test(text)) return "missing-bucket";
  if (/ENOSPC|EDQUOT|QuotaExceeded|storage limit/iu.test(text)) return "full";
  if (/EROFS/u.test(text)) return "read-only";
  if (CREDENTIALS.test(text)) return "credentials";
  const status =
    read(read(error, "$metadata"), "httpStatusCode") ?? read(error, "status");
  if (status === HTTP_UNAUTHORIZED) return "credentials";
  if (status === HTTP_FORBIDDEN || /AccessDenied|EACCES|EPERM/u.test(text))
    return "denied";
  if (
    (typeof status === "number" && status >= HTTP_SERVER_ERROR) ||
    UNREACHABLE.test(text)
  )
    return "unreachable";
  const cause = read(error, "cause");

  return cause === undefined || cause === null || cause === error
    ? "error"
    : blobFailureKind(cause);
};

/** The same stream, saying when it ended or broke. Nothing is read ahead. */
const watchStream = (
  source: ReadableStream<Uint8Array>,
  on: { broke: (error: unknown) => void; ended?: () => void },
) => {
  const reader = source.getReader();

  return new ReadableStream<Uint8Array>(
    {
      cancel: (reason) => reader.cancel(reason),
      pull: async (controller) => {
        try {
          const { done, value } = await reader.read();
          if (!done) {
            controller.enqueue(value);

            return;
          }
          on.ended?.();
          controller.close();
        } catch (error) {
          on.broke(error);
          controller.error(error);
        }
      },
    },
    { highWaterMark: 0 },
  );
};

/** Record how a store's operations go. Every adapter in this package already
 *  does; wrap a store of your own to have the health checks see it. `kind`
 *  names it in messages, e.g. "S3"; don't put a bucket or path in it. */
export const watchBlobStore = (
  store: BlobStore,
  kind = "custom",
): BlobStore => {
  if (log.watched.has(store)) return store;
  const keyOf = (operation: string) => `${store.description}:${operation}`;
  const failed = (
    series: BlobHealthSeries,
    operation: string,
    error: unknown,
  ) => {
    const meaning = blobFailureKind(error);
    if (meaning) recordBlobFailure(series, keyOf(operation), meaning, kind);
  };
  const watch = async <Value>(
    series: BlobHealthSeries,
    operation: string,
    run: () => Promise<Value>,
  ) => {
    const call = Symbol(operation);
    log.waiting.set(call, { startedAt: Date.now(), store: kind });
    try {
      const value = await run();
      recordBlobSuccess(series, keyOf(operation), kind);

      return value;
    } catch (error) {
      failed(series, operation, error);
      throw error;
    } finally {
      log.waiting.delete(call);
    }
  };

  const put: BlobStore["put"] = async (key, body, options) => {
    // An uploader who hangs up breaks the body, not the store.
    let uploaderLeft = false;
    const observed: BlobBody =
      body instanceof ReadableStream && !body.locked
        ? watchStream(body, {
            broke: () => {
              uploaderLeft = true;
            },
          })
        : body;
    try {
      const stored = await store.put(key, observed, options);
      recordBlobSuccess("writes", keyOf("put"), kind);

      return stored;
    } catch (error) {
      if (!uploaderLeft && !options?.signal?.aborted)
        failed("writes", "put", error);
      throw error;
    }
  };

  const watched: BlobStore = {
    ...store,
    delete: (key) => watch("deletes", "delete", () => store.delete(key)),
    get: (key) => watch("reads", "get", () => store.get(key)),
    getStream: async (key, options) => {
      const stream = await watch("reads", "get", () =>
        store.getStream(key, options),
      );

      return (
        stream &&
        watchStream(stream, {
          broke: (error) => failed("reads", "download", error),
          ended: () => recordBlobSuccess("reads", keyOf("download"), kind),
        })
      );
    },
    head: (key) => watch("reads", "head", () => store.head(key)),
    list: (options) => watch("reads", "list", () => store.list(options)),
    presign: (key, options) =>
      options?.operation === "put"
        ? watch("writes", "presign", () => store.presign(key, options))
        : watch("reads", "presign", () => store.presign(key, options)),
    put,
  };
  log.watched.add(watched);

  return watched;
};

/** Run one step of a scan and record whether it worked. */
export const watchScanStep = async <Value>(
  step: "commit" | "load",
  run: () => Promise<Value>,
) => {
  try {
    const value = await run();
    recordBlobSuccess("scans", step);

    return value;
  } catch (error) {
    recordBlobFailure("scans", step, blobFailureKind(error) ?? "error");
    throw error;
  }
};

/** True once per object: it records for itself from now on. */
export const claimBlobRecorder = (recorder: object) => {
  if (log.watched.has(recorder)) return false;
  log.watched.add(recorder);

  return true;
};

export const recordLocalBlobRoot = (root: string) => {
  log.roots.add(root);
  const [oldest] = log.roots;
  if (log.roots.size > MAX_ROOTS && oldest !== undefined)
    log.roots.delete(oldest);
};

export const localBlobRoots = () => [...log.roots];

export const blobOperationsWaiting = () => [...log.waiting.values()];

export const blobHealthEvents = (series: BlobHealthSeries) => {
  const oldest = Date.now() - RETENTION_MS;

  return (log.series.get(series) ?? []).filter((event) => event.at >= oldest);
};

/** Forget everything recorded, for tests. */
export const clearBlobHealthLog = () => {
  log.lastSuccess.clear();
  log.roots.clear();
  log.series.clear();
  log.waiting.clear();
};
