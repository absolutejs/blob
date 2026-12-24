/**
 * @absolutejs/blob — object storage substrate.
 *
 * One `BlobStore` interface, multiple adapters:
 *
 *   - `@absolutejs/blob/local` — filesystem (dev / single-host prod)
 *   - `@absolutejs/blob/s3` — S3-compatible (AWS S3, Cloudflare R2,
 *     Backblaze B2, MinIO, Wasabi)
 *
 * Adapters share the same shape so swapping providers is one
 * constructor change.
 *
 * Out-of-scope (deliberate):
 *   - CDN integration. The presign URLs from S3-compat stores work
 *     for direct browser download; CDN cache invalidation is the
 *     CDN's job.
 *   - Encryption-at-rest beyond what the underlying service does.
 *     SSE-S3 / customer keys / etc. ride through the adapter
 *     options when supported.
 */

// =============================================================================
// Shape
// =============================================================================

/** Metadata that travels with every blob. */
export type BlobMetadata = {
  /** Size in bytes. */
  size: number;
  /** MIME type the blob was stored with (or `undefined` if unset). */
  contentType?: string;
  /** Server-side ETag (typically the MD5 hash, but provider-specific). */
  etag?: string;
  /** Last-modified time, ms since epoch. */
  lastModified?: number;
  /** Caller-supplied user metadata. */
  metadata?: Record<string, string>;
};

/** A blob plus its key — what `list()` and `head()` return. */
export type BlobObject = BlobMetadata & {
  key: string;
};

export type PutOptions = {
  /** Override MIME type. Adapters may detect from extension if omitted. */
  contentType?: string;
  /** User metadata stored alongside the blob. */
  metadata?: Record<string, string>;
  /** `Cache-Control` header for HTTP-served blobs. */
  cacheControl?: string;
  /** `Content-Disposition` (e.g. `'attachment; filename="x.pdf"'`). */
  contentDisposition?: string;
  /** Abort the write when the body exceeds this many bytes. */
  maxBytes?: number;
  /** Abort an in-flight write, including multipart provider uploads. */
  signal?: AbortSignal;
};

export type ListOptions = {
  /** Only return keys starting with this prefix. */
  prefix?: string;
  /** Continuation token from a previous truncated list. */
  cursor?: string;
  /** Max keys per page. Adapter-dependent default; typically 1000. */
  limit?: number;
};

export type ListResult = {
  objects: BlobObject[];
  /** Pass back as `options.cursor` to continue paging. */
  cursor?: string;
  /** `true` when there are more pages. */
  truncated: boolean;
};

/** An inclusive span of bytes, as HTTP counts them: 0-1 is two bytes. */
export type ByteRange = { end: number; start: number };

export type GetStreamOptions = { range?: ByteRange };

export type ParsedByteRange =
  | { kind: "none" }
  | { kind: "range"; range: ByteRange }
  | { kind: "unsatisfiable" };

const RANGE_HEADER = /^bytes=(\d*)-(\d*)$/;

/**
 * Reads an HTTP `Range` header against a blob's size. Per RFC 9110, a header
 * this doesn't understand, or one asking for several ranges, is ignored and
 * the whole blob is served (`none`). `unsatisfiable` is a 416.
 */
export const parseByteRange = (
  header: string | null | undefined,
  size: number,
): ParsedByteRange => {
  const match = RANGE_HEADER.exec(header?.trim() ?? "");
  if (!match) return { kind: "none" };
  const [, first = "", last = ""] = match;
  if (first === "" && last === "") return { kind: "none" };
  if (first === "") {
    const suffix = Number(last);
    if (suffix === 0 || size === 0) return { kind: "unsatisfiable" };

    return {
      kind: "range",
      range: { end: size - 1, start: Math.max(size - suffix, 0) },
    };
  }
  const start = Number(first);
  const end = last === "" ? size - 1 : Number(last);
  if (last !== "" && end < start) return { kind: "none" };
  if (start >= size) return { kind: "unsatisfiable" };

  return {
    kind: "range",
    range: { end: Math.min(end, size - 1), start },
  };
};

export type PresignOperation = "get" | "put";

export type PresignOptions = {
  /** Operation. `'get'` for downloads, `'put'` for direct browser uploads. Default `'get'`. */
  operation?: PresignOperation;
  /** URL validity in seconds. Default 3600 (1 hour). */
  ttlSeconds?: number;
  /** For `'put'`: optional Content-Type the uploader must use. */
  contentType?: string;
};

/**
 * The shared interface every adapter implements. Keep the
 * concrete adapter behind this type at call sites so swapping
 * `localBlobStore` for `s3BlobStore` is one constructor change.
 */
export type BlobStore = {
  /** Human-readable identifier for logs. */
  readonly description: string;
  /** Upload. Returns the stored object's metadata. */
  put: (
    key: string,
    body: BlobBody,
    options?: PutOptions,
  ) => Promise<BlobObject>;
  /** Download bytes. `null` when the key doesn't exist. */
  get: (key: string) => Promise<Uint8Array | null>;
  /**
   * Stream download — preferred for large blobs. `null` when the
   * key doesn't exist. Pass `range` for part of the blob; it must
   * start inside the blob, so `parseByteRange` it against `head`
   * first. An adapter that can't honor a range throws rather than
   * returning the whole blob.
   */
  getStream: (
    key: string,
    options?: GetStreamOptions,
  ) => Promise<ReadableStream<Uint8Array> | null>;
  /** Metadata only, no body. `null` when the key doesn't exist. */
  head: (key: string) => Promise<BlobObject | null>;
  /**
   * Delete a key. 404 is idempotent success — matches the rest of
   * the substrate's delete contracts.
   */
  delete: (key: string) => Promise<void>;
  /** Paginated list. */
  list: (options?: ListOptions) => Promise<ListResult>;
  /**
   * Build a time-limited URL the browser can `GET` (download) or
   * `PUT` (upload) directly without proxying bytes through your
   * server. Some adapters (`local`) don't support this and throw.
   */
  presign: (key: string, options?: PresignOptions) => Promise<string>;
};

/** What `put()` accepts as the body. */
export type BlobBody = Uint8Array | string | ReadableStream<Uint8Array>;

// =============================================================================
// Error class
// =============================================================================

export class BlobError extends Error {
  readonly code:
    | "NOT_FOUND"
    | "ALREADY_EXISTS"
    | "UNAUTHORIZED"
    | "INVALID_KEY"
    | "UNSUPPORTED"
    | "PROVIDER_ERROR";
  readonly cause?: unknown;
  constructor(
    message: string,
    code: BlobError["code"],
    options: { cause?: unknown } = {},
  ) {
    super(message);
    this.name = "BlobError";
    this.code = code;
    if (options.cause !== undefined) this.cause = options.cause;
  }
}

// =============================================================================
// Helpers used by adapters
// =============================================================================

/** Bytes from a string / Uint8Array / stream into a single Uint8Array. */
export const collectBody = async (
  body: BlobBody,
  options: Pick<PutOptions, "maxBytes" | "signal"> = {},
): Promise<Uint8Array> => {
  const { maxBytes = Number.MAX_SAFE_INTEGER, signal } = options;
  if (!Number.isSafeInteger(maxBytes) || maxBytes < 0)
    throw new BlobError("Invalid byte limit", "INVALID_KEY");
  signal?.throwIfAborted();
  const check = (size: number) => {
    if (size > maxBytes)
      throw new BlobError(
        "blob exceeds configured byte limit",
        "PROVIDER_ERROR",
      );
  };
  if (typeof body === "string") body = new TextEncoder().encode(body);
  if (body instanceof Uint8Array) {
    check(body.byteLength);
    return body;
  }
  const reader = body.getReader(),
    chunks: Uint8Array[] = [];
  let total = 0;
  const abort = () => {
    void reader.cancel(signal?.reason).catch(() => {});
  };
  signal?.addEventListener("abort", abort, { once: true });
  try {
    for (;;) {
      signal?.throwIfAborted();
      const { done, value } = await reader.read();
      signal?.throwIfAborted();
      if (done) break;
      total += value.byteLength;
      check(total);
      chunks.push(value);
    }
  } catch (error) {
    await reader.cancel(error).catch(() => {});
    throw error;
  } finally {
    signal?.removeEventListener("abort", abort);
    reader.releaseLock();
  }
  const bytes = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    bytes.set(chunk, offset);
    offset += chunk.length;
  }
  return bytes;
};

/** Validate that a key doesn't contain path-traversal or absolute prefixes. */
export const validateKey = (key: string): void => {
  if (key.length === 0) {
    throw new BlobError("blob key cannot be empty", "INVALID_KEY");
  }
  if (key.startsWith("/")) {
    throw new BlobError(
      `blob key cannot start with '/' (got "${key}")`,
      "INVALID_KEY",
    );
  }
  if (key.includes("\0")) {
    throw new BlobError("blob key cannot contain NUL bytes", "INVALID_KEY");
  }
  // Path traversal: ".." as a segment.
  for (const segment of key.split("/")) {
    if (
      !segment ||
      segment.includes("\\") ||
      segment === ".." ||
      segment === "."
    ) {
      throw new BlobError(
        `blob key cannot contain "." or ".." segments (got "${key}")`,
        "INVALID_KEY",
      );
    }
  }
};
