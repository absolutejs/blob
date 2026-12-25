# @absolutejs/blob

Object storage substrate for AbsoluteJS. One `BlobStore` interface, multiple
adapters, and bounded streaming for large artifacts.

## Managed access and 0.10 cutover

Import `managedBlobStore`, `postgresCatalog`, `catalogDDL` and `reviewInventory` from `@absolutejs/blob/managed`. Only trusted server infrastructure should hold the underlying store or invoke its tools. Use `access: "fixture"` only in isolated tests. Neither mode authenticates callers.

1. Stop legacy writers and freeze the full inventory, including hidden versions, multipart remnants and failed jobs. Hash each independent inventory record with SHA-256. Pass those references and reviewed classifications to `reviewInventory`. Confirm completeness separately. Preserve unverifiable bytes in a restricted quarantine, account for their cost outside the new limits, and restart interrupted uploads with fresh IDs.
2. Install `catalogDDL` using Bun SQL. Supply `catalog: postgresCatalog(db)`, a private store with an exclusive physical prefix, and a stable `backend` identifier bound by the host to that bucket or directory. Resolve tenant, project, environment and actor from a verified live session in `identity`. Implement `authorize` for every action, including privileged inventory, audit and cleanup. Do not accept scope or review assertions directly from clients.
3. Call `open` once per tenant after independent verification of inventory digest, quarantine and review. Supply tenant and uniform per-project limits for bytes, objects and concurrent uploads. Restrict access during copying. For verified rows, call `put({id,key,revision:0,size,sha256},body)` with a fresh operation ID and independent size and digest. Check the complete new list and reconcile before enabling users. Raw keys never become managed versions directly.
4. Use the returned revision for subsequent writes or removal, including tombstone revisions. Read using the exact version. A retry can return the current result only while that operation remains active. Physical keys are unique per version. Writes stream in 8 MiB segments up to 64 GiB and verify each by readback. The AWS adapter uses native multipart for large streams. Custom adapters must supply equivalent guarantees. UploadThing stores bounded segments. Keep catalog access private and protect provider credentials.
5. Persist the result of `pin(id)` and use `read(key,version,id)` for backups. Implement `verify` from independent evidence. Require a matching full restore drill for release, or audited abandonment with stopped workers. For interrupted writers or cleaners use `usage().pending` after awaiting usage, establish quiescence and review the exact claim before `stop`. Only then run `cleanup`. Require exact backend removal proof for each part including object versions and incomplete multipart data. A delete marker or missing list entry is insufficient. Failed verification keeps capacity reserved.
6. Use `reconcile` to compare known objects against storage. A separate backend inventory must detect orphan data. Reservations cover logical byte lengths for all retained versions including pending and pinned versions. Account separately for overhead, provider versions and billing. The reference catalog serializes and rewrites one JSON document per tenant. Use a normalized transactional implementation at high volume. Host checks must be bounded and must not reenter the same tenant transaction.

## Trusted infrastructure examples

```ts
const store: BlobStore = awsS3BlobStore({ access: "infrastructure", bucket, client });
await store.put("users/42/avatar.png", body, { contentType: "image/png" });
const bytes = await store.get("users/42/avatar.png");
const url = await store.presign("users/42/avatar.png", { ttlSeconds: 900 });
```

## Adapters

| Subpath                        | Backs                                                                                            |
| ------------------------------ | ------------------------------------------------------------------------------------------------ |
| `@absolutejs/blob/local`       | Filesystem (dev / single-host prod / tests)                                                      |
| `@absolutejs/blob/s3`          | AWS S3, Cloudflare R2, Backblaze B2, MinIO, Wasabi, Tigris — any S3-compatible HTTP API          |
| `@absolutejs/blob/aws-s3`      | Official AWS SDK wiring, including multipart streaming uploads                                   |
| `@absolutejs/blob/uploadthing` | UploadThing server SDK with stable application-owned custom ids and signed reads                 |
| `@absolutejs/blob/inspection`  | Provider-neutral inspection contract, bounded stored-object inspection, and ClamAV clamd adapter |

The four stores share the BlobStore interface. Local storage cannot presign
URLs. UploadThing supports signed reads. Inspection works alongside a store.

## Check storage configuration

With Blob 0.10 and Doctor 0.110, run `absolute doctor --blob` or
`bunx @absolutejs/doctor --blob` from the app. Doctor checks literal local
roots and modes, S3 buckets and client arguments. The AWS factory needs all
three AWS peers. A custom S3ClientLike needs none of them. UploadThing needs
its SDK and falls back to UPLOADTHING_TOKEN when no token or API is supplied.
Doctor skips unresolved values. It never tests credentials or bucket access.

## Private upload inspection

Uploads that can contain customer-controlled bytes should remain under a
private quarantine key until an inspector returns `clean`. The inspection
subpath preserves the same workflow across local, UploadThing, S3, R2, and
Spaces storage:

```ts
import {
  createClamdBlobInspector,
  inspectStoredBlob,
} from "@absolutejs/blob/inspection";

const inspector = createClamdBlobInspector({ host: "clamav.internal" });
const result = await inspectStoredBlob(blobs, inspector, {
  filename: "evidence.pdf",
  key: "quarantine/case/evidence.pdf",
  maxBytes: 25 * 1024 * 1024,
});
```

The clamd adapter uses the bounded `INSTREAM` protocol and returns `clean`,
`infected`, or `unavailable`. Scanner errors never become a clean verdict. The
host owns durable quarantine, retry, retention, and audit policy; Blob only
owns byte transport and normalized inspection.

## Local

```ts
import { localBlobStore } from "@absolutejs/blob/local";

const blobs = localBlobStore({ access: "infrastructure", root: "./var/blobs" });
await blobs.put("uploads/file.pdf", body);
```

Writes accept `maxBytes` and an `AbortSignal`, including multipart S3/R2
uploads: `blobs.put(key, body, { maxBytes, signal })`.

Files at `<root>/<key>`. Metadata (contentType, user metadata,
cache headers) at `<root>/<key>.meta.json`. Atomic writes via temp
file + rename. `presign()` throws `BlobError('UNSUPPORTED')` —
use the S3 adapter against a local MinIO if you need presign in
dev.

## S3 (any S3-compatible service)

```ts
import { S3Client } from "@aws-sdk/client-s3";
import { awsS3BlobStore } from "@absolutejs/blob/aws-s3";

const aws = new S3Client({ region: "us-east-1" });

const blobs = awsS3BlobStore({ access: "infrastructure", bucket: "my-bucket", client: aws });
```

`awsS3BlobStore` uses the official SDK command clients and
`@aws-sdk/lib-storage` multipart uploads. Streams are never materialized as one
control-plane buffer. The lower-level `s3BlobStore` and `S3ClientLike` remain
available for custom clients.

### Cloudflare R2

```ts
const aws = new S3Client({
  region: "auto",
  endpoint: `https://${ACCOUNT_ID}.r2.cloudflarestorage.com`,
  credentials: { accessKeyId, secretAccessKey },
});
```

R2 is fully S3-compatible — the only thing that changes is the
`endpoint`. Same wiring + `awsS3BlobStore` adapter.

### Backblaze B2, MinIO, Wasabi, Tigris

All the same pattern. Point `endpoint` at the provider's URL,
provide credentials, hand the client into `awsS3BlobStore`.

## BlobStore interface

```ts
type BlobStore = {
  readonly description: string;
  put: (
    key: string,
    body: BlobBody,
    options?: PutOptions,
  ) => Promise<BlobObject>;
  get: (key: string) => Promise<Uint8Array | null>;
  getStream: (key: string) => Promise<ReadableStream<Uint8Array> | null>;
  head: (key: string) => Promise<BlobObject | null>;
  delete: (key: string) => Promise<void>;
  list: (options?: ListOptions) => Promise<ListResult>;
  presign: (key: string, options?: PresignOptions) => Promise<string>;
};

type BlobBody = Uint8Array | string | ReadableStream<Uint8Array>;
```

- `put` returns the stored object's metadata (size, contentType,
  etag, user metadata).
- `get` returns `null` for missing keys (not throw).
- `getStream` for large blobs — avoids loading the body into memory.
- `delete` is idempotent: deleting a missing key is success.
- `list` paginates via `cursor` — pass back into the next call as
  `options.cursor`.
- `presign` builds a time-limited URL for direct browser upload/
  download. `operation: 'put'` for uploads, `'get'` (default) for
  downloads. Throws `BlobError('UNSUPPORTED')` on `local`.

## Key validation

```ts
validateKey("users/42/avatar.png"); // ok
validateKey("/etc/passwd"); // BlobError('INVALID_KEY')
validateKey("../escape"); // BlobError('INVALID_KEY')
validateKey("with\0nul"); // BlobError('INVALID_KEY')
```

Adapters call `validateKey()` on every operation. Leading slashes,
NUL bytes, and `.` / `..` path segments throw `BlobError('INVALID_KEY')`
— closes the path-traversal class of bugs at the substrate level.

## Health checks

`@absolutejs/blob/health` gives [`@absolutejs/health`](https://github.com/absolutejs/health)
checks for file storage, described so a status page can import them:

```ts
import { createBlobHealthChecks } from "@absolutejs/blob/health";
import { createHealthChecker } from "@absolutejs/health";

const health = createHealthChecker({
  checks: createBlobHealthChecks({
    clamd: { host: "clamav.internal" },
    group: "Files",
  }),
});
```

| Check             | Audience | Warns                                           | Fails                                                                                                  |
| ----------------- | -------- | ----------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| `blob_writes`     | public   | an upload failed                                | three in a row, or at once on refused credentials, a missing bucket, no room or a read-only disk       |
| `blob_reads`      | public   | a read failed, or is unanswered for a minute    | the same, downloads that break off included; "access denied" alone only warns (S3 says it for no file) |
| `blob_deletes`    | team     | a delete failed                                 | the same                                                                                               |
| `blob_disk`       | team     | under 10% and 10 GB free for `localBlobStore`   | under 2% and 1 GB free                                                                                 |
| `blob_scans`      | team     | a malware scan failed                           | three in a row: the scanner is unreachable, or jobs can't be loaded or verdicts saved                  |
| `blob_signatures` | team     | signatures 3 days old, or the scanner is silent | 14 days old. Only with the `clamd` option; leave it out if the scanner runs on demand                  |

Every store and scanner from this package records as it runs, so there is nothing
to wire; wrap a store of your own in `watchBlobStore(store, "My store")`. Each
store and operation is judged by itself. Quiet is never broken, a missing file is
an answer, and what an uploader does (hanging up, sending too much, a bad key)
never counts. Messages never hold keys, file names, buckets or provider error text.

Change a threshold with `windowMs`, `failAfter`, `stuckAfterMs` and `graceMs`, leave
checks out with `exclude`, and reword one or change its impact with `describe`.
The log is per process: each instance reports what it saw itself.

## License

BSL-1.1 with named carveout against hosted object-storage services.
Change date: 2030-05-31 (Apache 2.0).

For private UploadThing storage, construct `uploadThingBlobStore({ access: "infrastructure",token, acl: "private"})`
and enable ACL overrides in the UploadThing app settings. The adapter explicitly
requests private uploads, enforces `maxBytes` while reading streams, and rejects
provider deletion failures so durable cleanup can retry. Application authorization
must precede every signed URL or download. `collectBody(body, {maxBytes, signal})`
is also available to adapters needing bounded buffering.

## Durable malware inspection

`@absolutejs/blob/inspection` provides `createClamdBlobInspector` and
`createBlobInspectionProcessor`. Register the processor with your ABS Queue worker.
Persist a quarantine record and enqueue its `{ resourceId, revision }` atomically.
The host `load` callback returns `{ key, filename, maxBytes }` only for a current
quarantined revision; `commit` must recheck the same revision under a row lock.
Only a `clean` result may release a file. `infected` stays blocked. `unavailable`
is committed and then throws `BlobInspectionUnavailableError`, allowing queue retries.
Exhausted jobs must remain quarantined. Pass the worker cancellation signal.

Keep clamd on a private interface or loopback behind an authenticated tunnel: its
TCP protocol does not authenticate clients. Maintain fresh signatures, configure
archive/size limits to alert rather than silently skip, and monitor the daemon.
The inspector bounds transport time and bytes; it cannot establish signature freshness
or guarantee detection of every malicious file. Never expose unscanned provider URLs.

ClamAV can silently skip oversized ZIP entries even with `AlertExceedsMax`
(upstream issue [#633](https://github.com/Cisco-Talos/clamav/issues/633)). The Blob
inspector therefore independently checks ZIP/Office containers before accepting a
clean result: 25 MiB cumulative expansion, 1,000 entries, four nested levels, and
complete streams. Unsupported/malformed ZIPs or exceeded limits produce a blocked
`Policy.ArchiveLimitsOrInvalid` finding. This is a file policy finding, not proof of
malware. Non-ZIP formats continue to rely on the engine's format support and limits.

### Exact version retention

Use pinExact(pin, key, version) for one active file. Authorize the exact file and digest in the pin callback. Retain its immutable receipt and read with the same pin after replacement. Only release after independently confirming all references are retired. Reserve separate pin namespaces for applications and backups. Upgrade all catalog writers before issuing exact pins.

Use inspectExactPin(pin) with live reconcile permission to check an exact pin, version, digest and release status. A missing pin returns null. Never infer successful release from a missing pin.
