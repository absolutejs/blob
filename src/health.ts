/**
 * `@absolutejs/blob/health` — file storage's own health checks, for
 * `@absolutejs/health`. Each check is described, so a status page can import
 * it: what it is called, what a failure means for the people using the app,
 * and whether the public sees it.
 *
 *   const checker = createHealthChecker({ checks: createBlobHealthChecks() });
 *
 * Nothing to wire: every store and scanner from this package records as it
 * runs. Quiet is never broken, a missing file is an answer, and what an
 * uploader does (hanging up, sending too much) never counts against the store.
 */
import { statfs } from "node:fs/promises";
import { createConnection } from "node:net";
import { dirname, resolve } from "node:path";
import type {
  CheckResult,
  HealthCheckDefinition,
  HealthDescription,
  HealthStatus,
} from "@absolutejs/health";
import {
  blobHealthEvents,
  blobOperationsWaiting,
  localBlobRoots,
  type BlobFailureKind,
  type BlobHealthEvent,
  type BlobHealthSeries,
} from "./healthLog";

export {
  clearBlobHealthLog,
  watchBlobStore,
  type BlobHealthEvent,
} from "./healthLog";

export type BlobHealthCheckName =
  | "blob_writes"
  | "blob_reads"
  | "blob_deletes"
  | "blob_disk"
  | "blob_scans"
  | "blob_signatures";

export type DiskSpace = { freeBytes: number; totalBytes: number };

export type BlobHealthOptions = {
  /** Suggested status page heading for the public checks. */
  group?: string;
  /** The window failures are counted over. Default 5 min. */
  windowMs?: number;
  /** Failures in a row, with no success between, that fail a check. Default 3.
   *  Refused credentials, a missing bucket and a full disk fail at once. */
  failAfter?: number;
  /** A read, listing or delete unanswered for this long warns. Default 1 min. */
  stuckAfterMs?: number;
  /** After the checks are created, how long a failing check passes (with
   *  `observed.wouldBe`). Default 2 min. */
  graceMs?: number;
  /** Adds `blob_signatures`, which asks this scanner how old its malware
   *  signatures are. Leave it out if the scanner only runs on demand. */
  clamd?: { host: string; port?: number; timeoutMs?: number };
  /** Leave out checks for parts the app doesn't use. */
  exclude?: readonly BlobHealthCheckName[];
  /** Per check: change its title, impact, audience, group or summary. */
  describe?: Partial<Record<BlobHealthCheckName, Partial<HealthDescription>>>;
  /** Clock, for tests. */
  now?: () => number;
  /** Free space under a directory, for tests. */
  diskSpace?: (root: string) => Promise<DiskSpace | null>;
};

const SOURCE = "@absolutejs/blob";
const MINUTE = 60_000;
const DAY = 24 * 60 * MINUTE;
const GIB = 1024 ** 3;
const DEFAULT_WINDOW_MS = 5 * MINUTE;
const DEFAULT_GRACE_MS = 2 * MINUTE;
const DEFAULT_FAIL_AFTER = 3;
const DEFAULT_CLAMD_PORT = 3310;
const DEFAULT_CLAMD_TIMEOUT_MS = 3_000;
/* Both must hold, so a nearly full huge disk with plenty left stays quiet. */
const LOW_DISK = { bytes: 10 * GIB, share: 0.1 };
const FULL_DISK = { bytes: GIB, share: 0.02 };
/* ClamAV publishes signatures daily. */
const STALE_SIGNATURE_DAYS = 3;
const OLD_SIGNATURE_DAYS = 14;
const SIGNATURE_CACHE_MS = 10 * MINUTE;

/* These last until someone acts, so one is enough. */
const BLOCKING: Partial<Record<BlobFailureKind, string>> = {
  credentials: "refuses the app's credentials",
  full: "has no room left",
  "missing-bucket": "says its bucket doesn't exist",
  "read-only": "is read-only",
};

const verdict = (
  status: HealthStatus,
  message: string,
  observed?: Record<string, unknown>,
): CheckResult => ({ message, status, ...(observed && { observed }) });

const failuresInRow = (events: readonly BlobHealthEvent[]) =>
  events.slice(events.findLastIndex((event) => event.ok) + 1);

const plural = (count: number, word: string) =>
  `${count} ${word}${count === 1 ? "" : "s"}`;

const storeName = (event: BlobHealthEvent | undefined) =>
  event?.store === "local"
    ? "Local file storage"
    : `The ${event?.store ?? "file"} store`;

/** Free space where `root` is, or will be once the first write creates it. */
const diskSpaceAt = async (root: string): Promise<DiskSpace | null> => {
  try {
    const stats = await statfs(root);

    return {
      freeBytes: stats.bavail * stats.bsize,
      totalBytes: stats.blocks * stats.bsize,
    };
  } catch (error) {
    const parent = dirname(resolve(root));
    const missing =
      error instanceof Error && Reflect.get(error, "code") === "ENOENT";

    return missing && parent !== resolve(root) ? diskSpaceAt(parent) : null;
  }
};

/** When a scanner's signatures were published, from clamd's `VERSION` answer:
 *  `ClamAV 1.4.1/27493/Fri Dec 18 09:31:02 2026`. */
const signatureDate = (options: NonNullable<BlobHealthOptions["clamd"]>) =>
  new Promise<number | null>((settle) => {
    let answer = "";
    const socket = createConnection({
      host: options.host,
      port: options.port ?? DEFAULT_CLAMD_PORT,
    });
    const finish = () => {
      socket.destroy();
      const published = Date.parse(answer.split("/")[2]?.split("\0")[0] ?? "");
      settle(Number.isNaN(published) ? null : published);
    };
    socket.setTimeout(options.timeoutMs ?? DEFAULT_CLAMD_TIMEOUT_MS, finish);
    socket.once("connect", () => socket.write("zVERSION\0"));
    socket.on("data", (data) => {
      answer = `${answer}${data.toString("utf8")}`.slice(0, 1_024);
      if (answer.includes("\0")) finish();
    });
    socket.once("error", finish);
    socket.once("close", finish);
  });

export const createBlobHealthChecks = (options: BlobHealthOptions = {}) => {
  const now = options.now ?? Date.now;
  const createdAt = now();
  const windowMs = options.windowMs ?? DEFAULT_WINDOW_MS;
  const failAfter = options.failAfter ?? DEFAULT_FAIL_AFTER;
  const stuckAfterMs = options.stuckAfterMs ?? MINUTE;
  const graceMs = options.graceMs ?? DEFAULT_GRACE_MS;
  const diskSpace = options.diskSpace ?? diskSpaceAt;
  const excluded = new Set(options.exclude ?? []);
  const minutes = `${windowMs / MINUTE} min`;
  const inWindow = (series: BlobHealthSeries) =>
    blobHealthEvents(series).filter((event) => event.at >= now() - windowMs);

  const graced = (result: CheckResult): CheckResult =>
    result.status !== "pass" && now() - createdAt < graceMs
      ? verdict("pass", `Starting: ${result.message}`, {
          ...result.observed,
          wouldBe: result.status,
        })
      : result;

  const checks: HealthCheckDefinition[] = [];
  const add = (
    name: BlobHealthCheckName,
    description: HealthDescription,
    check: () => CheckResult | Promise<CheckResult>,
  ) => {
    if (excluded.has(name)) return;
    checks.push({
      check: async () => graced(await check()),
      describe: {
        ...(options.group &&
          description.audience === "public" && { group: options.group }),
        ...description,
        ...options.describe?.[name],
        source: SOURCE,
      },
      kind: "readiness",
      name,
    });
  };

  /* Each store and operation is judged by itself, so one that always fails
   * can't hide behind the others. `mayFail` says which may fail the check. */
  const judge = (
    series: BlobHealthSeries,
    words: { failed: string; working: string },
    mayFail: (row: readonly BlobHealthEvent[]) => boolean = () => true,
  ) => {
    const events = inWindow(series);
    const failures = events.filter((event) => !event.ok);
    const rows = [...new Set(events.map((event) => event.key))]
      .map((key) => failuresInRow(events.filter((event) => event.key === key)))
      .toSorted((left, right) => right.length - left.length);
    const observed = {
      failures: failures.length,
      failuresInRow: rows[0]?.length ?? 0,
      successes: events.length - failures.length,
      windowMs,
    };
    if (failures.length === 0) return verdict("pass", words.working, observed);
    const blocked = rows
      .map((row) => row.at(-1))
      .find((event) => event && event.kind in BLOCKING);
    if (blocked && blocked.kind !== "success")
      return verdict(
        "fail",
        `${storeName(blocked)} ${BLOCKING[blocked.kind]}`,
        { ...observed, blockedBy: blocked.kind },
      );
    const down = rows.find((row) => row.length >= failAfter && mayFail(row));
    if (down)
      return verdict(
        "fail",
        `${words.failed} ${plural(down.length, "time")} in a row${
          down.every((event) => event.kind === "unreachable")
            ? `: ${storeName(down.at(-1)).replace(/^[TL]/u, (letter) => letter.toLowerCase())} can't be reached`
            : ""
        }`,
        observed,
      );

    return verdict(
      "warn",
      `${words.failed} ${plural(failures.length, "time")} in the last ${minutes}`,
      observed,
    );
  };

  add(
    "blob_writes",
    {
      audience: "public",
      impact: "partial_outage",
      summary: "New files can't be uploaded or saved.",
      title: "File uploads",
    },
    () =>
      judge("writes", {
        failed: "Saving files failed",
        working: "Files are being saved",
      }),
  );

  add(
    "blob_reads",
    {
      audience: "public",
      impact: "partial_outage",
      summary:
        "Files that were uploaded can't be opened or downloaded, or downloads break off partway.",
      title: "File downloads",
    },
    () => {
      const result = judge(
        "reads",
        { failed: "Opening files failed", working: "Files can be opened" },
        // S3 also answers "access denied" for a file that isn't there, when
        // the app may not list the bucket: alone, that proves nothing.
        (row) => !row.every((event) => event.kind === "denied"),
      );
      const stuck = blobOperationsWaiting().filter(
        (waiting) => now() - waiting.startedAt >= stuckAfterMs,
      ).length;
      const observed = { ...result.observed, stuck };
      if (result.status !== "pass" || stuck === 0)
        return verdict(result.status, result.message ?? "", observed);

      return verdict(
        "warn",
        `${plural(stuck, "file request")} unanswered for over ${Math.round(stuckAfterMs / 1_000)} seconds`,
        observed,
      );
    },
  );

  add(
    "blob_deletes",
    {
      audience: "team",
      impact: "degraded",
      summary:
        "Files that should be gone are still stored: deleting them keeps failing.",
      title: "File deletion",
    },
    () =>
      judge("deletes", {
        failed: "Deleting files failed",
        working: "Files are being deleted",
      }),
  );

  add(
    "blob_disk",
    {
      audience: "team",
      impact: "partial_outage",
      summary:
        "The disk local files are saved to is nearly full. When it fills up, uploads stop.",
      title: "File storage space",
    },
    async () => {
      const spaces = (
        await Promise.all(localBlobRoots().map((root) => diskSpace(root)))
      ).filter(
        (space): space is DiskSpace => space !== null && space.totalBytes > 0,
      );
      const tightest = spaces.toSorted(
        (left, right) =>
          left.freeBytes / left.totalBytes - right.freeBytes / right.totalBytes,
      )[0];
      if (!tightest)
        return verdict("pass", "No files are stored on this machine");
      const share = tightest.freeBytes / tightest.totalBytes;
      const below = (limit: { bytes: number; share: number }) =>
        share < limit.share && tightest.freeBytes < limit.bytes;
      const observed = {
        freeBytes: tightest.freeBytes,
        freePercent: Math.round(share * 1_000) / 10,
      };
      const left = `${(tightest.freeBytes / GIB).toFixed(1)} GB (${observed.freePercent}%)`;
      if (below(FULL_DISK))
        return verdict("fail", `Only ${left} left for files`, observed);
      if (below(LOW_DISK))
        return verdict("warn", `${left} left for files`, observed);

      return verdict("pass", `${left} free`, observed);
    },
  );

  add(
    "blob_scans",
    {
      audience: "team",
      impact: "partial_outage",
      summary:
        "Uploads stay held back, because checking them for malware keeps failing or the result can't be saved.",
      title: "Malware scanning",
    },
    () =>
      judge("scans", {
        failed: "Scanning uploads failed",
        working: "Uploads are being scanned",
      }),
  );

  const { clamd } = options;
  if (clamd) {
    let asked: { at: number; published: number | null } | undefined;
    add(
      "blob_signatures",
      {
        audience: "team",
        impact: "degraded",
        summary:
          "The malware scanner works from old signatures, so it misses recent malware while reporting files as clean.",
        title: "Malware signatures",
      },
      async () => {
        if (
          !asked ||
          asked.published === null ||
          now() - asked.at > SIGNATURE_CACHE_MS
        )
          asked = { at: now(), published: await signatureDate(clamd) };
        if (asked.published === null)
          return verdict(
            "warn",
            "The scanner didn't say how old its signatures are",
          );
        const days = Math.max(0, Math.floor((now() - asked.published) / DAY));
        const observed = { signatureAgeDays: days };
        const message = `Malware signatures are ${plural(days, "day")} old`;
        if (days >= OLD_SIGNATURE_DAYS)
          return verdict("fail", message, observed);

        return verdict(
          days >= STALE_SIGNATURE_DAYS ? "warn" : "pass",
          message,
          observed,
        );
      },
    );
  }

  return checks;
};
