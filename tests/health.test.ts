import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { createServer, type Server, type Socket } from "node:net";
import type { AddressInfo } from "node:net";
import {
  clearBlobHealthLog,
  createBlobHealthChecks,
  watchBlobStore,
  type BlobHealthCheckName,
  type BlobHealthOptions,
} from "../src/health";
import { blobFailureKind } from "../src/healthLog";
import {
  createBlobInspectionProcessor,
  createClamdBlobInspector,
  type BlobInspector,
} from "../src/inspection";
import { BlobError, type BlobStore } from "../src/index";
import { localBlobStore } from "../src/local";
import { s3BlobStore, type S3ClientLike } from "../src/s3";
import { uploadThingBlobStore } from "../src/uploadthing";

const MINUTE = 60_000;
const run = async (
  name: BlobHealthCheckName,
  options: BlobHealthOptions = {},
) => {
  const check = createBlobHealthChecks({ graceMs: 0, ...options }).find(
    (candidate) => candidate.name === name,
  );
  if (!check) throw new Error(`no ${name}`);

  return check.check();
};
const failWith = (error: unknown) => () => Promise.reject(error);
const named = (name: string, extra: object = {}) =>
  Object.assign(new Error(name), { name }, extra);
const s3 = (client: Partial<S3ClientLike>) =>
  s3BlobStore({
    access: "fixture",
    bucket: "customer-bucket",
    client: {
      deleteObject: async () => ({}),
      getObject: async () => ({ Body: "x" }),
      headObject: async () => ({}),
      listObjectsV2: async () => ({}),
      presignGetObject: async () => "https://x",
      presignPutObject: async () => "https://x",
      putObject: async () => ({}),
      ...client,
    },
  });
const quietly = async (count: number, work: () => Promise<unknown>) => {
  for (let index = 0; index < count; index += 1)
    await work().catch(() => undefined);
};

beforeEach(clearBlobHealthLog);
afterEach(clearBlobHealthLog);

describe("blob health checks", () => {
  test("pass when nothing has run", async () => {
    for (const check of createBlobHealthChecks({ graceMs: 0 }))
      expect((await check.check()).status).toBe("pass");
  });

  test("describe themselves, with a group on public ones only", () => {
    const checks = createBlobHealthChecks({
      describe: { blob_reads: { title: "Photos" } },
      exclude: ["blob_disk"],
      group: "Files",
    });
    const described = new Map(checks.map((c) => [c.name, c.describe]));

    expect([...described.keys()]).toEqual([
      "blob_writes",
      "blob_reads",
      "blob_deletes",
      "blob_scans",
    ]);
    expect(described.get("blob_reads")).toMatchObject({
      group: "Files",
      source: "@absolutejs/blob",
      title: "Photos",
    });
    expect(described.get("blob_scans")?.group).toBeUndefined();
  });

  test("warn on one failed upload and fail on three in a row", async () => {
    const store = s3({ putObject: failWith(named("SlowDown")) });
    await quietly(1, () => store.put("a", "x"));
    expect((await run("blob_writes")).status).toBe("warn");
    await quietly(2, () => store.put("a", "x"));
    const result = await run("blob_writes");

    expect(result.status).toBe("fail");
    expect(result.message).toContain("the S3 store can't be reached");
    expect(result.message).not.toContain("customer-bucket");
  });

  test("one upload that works breaks the row", async () => {
    let broken = false;
    const store = s3({
      putObject: async () => {
        if (broken) throw named("InternalError");

        return {};
      },
    });
    await store.put("a", "x");
    broken = true;
    await quietly(2, () => store.put("a", "x"));
    broken = false;
    await store.put("a", "x");
    broken = true;
    await quietly(2, () => store.put("a", "x"));

    expect((await run("blob_writes")).status).toBe("warn");
  });

  test("refused credentials and a missing bucket fail at once", async () => {
    await quietly(1, () =>
      s3({ putObject: failWith(named("InvalidAccessKeyId")) }).put("a", "x"),
    );
    expect(await run("blob_writes")).toMatchObject({
      message: "The S3 store refuses the app's credentials",
      status: "fail",
    });

    // Used to read as "no such file", and a delete as done.
    const missing = failWith(
      named("NoSuchBucket", { $metadata: { httpStatusCode: 404 } }),
    );
    const store = s3({ deleteObject: missing, getObject: missing });
    await expect(store.get("a")).rejects.toThrow("NoSuchBucket");
    await expect(store.delete("a")).rejects.toThrow("NoSuchBucket");
    await quietly(1, () => store.get("a"));
    expect((await run("blob_reads")).status).toBe("fail");
  });

  test("a missing file and a caller's mistakes don't count", async () => {
    const root = `/tmp/absolutejs-blob-health-${crypto.randomUUID()}`;
    const store = localBlobStore({ access: "fixture", root });
    expect(await store.get("missing")).toBeNull();
    await quietly(5, () => store.put("../x", "x"));
    await quietly(5, () => store.put("big", "xxxx", { maxBytes: 2 }));
    await quietly(5, () => store.presign("a"));
    await quietly(5, () => store.get("a/../b"));

    expect((await run("blob_writes")).status).toBe("pass");
    expect((await run("blob_reads")).status).toBe("pass");
  });

  test("an uploader who hangs up doesn't count against the store", async () => {
    const root = `/tmp/absolutejs-blob-health-${crypto.randomUUID()}`;
    const store = localBlobStore({ access: "fixture", root });
    const broken = () =>
      new ReadableStream<Uint8Array>({
        pull: () => {
          throw new Error("socket hang up");
        },
      });
    await quietly(4, () => store.put("a", broken()));
    const cancelled = new AbortController();
    const slow = s3({
      putObject: async () => {
        cancelled.abort();
        throw named("AbortError");
      },
    });
    await quietly(1, () => slow.put("a", "x", { signal: cancelled.signal }));

    expect((await run("blob_writes")).status).toBe("pass");
  });

  test("streams pass through whole, and one that breaks off counts", async () => {
    const root = `/tmp/absolutejs-blob-health-${crypto.randomUUID()}`;
    const store = localBlobStore({ access: "fixture", root });
    const bytes = crypto.getRandomValues(new Uint8Array(60_000));
    await store.put("a", new Blob([bytes]).stream());
    const stream = await store.getStream("a");
    expect(new Uint8Array(await new Response(stream).arrayBuffer())).toEqual(
      bytes,
    );
    expect((await run("blob_reads")).observed?.successes).toBe(2);

    const breaking = s3({
      getObject: async () => ({
        Body: new ReadableStream<Uint8Array>({
          pull: (controller) => controller.error(named("ECONNRESET")),
        }),
      }),
    });
    await quietly(3, async () =>
      new Response(await breaking.getStream("a")).arrayBuffer(),
    );
    expect((await run("blob_reads")).status).toBe("fail");
  });

  test("S3's answer for a file that may not exist only warns", async () => {
    const store = s3({
      getObject: failWith(
        named("AccessDenied", { $metadata: { httpStatusCode: 403 } }),
      ),
    });
    await quietly(6, () => store.get("a"));

    expect((await run("blob_reads")).status).toBe("warn");
  });

  test("warn when a read goes unanswered", async () => {
    let answer = () => {};
    const store = s3({
      getObject: () =>
        new Promise((done) => {
          answer = () => done(null);
        }),
    });
    const reading = store.get("a");
    const later = { now: () => Date.now() + 2 * MINUTE };
    expect(await run("blob_reads", { ...later, graceMs: -1 })).toMatchObject({
      observed: { stuck: 1 },
      status: "warn",
    });
    answer();
    await reading;
    expect((await run("blob_reads")).observed?.stuck).toBe(0);
  });

  test("UploadThing's refusals are understood", async () => {
    const store = uploadThingBlobStore({
      access: "fixture",
      api: {
        deleteFiles: async () => ({ deletedCount: 0, success: false }),
        generateSignedURL: failWith(new Error("down")),
        listFiles: async () => ({ files: [], hasMore: false }),
        uploadFiles: async () => ({
          data: null,
          error: { message: "Invalid token" },
        }),
      },
    });
    await quietly(1, () => store.put("a", "x"));
    expect((await run("blob_writes")).message).toBe(
      "The UploadThing store refuses the app's credentials",
    );
    await quietly(3, () => store.delete("a"));
    expect((await run("blob_deletes")).status).toBe("fail");
  });

  test("errors are read through their cause", () => {
    const wrapped = (cause: unknown) =>
      new BlobError("failed", "PROVIDER_ERROR", { cause });
    expect(blobFailureKind(wrapped({ status: 503 }))).toBe("unreachable");
    expect(blobFailureKind(wrapped({ status: 401 }))).toBe("credentials");
    expect(blobFailureKind(named("x", { code: "ENOSPC" }))).toBe("full");
    expect(blobFailureKind(named("x", { code: "EROFS" }))).toBe("read-only");
    expect(blobFailureKind(new Error("odd"))).toBe("error");
    expect(blobFailureKind(new BlobError("x", "INVALID_KEY"))).toBeNull();
  });

  test("a store wrapped twice records once", async () => {
    const custom: BlobStore = { ...s3({}), put: failWith(new Error("no")) };
    const store = watchBlobStore(watchBlobStore(custom));
    await quietly(1, () => store.put("a", "x"));

    expect((await run("blob_writes")).observed?.failures).toBe(1);
  });

  test("the disk check reads the tightest directory", async () => {
    expect((await run("blob_disk")).message).toContain("No files are stored");
    localBlobStore({ access: "fixture", root: "/tmp/not-created-yet/blobs" });
    expect((await run("blob_disk")).observed?.freeBytes).toBeGreaterThan(0);

    const GIB = 1024 ** 3;
    const at = async (freeGb: number, totalGb: number) =>
      (
        await run("blob_disk", {
          diskSpace: async () => ({
            freeBytes: freeGb * GIB,
            totalBytes: totalGb * GIB,
          }),
        })
      ).status;
    expect(await at(50, 1_000)).toBe("pass");
    expect(await at(5, 100)).toBe("warn");
    expect(await at(0.5, 100)).toBe("fail");
    expect(await at(0.5, 2)).toBe("pass");
  });

  test("startup grace passes a failure and says what it would be", async () => {
    await quietly(1, () =>
      s3({ putObject: failWith(named("ExpiredToken")) }).put("a", "x"),
    );

    expect(await run("blob_writes", { graceMs: MINUTE })).toMatchObject({
      observed: { wouldBe: "fail" },
      status: "pass",
    });
  });
});

describe("malware scanning", () => {
  const servers: Server[] = [];
  const clamd = async (answer: (socket: Socket, sent: string) => void) => {
    const server = createServer((socket) => {
      let sent = "";
      socket.on("error", () => {});
      socket.on("data", (data) => {
        sent += data.toString("latin1");
        answer(socket, sent);
      });
    });
    servers.push(server);
    await new Promise<void>((done) => server.listen(0, "127.0.0.1", done));

    return { host: "127.0.0.1", port: (server.address() as AddressInfo).port };
  };
  afterEach(() => {
    for (const server of servers.splice(0)) server.close();
  });
  const input = () => ({
    filename: "a",
    size: 1,
    stream: new Blob(["x"]).stream(),
  });

  test("a scanner that can't be reached fails the check", async () => {
    const inspector = createClamdBlobInspector({
      host: "127.0.0.1",
      port: 1,
      timeoutMs: 200,
    });
    for (let index = 0; index < 3; index += 1)
      expect((await inspector.inspect(input())).verdict).toBe("unavailable");

    expect((await run("blob_scans")).status).toBe("fail");
  });

  test("an infected file, a cancelled or oversized scan is no outage", async () => {
    const address = await clamd((socket, sent) => {
      if (sent.endsWith("\0\0\0\0")) socket.end("stream: Eicar FOUND\0");
    });
    const inspector = createClamdBlobInspector(address);
    expect((await inspector.inspect(input())).verdict).toBe("infected");
    await quietly(4, () =>
      inspector.inspect({ ...input(), signal: AbortSignal.abort() }),
    );
    await quietly(4, () => inspector.inspect({ ...input(), maxBytes: 0 }));

    expect(await run("blob_scans")).toMatchObject({
      observed: { failures: 0 },
      status: "pass",
    });
  });

  test("a verdict that can't be saved counts, once per scan", async () => {
    const store = s3({
      getObject: async () => ({ Body: "x" }),
      headObject: async () => ({ ContentLength: 1 }),
    });
    const inspector: BlobInspector = {
      description: "custom",
      inspect: async () => ({ scanner: "custom", verdict: "clean" }),
    };
    const process = createBlobInspectionProcessor({
      commit: failWith(new Error("database is down")),
      inspector,
      load: async () => ({ filename: "a", key: "a" }),
      store,
    });
    await quietly(3, () => process({ resourceId: "r", revision: "1" }));

    expect(await run("blob_scans")).toMatchObject({
      observed: { failures: 3 },
      status: "fail",
    });
  });

  test("old signatures warn, then fail", async () => {
    const published = Date.parse("Fri Dec 18 09:31:02 2026");
    const address = await clamd((socket) =>
      socket.end("ClamAV 1.4.1/27493/Fri Dec 18 09:31:02 2026\0"),
    );
    const after = async (days: number) =>
      (
        await run("blob_signatures", {
          clamd: address,
          now: () => published + days * 24 * 60 * MINUTE,
        })
      ).status;

    expect(await after(1)).toBe("pass");
    expect(await after(4)).toBe("warn");
    expect(await after(20)).toBe("fail");
    expect(
      (
        await run("blob_signatures", {
          clamd: { host: "127.0.0.1", port: 1, timeoutMs: 200 },
        })
      ).status,
    ).toBe("warn");
  });
});
