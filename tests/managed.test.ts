import { expect, test } from "bun:test";
import { SQL } from "bun";
import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  managedBlobStore,
  postgresCatalog,
  catalogDDL,
  reviewInventory,
} from "../src/managed";
import { localBlobStore } from "../src/local";
import { s3BlobStore } from "../src/s3";
import { uploadThingBlobStore } from "../src/uploadthing";
const sha = (b: Uint8Array | string) =>
  createHash("sha256").update(b).digest("hex");
const review = { reason: "reviewed fixture", evidence: "proof" };
const pg = process.env.BLOB_TEST_DATABASE_URL ? test : test.skip;
const w = (data: string, revision = 0) => ({
  id: randomUUID(),
  key: "file",
  revision,
  size: data.length,
  sha256: sha(data),
});
async function fixture(
  fn: (
    client: ReturnType<typeof managedBlobStore>,
    options: any,
    raw: ReturnType<typeof localBlobStore>,
  ) => Promise<void>,
) {
  const root = await mkdtemp(join(tmpdir(), "blob-managed-"));
  const sql = new SQL(process.env.BLOB_TEST_DATABASE_URL!);
  try {
    await sql.unsafe(catalogDDL);
    const raw = localBlobStore({ access: "fixture", root });
    const tenant = randomUUID();
    const options = {
      backend: "disk",
      catalog: postgresCatalog(sql),
      store: raw,
      identity: async () => ({
        tenant,
        actor: "user",
        project: "p",
        environment: "prod",
      }),
      authorize: async () => true,
      verify: async () => true,
    };
    const m = managedBlobStore(options);
    const limit = { bytes: 20 * 1024 * 1024, uploads: 3, objects: 10 };
    await expect(m.put(w("a"), "a")).rejects.toThrow();
    await m.open({
      inventory: sha("offline"),
      quarantine: [sha("unknown")],
      tenant: limit,
      project: limit,
      review,
    });
    await fn(m, options, raw);
  } finally {
    await sql.close();
    await rm(root, { recursive: true, force: true });
  }
}
pg("CAS race, pin across replacement, stale delete and exact cleanup", () =>
  fixture(async (m, options, raw) => {
    const inputs = [w("abc"), w("abc")];
    const results = await Promise.allSettled(
      inputs.map((x) => m.put(x, "abc")),
    );
    expect(results.filter((r) => r.status === "fulfilled")).toHaveLength(1);
    const original = await m.put(
      inputs[results[0]?.status === "fulfilled" ? 0 : 1]!,
      "abc",
    );
    const backup = await m.pin("backup");
    const restored = managedBlobStore(options);
    const next = await restored.put(w("def", 1), "def");
    await expect(m.remove("file", 1)).rejects.toThrow();
    await expect(m.cleanup(original.version)).rejects.toThrow();
    expect(await restored.pin("backup")).toEqual(backup);
    const content = await Array.fromAsync(
      m.read("file", original.version, "backup"),
    );
    expect(new TextDecoder().decode(content[0])).toBe("abc");
    const denied = managedBlobStore({ ...options, verify: async () => false });
    await expect(denied.release("backup", "release", review)).rejects.toThrow();
    await m.release("backup", "release", review);
    await expect(m.pin("backup")).rejects.toThrow();
    let calls = 0;
    const store = managedBlobStore({
      ...options,
      store: {
        ...raw,
        delete: async (k: string) => {
          calls++;
          await raw.delete(k);
        },
      },
    });
    await Promise.allSettled([
      store.cleanup(original.version),
      store.cleanup(original.version),
    ]);
    expect(calls).toBe(1);
    expect((await m.list())[0]?.revision).toBe(next.revision);
    const other = managedBlobStore({
      ...options,
      identity: async () => ({
        ...(await options.identity()),
        tenant: "elsewhere",
      }),
    });
    expect(await other.list()).toEqual([]);
    await expect(other.cleanup(next.version)).rejects.toThrow();
  }),
);
pg(
  "lost write and missing removal evidence keep quotas reserved until reviewed",
  () =>
    fixture(async (m, options, raw) => {
      const op = w("ok");
      const uncertain = managedBlobStore({
        ...options,
        store: {
          ...raw,
          put: async (...args: Parameters<typeof raw.put>) => {
            await raw.put(...args);
            throw Error("lost");
          },
        },
      });
      await expect(uncertain.put(op, "ok")).rejects.toThrow();
      await expect(m.put(op, "ok")).rejects.toThrow();
      const version = (await m.usage()).pending[0]!.version;
      await expect(m.cleanup(version)).rejects.toThrow();
      await m.stop(version, review);
      const denied = managedBlobStore({
        ...options,
        verify: async () => false,
      });
      await expect(denied.cleanup(version)).rejects.toThrow();
      expect((await m.usage()).tenant.bytes).toBe(2);
      await m.stop(version, review);
      await m.cleanup(version);
      expect((await m.usage()).tenant.bytes).toBe(0);
    }),
);
pg(
  "bounded parts, live permission, inventory, quotas and interruption",
  () =>
    fixture(async (m, options, raw) => {
      const body = new Uint8Array(11 * 1024 * 1024).fill(3);
      const input = { ...w(""), size: body.length, sha256: sha(body) };
      const item = await m.put(input, body);
      expect((await raw.list()).objects).toHaveLength(2);
      expect((await m.reconcile()).drift).toEqual([]);
      const other = managedBlobStore({
        ...options,
        identity: async () => ({
          ...(await options.identity()),
          project: "other",
        }),
      });
      await expect(other.put(input, body)).rejects.toThrow();
      let allowed = true;
      const live = managedBlobStore({
        ...options,
        authorize: async () => allowed,
      });
      const it = live.read("file", item.version);
      expect((await it.next()).value?.length).toBe(8 * 1024 * 1024);
      allowed = false;
      await expect(it.next()).rejects.toThrow();
      await expect(m.put(w("ab", 1), "cd")).rejects.toThrow();
      expect((await m.list())[0]?.revision).toBe(1);
    }),
  20000,
);
test("provider ranges, identity and byte limits", async () => {
  const s = s3BlobStore({
    access: "fixture",
    bucket: "bucket",
    client: {
      getObject: async () => ({ Body: "abcdef" }),
      putObject: async ({ Body }: any) => {
        await new Response(Body).arrayBuffer();
        return {};
      },
    } as any,
  });
  await expect(
    s.getStream("file", { range: { start: 1, end: 2 } }),
  ).rejects.toThrow();
  await expect(
    s.put("file", new Response("abcd").body!, { maxBytes: 2 }),
  ).rejects.toThrow();
  const u = uploadThingBlobStore({
    access: "fixture",
    api: {
      uploadFiles: async () => ({
        data: { customId: "other", key: "ok", size: 100 },
      }),
    } as any,
  });
  await expect(u.put("file", "abc")).rejects.toThrow();
  expect(() => localBlobStore({ root: "unused" } as any)).toThrow();
});

test("cutover quarantines ambiguous evidence and excludes interrupted uploads", () => {
  const rows = [
    { reference: sha("a"), status: "verified" as const },
    { reference: sha("b"), status: "unfinished" as const },
    { reference: sha("c"), status: "verified" as const, evidence: "review" },
  ];
  const plan = reviewInventory(rows);
  expect(plan.copy).toEqual([sha("c")]);
  expect(plan.restart).toEqual([sha("b")]);
  expect(plan.quarantine).toEqual([sha("a")]);
  expect(reviewInventory(rows.reverse()).inventory).toBe(plan.inventory);
  expect(() => reviewInventory([...rows, ...rows])).toThrow();
});
pg("managed streaming, revocation, drift and backend binding", () =>
  fixture(async (m, options, raw) => {
    const bytes = new Uint8Array(8388609).fill(8);
    const result = await m.put(
      { ...w(""), size: bytes.length, sha256: sha(bytes) },
      new Response(bytes).body!,
    );
    const chunks = await Array.fromAsync(m.read("file", result.version));
    expect(chunks.map((c) => c.length)).toEqual([8388608, 1]);
    await expect(
      managedBlobStore({ ...options, backend: "other" }).list(),
    ).rejects.toThrow();
    await expect(
      managedBlobStore({ ...options, authorize: async () => false }).remove(
        "file",
        1,
      ),
    ).rejects.toThrow();
    await raw.delete("managed-v1/" + result.version + "/1");
    expect((await m.reconcile()).drift).toEqual([result.version]);
    expect((await m.usage()).project.bytes).toBe(bytes.length);
  }),
);

pg("exact pins bind one active file and never become project pins", () =>
  fixture(async (m) => {
    const first = await m.put(w("abc"), "abc");
    const second = await m.put({ ...w("def"), key: "other" }, "def");
    const pin = await m.pinExact("asset", "file", first.version);
    expect(pin.file).toEqual(first);
    expect(await m.inspectExactPin("unknown")).toBeNull();
    expect(await m.inspectExactPin("asset")).toEqual({
      pin: "asset",
      version: first.version,
      digest: pin.digest,
      released: false,
    });
    await expect(m.pin("asset")).rejects.toThrow();
    await expect(
      m.pinExact("asset", "other", second.version),
    ).rejects.toThrow();
    await expect(
      Array.fromAsync(m.read("other", second.version, "asset")),
    ).rejects.toThrow();
    await m.remove("file", 1);
    expect(await m.pinExact("asset", "file", first.version)).toEqual(pin);
    await expect(m.pinExact("stale", "file", first.version)).rejects.toThrow();
    await expect(m.cleanup(first.version)).rejects.toThrow();
    await m.release("asset", "release", review);
    expect((await m.inspectExactPin("asset"))?.released).toBe(true);
    await expect(m.pinExact("asset", "file", first.version)).rejects.toThrow();
    await m.cleanup(first.version);
  }),
);
