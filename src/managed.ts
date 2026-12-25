import { createHash, randomUUID } from "node:crypto";
import type { SQL } from "bun";
import {
  collectBody,
  validateKey,
  type BlobStore,
  type BlobBody,
} from "./index";

export type Scope = {
  tenant: string;
  project: string;
  environment: string;
  actor: string;
};
type Area = Omit<Scope, "actor">;
export type Write = {
  id: string;
  key: string;
  revision: number;
  size: number;
  sha256: string;
};
export type Review = { reason: string; evidence: string };
type Part = { key: string; sha256: string; size: number };
type Version = Write &
  Area & {
    actor: string;
    uid: string;
    parts: Part[];
    state: "writing" | "active" | "obsolete" | "cleaning" | "removed";
    published?: number;
    claim?: string;
  };
type Head = Area & { key: string; revision: number; uid?: string };
type Pin = Area & {
  exact?: true;
  id: string;
  digest: string;
  versions: string[];
  closed: boolean;
};
type Limit = { bytes: number; objects: number; uploads: number };
type State = {
  backend?: string;
  limits?: { tenant: Limit; project: Limit };
  heads: Head[];
  versions: Version[];
  pins: Pin[];
  audit: unknown[];
  inventory?: string;
  quarantine?: string[];
};
export type Catalog = {
  transaction: <T>(
    tenant: string,
    fn: (state: State) => Promise<T>,
  ) => Promise<T>;
};
export const catalogDDL =
  "CREATE TABLE IF NOT EXISTS blob_catalog_v1(tenant text PRIMARY KEY, state jsonb NOT NULL)";
export function postgresCatalog(db: SQL): Catalog {
  return {
    async transaction<T>(tenant: string, fn: (s: State) => Promise<T>) {
      return (await db.begin(async (tx) => {
        await tx`insert into blob_catalog_v1 values (${tenant},'{"heads":[],"versions":[],"pins":[],"audit":[]}') on conflict do nothing`;
        const [row] =
          await tx`select state::text as payload from blob_catalog_v1 where tenant=${tenant} for update`;
        const state = JSON.parse(row.payload);
        const value = await fn(state);
        await tx`update blob_catalog_v1 set state=${JSON.stringify(state)}::text::jsonb where tenant=${tenant}`;
        return structuredClone(value);
      })) as T;
    },
  };
}
function ensure(value: unknown): asserts value {
  if (!value) throw Error("Blob operation blocked");
}
const hash = (value: string | Uint8Array) =>
  createHash("sha256").update(value).digest("hex");
const id = (s: string) =>
  typeof s === "string" && /^[a-zA-Z0-9._:-]{1,180}$/.test(s);
const digest = (s: string) => typeof s === "string" && /^[a-f0-9]{64}$/.test(s);
const count = (n: number) => Number.isSafeInteger(n) && n >= 0;
const PART = 8 * 1024 * 1024;
const info = (v: Version) => ({
  key: v.key,
  version: v.uid,
  revision: v.published!,
  size: v.size,
  sha256: v.sha256,
});
type Action =
  | "inventory"
  | "open"
  | "put"
  | "read"
  | "list"
  | "remove"
  | "pin"
  | "backup"
  | "release"
  | "abandon"
  | "stop"
  | "cleanup"
  | "usage"
  | "reconcile";
export type ManagedOptions = {
  catalog: Catalog;
  store: BlobStore;
  backend: string;
  identity: () => Promise<Scope>;
  authorize: (
    scope: Scope,
    action: Action,
    details: unknown,
  ) => Promise<boolean>;
  verify: (
    scope: Scope,
    action: "open" | "stop" | "release" | "abandon" | "removed",
    details: unknown,
  ) => Promise<boolean>;
};
async function* chunks(body: BlobBody, size: number, signal?: AbortSignal) {
  const stream =
    body instanceof ReadableStream
      ? body
      : new Response(body as BodyInit).body!;
  const reader = stream.getReader();
  const abort = () => void reader.cancel().catch(() => {});
  signal?.addEventListener("abort", abort, { once: true });
  let seen = 0,
    used = 0,
    part = new Uint8Array(Math.min(size, PART));
  try {
    for (;;) {
      signal?.throwIfAborted();
      const { done, value } = await reader.read();
      signal?.throwIfAborted();
      if (done) break;
      ensure(value instanceof Uint8Array);
      seen += value.length;
      ensure(seen <= size);
      for (let offset = 0; offset < value.length; ) {
        const n = Math.min(part.length - used, value.length - offset);
        part.set(value.subarray(offset, offset + n), used);
        used += n;
        offset += n;
        if (used === part.length) {
          yield part;
          part = new Uint8Array(
            Math.min(PART, size - seen + value.length - offset),
          );
          used = 0;
        }
      }
    }
    ensure(seen === size && used === 0);
  } finally {
    signal?.removeEventListener("abort", abort);
    abort();
    reader.releaseLock();
  }
}
function usage(all: Version[]) {
  const charged = all.filter((v) => v.state !== "removed");
  return {
    bytes: charged.reduce((n, v) => n + v.size, 0),
    objects: charged.length,
    uploads: charged.filter((v) => v.state === "writing").length,
    activeBytes: charged
      .filter((v) => v.state === "active")
      .reduce((n, v) => n + v.size, 0),
  };
}
export function managedBlobStore(options: ManagedOptions) {
  const { catalog, store, identity, authorize, verify, backend } = options;
  ensure(id(backend));
  async function session() {
    const { tenant, project, environment, actor } = await identity();
    ensure([tenant, project, environment, actor].every(id));
    const scope = { tenant, project, environment, actor };
    const area = { tenant, project, environment };
    const here = (v: Area) =>
      v.project === project &&
      v.environment === environment &&
      v.tenant === tenant;
    const projectRows = (s: State) =>
      s.versions.filter((v) => v.project === project);
    const head = (s: State, key: string) =>
      s.heads.find((h) => here(h) && h.key === key);
    const transaction = <T>(fn: (s: State) => Promise<T>) =>
      catalog.transaction(tenant, async (s) => {
        ensure(!s.limits || s.backend === backend);
        return fn(s);
      });
    async function allow(action: Action, details: unknown) {
      const live = await identity();
      ensure(
        Object.entries(scope).every(([k, v]) => live[k as keyof Scope] === v),
      );
      ensure(
        (await authorize({ ...scope }, action, structuredClone(details))) ===
          true,
      );
    }
    async function review(
      action: Parameters<ManagedOptions["verify"]>[1],
      details: unknown,
    ) {
      ensure(
        (await verify({ ...scope }, action, structuredClone(details))) === true,
      );
    }
    function audit(s: State, action: string, details: unknown, r: Review) {
      ensure(
        id(r.evidence) &&
          typeof r.reason === "string" &&
          r.reason.trim() &&
          r.reason.length <= 512,
      );
      s.audit.push({
        ...scope,
        action,
        details,
        at: Date.now(),
        reason: r.reason,
        evidence: r.evidence,
      });
    }
    async function fetchPart(p: Part) {
      const source = await store.getStream(p.key);
      ensure(source);
      const data = await collectBody(source, { maxBytes: p.size });
      ensure(data.length === p.size && hash(data) === p.sha256);
      return data;
    }
    return {
      scope,
      area,
      here,
      projectRows,
      head,
      transaction,
      allow,
      review,
      audit,
      fetchPart,
    };
  }
  return {
    async open(input: {
      inventory: string;
      quarantine: string[];
      tenant: Limit;
      project: Limit;
      review: Review;
    }) {
      const data = structuredClone(input);
      const a = await session();
      return a.transaction(async (s) => {
        ensure(
          !s.limits && digest(data.inventory) && data.quarantine.every(digest),
        );
        for (const l of [data.tenant, data.project])
          ensure(
            [l.bytes, l.objects, l.uploads].every((x) => count(x) && x > 0),
          );
        await a.allow("open", data);
        await a.review("open", data);
        a.audit(s, "open", data.inventory, data.review);
        s.backend = backend;
        s.inventory = data.inventory;
        s.quarantine = data.quarantine;
        s.limits = { tenant: data.tenant, project: data.project };
      });
    },
    async put(input: Write, body: BlobBody, signal?: AbortSignal) {
      const {
        id: operation,
        key,
        revision,
        size,
        sha256,
      } = structuredClone(input);
      const w = { id: operation, key, revision, size, sha256 };
      validateKey(w.key);
      ensure(
        id(w.id) &&
          count(w.revision) &&
          count(w.size) &&
          w.size <= 64 * 1024 ** 3 &&
          digest(w.sha256),
      );
      const a = await session();
      const uid = randomUUID();
      const prior = await a.transaction(async (s) => {
        ensure(s.limits);
        await a.allow("put", w);
        const old = s.versions.find((v) => a.here(v) && v.id === w.id);
        if (old) {
          ensure(
            old.actor === a.scope.actor &&
              old.key === w.key &&
              old.sha256 === w.sha256 &&
              old.revision === w.revision &&
              old.size === w.size &&
              old.state === "active",
          );
          return info(old);
        }
        ensure((a.head(s, w.key)?.revision ?? 0) === w.revision);
        for (const [rows, l] of [
          [s.versions, s.limits.tenant],
          [a.projectRows(s), s.limits.project],
        ] as const) {
          const u = usage(rows);
          ensure(
            u.bytes + w.size <= l.bytes &&
              u.objects < l.objects &&
              u.uploads < l.uploads,
          );
        }
        s.versions.push({
          ...w,
          ...a.scope,
          state: "writing",
          uid,
          parts: [],
          published: undefined,
        });
      });
      if (prior) return prior;
      const whole = createHash("sha256");
      let index = 0;
      for await (const bytes of chunks(body, w.size, signal)) {
        whole.update(bytes);
        const p = {
          key: "managed-v1/" + uid + "/" + index++,
          size: bytes.length,
          sha256: hash(bytes),
        };
        await a.transaction(async (s) => {
          const v = s.versions.find((x) => x.uid === uid);
          ensure(
            v?.state === "writing" &&
              (a.head(s, w.key)?.revision ?? 0) === w.revision,
          );
          await a.allow("put", w);
          v.parts.push(p);
        });
        signal?.throwIfAborted();
        await a.allow("put", w);
        const stored = await store.put(
          p.key,
          new Response(bytes as BodyInit).body!,
          { maxBytes: p.size, signal },
        );
        ensure(stored.size === p.size && stored.key === p.key);
        await a.allow("put", w);
        await a.fetchPart(p);
      }
      ensure(whole.digest("hex") === w.sha256);
      return a.transaction(async (s) => {
        const v = s.versions.find((x) => x.uid === uid);
        const h = a.head(s, w.key);
        ensure(v?.state === "writing" && (h?.revision ?? 0) === w.revision);
        await a.allow("put", w);
        signal?.throwIfAborted();
        if (h?.uid) s.versions.find((x) => x.uid === h.uid)!.state = "obsolete";
        const next = { ...a.area, key: w.key, uid, revision: w.revision + 1 };
        if (h) Object.assign(h, next);
        else s.heads.push(next);
        v.state = "active";
        v.published = next.revision;
        return info(v);
      });
    },
    async remove(key: string, revision: number) {
      const a = await session();
      return a.transaction(async (s) => {
        const h = a.head(s, key);
        ensure(h?.uid && h.revision === revision);
        await a.allow("remove", { key, revision });
        s.versions.find((x) => x.uid === h.uid)!.state = "obsolete";
        delete h.uid;
        return ++h.revision;
      });
    },
    async list() {
      const a = await session();
      return a.transaction(async (s) => {
        await a.allow("list", {});
        return s.heads
          .filter(a.here)
          .map((h) =>
            h.uid
              ? info(s.versions.find((x) => x.uid === h.uid)!)
              : { key: h.key, revision: h.revision, deleted: true },
          );
      });
    },
    async *read(key: string, version: string, pin?: string) {
      const a = await session();
      const current = () =>
        a.transaction(async (s) => {
          const v = s.versions.find(
            (x) => x.uid === version && a.here(x) && x.key === key,
          );
          ensure(
            v &&
              (pin === undefined
                ? v.state === "active"
                : s.pins.some(
                    (p) =>
                      a.here(p) &&
                      p.id === pin &&
                      !p.closed &&
                      p.versions.includes(version),
                  )),
          );
          await a.allow(pin === undefined ? "read" : "backup", {
            ...info(v),
            pin,
          });
          return v;
        });
      const v = await current();
      const whole = createHash("sha256");
      let total = 0;
      for (const p of v.parts) {
        await current();
        const bytes = await a.fetchPart(p);
        whole.update(bytes);
        total += bytes.length;
        await current();
        yield bytes;
      }
      ensure(total === v.size && whole.digest("hex") === v.sha256);
      await current();
    },
    async inspectExactPin(pin: string) {
      ensure(id(pin));
      const a = await session();
      return a.transaction(async (s) => {
        ensure(s.limits);
        await a.allow("reconcile", { pin, exact: true });
        const p = s.pins.find((x) => a.here(x) && x.id === pin);
        if (!p) return null;
        ensure(p.exact === true && p.versions.length === 1);
        const result = {
          pin,
          version: p.versions[0]!,
          digest: p.digest,
          released: p.closed,
        };
        await a.allow("reconcile", { ...result, exact: true });
        return result;
      });
    },
    async pinExact(pin: string, key: string, version: string) {
      ensure(id(pin) && id(version));
      validateKey(key);
      const a = await session();
      return a.transaction(async (s) => {
        ensure(s.limits);
        const old = s.pins.find((p) => a.here(p) && p.id === pin);
        const v = s.versions.find(
          (x) => a.here(x) && x.key === key && x.uid === version,
        );
        ensure(
          v &&
            (old
              ? old.exact === true &&
                !old.closed &&
                old.versions.length === 1 &&
                old.versions[0] === version
              : v.state === "active"),
        );
        const file = info(v);
        const digest = hash(
          JSON.stringify([
            "exact",
            a.area.tenant,
            a.area.project,
            a.area.environment,
            pin,
            file.key,
            version,
            file.revision,
            file.size,
            file.sha256,
          ]),
        );
        ensure(!old || old.digest === digest);
        await a.allow("pin", { pin, exact: true, file, digest });
        if (!old)
          s.pins.push({
            ...a.area,
            id: pin,
            exact: true,
            versions: [version],
            digest,
            closed: false,
          });
        return { pin, digest, file };
      });
    },
    async pin(pin: string) {
      ensure(id(pin));
      const a = await session();
      return a.transaction(async (s) => {
        ensure(s.limits);
        await a.allow("pin", { pin });
        const old = s.pins.find((p) => a.here(p) && p.id === pin);
        ensure(!old?.closed && !old?.exact);
        const versions =
          old?.versions ??
          s.versions
            .filter((v) => a.here(v) && v.state === "active")
            .map((v) => v.uid);
        const files = versions.map((uid) =>
          info(s.versions.find((v) => v.uid === uid)!),
        );
        const digest = hash(
          JSON.stringify([
            a.area.tenant,
            a.area.project,
            a.area.environment,
            pin,
            files.map((f) => [f.key, f.version, f.revision, f.size, f.sha256]),
          ]),
        );
        if (!old)
          s.pins.push({ ...a.area, id: pin, versions, digest, closed: false });
        return { pin, digest, files };
      });
    },
    async release(
      pin: string,
      decision: "release" | "abandon",
      review: Review,
    ) {
      ensure(decision === "release" || decision === "abandon");
      const a = await session(),
        r = structuredClone(review);
      return a.transaction(async (s) => {
        const p = s.pins.find((v) => a.here(v) && v.id === pin);
        ensure(p && !p.closed);
        const detail = { pin, digest: p.digest, review: r };
        await a.allow(decision, detail);
        await a.review(decision, detail);
        a.audit(s, decision, pin, r);
        p.closed = true;
      });
    },
    async stop(version: string, review: Review) {
      const a = await session(),
        r = structuredClone(review);
      return a.transaction(async (s) => {
        const v = s.versions.find((x) => a.here(x) && x.uid === version);
        ensure(v && (v.state === "writing" || v.state === "cleaning"));
        const details = {
          version,
          state: v.state,
          claim: v.claim,
          backend,
          review: r,
        };
        await a.allow("stop", details);
        await a.review("stop", details);
        a.audit(s, "stop", details, r);
        v.state = "obsolete";
      });
    },
    async cleanup(version: string) {
      const claim = randomUUID();
      const a = await session();
      const v = await a.transaction(async (s) => {
        const v = s.versions.find((x) => a.here(x) && x.uid === version);
        ensure(
          v?.state === "obsolete" &&
            !s.pins.some((p) => !p.closed && p.versions.includes(version)),
        );
        await a.allow("cleanup", { version });
        v.state = "cleaning";
        v.claim = claim;
        return v;
      });
      for (const part of v.parts) {
        await a.transaction(async (s) => {
          ensure(
            s.versions.some(
              (row) =>
                row.uid === version &&
                row.state === "cleaning" &&
                row.claim === claim,
            ),
          );
          await a.allow("cleanup", { version, part, claim, backend });
        });
        await store.delete(part.key);
        await a.review("removed", { version, part, claim, backend });
      }
      return a.transaction(async (s) => {
        const row = s.versions.find((x) => x.uid === version);
        ensure(row?.state === "cleaning" && row.claim === claim);
        await a.allow("cleanup", { version });
        row.state = "removed";
        row.parts = [];
      });
    },
    async usage() {
      const a = await session();
      return a.transaction(async (s) => {
        await a.allow("usage", {});
        return {
          tenant: usage(s.versions),
          project: usage(a.projectRows(s)),
          pending: s.versions
            .filter(
              (v) => a.here(v) && v.state !== "active" && v.state !== "removed",
            )
            .map((v) => ({
              version: v.uid,
              id: v.id,
              state: v.state,
              size: v.size,
            })),
        };
      });
    },
    async reconcile() {
      const a = await session();
      const rows = await a.transaction(async (s) => {
        await a.allow("reconcile", {});
        return s.versions.filter((v) => a.here(v) && v.state !== "removed");
      });
      const drift: string[] = [];
      for (const v of rows) {
        const h = createHash("sha256");
        for (const p of v.parts) {
          await a.allow("reconcile", { version: v.uid });
          try {
            h.update(await a.fetchPart(p));
          } catch {
            drift.push(v.uid);
            break;
          }
        }
        if (
          h.digest("hex") !== v.sha256 ||
          v.state === "writing" ||
          v.state === "cleaning"
        )
          drift.push(v.uid);
      }
      return a.transaction(async (s) => {
        await a.allow("reconcile", {});
        const current = s.versions.filter(
          (v) => a.here(v) && v.state !== "removed",
        );
        ensure(JSON.stringify(current) === JSON.stringify(rows));
        return { usage: usage(rows), drift: [...new Set(drift)] };
      });
    },
  };
}

/** Run offline on the host's complete, independently enumerated inventory before opening a new catalog. */
export function reviewInventory(
  rows: readonly {
    reference: string;
    status: "verified" | "unknown" | "unfinished";
    evidence?: string;
  }[],
) {
  const seen = new Set<string>(),
    quarantine: string[] = [],
    restart: string[] = [],
    copy: string[] = [];
  const entries = rows
    .map(({ reference, status, evidence }) => {
      ensure(digest(reference) && !seen.has(reference));
      seen.add(reference);
      if (status === "verified" && evidence && id(evidence))
        copy.push(reference);
      else if (status === "unfinished") restart.push(reference);
      else quarantine.push(reference);
      return JSON.stringify([reference, status, evidence ?? null]);
    })
    .sort();
  return {
    inventory: hash(JSON.stringify(entries)),
    quarantine,
    restart,
    copy,
  };
}
