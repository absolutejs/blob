import { describe, expect, test } from "bun:test";
import { Type } from "typebox";
import { Value } from "typebox/value";
import { manifest } from "../src/manifest";

describe("manifest schemas are typebox 1.x", () => {
  test("top-level settings is a typebox object", () => {
    expect(Type.IsObject(manifest.settings)).toBe(true);
  });

  test("every tool input is a typebox object or union", () => {
    for (const [name, tool] of Object.entries(manifest.tools ?? {})) {
      const recognised = Type.IsObject(tool.input) || Type.IsUnion(tool.input);
      expect({ name, recognised }).toEqual({ name, recognised: true });
    }
  });

  test("implementation settings apply their defaults", () => {
    const [local, s3] = manifest.implements ?? [];
    if (local?.settings === undefined || s3?.settings === undefined) {
      throw new Error("expected local and s3 implementations with settings");
    }
    expect(Type.IsObject(local.settings)).toBe(true);
    expect(Type.IsObject(s3.settings)).toBe(true);
    expect(Value.Default(local.settings, {})).toEqual({
      root: "./var/blobs",
    });
    expect(Value.Default(s3.settings, {})).toEqual({ region: "auto" });
  });

  test("tool input defaults are applied", () => {
    const input = manifest.tools?.presign_url?.input;
    if (input === undefined) {
      throw new Error("expected presign_url to declare an input schema");
    }
    expect(Value.Default(input, { key: "a" })).toEqual({
      key: "a",
      operation: "get",
      ttlSeconds: 3600,
    });
  });
});

test("every storage recipe imports the advertised factory and matches its runtime SDK peers", async () => {
  const pkg = await Bun.file(
    new URL("../package.json", import.meta.url),
  ).json();
  const rules = pkg.absolutejs.doctorWiring.self;
  const adapters = manifest.implements ?? [];
  expect(adapters.map((i) => i.factory)).toEqual([
    "localBlobStore",
    "awsS3BlobStore",
    "uploadThingBlobStore",
  ]);
  for (const impl of adapters) {
    expect(
      impl.wiring.imports.some(
        (i) => i.from === impl.from && i.names.includes(impl.factory),
      ),
    ).toBe(true);
    expect(impl.wiring.code.startsWith(impl.factory + "(")).toBe(true);
    for (const peer of impl.requires?.peers ?? [])
      expect(peer.range).toBe(pkg.peerDependencies[peer.name]);
  }
  const exportsByPath = new Map<string, object>([
    ["./local", await import("../src/local")],
    ["./managed", await import("../src/managed")],
    ["./s3", await import("../src/s3")],
    ["./aws-s3", await import("../src/aws-s3")],
    ["./uploadthing", await import("../src/uploadthing")],
  ]);
  expect(rules).toHaveLength(5);
  for (const rule of rules) {
    for (const helper of rule.peerHelpers ?? [])
      expect(typeof Reflect.get(exportsByPath.get(rule.path)!, helper)).toBe(
        "function",
      );
    expect(rule.slot).toBe("store");
    expect(pkg.exports[rule.path]).toBeDefined();
    expect(typeof Reflect.get(exportsByPath.get(rule.path)!, rule.name)).toBe(
      "function",
    );
  }
});
