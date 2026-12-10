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
