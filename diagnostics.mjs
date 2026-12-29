// Package-owned offline checks. Only static call metadata is inspected.
const targets = [
  { from: "@absolutejs/blob", name: "collectBody" },
  { from: "@absolutejs/blob", name: "parseByteRange" },
  { from: "@absolutejs/blob", name: "validateKey" },
];
function inspect(input, { absent, unknown }) {
  function blob(r, c) {
    const value = c.argumentLiteral(0);
    if (c.name === "validateKey") {
      if (value === unknown && !r.structured("$self"))
        r.pending.add("blob key");
      else if (
        typeof value !== "string" ||
        /[\\\0]/.test(value) ||
        value.split("/").some((s) => !s || s === "." || s === "..")
      )
        r.errors.add(
          "Use a relative blob key without empty, dot, backslash or NUL segments",
        );
      return;
    }
    if (c.name === "collectBody") {
      const options = c.argumentLiteral(1);
      if (options !== absent && options !== unknown)
        r.errors.add("Use an options object for body limits");
      const max = c.argumentLiteral(1, "maxBytes");
      check(r, "maxBytes", max, integer(), true);
      if (value === unknown) {
        if (r.structured("$self"))
          r.errors.add("Supply text, a Uint8Array or a readable byte stream");
        else r.pending.add("body size");
      } else if (typeof value !== "string")
        r.errors.add("Supply text or bytes");
      else if (
        typeof max === "number" &&
        new TextEncoder().encode(value).length > max
      )
        r.errors.add("UTF-8 body exceeds maxBytes");
      return;
    }
    const size = c.argumentLiteral(1);
    check(r, "blob size", size, integer());
    if (value === unknown && !r.structured("$self")) {
      r.pending.add("range header");
      return;
    }
    if (value === null || value === absent) return;
    if (typeof value !== "string") {
      r.errors.add("Supply a byte range header");
      return;
    }
    const m = /^bytes=(\d*)-(\d*)$/.exec(value.trim());
    if (!m || (!m[1] && !m[2]) || (m[1] && m[2] && Number(m[1]) > Number(m[2])))
      r.warnings.add("Blob ignores this range header");
    else if (
      typeof size === "number" &&
      (m[1] ? Number(m[1]) >= size : size === 0 || Number(m[2]) === 0)
    )
      r.warnings.add("Byte range is unsatisfiable for this size");
  }
  function check(r, key, v, predicate, optional = false) {
    if (v === unknown) r.pending.add(key);
    else if (!(optional && v === absent) && !predicate(v))
      r.errors.add("Invalid " + key);
  }
  const integer =
    (min = 0, max = Number.MAX_SAFE_INTEGER) =>
    (v) =>
      typeof v === "number" && Number.isSafeInteger(v) && v >= min && v <= max;
  blob(input, input.call);
}
export default {
  contract: 1,
  check(context) {
    if (!context.reviewSource)
      return [
        {
          id: "source",
          label: "blob diagnostics",
          status: "skip",
          detail: "Use Doctor 0.147.0 or later for package source checks.",
        },
      ];
    return context.reviewSource(targets, inspect);
  },
};
