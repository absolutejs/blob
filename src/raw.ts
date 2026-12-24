import { BlobError, type ByteRange } from "./index";
export function requireRaw(mode: string) {
  if (mode !== "infrastructure" && mode !== "fixture")
    throw new BlobError(
      "Explicit trusted storage access required",
      "INVALID_KEY",
    );
}
export function checkedRange(
  stream: ReadableStream<Uint8Array>,
  range: ByteRange,
  header?: string | null,
) {
  const { start, end } = range;
  const parts = /^bytes (\d+)-(\d+)\/(\d+)$/.exec(header ?? "");
  const length = end - start + 1;
  if (
    !parts ||
    ![start, end, length, Number(parts[3])].every(Number.isSafeInteger) ||
    start < 0 ||
    length < 1 ||
    Number(parts[1]) !== start ||
    Number(parts[2]) !== end ||
    Number(parts[3]) <= end
  ) {
    void stream.cancel().catch(() => {});
    throw new BlobError(
      "Provider returned a mismatched range",
      "PROVIDER_ERROR",
    );
  }
  let n = 0;
  return stream.pipeThrough(
    new TransformStream({
      transform(chunk, controller) {
        n += chunk.byteLength;
        if (n > length)
          throw new BlobError("Excess range bytes", "PROVIDER_ERROR");
        controller.enqueue(chunk);
      },
      flush() {
        if (n !== length)
          throw new BlobError("Truncated range", "PROVIDER_ERROR");
      },
    }),
  );
}
