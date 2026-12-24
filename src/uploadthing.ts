import { requireRaw, checkedRange } from "./raw";
import { UTApi, UTFile } from "uploadthing/server";
import {
  BlobError,
  collectBody,
  validateKey,
  type BlobObject,
  type BlobStore,
  type ListOptions,
  type PutOptions,
} from "./index";
import { watchBlobStore } from "./healthLog";

const DEFAULT_LIST_LIMIT = 500;
const HTTP_NOT_FOUND = 404;
const HTTP_PARTIAL_CONTENT = 206;

type UploadThingFile = {
  customId: string | null;
  key: string;
  name: string;
  size: number;
  status: string;
  uploadedAt: number;
};

export type UploadThingClient = {
  deleteFiles: (
    keys: string[] | string,
    options?: { keyType?: "customId" | "fileKey" },
  ) => Promise<{ deletedCount: number; success: boolean }>;
  generateSignedURL: (
    key: string,
    options?: { expiresIn?: number },
  ) => Promise<{ ufsUrl: string }>;
  listFiles: (options?: {
    limit?: number;
    offset?: number;
  }) => Promise<{ files: readonly UploadThingFile[]; hasMore: boolean }>;
  uploadFiles: (
    file: UTFile,
    options?: {
      contentDisposition?: "inline" | "attachment";
      acl?: "private" | "public-read";
    },
  ) => Promise<{
    data: null | {
      customId: string | null;
      fileHash: string;
      key: string;
      name: string;
      size: number;
      type: string;
    };
    error: null | { message: string };
  }>;
};

export type UploadThingBlobStoreOptions = {
  access: "infrastructure" | "fixture";
  api?: UploadThingClient;
  /** Explicit ACL; requires UploadThing app ACL overrides to be enabled. */
  acl?: "private" | "public-read";
  label?: string;
  token?: string;
};

const objectFor = (file: UploadThingFile): BlobObject => ({
  key: file.customId ?? file.key,
  lastModified: file.uploadedAt,
  size: file.size,
});

export const uploadThingBlobStore = (
  options: UploadThingBlobStoreOptions,
): BlobStore => {
  requireRaw(options.access);
  const api =
    options.api ??
    (new UTApi({
      defaultKeyType: "customId",
      ...(options.token ? { token: options.token } : {}),
    }) as UploadThingClient);
  function url(value: string) {
    const u = new URL(value);
    if (
      u.protocol !== "https:" ||
      u.username ||
      u.password ||
      u.port ||
      (options.access !== "fixture" && !u.hostname.endsWith(".ufs.sh"))
    )
      throw new BlobError("Invalid file host", "PROVIDER_ERROR");
    return u.href;
  }
  const list = async (listOptions: ListOptions = {}) => {
    const offset = listOptions.cursor ? Number(listOptions.cursor) : 0;
    if (!Number.isSafeInteger(offset) || offset < 0)
      throw new BlobError("invalid UploadThing cursor", "INVALID_KEY");
    const limit = listOptions.limit ?? DEFAULT_LIST_LIMIT;
    const page = await api.listFiles({ limit, offset });
    if (page.hasMore && !page.files.length)
      throw new BlobError("Invalid provider page", "PROVIDER_ERROR");
    const objects = page.files
      .filter(
        (file) =>
          file.status === "Uploaded" &&
          file.customId !== null &&
          file.customId.startsWith(listOptions.prefix ?? ""),
      )
      .map(objectFor);

    return {
      ...(page.hasMore ? { cursor: String(offset + page.files.length) } : {}),
      objects,
      truncated: page.hasMore,
    };
  };
  const head = async (key: string) => {
    validateKey(key);
    let cursor: string | undefined;
    do {
      const page = await list({ cursor, prefix: key });
      const found = page.objects.find((object) => object.key === key);
      if (found) return found;
      cursor = page.cursor;
    } while (cursor);

    return null;
  };

  const store: BlobStore = {
    delete: async (key) => {
      validateKey(key);
      const result = await api.deleteFiles(key, { keyType: "customId" });
      if (!result.success)
        throw new BlobError("UploadThing deletion failed", "PROVIDER_ERROR");
    },
    description: options.label ?? "UploadThing",
    /* A file is fetched through a signed URL, which UploadThing signs
     * without an API call, and a 404 from its file host means there is no
     * such file. Checking first meant listing the whole account's files on
     * every read, slower with every file stored. */
    get: async (key) => {
      validateKey(key);
      const { ufsUrl } = await api.generateSignedURL(key);
      const response = await fetch(url(ufsUrl), { redirect: "error" });
      if (response.status === HTTP_NOT_FOUND) return null;
      if (!response.ok)
        throw new BlobError("UploadThing download failed", "PROVIDER_ERROR", {
          cause: { status: response.status },
        });

      return new Uint8Array(await response.arrayBuffer());
    },
    getStream: async (key, streamOptions) => {
      validateKey(key);
      const { ufsUrl } = await api.generateSignedURL(key);
      const range = streamOptions?.range;
      const response = await fetch(
        url(ufsUrl),
        range
          ? {
              redirect: "error",
              headers: { range: `bytes=${range.start}-${range.end}` },
            }
          : { redirect: "error" },
      );
      if (response.status === HTTP_NOT_FOUND) return null;
      if (!response.ok || !response.body)
        throw new BlobError("UploadThing download failed", "PROVIDER_ERROR", {
          cause: { status: response.status },
        });
      if (range && response.status !== HTTP_PARTIAL_CONTENT)
        throw new BlobError(
          "UploadThing ignored the requested byte range",
          "UNSUPPORTED",
        );

      return range
        ? checkedRange(
            response.body,
            range,
            response.headers.get("Content-Range"),
          )
        : response.body;
    },
    head,
    list,
    presign: async (key, presignOptions = {}) => {
      validateKey(key);
      if (presignOptions.operation === "put")
        throw new BlobError(
          "UploadThing direct uploads use its file-route protocol",
          "UNSUPPORTED",
        );
      const { ufsUrl } = await api.generateSignedURL(key, {
        expiresIn: presignOptions.ttlSeconds,
      });

      return url(ufsUrl);
    },
    put: async (key, body, putOptions: PutOptions = {}) => {
      validateKey(key);
      putOptions.signal?.throwIfAborted();
      const bytes = await collectBody(body, putOptions);
      putOptions.signal?.throwIfAborted();
      if (
        putOptions.maxBytes !== undefined &&
        bytes.byteLength > putOptions.maxBytes
      )
        throw new BlobError(
          "blob exceeds configured byte limit",
          "PROVIDER_ERROR",
        );
      const uploadBody = new ArrayBuffer(bytes.byteLength);
      new Uint8Array(uploadBody).set(bytes);
      const result = await api.uploadFiles(
        new UTFile([uploadBody], key.split("/").at(-1) ?? key, {
          customId: key,
          type: putOptions.contentType,
        }),
        {
          ...(options.acl ? { acl: options.acl } : {}),
          contentDisposition: putOptions.contentDisposition?.startsWith(
            "attachment",
          )
            ? "attachment"
            : "inline",
        },
      );
      if (
        !result.data ||
        result.error ||
        result.data.customId !== key ||
        result.data.size !== bytes.length ||
        !result.data.key
      )
        throw new BlobError(
          result.error?.message === "Invalid token"
            ? "Invalid token"
            : "UploadThing upload failed",
          "PROVIDER_ERROR",
        );

      return {
        contentType: result.data.type,
        etag: result.data.fileHash,
        key,
        size: result.data.size,
      };
    },
  };

  return watchBlobStore(store, "UploadThing");
};
