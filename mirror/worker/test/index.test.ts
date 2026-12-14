import { describe, expect, it } from "vitest";

import worker from "../src/index";

const KEY = "oecd/file.parquet";
const CONTENT = "0123456789";
const UPLOADED = new Date("2026-12-01T10:00:00.250Z");
const LAST_MODIFIED = "Tue, 01 Dec 2026 10:00:00 GMT";

type Stored = { etag: string; content: string; uploaded: Date };

/** In-memory R2 double: `head` describes the stored object, `get` honours range and etagMatches. */
function makeBucket(initial: Stored, onGet?: () => void) {
  const state = { current: initial };
  const describe = (stored: Stored) => ({
    key: KEY,
    size: stored.content.length,
    etag: stored.etag,
    httpEtag: `"${stored.etag}"`,
    uploaded: stored.uploaded,
    writeHttpMetadata: (headers: Headers) => headers.set("content-type", "application/octet-stream"),
  });
  const bucket = {
    head: async (key: string) => (key === KEY ? describe(state.current) : null),
    get: async (
      key: string,
      options: { range?: { offset: number; length: number }; onlyIf?: { etagMatches: string } },
    ) => {
      onGet?.();
      if (key !== KEY) return null;
      const stored = state.current;
      if (options.onlyIf && options.onlyIf.etagMatches !== stored.etag) return describe(stored);
      const { offset = 0, length = stored.content.length } = options.range ?? {};
      const bytes = new TextEncoder().encode(stored.content.slice(offset, offset + length));
      return {
        ...describe(stored),
        body: new Response(bytes).body,
      };
    },
  };
  return { bucket, state };
}

async function call(
  bucket: unknown,
  init: { method?: string; headers?: Record<string, string> } = {},
): Promise<Response> {
  const limiter = { limit: async () => ({ success: true }) };
  const env = { BUCKET: bucket, FILES: limiter, OTHER: limiter };
  const request = new Request(`https://bulk.test/${KEY}`, init);
  // The double implements only the R2 methods the Worker calls.
  return worker.fetch(request as never, env as never);
}

const fresh = (): Stored => ({ etag: "v1", content: CONTENT, uploaded: UPLOADED });

describe("If-Range", () => {
  it("serves a 206 when the strong ETag still matches", async () => {
    const { bucket } = makeBucket(fresh());
    const res = await call(bucket, { headers: { range: "bytes=2-4", "if-range": '"v1"' } });
    expect(res.status).toBe(206);
    expect(await res.text()).toBe("234");
    expect(res.headers.get("content-range")).toBe("bytes 2-4/10");
  });

  it("sends the whole current object when the ETag differs", async () => {
    const { bucket } = makeBucket({ ...fresh(), etag: "v2", content: "abcdefghijkl" });
    const res = await call(bucket, { headers: { range: "bytes=2-4", "if-range": '"v1"' } });
    expect(res.status).toBe(200);
    expect(await res.text()).toBe("abcdefghijkl");
    expect(res.headers.get("content-range")).toBeNull();
    expect(res.headers.get("content-length")).toBe("12");
    expect(res.headers.get("etag")).toBe('"v2"');
  });

  it("never matches a weak ETag", async () => {
    const { bucket } = makeBucket(fresh());
    const res = await call(bucket, { headers: { range: "bytes=2-4", "if-range": 'W/"v1"' } });
    expect(res.status).toBe(200);
    expect(res.headers.get("content-length")).toBe("10");
  });

  it("matches a date equal to Last-Modified and rejects any other", async () => {
    const { bucket } = makeBucket(fresh());
    const same = await call(bucket, { headers: { range: "bytes=2-4", "if-range": LAST_MODIFIED } });
    expect(same.headers.get("last-modified")).toBe(LAST_MODIFIED);
    expect(same.status).toBe(206);

    const other = await call(bucket, {
      headers: { range: "bytes=2-4", "if-range": "Mon, 30 Nov 2026 10:00:00 GMT" },
    });
    expect(other.status).toBe(200);
  });

  it("ignores an unparsable validator", async () => {
    const { bucket } = makeBucket(fresh());
    const res = await call(bucket, { headers: { range: "bytes=2-4", "if-range": "garbage" } });
    expect(res.status).toBe(200);
  });
});

describe("If-Match", () => {
  it("returns 412 when the strong ETag differs", async () => {
    const { bucket } = makeBucket({ ...fresh(), etag: "v2" });
    const res = await call(bucket, { headers: { range: "bytes=2-4", "if-match": '"v1"' } });
    expect(res.status).toBe(412);
  });

  it("uses strong comparison, so a weak tag fails", async () => {
    const { bucket } = makeBucket(fresh());
    expect((await call(bucket, { headers: { "if-match": 'W/"v1"' } })).status).toBe(412);
    expect((await call(bucket, { headers: { "if-match": '"v1"' } })).status).toBe(200);
    expect((await call(bucket, { headers: { "if-match": "*" } })).status).toBe(200);
  });
});

describe("HEAD with Range", () => {
  it("answers like GET with 206 headers and no body", async () => {
    const { bucket } = makeBucket(fresh());
    const res = await call(bucket, { method: "HEAD", headers: { range: "bytes=2-4" } });
    expect(res.status).toBe(206);
    expect(res.headers.get("content-range")).toBe("bytes 2-4/10");
    expect(res.headers.get("content-length")).toBe("3");
    expect(await res.text()).toBe("");
  });

  it("answers an unsatisfiable range with 416, Content-Range and no body", async () => {
    const { bucket } = makeBucket(fresh());
    const res = await call(bucket, { method: "HEAD", headers: { range: "bytes=50-60" } });
    expect(res.status).toBe(416);
    expect(res.headers.get("content-range")).toBe("bytes */10");
    expect(await res.text()).toBe("");
  });

  it("describes the same object version as GET for ETag and Last-Modified", async () => {
    const { bucket } = makeBucket(fresh());
    const res = await call(bucket, { method: "GET", headers: { range: "bytes=50-60" } });
    expect(res.status).toBe(416);
    expect(res.headers.get("etag")).toBe('"v1"');
    expect(res.headers.get("last-modified")).toBe(LAST_MODIFIED);
  });
});

describe("object version consistency", () => {
  it("returns 503 when the object changes between head and get", async () => {
    const { bucket, state } = makeBucket(fresh(), () => {
      state.current = { ...state.current, etag: "v2" };
    });
    const res = await call(bucket, { headers: { range: "bytes=2-4" } });
    expect(res.status).toBe(503);
  });
});
