// shared/client.js
// ------------------------------------------------------------------
// HTTP client helpers for the CambiumDB.
// Wraps k6 http calls with proper headers and error handling.
// ------------------------------------------------------------------

import http from "k6/http";
import encoding from "k6/encoding";
import { check } from "k6";
import { CONFIG, HEADERS_AGENT, HEADERS_READER } from "./config.js";

// --------------- Read operations ---------------

export function readContent(path, apiKey, tags) {
  const url = `${CONFIG.BASE_URL}/v1/objects/${path}`;
  const res = http.get(url, {
    headers: { Authorization: `Bearer ${apiKey}` },
    tags: tags || { operation: "read" },
  });
  return res;
}

export function readBatch(paths, apiKey, tags) {
  const url = `${CONFIG.BASE_URL}/v1/batch/read`;
  const payload = JSON.stringify({ paths, no_cache: false });
  const res = http.post(url, payload, {
    headers: { ...{ Authorization: `Bearer ${apiKey}`, "Content-Type": "application/json" } },
    tags: tags || { operation: "read_batch" },
  });
  return res;
}

// --------------- Write operations ---------------

export function writeContent(path, content, apiKey, opts, tags) {
  opts = opts || {};
  const url = `${CONFIG.BASE_URL}/v1/objects/${path}`;
  const headers = {
    Authorization: `Bearer ${apiKey}`,
    "Content-Type": opts.contentType || "text/markdown",
  };
  if (opts.ttl) headers["X-TTL"] = String(opts.ttl);
  if (opts.maxSize) headers["X-Max-Size"] = String(opts.maxSize);
  if (opts.writeMode) headers["X-Write-Mode"] = opts.writeMode;
  if (opts.ifVersion) headers["X-If-Version"] = String(opts.ifVersion);

  const res = http.put(url, content, {
    headers,
    tags: tags || { operation: "write" },
  });
  return res;
}

export function writeBatch(writes, apiKey, tags) {
  const url = `${CONFIG.BASE_URL}/v1/batch/write`;
  const payload = JSON.stringify({ writes });
  const res = http.post(url, payload, {
    headers: { ...{ Authorization: `Bearer ${apiKey}`, "Content-Type": "application/json" } },
    tags: tags || { operation: "write_batch" },
  });
  return res;
}

// --------------- Cache management ---------------

export function invalidate(paths, apiKey, tags) {
  const url = `${CONFIG.BASE_URL}/v1/cache/invalidate`;
  const payload = JSON.stringify({ paths });
  const res = http.post(url, payload, {
    headers: { ...{ Authorization: `Bearer ${apiKey}`, "Content-Type": "application/json" } },
    tags: tags || { operation: "invalidate" },
  });
  return res;
}

export function warmCache(paths, apiKey, tags) {
  const url = `${CONFIG.BASE_URL}/v1/cache/warm`;
  const payload = JSON.stringify({ paths });
  const res = http.post(url, payload, {
    headers: { ...{ Authorization: `Bearer ${apiKey}`, "Content-Type": "application/json" } },
    tags: tags || { operation: "warm" },
  });
  return res;
}

// --------------- Health ---------------

export function healthCheck() {
  const url = `${CONFIG.BASE_URL}/health`;
  return http.get(url, { tags: { operation: "health" } });
}

// --------------- Assertions ---------------

export function checkRead(res, description) {
  return check(res, {
    [`${description}: status 200`]: (r) => r.status === 200,
    [`${description}: has version header`]: (r) =>
      r.headers["X-Version"] !== undefined,
    [`${description}: has content`]: (r) => r.body && r.body.length > 0,
  });
}

export function checkBatchRead(res, expectedCount, description) {
  return check(res, {
    [`${description}: status 200`]: (r) => r.status === 200,
    [`${description}: valid JSON`]: (r) => {
      try {
        JSON.parse(r.body);
        return true;
      } catch (e) {
        return false;
      }
    },
    [`${description}: correct object count`]: (r) => {
      try {
        const data = JSON.parse(r.body);
        return data.objects && data.objects.length === expectedCount;
      } catch (e) {
        return false;
      }
    },
  });
}

export function checkWrite(res, description) {
  return check(res, {
    [`${description}: status 200`]: (r) => r.status === 200,
    [`${description}: has version`]: (r) => {
      try {
        const data = JSON.parse(r.body);
        return data.version !== undefined && data.version > 0;
      } catch (e) {
        return false;
      }
    },
  });
}
