// shared/data.js
// ------------------------------------------------------------------
// Data generators for realistic test payloads.
// ------------------------------------------------------------------

import encoding from "k6/encoding";
import { CONFIG } from "./config.js";

// --------------- Zipfian distribution ---------------
// Simulates power-law access patterns: top 5% of documents get ~50% of reads.
// Uses the rejection method for simplicity.

export function zipfianDocId(n, skew) {
  n = n || CONFIG.NUM_DOCS;
  skew = skew || 1.2;
  const bottom = 0;
  const top = n - 1;
  const mid = (top - bottom) / 2;
  const harmonic = harmonicNumber(n, skew);
  const uniform = Math.random();
  let cumulative = 0;
  for (let i = 1; i <= n; i++) {
    cumulative += 1.0 / Math.pow(i, skew) / harmonic;
    if (cumulative >= uniform) {
      return `doc_${String(i).padStart(6, "0")}`;
    }
  }
  return `doc_${String(n).padStart(6, "0")}`;
}

function harmonicNumber(n, skew) {
  let sum = 0;
  for (let i = 1; i <= n; i++) {
    sum += 1.0 / Math.pow(i, skew);
  }
  return sum;
}

// Faster approximation: precompute CDF for a fixed N, sample via binary search.
// Use this if zipfianDocId is too slow in hot loops.
let _cdf = null;
let _cdfN = 0;

export function fastZipfianDocId(n, skew) {
  n = n || CONFIG.NUM_DOCS;
  skew = skew || 1.2;

  if (_cdf === null || _cdfN !== n) {
    _cdf = new Float64Array(n);
    const harmonic = harmonicNumber(n, skew);
    _cdf[0] = 1.0 / Math.pow(1, skew) / harmonic;
    for (let i = 1; i < n; i++) {
      _cdf[i] = _cdf[i - 1] + 1.0 / Math.pow(i + 1, skew) / harmonic;
    }
    _cdfN = n;
  }

  const u = Math.random();
  let lo = 0,
    hi = n - 1;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (_cdf[mid] < u) lo = mid + 1;
    else hi = mid;
  }
  return `doc_${String(lo + 1).padStart(6, "0")}`;
}

// --------------- Content generators ---------------

export function generateMarkdown(sizeBytes) {
  sizeBytes = sizeBytes || 4096;
  const lines = [];
  let currentSize = 0;
  const sampleLines = [
    "# Agent Memory\n",
    "\n## Conversation Summary\n",
    "The user is planning a three-city trip and asked for train connections between each leg. ",
    "Key points discussed: budget limits, preferred departure times, luggage constraints. ",
    "User preference: window seats, no overnight connections, total budget under $600. ",
    "\n## Action Items\n",
    "- Compare fares for leg 2 (item_001234)\n",
    "- Check seat availability for the Friday departure\n",
    "- Draft a day-by-day itinerary\n",
    "\n## Context Notes\n",
    "User prefers concise answers with tables over long prose. ",
    "Has asked to revisit the hotel shortlist after fares are confirmed. ",
    "Deadline: bookings should be finalized within two weeks. ",
    "\n## User Profile\n",
    "Travels with one companion. Uses metric units. ",
  ];


  while (currentSize < sizeBytes) {
    const line = sampleLines[lines.length % sampleLines.length];
    lines.push(line);
    currentSize += line.length;
  }
  return lines.join("").substring(0, sizeBytes);
}

export function generateDocumentJson(docId) {
  const pick = (xs) => xs[Math.floor(Math.random() * xs.length)];
  const doc = {
    id: docId,
    title: `${pick(["Alpha", "Bravo", "Delta", "Echo", "Kilo"])} catalog item`,
    category: pick(["tools", "books", "garden", "kitchen", "outdoor"]),
    status: "active",
    price_cents: Math.floor(500 + Math.random() * 50000),
    rating: Math.round((1 + Math.random() * 4) * 10) / 10,
    updated_days_ago: Math.floor(Math.random() * 90),
    description:
      "Synthetic document used for load testing. Representative of a medium-sized JSON record that is read far more often than it is written.",
    tags: ["synthetic", "load-test", pick(["new", "sale", "popular"])],
    images: Array.from({ length: 8 }, (_, i) => ({
      url: `https://images.example.com/${docId}/${i}.jpg`,
      caption: `Image ${i + 1}`,
    })),
    history: Array.from({ length: 5 }, (_, i) => ({
      version: 5 - i,
      changed_fields: [pick(["price_cents", "status", "title", "tags"])],
    })),
  };

  // Pad to approximate target size
  const json = JSON.stringify(doc);
  if (json.length < CONFIG.DOC_SIZE_BYTES) {
    doc._padding = "x".repeat(CONFIG.DOC_SIZE_BYTES - json.length);
  }
  return JSON.stringify(doc);
}

// --------------- Path generators ---------------

export function agentReadPaths(userId, sessionId) {
  return CONFIG.AGENT_FILES.map(
    (f) => `agents/${userId}/${sessionId}/${f}`
  );
}

export function agentWritePayloads(userId, sessionId) {
  return CONFIG.AGENT_WRITE_FILES.map((f) => ({
    path: `agents/${userId}/${sessionId}/${f}`,
    content: encoding.b64encode(generateMarkdown(4096)),
    content_type: "text/markdown",
    ttl_seconds: 3600,
    write_mode: "write-behind",
  }));
}

export function randomUserId() {
  const id = Math.floor(Math.random() * CONFIG.NUM_USERS);
  return `user_${String(id).padStart(6, "0")}`;
}

export function randomSessionId() {
  // Unique per VU iteration to simulate fresh sessions
  return `sess_${Date.now()}_${Math.floor(Math.random() * 100000)}`;
}
