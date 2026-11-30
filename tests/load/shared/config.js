// shared/config.js
// ------------------------------------------------------------------
// Central configuration for all load test scenarios.
// Override via environment variables when running k6:
//
//   k6 run -e BASE_URL=http://localhost:8080 \
//          -e API_KEY_AGENT=xxx \
//          scenarios/01_grpc_agent_workload.js
// ------------------------------------------------------------------

export const CONFIG = {
  // Service endpoints
  BASE_URL: __ENV.BASE_URL || "http://cambiumdb.cambiumdb-dev:8080",
  API_KEY_AGENT: __ENV.API_KEY_AGENT || "test-agent-key",
  API_KEY_READER: __ENV.API_KEY_READER || "test-reader-key",

  // Data generation
  NUM_DOCS: parseInt(__ENV.NUM_DOCS || "10000"),
  NUM_USERS: parseInt(__ENV.NUM_USERS || "500"),
  DOC_SIZE_BYTES: parseInt(__ENV.DOC_SIZE_BYTES || "20000"), // ~20KB

  // Agent behavior
  TURNS_PER_SESSION: parseInt(__ENV.TURNS_PER_SESSION || "8"),
  AGENT_FILES: ["MEMORY.md", "USER.md", "CONTEXT.md"],
  AGENT_WRITE_FILES: ["MEMORY.md", "CONTEXT.md"],

  // Thresholds (these define pass/fail for the load test)
  HTTP_READ_P50_MS: 8,
  HTTP_READ_P99_MS: 25,
  GRPC_READ_P50_MS: 3,
  GRPC_READ_P99_MS: 10,
  WRITE_BEHIND_P50_MS: 2,
};

export const HEADERS_AGENT = {
  Authorization: `Bearer ${CONFIG.API_KEY_AGENT}`,
  "Content-Type": "application/json",
};

export const HEADERS_READER = {
  Authorization: `Bearer ${CONFIG.API_KEY_READER}`,
  "Content-Type": "application/json",
};
