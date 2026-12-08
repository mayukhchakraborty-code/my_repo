export default {
  environment: "test",         // switched from stage; test support may be partial
  sources: {
    localDomains: [
      // Shared-widgets domain (widgets-only: no tool server, so no openApiUrl/baseUrl).
      // NOTE: the guide's top-level `widgets:` key is rejected by zap-cli >= 0.25; widgets are
      // attached as a local domain instead.
      { path: "../zap-widgets/zap" },
      // Marine engineering reference knowledge (ambient, no tool server).
      { path: "./zap" },
      // Snowflake (read-only) tool server. REQUIRES `npm start` running in my-tools/snowflake-server
      // (port 9001) BEFORE `zap serve`, because zap fetches its openapi.json at startup.
      // If you are not using Snowflake, comment this line out again.
      { path: "./snowflake/zap", openApiUrl: "http://localhost:9001/openapi.json", baseUrl: "http://localhost:9001" },
      // Add local tool servers here once you build one, e.g.:
      // { path: "./zap", openApiUrl: "http://localhost:9001/openapi.json", baseUrl: "http://localhost:9001" },
    ],
  },
};
