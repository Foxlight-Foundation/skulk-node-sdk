/**
 * Minimal runnable Skulk App Server in Node.js (zero external npm dependencies).
 *
 * Demonstrates a classical client-server web application running as a
 * first-class non-inference node on the Skulk fabric:
 *  - Advertises a launchable web UI (`appSurface`) in the Skulk Dashboard
 *  - Hosts a schema-validated JS capability (`app.greet@1.0.0`) over Zenoh PROVIDER_RPC
 *  - Exposes an OpenAI-compatible cluster LLM bridge via `node.localOpenAiBaseUrl()`
 *  - Supports embedded mode (default, production) or `--dev-sidecar` mode via `SKULK_SIDECAR_URL`
 */

import http from "node:http";
import { SkulkNode } from "../../bindings/node/index.mjs";

const PORT = Number(process.env.PORT ?? 3000);
const HOST = process.env.HOST ?? "127.0.0.1";
const SIDECAR_URL = process.env.SKULK_SIDECAR_URL;

const node = await SkulkNode.start(
  SIDECAR_URL
    ? { mode: "sidecar", sidecarUrl: SIDECAR_URL }
    : {
        namespace: process.env.SKULK_LIBP2P_NAMESPACE || undefined,
        openaiProxy: true,
        appSurface: {
          appId: "examples.node-app-server",
          title: "Skulk Node App Server",
          host: HOST,
          port: PORT,
          path: "/",
        },
      }
);

let greetingRev = null;
if (!SIDECAR_URL) {
  greetingRev = await node.registerCapability(
    {
      id: "app.greet",
      version: "1.0.0",
      title: "App Server Greeter",
      description: "Greets a caller from the Node.js App Server with caller context.",
      input_schema: {
        type: "object",
        properties: { name: { type: "string" } },
        required: ["name"],
        additionalProperties: false,
      },
      output_schema: {
        type: "object",
        properties: {
          greeting: { type: "string" },
          served_by: { type: "string" },
          subject: { type: "string" },
        },
        required: ["greeting", "served_by"],
      },
    },
    async (call) => ({
      greeting: `Hello, ${call.payload.name}!`,
      served_by: node.nodeId(),
      subject: call.caller_context?.subject_id ?? "anonymous",
    })
  );
}

const html = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <title>Skulk Node App Server</title>
  <style>
    body { font-family: system-ui, sans-serif; max-width: 720px; margin: 2rem auto; padding: 0 1rem; }
    pre { background: #111; color: #eee; padding: 1rem; border-radius: 8px; overflow-x: auto; }
  </style>
</head>
<body>
  <h1>Skulk Node App Server</h1>
  <p>Running as a first-class non-inference App Node on the Skulk fabric.</p>
  <pre id="info">Loading...</pre>
  <script>
    fetch("/api/info").then(r => r.json()).then(d => {
      document.getElementById("info").textContent = JSON.stringify(d, null, 2);
    });
  </script>
</body>
</html>`;

const server = http.createServer(async (req, res) => {
  try {
    if (req.method === "GET" && req.url === "/") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      res.end(html);
      return;
    }

    if (req.method === "GET" && req.url === "/api/info") {
      const peers = await node.peers();
      const body = {
        node_id: node.nodeId(),
        local_openai_base_url: node.localOpenAiBaseUrl(),
        zenoh_peers: await node.zenohPeerCount(),
        discovered_peers: peers.length,
        hosted_capability: greetingRev ? `app.greet@1.0.0 (${greetingRev})` : null,
      };
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(body));
      return;
    }

    if (req.method === "GET" && req.url === "/api/models") {
      const models = await node.listModels();
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(models));
      return;
    }

    if (req.method === "POST" && req.url === "/api/chat") {
      const chunks = [];
      for await (const chunk of req) {
        chunks.push(chunk);
      }
      const body = JSON.parse(Buffer.concat(chunks).toString("utf8"));
      const reply = await node.chatCompletions(body);
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify(reply));
      return;
    }

    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "not_found" }));
  } catch (err) {
    res.writeHead(500, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: err instanceof Error ? err.message : String(err) }));
  }
});

server.listen(PORT, HOST, () => {
  console.log(`Skulk Node App Server listening on http://${HOST}:${PORT}`);
  console.log(`  Fabric NodeId:      ${node.nodeId()}`);
  console.log(`  OpenAI Proxy Base:  ${node.localOpenAiBaseUrl() ?? "(disabled)"}`);
  if (greetingRev) {
    console.log(`  Hosted Capability:  app.greet@1.0.0 (rev ${greetingRev})`);
  }
});

async function shutdown() {
  server.close();
  await node.shutdown();
  process.exit(0);
}

process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);
