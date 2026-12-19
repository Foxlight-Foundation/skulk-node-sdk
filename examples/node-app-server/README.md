# Node.js App Server Example

A zero-dependency Node.js HTTP server that joins a Skulk cluster as a first-class non-inference App Node:

- Advertises a launchable Dashboard surface (`examples.node-app-server`)
- Hosts a schema-validated JS capability (`app.greet@1.0.0`) over mutual-TLS Zenoh `PROVIDER_RPC`
- Exposes a loopback OpenAI-compatible proxy (`node.localOpenAiBaseUrl()`) for calling cluster LLMs

## Run (Embedded Mode — Production)

```bash
cargo build -p skulk-node-napi
cp target/debug/libskulk_node_napi.dylib bindings/node/skulk_node_napi.node  # .so on Linux
node examples/node-app-server/server.mjs
```

Open `http://127.0.0.1:3000/` or curl `http://127.0.0.1:3000/api/info`.

## Run (Dev Sidecar Mode — Hot Reload)

```bash
# Terminal 1: keep one stable PeerId running
cargo run -p skulk-capnode -- --openai-proxy --dev-sidecar --dev-sidecar-port 54321

# Terminal 2: restart the app server as often as you want
SKULK_SIDECAR_URL=http://127.0.0.1:54321 node --watch examples/node-app-server/server.mjs
```
