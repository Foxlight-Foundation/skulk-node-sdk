# Python App Server Example

A stdlib-only Python (`>= 3.13`) asyncio HTTP server — **zero MLX, PyTorch, or FastAPI dependencies** — that joins a Skulk cluster as a first-class non-inference App Node:

- Advertises a launchable Dashboard surface (`examples.python-app-server`)
- Hosts a schema-validated async capability (`py.greet@1.0.0`) over mutual-TLS Zenoh `PROVIDER_RPC`
- Exposes `/api/info`, `/api/models`, and `/api/chat` via `node.local_openai_base_url`

## Run (Embedded Mode — Production)

```bash
PY=$(which python3)  # Python 3.13+
PYO3_PYTHON="$PY" cargo build -p skulk-node-py --features extension-module
cp target/debug/lib_skulk_node_sdk.dylib bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so  # .so on Linux
"$PY" examples/python-app-server/server.py
```

Open `http://127.0.0.1:8000/` or curl `http://127.0.0.1:8000/api/info`.

## Run (Dev Sidecar Mode — Hot Reload)

```bash
# Terminal 1: keep one stable PeerId running
cargo run -p skulk-capnode -- --openai-proxy --dev-sidecar --dev-sidecar-port 54321

# Terminal 2: restart your Python server as often as you want
SKULK_SIDECAR_URL=http://127.0.0.1:54321 "$PY" examples/python-app-server/server.py
```
