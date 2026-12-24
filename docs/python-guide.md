# Python App Servers & Agents (`skulk-node-sdk`)

The Python binding (`bindings/python`) exposes the exact same Rust libp2p + mutual-TLS Zenoh fabric runtime and `skulk-capability-kernel` validator as a thin PyO3 extension — with **zero** third-party Python dependencies (`dependencies = []`, no MLX, no PyTorch, no FastAPI required).

---

## 1. Building the Native Extension (or Wheel)

Requires **Rust 1.94+** and **Python 3.13+**:

```bash
PY=$(which python3)  # or: PY=$(uv python find 3.13)

# Fast local development build
PYO3_PYTHON="$PY" cargo build -p skulk-node-py --features extension-module

# macOS
cp target/debug/lib_skulk_node_sdk.dylib \
  bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so

# Linux
cp target/debug/lib_skulk_node_sdk.so \
  bindings/python/python/skulk_node_sdk/_skulk_node_sdk.so
```

### Building a Distributable Wheel with `maturin`

```bash
cd bindings/python
uv run --with maturin maturin build --release
```

---

## 2. Quickstart (`async with SkulkNode.start(...)`)

`SkulkNode` implements Python's async context manager protocol so Zenoh/libp2p sockets and Python handler callbacks are always released cleanly on exit:

```python
import asyncio
from skulk_node_sdk import SkulkNode


async def main() -> None:
    async with await SkulkNode.start(
        openai_proxy=True,
        app_surface={
            "app_id": "acme.py-agent",
            "title": "Python Research Agent",
            "host": "127.0.0.1",
            "port": 8000,
            "path": "/",
        },
    ) as node:
        print("NodeId:", node.node_id)
        print("OpenAI Proxy:", node.local_openai_base_url)

        async def summarize(call: dict) -> dict:
            text = call["payload"]["text"]
            subject = (call.get("caller_context") or {}).get("subject_id", "anonymous")
            return {"word_count": len(text.split()), "subject": subject}

        rev = await node.register_capability(
            {
                "id": "text.word_count",
                "version": "1.0.0",
                "title": "Word Counter",
                "description": "Counts words in input text.",
                "input_schema": {
                    "type": "object",
                    "properties": {"text": {"type": "string"}},
                    "required": ["text"],
                    "additionalProperties": False,
                },
                "output_schema": {
                    "type": "object",
                    "properties": {
                        "word_count": {"type": "integer"},
                        "subject": {"type": "string"},
                    },
                    "required": ["word_count"],
                },
            },
            summarize,
        )
        print("Registered revision:", rev)
        await asyncio.Event().wait()


asyncio.run(main())
```

Both `async def` and plain synchronous `def` / `lambda` handlers are accepted by `register_capability()`.

---

## 3. FastAPI / `uvicorn --reload` Integration

For production, embed `SkulkNode` in FastAPI's `lifespan` hook. For local `uvicorn --reload` development, run `skulk-capnode --openai-proxy --dev-sidecar --dev-sidecar-port 54321` once and set `SKULK_SIDECAR_URL=http://127.0.0.1:54321`:

```python
import os
from contextlib import asynccontextmanager
from fastapi import FastAPI
from skulk_node_sdk import SkulkNode


@asynccontextmanager
async def lifespan(app: FastAPI):
    sidecar = os.environ.get("SKULK_SIDECAR_URL")
    if sidecar:
        node = await SkulkNode.start(mode="sidecar", sidecar_url=sidecar)
    else:
        node = await SkulkNode.start(
            openai_proxy=True,
            app_surface={
                "app_id": "acme.fastapi-app",
                "title": "FastAPI App",
                "host": "127.0.0.1",
                "port": 8000,
                "path": "/",
            },
        )
    app.state.skulk = node
    try:
        yield
    finally:
        await node.shutdown()


app = FastAPI(lifespan=lifespan)


@app.get("/api/info")
async def info():
    node: SkulkNode = app.state.skulk
    return {
        "node_id": node.node_id,
        "local_openai_base_url": node.local_openai_base_url,
        "zenoh_peers": await node.zenoh_peer_count(),
    }
```

---

## 4. Using the Official Python `openai` Client

Point `openai.AsyncOpenAI` at `node.local_openai_base_url`:

```python
from openai import AsyncOpenAI

client = AsyncOpenAI(
    base_url=node.local_openai_base_url,
    api_key="skulk",
)
resp = await client.chat.completions.create(
    model="your-mounted-model-id",
    messages=[{"role": "user", "content": "Hello from Python!"}],
)
```

Or use the built-in zero-dependency helpers:
- `await node.list_models()`
- `await node.chat_completions({...})`
- `await node.embeddings({...})`

---

## 5. Calling Remote Capabilities

```python
from skulk_node_sdk import descriptor_revision

descs = await node.describe_peer(target_node_id)
echo_desc = next((d for d in descs if d["id"] == "echo" and d["version"] == "1.0.0"), None)
if echo_desc is None:
    raise RuntimeError("peer does not expose echo@1.0.0")

res = await node.call_capability(
    target_node=target_node_id,
    capability_id="echo",
    version="1.0.0",
    descriptor_revision=descriptor_revision(echo_desc),
    payload={"text": "hello"},
    timeout_seconds=15.0,
    caller_context={"app_id": "acme.py-agent", "subject_id": "user-7"},
)
if not res["ok"]:
    raise RuntimeError(res["error"])
print(res["result"])
```

---

## 6. Streaming Binary Capabilities (`PROVIDER_DATA`)

Use `register_stream_capability` and `open_stream` for `server_streaming`, `client_streaming`, and `bidirectional` capabilities with native Python `bytes` (zero base64 overhead, up to 1 MiB per frame):

```python
# Provider side
async def handle_audio_echo(ctx) -> dict:
    total = 0
    async for frame in ctx.inputs():
        if frame["kind"] == "chunk" and frame["media"] and frame["media"]["kind"] == "inline":
            raw: bytes = frame["media"]["data"]
            total += len(raw)
            await ctx.send_chunk(
                payload={"echoed": len(raw)},
                media={
                    "media_type": frame["media"]["media_type"],
                    "data": raw,
                    "codec": frame["media"]["codec"],
                    "sample_rate": frame["media"]["sample_rate"],
                    "channels": frame["media"]["channels"],
                },
            )
        elif frame["kind"] == "completed":
            break
    return {"total_bytes": total}

stream_rev = await node.register_stream_capability(
    {
        "id": "audio.echo",
        "version": "1.0.0",
        "title": "Bidirectional Audio Echo",
        "description": "Echoes raw binary PCM frames over Zenoh PROVIDER_DATA.",
        "io_mode": "bidirectional",
        "input_schema": {"type": "object"},
        "input_chunk_schema": {"type": "object"},
        "output_chunk_schema": {"type": "object"},
    },
    handle_audio_echo,
)

# Caller side
stream = await caller.open_stream(
    target_node=provider_node_id,
    capability_id="audio.echo",
    version="1.0.0",
    descriptor_revision=stream_rev,
    payload={},
)
await stream.send_chunk(
    media={"media_type": "audio/pcm", "data": b"\x01\x02\x03\x04", "sample_rate": 24000, "channels": 1}
)
await stream.complete()

async for frame in stream:
    if frame["kind"] == "chunk" and frame["media"] and frame["media"]["kind"] == "inline":
        print("Received bytes:", len(frame["media"]["data"]))
    elif frame["kind"] == "completed":
        print("Final summary:", frame["payload"])
        break
```

---

## 7. Complete Runnable Example

See [`examples/python-app-server/server.py`](../examples/python-app-server/server.py) for a complete stdlib-only Python App Server you can run immediately.
