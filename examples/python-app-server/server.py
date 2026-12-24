"""Minimal runnable Skulk App Server in Python (stdlib only, zero MLX/Torch/FastAPI deps).

Demonstrates a Python asyncio server joining the Skulk fabric as a first-class
non-inference App Node:
 - Advertises a launchable Dashboard surface (`app_surface`)
 - Hosts a schema-validated async capability (`py.greet@1.0.0`) over Zenoh PROVIDER_RPC
 - Exposes a loopback OpenAI-compatible cluster LLM proxy (`node.local_openai_base_url`)
 - Supports embedded mode (default) or `--dev-sidecar` via `SKULK_SIDECAR_URL`
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "bindings/python/python"))

from skulk_node_sdk import SkulkNode  # noqa: E402

HOST = os.environ.get("HOST", "127.0.0.1")
PORT = int(os.environ.get("PORT", "8000"))
SIDECAR_URL = os.environ.get("SKULK_SIDECAR_URL")


async def handle_http(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    node: SkulkNode,
    greeting_rev: str | None,
) -> None:
    try:
        request_line = await reader.readline()
        if not request_line:
            return
        parts = request_line.decode("utf-8", errors="replace").strip().split(" ")
        if len(parts) < 2:
            return
        method, path = parts[0], parts[1]

        # Drain headers
        content_length = 0
        while True:
            header_line = await reader.readline()
            if not header_line or header_line == b"\r\n":
                break
            text = header_line.decode("utf-8", errors="replace")
            if text.lower().startswith("content-length:"):
                content_length = int(text.split(":", 1)[1].strip())

        body_bytes = await reader.readexactly(content_length) if content_length > 0 else b""

        if method == "GET" and path == "/":
            payload = (
                "<!doctype html><html><body>"
                "<h1>Skulk Python App Server</h1>"
                "<p>Running as a thin non-inference Python App Node on the Skulk fabric.</p>"
                "<pre id='info'>Loading...</pre>"
                "<script>fetch('/api/info').then(r=>r.json()).then(d=>{"
                "document.getElementById('info').textContent=JSON.stringify(d,null,2);"
                "});</script></body></html>"
            ).encode("utf-8")
            content_type = "text/html; charset=utf-8"
            status = "200 OK"
        elif method == "GET" and path == "/api/info":
            peers = await node.peers()
            payload = json.dumps(
                {
                    "node_id": node.node_id,
                    "local_openai_base_url": node.local_openai_base_url,
                    "zenoh_peers": await node.zenoh_peer_count(),
                    "discovered_peers": len(peers),
                    "hosted_capability": f"py.greet@1.0.0 ({greeting_rev})" if greeting_rev else None,
                }
            ).encode("utf-8")
            content_type = "application/json"
            status = "200 OK"
        elif method == "GET" and path == "/api/models":
            models = await node.list_models()
            payload = json.dumps(models).encode("utf-8")
            content_type = "application/json"
            status = "200 OK"
        elif method == "POST" and path == "/api/chat":
            req_body = json.loads(body_bytes.decode("utf-8"))
            reply = await node.chat_completions(req_body)
            payload = json.dumps(reply).encode("utf-8")
            content_type = "application/json"
            status = "200 OK"
        else:
            payload = json.dumps({"error": "not_found"}).encode("utf-8")
            content_type = "application/json"
            status = "404 Not Found"

        response = (
            f"HTTP/1.1 {status}\r\n"
            f"Content-Type: {content_type}\r\n"
            f"Content-Length: {len(payload)}\r\n"
            f"Connection: close\r\n\r\n"
        ).encode("utf-8") + payload
        writer.write(response)
        await writer.drain()
    except Exception as exc:  # noqa: BLE001
        err_payload = json.dumps({"error": str(exc)}).encode("utf-8")
        writer.write(
            f"HTTP/1.1 500 Internal Server Error\r\n"
            f"Content-Type: application/json\r\n"
            f"Content-Length: {len(err_payload)}\r\n"
            f"Connection: close\r\n\r\n".encode("utf-8")
            + err_payload
        )
        await writer.drain()
    finally:
        writer.close()
        await writer.wait_closed()


async def main() -> None:
    if SIDECAR_URL:
        node = await SkulkNode.start(mode="sidecar", sidecar_url=SIDECAR_URL)
    else:
        node = await SkulkNode.start(
            namespace=os.environ.get("SKULK_LIBP2P_NAMESPACE") or None,
            openai_proxy=True,
            app_surface={
                "app_id": "examples.python-app-server",
                "title": "Skulk Python App Server",
                "host": HOST,
                "port": PORT,
                "path": "/",
            },
        )

    greeting_rev: str | None = None
    try:
        if not SIDECAR_URL:
            async def handle_greet(call: dict) -> dict:
                ctx = call.get("caller_context") or {}
                return {
                    "greeting": f"Hello, {call['payload']['name']} from Python!",
                    "served_by": node.node_id,
                    "subject": ctx.get("subject_id", "anonymous"),
                }

            greeting_rev = await node.register_capability(
                {
                    "id": "py.greet",
                    "version": "1.0.0",
                    "title": "Python App Server Greeter",
                    "description": "Greets a caller from the Python App Server.",
                    "input_schema": {
                        "type": "object",
                        "properties": {"name": {"type": "string"}},
                        "required": ["name"],
                        "additionalProperties": False,
                    },
                    "output_schema": {
                        "type": "object",
                        "properties": {
                            "greeting": {"type": "string"},
                            "served_by": {"type": "string"},
                            "subject": {"type": "string"},
                        },
                        "required": ["greeting", "served_by"],
                    },
                },
                handle_greet,
            )

        server = await asyncio.start_server(
            lambda r, w: handle_http(r, w, node, greeting_rev),
            HOST,
            PORT,
        )
        print(f"Skulk Python App Server listening on http://{HOST}:{PORT}", flush=True)
        print(f"  Fabric NodeId:      {node.node_id}", flush=True)
        print(f"  OpenAI Proxy Base:  {node.local_openai_base_url or '(disabled)'}", flush=True)
        if greeting_rev:
            print(f"  Hosted Capability:  py.greet@1.0.0 (rev {greeting_rev})", flush=True)

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(sig, stop_event.set)

        async with server:
            await stop_event.wait()
    finally:
        await node.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
