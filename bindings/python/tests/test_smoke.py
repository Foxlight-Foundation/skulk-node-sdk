"""End-to-end live mTLS Zenoh + dev-sidecar tests for skulk-node-sdk (Python)."""

from __future__ import annotations

import asyncio
import os
import re
import signal
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "python"))

from skulk_node_sdk import SkulkNode  # noqa: E402

ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")


async def test_embedded_two_nodes() -> None:
    async with await SkulkNode.start(
        namespace="py-pyo3-smoke-isolated",
        zenoh_listen=["tls/127.0.0.1:0"],
        multicast_scouting=False,
        openai_proxy=True,
        app_surface={
            "app_id": "notes.py",
            "title": "Python Notes App",
            "host": "127.0.0.1",
            "port": 8000,
            "path": "/",
        },
    ) as provider:
        assert len(provider.node_id) > 10
        assert provider.local_openai_base_url is not None
        assert re.match(r"^http://127\.0\.0\.1:\d+/v1$", provider.local_openai_base_url)

        async def handle_greet(call: dict) -> dict:
            ctx = call.get("caller_context") or {}
            return {
                "greeting": f"Hello, {call['payload']['name']} from Python!",
                "subject": ctx.get("subject_id", "anonymous"),
            }

        rev = await provider.register_capability(
            {
                "id": "greet",
                "version": "1.0.0",
                "title": "Python Greeter",
                "description": "Greets a user from a thin Python App Node.",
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
                        "subject": {"type": "string"},
                    },
                    "required": ["greeting"],
                },
            },
            handle_greet,
        )
        assert len(rev) == 16

        locators = await provider.zenoh_listen_addresses()
        assert len(locators) >= 1

        async with await SkulkNode.start(
            namespace="py-pyo3-smoke-isolated",
            zenoh_listen=["tls/127.0.0.1:0"],
            zenoh_connect=locators,
            multicast_scouting=False,
        ) as caller:
            deadline = time.monotonic() + 10.0
            while await caller.zenoh_peer_count() == 0 and time.monotonic() < deadline:
                await asyncio.sleep(0.05)
            assert await caller.zenoh_peer_count() >= 1
            await asyncio.sleep(0.25)

            descs = await caller.describe_peer(provider.node_id)
            assert len(descs) == 1
            assert descs[0]["id"] == "greet"

            res = await caller.call_capability(
                target_node=provider.node_id,
                capability_id="greet",
                version="1.0.0",
                descriptor_revision=rev,
                payload={"name": "Thomas"},
                caller_context={
                    "app_id": "notes.py",
                    "subject_id": "user-42",
                },
            )
            assert res["ok"] is True, res
            assert res["result"] == {
                "greeting": "Hello, Thomas from Python!",
                "subject": "user-42",
            }

            invalid = await caller.call_capability(
                target_node=provider.node_id,
                capability_id="greet",
                version="1.0.0",
                descriptor_revision=rev,
                payload={},
            )
            assert invalid["ok"] is False
            assert invalid["error"]["code"] == "invalid_payload"


async def test_sidecar_mode() -> None:
    capnode = next(
        (p for p in [ROOT / "target/debug/skulk-capnode", ROOT / "target/release/skulk-capnode"] if p.exists()),
        None,
    )
    assert capnode is not None, "skulk-capnode binary not built"

    async with await SkulkNode.start(
        namespace="py-pyo3-smoke-isolated",
        zenoh_listen=["tls/127.0.0.1:0"],
        multicast_scouting=False,
    ) as provider:
        rev = await provider.register_capability(
            {
                "id": "ping",
                "version": "1.0.0",
                "title": "Python Ping",
                "description": "Replies with pong.",
                "input_schema": {
                    "type": "object",
                    "properties": {"msg": {"type": "string"}},
                    "required": ["msg"],
                },
                "output_schema": {
                    "type": "object",
                    "properties": {"pong": {"type": "string"}},
                    "required": ["pong"],
                },
            },
            lambda call: {"pong": f"pong:{call['payload']['msg']}"},
        )
        locators = await provider.zenoh_listen_addresses()

        proc = subprocess.Popen(
            [
                str(capnode),
                "--namespace",
                "py-pyo3-smoke-isolated",
                "--no-multicast",
                "--zenoh-listen",
                "tls/127.0.0.1:0",
                "--zenoh-connect",
                locators[0],
                "--openai-proxy",
                "--dev-sidecar",
                "--dev-sidecar-port",
                "0",
            ],
            env={**os.environ, "RUST_LOG": "info"},
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            sidecar_url = None
            assert proc.stdout is not None
            deadline = time.monotonic() + 10.0
            lines: list[str] = []
            while time.monotonic() < deadline:
                line = await asyncio.to_thread(proc.stdout.readline)
                if not line:
                    break
                clean = ANSI_RE.sub("", line)
                lines.append(clean)
                m = re.search(r"dev_sidecar_url=(http://127\.0\.0\.1:\d+)", clean)
                if m:
                    sidecar_url = m.group(1)
                    break
            assert sidecar_url is not None, f"sidecar did not start:\n{''.join(lines)}"

            async with await SkulkNode.start(mode="sidecar", sidecar_url=sidecar_url) as client:
                assert len(client.node_id) > 10
                assert client.local_openai_base_url is not None

                deadline = time.monotonic() + 10.0
                while await client.zenoh_peer_count() == 0 and time.monotonic() < deadline:
                    await asyncio.sleep(0.05)
                assert await client.zenoh_peer_count() >= 1
                await asyncio.sleep(0.25)

                descs = await client.describe_peer(provider.node_id)
                assert len(descs) == 1
                assert descs[0]["id"] == "ping"

                res = await client.call_capability(
                    target_node=provider.node_id,
                    capability_id="ping",
                    version="1.0.0",
                    descriptor_revision=rev,
                    payload={"msg": "uvicorn-reload"},
                )
                assert res["ok"] is True, res
                assert res["result"] == {"pong": "pong:uvicorn-reload"}
        finally:
            proc.send_signal(signal.SIGINT)
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()


async def main() -> None:
    t0 = time.monotonic()
    await test_embedded_two_nodes()
    t1 = time.monotonic()
    print(f"PASS test_embedded_two_nodes ({(t1 - t0) * 1000:.0f} ms)")
    await test_sidecar_mode()
    t2 = time.monotonic()
    print(f"PASS test_sidecar_mode ({(t2 - t1) * 1000:.0f} ms)")


if __name__ == "__main__":
    asyncio.run(main())
