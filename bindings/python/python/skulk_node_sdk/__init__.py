"""Thin Rust-backed Skulk Capability & App Node SDK for Python.

Zero MLX, PyTorch, or FastAPI dependencies. Supports:
- ``mode="embedded"`` (default): runs the Rust libp2p + Zenoh mTLS node in-process.
- ``mode="sidecar"``: attaches to a running ``skulk-capnode --dev-sidecar`` over
  loopback so ``uvicorn --reload`` / ``fastapi dev`` restarts never flap PeerIds.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import urllib.request
from typing import Any, AsyncIterator, Awaitable, Callable, Literal

__all__ = ["CapabilityStream", "CapabilityStreamContext", "SkulkNode", "descriptor_revision"]


def descriptor_revision(descriptor: dict[str, Any]) -> str:
    """Compute the canonical 16-hex ``descriptor_revision`` for a capability descriptor."""
    from . import _skulk_node_sdk

    return str(_skulk_node_sdk.descriptor_revision_json(json.dumps(descriptor)))

CapabilityHandlerFn = Callable[[dict[str, Any]], dict[str, Any] | Awaitable[dict[str, Any]]]
StreamHandlerFn = Callable[
    ["CapabilityStreamContext"],
    dict[str, Any] | None | Awaitable[dict[str, Any] | None],
]


def _decode_frame(raw: tuple[str, bytes | None] | None) -> dict[str, Any] | None:
    if raw is None:
        return None
    meta_json, media_bytes = raw
    meta = json.loads(meta_json)
    media = None
    media_meta = meta.get("media_meta")
    if media_meta is not None:
        if media_meta.get("kind") == "inline":
            media = {
                "kind": "inline",
                "media_type": media_meta["media_type"],
                "data": media_bytes if media_bytes is not None else b"",
                "codec": media_meta.get("codec"),
                "sample_rate": media_meta.get("sample_rate"),
                "channels": media_meta.get("channels"),
                "timestamp_seconds": media_meta.get("timestamp_seconds"),
                "duration_seconds": media_meta.get("duration_seconds"),
            }
        else:
            media = media_meta
    return {
        "call_id": meta["call_id"],
        "direction": meta["direction"],
        "sequence": meta["sequence"],
        "kind": meta["kind"],
        "synthetic": bool(meta.get("synthetic", False)),
        "payload": meta.get("payload"),
        "media": media,
        "error": meta.get("error"),
    }


def _encode_chunk(
    payload: dict[str, Any] | None = None,
    media: dict[str, Any] | None = None,
) -> tuple[str | None, str | None, bytes | None]:
    payload_json = json.dumps(payload) if payload is not None else None
    media_meta_json: str | None = None
    media_bytes: bytes | None = None
    if media is not None:
        if "data" in media and media["data"] is not None:
            raw_data = media["data"]
            media_bytes = raw_data if isinstance(raw_data, bytes) else bytes(raw_data)
            media_meta_json = json.dumps(
                {
                    "media_type": media.get("media_type") or media.get("mediaType"),
                    "codec": media.get("codec"),
                    "sample_rate": media.get("sample_rate", media.get("sampleRate")),
                    "channels": media.get("channels"),
                    "timestamp_seconds": media.get(
                        "timestamp_seconds", media.get("timestampSeconds")
                    ),
                    "duration_seconds": media.get(
                        "duration_seconds", media.get("durationSeconds")
                    ),
                }
            )
        else:
            media_meta_json = json.dumps(media)
    return payload_json, media_meta_json, media_bytes


class CapabilityStream:
    """Caller-side streaming handle returned by ``node.open_stream(...)``."""

    def __init__(self, native_session: Any) -> None:
        self._native = native_session
        self._open_result: dict[str, Any] = json.loads(native_session.open_result_json)

    @property
    def open_result(self) -> dict[str, Any]:
        return self._open_result

    @property
    def has_input(self) -> bool:
        return bool(self._native.has_input)

    async def next_frame(self) -> dict[str, Any] | None:
        return _decode_frame(await self._native.next_frame())

    def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        return self

    async def __anext__(self) -> dict[str, Any]:
        frame = await self.next_frame()
        if frame is None:
            raise StopAsyncIteration
        return frame

    async def send_chunk(
        self,
        *,
        payload: dict[str, Any] | None = None,
        media: dict[str, Any] | None = None,
    ) -> None:
        payload_json, media_meta_json, media_bytes = _encode_chunk(payload, media)
        await self._native.send_chunk(payload_json, media_meta_json, media_bytes)

    async def complete(self) -> None:
        await self._native.complete()

    async def cancel(self) -> None:
        await self._native.cancel()


class CapabilityStreamContext:
    """Provider-side streaming context passed to ``register_stream_capability`` handlers."""

    def __init__(self, native_ctx: Any) -> None:
        self._native = native_ctx
        self._call: dict[str, Any] = json.loads(native_ctx.call_json)

    @property
    def call(self) -> dict[str, Any]:
        return self._call

    @property
    def is_cancelled(self) -> bool:
        return bool(self._native.is_cancelled)

    async def next_input(self) -> dict[str, Any] | None:
        return _decode_frame(await self._native.next_input())

    async def inputs(self) -> AsyncIterator[dict[str, Any]]:
        while True:
            frame = await self.next_input()
            if frame is None:
                return
            yield frame

    async def send_chunk(
        self,
        *,
        payload: dict[str, Any] | None = None,
        media: dict[str, Any] | None = None,
    ) -> None:
        payload_json, media_meta_json, media_bytes = _encode_chunk(payload, media)
        await self._native.send_chunk(payload_json, media_meta_json, media_bytes)


def _http_json(url: str, body: dict[str, Any] | None = None, timeout: float = 30.0) -> Any:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"content-type": "application/json"} if data is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method="POST" if data is not None else "GET")
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


class SkulkNode:
    """First-class Skulk Capability & App Node for Python servers and agents."""

    def __init__(
        self,
        *,
        mode: Literal["embedded", "sidecar"],
        native: Any = None,
        sidecar_url: str | None = None,
        node_id: str = "",
        openai_base_url: str | None = None,
    ) -> None:
        self._mode = mode
        self._native = native
        self._sidecar_url = sidecar_url.rstrip("/") if sidecar_url else None
        self._node_id = node_id
        self._openai_base_url = openai_base_url

    @classmethod
    async def start(
        cls,
        *,
        mode: Literal["embedded", "sidecar"] = "embedded",
        sidecar_url: str | None = None,
        namespace: str | None = None,
        bootstrap_peers: list[str] | None = None,
        zenoh_listen: list[str] | None = None,
        zenoh_connect: list[str] | None = None,
        multicast_scouting: bool | None = None,
        listen_port: int | None = None,
        api_endpoints: list[str] | None = None,
        openai_proxy: bool = False,
        openai_proxy_port: int | None = None,
        app_surface: dict[str, Any] | None = None,
    ) -> SkulkNode:
        if mode == "sidecar":
            if not sidecar_url:
                raise ValueError('mode="sidecar" requires sidecar_url (e.g. "http://127.0.0.1:54321")')
            base = sidecar_url.rstrip("/")
            info = await asyncio.to_thread(_http_json, f"{base}/sidecar/info")
            return cls(
                mode="sidecar",
                sidecar_url=base,
                node_id=str(info["node_id"]),
                openai_base_url=info.get("local_openai_base_url"),
            )

        from . import _skulk_node_sdk

        options: dict[str, Any] = {
            "bootstrap_peers": bootstrap_peers or [],
            "zenoh_listen": zenoh_listen or [],
            "zenoh_connect": zenoh_connect or [],
            "api_endpoints": api_endpoints or [],
            "openai_proxy": openai_proxy,
        }
        if namespace is not None:
            options["namespace"] = namespace
        if multicast_scouting is not None:
            options["multicast_scouting"] = multicast_scouting
        if listen_port is not None:
            options["listen_port"] = listen_port
        if openai_proxy_port is not None:
            options["openai_proxy_port"] = openai_proxy_port
        if app_surface is not None:
            options["app_surface"] = app_surface

        native = await _skulk_node_sdk.NativeSkulkNode.start(json.dumps(options))
        return cls(
            mode="embedded",
            native=native,
            node_id=native.node_id,
            openai_base_url=native.local_openai_base_url,
        )

    @property
    def node_id(self) -> str:
        return self._node_id

    @property
    def local_openai_base_url(self) -> str | None:
        return self._openai_base_url

    async def zenoh_listen_addresses(self) -> list[str]:
        if self._mode == "sidecar":
            assert self._sidecar_url is not None
            info = await asyncio.to_thread(_http_json, f"{self._sidecar_url}/sidecar/info")
            return list(info.get("zenoh_listen", []))
        return list(await self._native.zenoh_listen_addresses())

    async def zenoh_peer_count(self) -> int:
        if self._mode == "sidecar":
            assert self._sidecar_url is not None
            info = await asyncio.to_thread(_http_json, f"{self._sidecar_url}/sidecar/info")
            return int(info.get("zenoh_peers", 0))
        return int(await self._native.zenoh_peer_count())

    async def peers(self) -> list[dict[str, Any]]:
        if self._mode == "sidecar":
            assert self._sidecar_url is not None
            data = await asyncio.to_thread(_http_json, f"{self._sidecar_url}/sidecar/peers")
            return list(data.get("peers", []))
        return list(json.loads(await self._native.peers_json()))

    async def register_capability(
        self,
        descriptor: dict[str, Any],
        handler: CapabilityHandlerFn,
    ) -> str:
        if self._mode == "sidecar":
            raise RuntimeError('register_capability is supported in mode="embedded"')
        if not callable(handler):
            raise TypeError("handler must be a callable (call) -> dict or async (call) -> dict")

        async def _wrapped(call_json: str) -> str:
            call = json.loads(call_json)
            result = handler(call)
            if inspect.isawaitable(result):
                result = await result
            return json.dumps(result)

        return str(await self._native.register_capability(json.dumps(descriptor), _wrapped))

    async def register_stream_capability(
        self,
        descriptor: dict[str, Any],
        handler: StreamHandlerFn,
    ) -> str:
        if self._mode == "sidecar":
            raise RuntimeError('register_stream_capability is supported in mode="embedded"')
        if not callable(handler):
            raise TypeError("handler must be a callable (ctx) -> dict | None")

        async def _wrapped(native_ctx: Any) -> str | None:
            ctx = CapabilityStreamContext(native_ctx)
            result = handler(ctx)
            if inspect.isawaitable(result):
                result = await result
            if result is None:
                return None
            return json.dumps(result)

        return str(await self._native.register_stream_capability(json.dumps(descriptor), _wrapped))

    async def open_stream(
        self,
        *,
        target_node: str,
        capability_id: str,
        version: str,
        descriptor_revision: str,
        payload: dict[str, Any] | None = None,
        timeout_seconds: float | None = None,
        caller_context: dict[str, Any] | None = None,
    ) -> CapabilityStream:
        if self._mode == "sidecar":
            raise RuntimeError('open_stream is supported in mode="embedded"')
        req: dict[str, Any] = {
            "target_node": target_node,
            "capability_id": capability_id,
            "version": version,
            "descriptor_revision": descriptor_revision,
            "payload": payload or {},
        }
        if timeout_seconds is not None:
            req["timeout_seconds"] = timeout_seconds
        if caller_context is not None:
            req["caller_context"] = caller_context
        native_session = await self._native.open_stream(json.dumps(req))
        return CapabilityStream(native_session)

    async def describe_peer(self, target_node: str) -> list[dict[str, Any]]:
        if self._mode == "sidecar":
            assert self._sidecar_url is not None
            data = await asyncio.to_thread(
                _http_json,
                f"{self._sidecar_url}/sidecar/describe",
                {"node_id": target_node},
            )
            if not data.get("ok"):
                raise RuntimeError(data.get("error", "describe failed"))
            return list(data.get("capabilities", []))
        return list(json.loads(await self._native.describe_peer_json(target_node)))

    async def call_capability(
        self,
        *,
        target_node: str,
        capability_id: str,
        version: str,
        descriptor_revision: str,
        payload: dict[str, Any],
        timeout_seconds: float | None = None,
        caller_context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        req: dict[str, Any] = {
            "target_node": target_node,
            "capability_id": capability_id,
            "version": version,
            "descriptor_revision": descriptor_revision,
            "payload": payload,
        }
        if timeout_seconds is not None:
            req["timeout_seconds"] = timeout_seconds
        if caller_context is not None:
            req["caller_context"] = caller_context

        if self._mode == "sidecar":
            assert self._sidecar_url is not None
            return dict(
                await asyncio.to_thread(
                    _http_json,
                    f"{self._sidecar_url}/sidecar/call",
                    req,
                    (timeout_seconds or 30.0) + 5.0,
                )
            )
        raw = await self._native.call_capability_json(json.dumps(req))
        return dict(json.loads(raw))

    async def list_models(self) -> dict[str, Any]:
        if self._mode == "sidecar":
            if not self._openai_base_url:
                raise RuntimeError("sidecar does not have --openai-proxy enabled")
            return dict(await asyncio.to_thread(_http_json, f"{self._openai_base_url}/models"))
        return dict(json.loads(await self._native.list_models_json()))

    async def chat_completions(self, body: dict[str, Any]) -> dict[str, Any]:
        if self._mode == "sidecar":
            if not self._openai_base_url:
                raise RuntimeError("sidecar does not have --openai-proxy enabled")
            return dict(
                await asyncio.to_thread(
                    _http_json,
                    f"{self._openai_base_url}/chat/completions",
                    body,
                    120.0,
                )
            )
        return dict(json.loads(await self._native.chat_completions_json(json.dumps(body))))

    async def embeddings(self, body: dict[str, Any]) -> dict[str, Any]:
        if self._mode == "sidecar":
            if not self._openai_base_url:
                raise RuntimeError("sidecar does not have --openai-proxy enabled")
            return dict(
                await asyncio.to_thread(
                    _http_json,
                    f"{self._openai_base_url}/embeddings",
                    body,
                    120.0,
                )
            )
        return dict(json.loads(await self._native.embeddings_json(json.dumps(body))))

    async def shutdown(self) -> None:
        if self._mode == "embedded" and self._native is not None:
            await self._native.shutdown()

    async def __aenter__(self) -> SkulkNode:
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.shutdown()
