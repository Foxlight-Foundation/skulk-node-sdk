import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { existsSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { SkulkNode, descriptorRevision } from "../index.mjs";

const __dirname = dirname(fileURLToPath(import.meta.url));
const repoRoot = join(__dirname, "../../..");

test("two embedded Node.js SkulkNodes exchange JS capability over real Zenoh mTLS + OpenAI proxy", async () => {
  const provider = await SkulkNode.start({
    zenohListen: ["tls/127.0.0.1:0"],
    multicastScouting: false,
    openaiProxy: true,
    appSurface: {
      appId: "notes.app",
      title: "Notes App",
      host: "127.0.0.1",
      port: 3000,
      path: "/",
    },
  });

  try {
    assert.ok(provider.nodeId().length > 10);
    assert.match(provider.localOpenAiBaseUrl() ?? "", /^http:\/\/127\.0\.0\.1:\d+\/v1$/);

    const rev = await provider.registerCapability(
      {
        id: "greet",
        version: "1.0.0",
        title: "JS Greeter",
        description: "Greets a user from a live Node.js App Node.",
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
            subject: { type: "string" },
          },
          required: ["greeting"],
        },
      },
      async (call) => ({
        greeting: `Hello, ${call.payload.name} from Node.js!`,
        subject: call.caller_context?.subject_id ?? "anonymous",
      })
    );
    assert.equal(rev.length, 16);

    const locators = await provider.zenohListenAddresses();
    assert.ok(locators.length >= 1);

    const caller = await SkulkNode.start({
      zenohListen: ["tls/127.0.0.1:0"],
      zenohConnect: locators,
      multicastScouting: false,
    });

    try {
      const deadline = Date.now() + 10_000;
      while ((await caller.zenohPeerCount()) === 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 50));
      }
      assert.ok((await caller.zenohPeerCount()) >= 1);
      await new Promise((r) => setTimeout(r, 250));

      const descriptors = await caller.describePeer(provider.nodeId());
      assert.equal(descriptors.length, 1);
      assert.equal(descriptors[0].id, "greet");
      assert.equal(descriptorRevision(descriptors[0]), rev);

      const result = await caller.callCapability({
        targetNode: provider.nodeId(),
        capabilityId: "greet",
        version: "1.0.0",
        descriptorRevision: rev,
        payload: { name: "Thomas" },
        callerContext: {
          app_id: "notes.app",
          subject_id: "user-99",
        },
      });
      assert.equal(result.ok, true);
      assert.deepEqual(result.result, {
        greeting: "Hello, Thomas from Node.js!",
        subject: "user-99",
      });

      // Invalid payload rejected by skulk-capability-kernel before JS handler runs.
      const invalid = await caller.callCapability({
        targetNode: provider.nodeId(),
        capabilityId: "greet",
        version: "1.0.0",
        descriptorRevision: rev,
        payload: {},
      });
      assert.equal(invalid.ok, false);
      assert.equal(invalid.error?.code, "invalid_payload");
    } finally {
      await caller.shutdown();
    }
  } finally {
    await provider.shutdown();
  }
});

test('mode: "sidecar" connects to a live skulk-capnode --dev-sidecar and invokes remote capabilities', async (t) => {
  const binName = process.platform === "win32" ? "skulk-capnode.exe" : "skulk-capnode";
  const capnodeCandidates = [
    join(repoRoot, "target/debug", binName),
    join(repoRoot, "target/release", binName),
  ];
  const capnodeBin = capnodeCandidates.find((p) => existsSync(p));
  if (!capnodeBin) {
    t.skip("skulk-capnode binary not built yet");
    return;
  }

  // Start an embedded provider node first so the sidecar has a peer to call.
  const provider = await SkulkNode.start({
    zenohListen: ["tls/127.0.0.1:0"],
    multicastScouting: false,
  });

  let sidecarProc = null;
  try {
    const rev = await provider.registerCapability(
      {
        id: "ping",
        version: "1.0.0",
        title: "Ping",
        description: "Replies with pong.",
        input_schema: {
          type: "object",
          properties: { msg: { type: "string" } },
          required: ["msg"],
        },
        output_schema: {
          type: "object",
          properties: { pong: { type: "string" } },
          required: ["pong"],
        },
      },
      async (call) => ({ pong: `pong:${call.payload.msg}` })
    );
    const locators = await provider.zenohListenAddresses();

    sidecarProc = spawn(
      capnodeBin,
      [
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
      {
        env: { ...process.env, RUST_LOG: "info" },
        stdio: ["ignore", "pipe", "pipe"],
      }
    );

    const sidecarUrl = await new Promise((resolve, reject) => {
      let buf = "";
      const timer = setTimeout(() => reject(new Error(`sidecar did not start:\n${buf}`)), 10_000);
      const onData = (chunk) => {
        buf += chunk.toString("utf8").replace(/\x1b\[[0-9;]*m/g, "");
        const m = buf.match(/dev_sidecar_url=(http:\/\/127\.0\.0\.1:\d+)/);
        if (m) {
          clearTimeout(timer);
          resolve(m[1]);
        }
      };
      sidecarProc.stdout.on("data", onData);
      sidecarProc.stderr.on("data", onData);
      sidecarProc.once("exit", (code) => {
        clearTimeout(timer);
        reject(new Error(`sidecar exited early (${code}):\n${buf}`));
      });
    });

    const sidecarClient = await SkulkNode.start({
      mode: "sidecar",
      sidecarUrl,
    });
    assert.ok(sidecarClient.nodeId().length > 10);
    assert.match(sidecarClient.localOpenAiBaseUrl() ?? "", /^http:\/\/127\.0\.0\.1:\d+\/v1$/);

    const deadline = Date.now() + 10_000;
    while ((await sidecarClient.zenohPeerCount()) === 0 && Date.now() < deadline) {
      await new Promise((r) => setTimeout(r, 50));
    }
    assert.ok((await sidecarClient.zenohPeerCount()) >= 1);
    await new Promise((r) => setTimeout(r, 250));

    const descs = await sidecarClient.describePeer(provider.nodeId());
    assert.equal(descs.length, 1);
    assert.equal(descs[0].id, "ping");

    const res = await sidecarClient.callCapability({
      targetNode: provider.nodeId(),
      capabilityId: "ping",
      version: "1.0.0",
      descriptorRevision: rev,
      payload: { msg: "hot-reload" },
    });
    assert.equal(res.ok, true);
    assert.deepEqual(res.result, { pong: "pong:hot-reload" });
    await sidecarClient.shutdown();
  } finally {
    if (sidecarProc && !sidecarProc.killed) {
      sidecarProc.kill(process.platform === "win32" ? undefined : "SIGINT");
      await new Promise((r) => sidecarProc.once("exit", r));
    }
    await provider.shutdown();
  }
});

test("bidirectional binary streaming over real Zenoh mTLS PROVIDER_DATA in Node.js", async () => {
  const provider = await SkulkNode.start({
    zenohListen: ["tls/127.0.0.1:0"],
    multicastScouting: false,
  });

  try {
    const rev = await provider.registerStreamCapability(
      {
        id: "audio.echo",
        version: "1.0.0",
        title: "JS Bidirectional Binary Echo",
        description: "Echoes raw binary PCM chunks over Zenoh PROVIDER_DATA.",
        io_mode: "bidirectional",
        input_schema: { type: "object" },
        input_chunk_schema: { type: "object" },
        output_chunk_schema: { type: "object" },
      },
      async (ctx) => {
        let totalBytes = 0;
        for await (const frame of ctx.inputs()) {
          if (frame.kind === "chunk" && frame.media?.kind === "inline") {
            totalBytes += frame.media.data.length;
            await ctx.sendChunk({
              payload: { echoed: frame.media.data.length },
              media: {
                mediaType: frame.media.mediaType,
                data: frame.media.data,
                codec: frame.media.codec,
                sampleRate: frame.media.sampleRate,
                channels: frame.media.channels,
              },
            });
          } else if (frame.kind === "completed") {
            break;
          }
        }
        return { total_bytes: totalBytes, subject: ctx.call.caller_context?.subject_id ?? "anon" };
      }
    );

    const locators = await provider.zenohListenAddresses();
    const caller = await SkulkNode.start({
      zenohListen: ["tls/127.0.0.1:0"],
      zenohConnect: locators,
      multicastScouting: false,
    });

    try {
      const deadline = Date.now() + 10_000;
      while ((await caller.zenohPeerCount()) === 0 && Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 50));
      }
      await new Promise((r) => setTimeout(r, 250));

      const stream = await caller.openStream({
        targetNode: provider.nodeId(),
        capabilityId: "audio.echo",
        version: "1.0.0",
        descriptorRevision: rev,
        payload: {},
        callerContext: { app_id: "notes.app", subject_id: "stream-user" },
      });
      assert.equal(stream.openResult.ok, true);
      assert.equal(stream.hasInput, true);

      const pcm1 = Buffer.from([1, 2, 3, 4]);
      const pcm2 = Buffer.from([5, 6, 7, 8, 9]);
      await stream.sendChunk({
        media: { mediaType: "audio/pcm", data: pcm1, codec: "pcm_s16le", sampleRate: 24000, channels: 1 },
      });
      await stream.sendChunk({
        media: { mediaType: "audio/pcm", data: pcm2, codec: "pcm_s16le", sampleRate: 24000, channels: 1 },
      });
      await stream.complete();

      const received = [];
      let sawStarted = false;
      let finalPayload = null;
      for await (const frame of stream) {
        if (frame.kind === "started") {
          sawStarted = true;
        } else if (frame.kind === "chunk" && frame.media?.kind === "inline") {
          received.push(frame.media.data);
        } else if (frame.kind === "completed") {
          finalPayload = frame.payload;
          break;
        }
      }

      assert.equal(sawStarted, true);
      assert.deepEqual(Buffer.concat(received), Buffer.concat([pcm1, pcm2]));
      assert.deepEqual(finalPayload, { total_bytes: 9, subject: "stream-user" });
    } finally {
      await caller.shutdown();
    }
  } finally {
    await provider.shutdown();
  }
});
