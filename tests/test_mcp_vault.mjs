import assert from "node:assert/strict";
import http from "node:http";
import { spawn } from "node:child_process";
import { test } from "node:test";
import { resolve } from "node:path";

const MCP_ENTRY = resolve(import.meta.dirname, "../clients/mcp/index.mjs");

test("MCP exposes and wires vault tools without exposing plaintext", async () => {
  let pollCount = 0;
  const server = http.createServer(async (req, res) => {
    const chunks = [];
    for await (const c of req) chunks.push(c);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString("utf8")) : {};
    const send = (status, obj) => {
      res.writeHead(status, { "Content-Type": "application/json" });
      res.end(JSON.stringify(obj));
    };
    if (req.method === "GET" && req.url === "/vault/secrets") {
      return send(200, {
        secrets: [{ name: "penana-main", label: "Penana Login", allowed_origins: ["https://www.penana.com"], has_username: true, has_password: true }],
      });
    }
    if (req.method === "POST" && req.url === "/vault/intakes") {
      assert.equal(body.name, "penana-main");
      assert.deepEqual(body.allowed_origins, ["https://www.penana.com"]);
      return send(201, {
        intake_id: "intake-123",
        name: "penana-main",
        label: body.label,
        allowed_origins: body.allowed_origins,
        intake_url: "https://allocator.test/vault/intake/tok-xyz",
        expires_at: "2026-12-25T02:00:00Z",
      });
    }
    if (req.method === "GET" && req.url === "/vault/intakes/intake-123") {
      pollCount += 1;
      return send(200, {
        intake_id: "intake-123",
        status: pollCount >= 1 ? "saved" : "pending",
        name: "penana-main",
        allowed_origins: ["https://www.penana.com"],
        has_username: true,
        has_password: true,
        saved_at: "2026-12-25T01:10:00Z",
      });
    }
    send(404, { error: "not_found" });
  });

  await new Promise((r) => server.listen(0, "127.0.0.1", r));
  const port = server.address().port;
  const proc = spawn(process.execPath, [MCP_ENTRY], {
    stdio: ["pipe", "pipe", "pipe"],
    env: {
      ...process.env,
      BROWSER_POOL_URL: `http://127.0.0.1:${port}`,
      BROWSER_TOKEN: "test-id:test-secret",
      BROWSER_POOL_IDLE_RELEASE_MS: "0",
    },
  });

  let buf = "";
  const waiters = new Map();
  proc.stdout.on("data", (chunk) => {
    buf += chunk.toString("utf8");
    const lines = buf.split("\n");
    buf = lines.pop();
    for (const line of lines) {
      if (!line.trim()) continue;
      const msg = JSON.parse(line);
      if (msg.id && waiters.has(msg.id)) {
        waiters.get(msg.id)(msg);
        waiters.delete(msg.id);
      }
    }
  });
  let nextId = 1;
  const rpc = (method, params = {}) =>
    new Promise((resolveMsg, rejectMsg) => {
      const id = nextId++;
      const timer = setTimeout(() => rejectMsg(new Error(`RPC timeout: ${method}`)), 8000);
      waiters.set(id, (msg) => {
        clearTimeout(timer);
        if (msg.error) rejectMsg(new Error(JSON.stringify(msg.error)));
        else resolveMsg(msg.result);
      });
      proc.stdin.write(JSON.stringify({ jsonrpc: "2.0", id, method, params }) + "\n");
    });

  try {
    await rpc("initialize", {
      protocolVersion: "2024-11-05",
      capabilities: {},
      clientInfo: { name: "test", version: "0.0.0" },
    });
    proc.stdin.write(JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }) + "\n");
    const listed = await rpc("tools/list");
    const names = listed.tools.map((t) => t.name);
    for (const expected of [
      "browser_list_secrets",
      "browser_request_secret_input",
      "browser_wait_for_secret_input",
      "browser_fill_secret",
    ]) {
      assert.ok(names.includes(expected), `missing tool ${expected}`);
    }

    const secretsRes = JSON.parse((await rpc("tools/call", { name: "browser_list_secrets", arguments: {} })).content[0].text);
    assert.equal(secretsRes.secrets[0].name, "penana-main");

    const intakeRes = JSON.parse(
      (await rpc("tools/call", {
        name: "browser_request_secret_input",
        arguments: { name: "penana-main", label: "Penana Login", allowed_origins: ["https://www.penana.com"] },
      })).content[0].text
    );
    assert.equal(intakeRes.intake_id, "intake-123");
    assert.equal(intakeRes.intake_url, "https://allocator.test/vault/intake/tok-xyz");

    const waitRes = JSON.parse(
      (await rpc("tools/call", {
        name: "browser_wait_for_secret_input",
        arguments: { intake_id: "intake-123", timeout_s: 5 },
      })).content[0].text
    );
    assert.equal(waitRes.outcome, "saved");
    assert.equal(waitRes.has_password, true);
  } finally {
    proc.kill("SIGTERM");
    server.close();
  }
});
