// The Worker in Cloudflare's own runtime (workerd), from the real wrangler.jsonc.
import assert from "node:assert/strict";
import { createHmac } from "node:crypto";
import { after, before, test } from "node:test";
import { createTestHarness } from "wrangler";

const LINEAR_WEBHOOK_SECRET = "s".repeat(40);
const LINEAR_CHAT_WORKER_TOKEN = "t".repeat(64);
const configPath = new URL("../wrangler.jsonc", import.meta.url);
const start = async (secrets) => {
  const server = createTestHarness({ workers: [{ configPath, secrets }] });
  return { server, url: (await server.listen()).url };
};

let server, url;
before(async () => ({ server, url } = await start({ LINEAR_WEBHOOK_SECRET, LINEAR_CHAT_WORKER_TOKEN })));
after(() => server.close());

const sign = (body, secret = LINEAR_WEBHOOK_SECRET) => createHmac("sha256", secret).update(body).digest("hex");
const event = (over) => JSON.stringify({ type: "Comment", action: "create", webhookTimestamp: Date.now(), data: { body: "olá" }, ...over });
const post = (body, signature = sign(body), to = url) =>
  fetch(new URL("/linear", to), { method: "POST", body, headers: signature ? { "Linear-Signature": signature } : {} });
const dial = (token) => fetch(new URL("/socket", url), { headers: token === undefined ? {} : { Authorization: `Bearer ${token}` } });

/** A connected plugin, and what it heard. Node's WebSocket sends headers through undici's options. */
async function listen() {
  const ws = new WebSocket(new URL("/socket", url.href.replace("http", "ws")), { headers: { Authorization: `Bearer ${LINEAR_CHAT_WORKER_TOKEN}` } });
  const heard = [];
  ws.addEventListener("message", ({ data }) => heard.push(data));
  await new Promise((resolve, reject) => {
    ws.addEventListener("open", resolve);
    ws.addEventListener("error", () => reject(new Error("no socket")));
  });
  return { ws, heard };
}

const settle = () => new Promise((resolve) => setTimeout(resolve, 200));

test("a signed comment, or a session event, is one signal with nothing of it inside, for every socket", async () => {
  const [one, two] = [await listen(), await listen()];
  for (const body of [event(), event({ type: "AgentSessionEvent", action: "prompted" })]) assert.equal((await post(body)).status, 200);
  await settle();
  assert.deepEqual([one.heard, two.heard], [["read", "read"], ["read", "read"]]);
  one.ws.close();
  await settle();
  assert.equal((await post(event())).status, 200);
  await settle();
  assert.deepEqual([one.heard.length, two.heard.length], [2, 3], "a closed one does not stop the others");
  two.ws.close();
});

test("what is signed but not worth a read gets a 200, or Linear would turn the webhook off", async () => {
  const { ws, heard } = await listen();
  const bodies = [
    event({ action: "update" }), event({ action: "remove" }), event({ type: "Issue" }), event({ webhookTimestamp: undefined }),
    event({ webhookTimestamp: Date.now() - 61_000 }), event({ webhookTimestamp: Date.now() + 61_000 }), "null",
  ];
  for (const body of bodies) assert.equal((await post(body)).status, 200, body);
  await settle();
  assert.deepEqual(heard, []);
  ws.close();
});

test("what Linear did not sign is refused", async () => {
  const { ws, heard } = await listen();
  const body = event();
  const good = sign(body);
  for (const bad of [null, "", "x".repeat(64), good.slice(2), good + "00", sign(body, "other"), sign(body + " ")]) {
    assert.equal((await post(body, bad)).status, 401, String(bad));
  }
  assert.equal((await post("{")).status, 400);
  const endless = (signature) => {
    let sent = 0;
    const body = new ReadableStream({ pull: (out) => (sent++ < 32 ? out.enqueue(new Uint8Array(64 * 1024)) : out.close()) });
    return fetch(new URL("/linear", url), { method: "POST", body, duplex: "half", headers: { "Linear-Signature": signature } });
  };
  assert.equal((await endless(good)).status, 413, "2 MB with no Content-Length");
  await settle();
  assert.deepEqual(heard, []);
  ws.close();
});

test("the socket needs the token", async () => {
  for (const bad of [undefined, "", "t", "t".repeat(63), "t".repeat(65), "T".repeat(64)]) assert.equal((await dial(bad)).status, 401, String(bad));
  assert.equal((await dial(LINEAR_CHAT_WORKER_TOKEN)).status, 426);
});

test("there is nothing else", async () => {
  for (const [method, path] of [["GET", "/"], ["GET", "/linear"], ["POST", "/socket"], ["POST", "/"]]) {
    assert.equal((await fetch(new URL(path, url), { method })).status, 404, `${method} ${path}`);
  }
});

test("without its secrets it is closed, not open", async () => {
  for (const secrets of [{ LINEAR_WEBHOOK_SECRET: "", LINEAR_CHAT_WORKER_TOKEN: "" }, { LINEAR_WEBHOOK_SECRET: "", LINEAR_CHAT_WORKER_TOKEN: "short" }]) {
    const other = await start(secrets);
    try {
      const body = event();
      assert.equal((await post(body, sign(body, "x"), other.url)).status, 503);
      assert.equal((await fetch(new URL("/socket", other.url), { headers: { Authorization: `Bearer ${secrets.LINEAR_CHAT_WORKER_TOKEN}` } })).status, 503);
    } finally {
      await other.server.close();
    }
  }
});
