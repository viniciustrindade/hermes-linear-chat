/**
 * Tells the hermes-linear-chat plugin when to read Linear.
 *
 *   Linear  --POST /linear-->  Worker  --"read"-->  the plugin, over the socket it opened with GET /socket
 *
 * The signal has nothing of the comment in it, and nothing is stored or logged: the plugin reads the API with its own credentials and
 * decides there who is answered. So this Worker needs no access to Linear, and the worst a false signal does is one read.
 */
import { DurableObject } from "cloudflare:workers";

const MAX_AGE_MS = 60_000; // what Linear recommends for ``webhookTimestamp``
const MAX_BODY = 1024 * 1024;
const MIN_SECRET = 32;
const encoder = new TextEncoder();

const reply = (status, text) => new Response(`${text}\n`, { status });

/** The raw body, or null when it is too long. Its length may not be declared. */
async function read(request) {
  const chunks = [];
  let size = 0;
  for await (const chunk of request.body ?? []) {
    size += chunk.byteLength;
    if (size > MAX_BODY) return null;
    chunks.push(chunk);
  }
  return new Blob(chunks).arrayBuffer();
}

/** HMAC-SHA256 of the raw body, in hex. ``verify`` compares in constant time. */
async function signed(body, signature, secret) {
  const key = await crypto.subtle.importKey("raw", encoder.encode(secret), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  return crypto.subtle.verify("HMAC", key, Uint8Array.from(signature.match(/../g), (pair) => parseInt(pair, 16)), body);
}

/** Compares the digests: they have one length, whatever was sent. */
async function same(given, expected) {
  const [a, b] = await Promise.all([given, expected].map((text) => crypto.subtle.digest("SHA-256", encoder.encode(text))));
  return crypto.subtle.timingSafeEqual(a, b);
}

/** A new comment, or something written to the agent inside one of its sessions (Linear does not call that a comment). */
const announces = ({ type, action }) => (type === "Comment" && action === "create") || type === "AgentSessionEvent";

async function webhook(request, env) {
  if (!env.LINEAR_WEBHOOK_SECRET) return reply(503, "LINEAR_WEBHOOK_SECRET is not set");
  const signature = request.headers.get("Linear-Signature") ?? "";
  if (!/^[0-9a-f]{64}$/i.test(signature)) return reply(401, "no signature");
  const body = await read(request);
  if (!body) return reply(413, "too large");
  if (!(await signed(body, signature, env.LINEAR_WEBHOOK_SECRET))) return reply(401, "bad signature");
  let event;
  try {
    event = JSON.parse(new TextDecoder().decode(body)) ?? {};
  } catch {
    return reply(400, "not JSON");
  }
  // Linear turns a webhook off when it keeps failing, so what is signed gets a 200 even when it is not worth a signal.
  if (!(Math.abs(Date.now() - event.webhookTimestamp) <= MAX_AGE_MS)) return reply(200, "too old");
  if (!announces(event)) return reply(200, "nothing to read");
  await env.DOORBELL.getByName("plugin").ring();
  return reply(200, "ok");
}

async function socket(request, env) {
  if ((env.LINEAR_CHAT_WORKER_TOKEN ?? "").length < MIN_SECRET) return reply(503, `LINEAR_CHAT_WORKER_TOKEN needs ${MIN_SECRET} characters or more`);
  const [, token = ""] = (request.headers.get("Authorization") ?? "").match(/^Bearer (\S+)$/) ?? [];
  if (!(await same(token, env.LINEAR_CHAT_WORKER_TOKEN))) return reply(401, "bad token");
  if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") return reply(426, "this is a WebSocket");
  return env.DOORBELL.getByName("plugin").fetch(request);
}

export default {
  async fetch(request, env) {
    const route = `${request.method} ${new URL(request.url).pathname}`;
    if (route === "POST /linear") return webhook(request, env);
    if (route === "GET /socket") return socket(request, env);
    return reply(404, "not found");
  },
};

/** Holds the plugin's socket. It hibernates between signals, so an idle day costs next to nothing. */
export class Doorbell extends DurableObject {
  fetch() {
    const { 0: client, 1: server } = new WebSocketPair();
    this.ctx.acceptWebSocket(server);
    return new Response(null, { status: 101, webSocket: client });
  }

  ring() {
    for (const ws of this.ctx.getWebSockets()) {
      try {
        ws.send("read");
      } catch {
        // it is closing; the plugin reads when it connects again
      }
    }
  }
}
