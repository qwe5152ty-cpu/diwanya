// ديوانيا: سيرفر الغرف (WebSocket) + الاقتراحات. المضيف (أول لاعب) يدير اللعبة، والسيرفر يوزع الرسائل ويحمي من السبام.
const J = (o, c = 200) => new Response(JSON.stringify(o), { status: c, headers: { "content-type": "application/json" } });
const clean = (s, n) => String(s || "").replace(/[<>&"'`]/g, "").trim().slice(0, n);

export default {
  async fetch(req, env) {
    const u = new URL(req.url);
    if (u.pathname.startsWith("/ws/")) {
      const o = req.headers.get("Origin");
      if (o && new URL(o).host !== u.host) return new Response("forbidden", { status: 403 });
      const code = u.pathname.slice(4).toUpperCase();
      if (!/^[A-Z]{5}$/.test(code)) return new Response("bad room", { status: 400 });
      return env.ROOM.get(env.ROOM.idFromName(code)).fetch(req);
    }
    if (u.pathname.startsWith("/api/")) return env.HUB.get(env.HUB.idFromName("hub")).fetch(req);
    return env.ASSETS.fetch(req);
  },
};

export class Room {
  constructor(state) { this.s = state; this.rate = new Map(); }
  async fetch(req) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response("ws only", { status: 426 });
    const [c, srv] = Object.values(new WebSocketPair());
    this.s.acceptWebSocket(srv);
    srv.serializeAttachment({ id: crypto.randomUUID().slice(0, 8), name: null, j: 0 });
    return new Response(null, { status: 101, webSocket: c });
  }
  live() { return this.s.getWebSockets().filter((w) => w.readyState === 1).map((w) => [w, w.deserializeAttachment()]).filter(([, a]) => a && a.name); }
  sync() {
    const L = this.live().sort((x, y) => x[1].j - y[1].j);
    const p = L.map(([, a]) => ({ id: a.id, name: a.name }));
    for (const [w, a] of L) w.send(JSON.stringify({ t: "players", me: a.id, host: p[0]?.id, p }));
  }
  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > 4096) return;
    const a = ws.deserializeAttachment();
    const now = Date.now(), r = this.rate.get(a.id) || { t: now, n: 0 };
    if (now - r.t > 1000) { r.t = now; r.n = 0; }
    if (++r.n > 25) return;
    this.rate.set(a.id, r);
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.t === "join") {
      if (a.name) return;
      const name = clean(m.name, 12);
      if (!name) return ws.close(1008, "name");
      if (this.live().length >= 10) return ws.close(1008, "full");
      a.name = name; a.j = now; ws.serializeAttachment(a);
      return this.sync();
    }
    if (!a.name) return;
    const L = this.live().sort((x, y) => x[1].j - y[1].j);
    const host = L[0]?.[1].id;
    if (a.id === host) {
      const msg = JSON.stringify({ d: m.d });
      for (const [w, x] of L) if (x.id !== a.id && (!m.to || m.to === x.id)) w.send(msg);
    } else {
      const h = L[0]?.[0];
      if (h) h.send(JSON.stringify({ from: a.id, d: m.d }));
    }
  }
  async webSocketClose(ws) { try { ws.close(); } catch {} this.sync(); }
  async webSocketError() { this.sync(); }
}

export class Hub {
  constructor(state, env) { this.s = state; this.env = env; this.rl = new Map(); }
  async fetch(req) {
    const u = new URL(req.url);
    if (u.pathname === "/api/suggest" && req.method === "POST") {
      const ip = req.headers.get("CF-Connecting-IP") || "x", now = Date.now();
      if (now - (this.rl.get(ip) || 0) < 30000) return J({ e: "wait" }, 429);
      this.rl.set(ip, now);
      let b; try { b = await req.json(); } catch { return J({ e: "bad" }, 400); }
      const text = clean(b.text, 280);
      if (text.length < 5) return J({ e: "short" }, 400);
      const id = now.toString(36);
      await this.s.storage.put("s:" + id, { id, name: clean(b.name, 12) || "زائر", text, st: "new" });
      return J({ ok: 1 });
    }
    const k = (req.headers.get("Authorization") || "").replace("Bearer ", "");
    const key = this.env.ADMIN_KEY || "";
    let diff = key.length ^ k.length;
    for (let i = 0; i < key.length; i++) diff |= key.charCodeAt(i) ^ (k.charCodeAt(i) || 0);
    if (!key || diff) return J({ e: "no" }, 401);
    if (u.pathname === "/api/list") return J([...(await this.s.storage.list({ prefix: "s:" })).values()]);
    if (u.pathname === "/api/decide" && req.method === "POST") {
      const b = await req.json(), kk = "s:" + clean(b.id, 20), v = await this.s.storage.get(kk);
      if (!v) return J({ e: "nf" }, 404);
      v.st = b.st === "ok" ? "ok" : "no";
      await this.s.storage.put(kk, v);
      return J({ ok: 1 });
    }
    return J({ e: "nf" }, 404);
  }
}
