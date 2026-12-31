const SATI_CLOCK_WS_ENDPOINT = "wss://sati-clock-ws.tuananh-som2.workers.dev/";

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("sati-clock-ws ok", {
        status: 200,
        headers: { "content-type": "text/plain; charset=utf-8" }
      });
    }

    const rawRoom = url.searchParams.get("room") || "0000";
    const room = /^[0-9]{4}$/.test(rawRoom) ? rawRoom : "0000";
    const id = env.ROOMS.idFromName(`room-${room}`);
    const stub = env.ROOMS.get(id);

    return stub.fetch(request);
  }
};

export class RoomDO {
  constructor(state) {
    this.state = state;
    this.peers = new Map();
  }

  async fetch(request) {
    const url = new URL(request.url);
    const nick = cleanNick(url.searchParams.get("nick"));
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    server.accept();
    this.peers.set(server, {
      nick,
      state: "idle",
      endAt: 0,
      lastNamaste: 0
    });

    this.broadcastRoster();

    server.addEventListener("message", (event) => {
      let msg;
      try {
        msg = JSON.parse(event.data);
      } catch {
        return;
      }

      const info = this.peers.get(server);
      if (!info) return;

      if (msg.type === "join" || msg.type === "status") {
        info.nick = cleanNick(msg.nick || info.nick);
        info.state = cleanState(msg.state);
        info.endAt = Number(msg.endAt) || 0;
        this.broadcastRoster();
      } else if (msg.type === "namaste") {
        const now = Date.now();
        if (now - info.lastNamaste < 10000) return;
        info.lastNamaste = now;
        this.broadcast({
          type: "namaste",
          from: info.nick,
          ts: now
        });
      } else if (msg.type === "leave") {
        this.peers.delete(server);
        this.broadcastRoster();
        try { server.close(1000, "left"); } catch {}
      }
    });

    const cleanup = () => {
      if (this.peers.delete(server)) {
        this.broadcastRoster();
      }
    };
    server.addEventListener("close", cleanup);
    server.addEventListener("error", cleanup);

    return new Response(null, { status: 101, webSocket: client });
  }

  broadcastRoster() {
    const peers = [];
    for (const info of this.peers.values()) {
      peers.push({
        nick: info.nick,
        state: info.state,
        endAt: info.endAt
      });
    }
    this.broadcast({ type: "roster", peers });
  }

  broadcast(payload) {
    const data = JSON.stringify(payload);
    for (const ws of this.peers.keys()) {
      try {
        ws.send(data);
      } catch {
        this.peers.delete(ws);
      }
    }
  }
}

function cleanNick(v) {
  const s = String(v || "Sky").trim().slice(0, 16);
  return s || "Sky";
}

function cleanState(v) {
  return v === "meditating" || v === "paused" ? v : "idle";
}
