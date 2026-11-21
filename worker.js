// PepyDrift relay: sostituisce il server PeerJS con un server WebSocket tuo.
// Gira su Cloudflare (Worker + Durable Object). Nessun NAT/TURN: funziona su qualsiasi rete.
export default {
  async fetch(request, env) {
    const u = new URL(request.url);
    if (u.pathname === '/ws') {
      if (request.headers.get('Upgrade') !== 'websocket') return new Response('Expected websocket', { status: 426 });
      return env.HUB.get(env.HUB.idFromName('main')).fetch(request);
    }
    return new Response('PepyDrift relay OK', { headers: { 'content-type': 'text/plain' } });
  }
};

export class Hub {
  constructor(state, env) {
    this.peers = new Map(); // id -> sessione
    this.conns = new Map(); // g  -> { a, b }
    this.all = new Set();
    this.g = 0;
    setInterval(() => this.sweep(), 15000);
  }

  async fetch(request) {
    const pair = new WebSocketPair();
    const client = pair[0], server = pair[1];
    server.accept();
    const s = { ws: server, id: null, gs: new Set(), seen: Date.now(), w: Date.now(), n: 0, dead: false };
    this.all.add(s);
    server.addEventListener('message', ev => this.msg(s, ev.data));
    server.addEventListener('close', () => this.drop(s));
    server.addEventListener('error', () => this.drop(s));
    return new Response(null, { status: 101, webSocket: client });
  }

  tx(s, o) { try { s.ws.send(typeof o === 'string' ? o : JSON.stringify(o)); } catch (e) {} }

  msg(s, raw) {
    if (typeof raw !== 'string' || raw.length > 70000) return;
    const now = Date.now();
    s.seen = now;
    if (now - s.w > 1000) { s.w = now; s.n = 0; }
    if (++s.n > 150) return; // anti-abuso: max ~150 messaggi/s per giocatore
    let m;
    try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== 'object') return;

    switch (m.t) {
      case 'd': { // dati di gioco: inoltrati as-is all'altro capo della connessione
        const c = this.conns.get(m.g);
        if (!c) return;
        const o = c.a === s ? c.b : c.b === s ? c.a : null;
        if (o) this.tx(o, raw);
        return;
      }
      case 'p': this.tx(s, { t: 'p' }); return;
      case 'reg': {
        if (s.id) return;
        let id = typeof m.id === 'string' && /^[A-Za-z0-9_-]{3,64}$/.test(m.id) ? m.id : null;
        if (!id) { do { id = Math.random().toString(36).slice(2, 12); } while (this.peers.has(id)); }
        const old = this.peers.get(id);
        if (old && old !== s) {
          // la vecchia sessione e' muta da 25s (app chiusa/ricaricata): la sostituisco subito
          if (now - old.seen > 25000) this.kill(old);
          else { this.tx(s, { t: 'err', e: 'unavailable-id' }); return; }
        }
        s.id = id;
        this.peers.set(id, s);
        this.tx(s, { t: 'open', id });
        return;
      }
      case 'con': {
        if (!s.id) return;
        const to = this.peers.get(m.to);
        if (!to || to === s || s.gs.size >= 24 || to.gs.size >= 24) { this.tx(s, { t: 'err', e: 'peer-unavailable', cid: m.cid }); return; }
        const g = ++this.g;
        this.conns.set(g, { a: s, b: to });
        s.gs.add(g); to.gs.add(g);
        this.tx(to, { t: 'inc', g, from: s.id });
        this.tx(s, { t: 'opn', cid: m.cid, g });
        return;
      }
      case 'x': {
        const c = this.conns.get(m.g);
        if (c && (c.a === s || c.b === s)) this.end(m.g, s);
        return;
      }
    }
  }

  end(g, from) {
    const c = this.conns.get(g);
    if (!c) return;
    this.conns.delete(g);
    c.a.gs.delete(g); c.b.gs.delete(g);
    const o = c.a === from ? c.b : c.a;
    if (o && o !== from) this.tx(o, { t: 'x', g });
  }

  drop(s) {
    if (s.dead) return;
    s.dead = true;
    for (const g of [...s.gs]) this.end(g, s);
    if (s.id && this.peers.get(s.id) === s) this.peers.delete(s.id);
    this.all.delete(s);
  }

  kill(s) { this.drop(s); try { s.ws.close(1000, 'replaced'); } catch (e) {} }

  sweep() {
    const now = Date.now();
    for (const s of [...this.all]) if (now - s.seen > 35000) this.kill(s);
  }
}
