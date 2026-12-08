// Relay EdhyX: pengganti ntfy.sh untuk HP <-> laptop. Isi pesan sudah dienkripsi oleh aplikasi.
import { DurableObject } from 'cloudflare:workers';

const TOPIC = /^\/(edhyx(?:q|a|n|rq|ra)-[0-9a-f]{32})(\/sse)?$/;
const SIMPAN = 30 * 60;      // detik pesan disimpan
const MAKS = 8000;           // karakter per pesan
const CORS = { 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS', 'Access-Control-Allow-Headers': '*' };
const balas = (status, obj) => new Response(JSON.stringify(obj), { status, headers: { ...CORS, 'Content-Type': 'application/json' } });

export default {
  async fetch(req, env) {
    if (req.method === 'OPTIONS') return new Response(null, { status: 204, headers: CORS });
    const path = new URL(req.url).pathname;
    if (path === '/') return balas(200, { ok: true, relay: 'edhyx' });
    if (!TOPIC.test(path)) return balas(404, { error: 'tidak ditemukan' });
    return env.RELAY.get(env.RELAY.idFromName('utama')).fetch(req);
  }
};

export class Relay extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.sql = ctx.storage.sql;
    this.sql.exec('CREATE TABLE IF NOT EXISTS m (id INTEGER PRIMARY KEY AUTOINCREMENT, topik TEXT, t INTEGER, isi TEXT)');
    this.sql.exec('CREATE INDEX IF NOT EXISTS m_topik ON m (topik, t)');
    this.pendengar = new Map();   // topik -> Set(fungsi kirim)
    this.enc = new TextEncoder();
  }

  async fetch(req) {
    const url = new URL(req.url);
    const [, topik, sse] = TOPIC.exec(url.pathname);
    const kini = Math.floor(Date.now() / 1000);

    if (req.method === 'POST' && !sse) {
      const isi = await req.text();
      if (!isi || isi.length > MAKS) return balas(413, { error: 'pesan kosong atau terlalu besar' });
      this.sql.exec('DELETE FROM m WHERE t < ?', kini - SIMPAN);
      this.sql.exec('INSERT INTO m (topik, t, isi) VALUES (?, ?, ?)', topik, kini, isi);
      for (const kirim of this.pendengar.get(topik) || []) kirim(this.baris(isi, kini));
      return balas(200, { ok: true });
    }

    if (req.method === 'GET' && sse) {
      const sejak = Math.max(Number(url.searchParams.get('since')) || kini, kini - SIMPAN);
      let set = this.pendengar.get(topik);
      if (!set) this.pendengar.set(topik, set = new Set());
      if (set.size >= 8) return balas(429, { error: 'terlalu banyak sambungan' });

      const { readable, writable } = new TransformStream();
      const w = writable.getWriter();
      let jantung;
      const tutup = () => {
        clearInterval(jantung);
        set.delete(kirim);
        if (!set.size && this.pendengar.get(topik) === set) this.pendengar.delete(topik);
        w.close().catch(() => {});
      };
      const kirim = (teks) => { w.write(this.enc.encode(teks)).catch(tutup); };
      set.add(kirim);
      jantung = setInterval(() => kirim(': hidup\n\n'), 25000);
      req.signal.addEventListener('abort', tutup);

      kirim('retry: 5000\n\n');
      for (const r of this.sql.exec('SELECT t, isi FROM m WHERE topik = ? AND t >= ? ORDER BY id', topik, sejak)) kirim(this.baris(r.isi, r.t));
      return new Response(readable, { headers: { ...CORS, 'Content-Type': 'text/event-stream', 'Cache-Control': 'no-cache' } });
    }
    return balas(405, { error: 'metode ditolak' });
  }

  baris(isi, t) { return 'data: ' + JSON.stringify({ event: 'message', time: t, message: isi }) + '\n\n'; }
}
