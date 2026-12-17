const express = require('express');
const { Pool } = require('pg');
const crypto = require('crypto');

const N = Number(process.env.SHARDS || 3);              // jumlah shard aktif: 1, 2, atau 3
const PORTS = [15433, 15434, 15435].slice(0, N);
const shards = PORTS.map(port => {
  const p = new Pool({ host: 'localhost', port, user: 'postgres', password: 'secret',
    database: 'campus', connectionTimeoutMillis: 2000, max: 20 });
  p.on('error', () => {});
  return p;
});

// Shard routing: md5(wallet_id) mod N
const route = id => parseInt(crypto.createHash('md5').update(String(id)).digest('hex').slice(0, 8), 16) % N;

const app = express();
app.use(express.json());
app.use(express.static('public'));

const bad = (m, s = 400) => { const e = new Error(m); e.status = s; return e; };
const h = fn => (req, res) => fn(req, res).catch(e => {
  const down = /timeout|ECONNREFUSED|terminated|ENOTFOUND/i.test((e.message || '') + (e.code || ''));
  res.status(e.status || (down ? 503 : 500)).json({ error: down ? 'Shard tidak tersedia' : (e.message || e.code) });
});

// ---------- Two-Phase Commit (koordinator) ----------
async function twoPC(ops, crash = false) {
  const txid = crypto.randomUUID().slice(0, 8);
  const by = new Map();
  ops.forEach(o => { if (!by.has(o.shard)) by.set(o.shard, []); by.get(o.shard).push(o); });
  const parts = [];
  try {                                                  // FASE 1: PREPARE (voting)
    for (const [s, list] of by) {
      const c = await shards[s].connect();
      const p = { s, c, gid: `pk_${txid}_${s}`, prepared: false };
      parts.push(p);
      await c.query('BEGIN');
      for (const o of list) {
        const r = await c.query(o.sql, o.params);
        if (o.must && r.rowCount === 0) throw bad(o.must, 404);
      }
      await c.query(`PREPARE TRANSACTION '${p.gid}'`);
      p.prepared = true;
    }
  } catch (e) {                                          // ada vote NO -> ABORT semua
    for (const p of parts) {
      try { await p.c.query(p.prepared ? `ROLLBACK PREPARED '${p.gid}'` : 'ROLLBACK'); } catch {}
      p.c.release();
    }
    if (e.status) throw e;
    throw bad(e.code === '23514' ? 'Saldo tidak cukup (shard memilih NO, transaksi dibatalkan)'
      : 'Transaksi dibatalkan: ' + (e.message || e.code), e.code === '23514' ? 409 : 503);
  }
  if (crash) return { crashed: true, txid, gids: parts.map(p => p.gid) };   // simulasi koordinator mati
  const pending = [];                                    // FASE 2: COMMIT
  for (const p of parts) {
    try { await p.c.query(`COMMIT PREPARED '${p.gid}'`); } catch { pending.push(p.gid); }
    p.c.release();
  }
  return { txid, shards: parts.map(p => p.s + 1), pending };
}

// ---------- Query satu shard ----------
app.get('/wallets/:id', h(async (req, res) => {
  const s = route(req.params.id);
  const w = await shards[s].query('SELECT * FROM wallets WHERE id=$1', [req.params.id]);
  if (!w.rowCount) throw bad('Dompet tidak ditemukan', 404);
  const t = await shards[s].query(
    `SELECT t.type, t.amount, t.created_at, m.name AS merchant FROM transactions t
     LEFT JOIN merchants m ON m.id = t.merchant_id WHERE t.wallet_id=$1 ORDER BY t.created_at DESC LIMIT 5`, [req.params.id]);
  res.json({ shard: s + 1, wallet: w.rows[0], recent: t.rows });
}));

app.post('/wallets', h(async (req, res) => {
  const { id, owner, faculty, balance = 0 } = req.body;
  const s = route(id);
  await shards[s].query('INSERT INTO wallets(id,owner,faculty,balance) VALUES($1,$2,$3,$4)', [id, owner, faculty, balance]);
  res.json({ shard: s + 1 });
}));

// Pembayaran ke merchant: satu shard, JOIN lokal ke tabel merchants (replika)
app.post('/pay', h(async (req, res) => {
  const { wallet_id, merchant_id } = req.body;
  const a = Number(req.body.amount);
  if (!(a > 0)) throw bad('Nominal tidak valid');
  const s = route(wallet_id);
  const c = await shards[s].connect();
  try {
    await c.query('BEGIN');
    const u = await c.query('UPDATE wallets SET balance=balance-$1 WHERE id=$2 RETURNING balance', [a, wallet_id]);
    if (!u.rowCount) throw bad('Dompet tidak ditemukan', 404);
    const i = await c.query(
      `INSERT INTO transactions(wallet_id,type,amount,merchant_id)
       SELECT $1::int,'PAY',$2::numeric,m.id FROM merchants m WHERE m.id=$3::int`, [wallet_id, a, merchant_id]);
    if (!i.rowCount) throw bad('Merchant tidak ditemukan', 404);
    await c.query('COMMIT');
    res.json({ shard: s + 1, balance: Number(u.rows[0].balance) });
  } catch (e) {
    await c.query('ROLLBACK').catch(() => {});
    throw e.code === '23514' ? bad('Saldo tidak cukup', 409) : e;
  } finally { c.release(); }
}));

// ---------- Scatter-gather ----------
app.get('/wallets', h(async (req, res) => {              // AP: tetap jawab walau ada shard mati
  const r = await Promise.allSettled(shards.map(db => db.query('SELECT * FROM wallets ORDER BY id')));
  const rows = r.flatMap(x => x.status === 'fulfilled' ? x.value.rows : []).sort((a, b) => a.id - b.id);
  const down = r.map((x, i) => x.status === 'rejected' ? i + 1 : 0).filter(Boolean);
  res.json({ partial: down.length > 0, down_shards: down, count: rows.length, rows });
}));

app.get('/total-balance', h(async (req, res) => {        // CP: harus semua shard, jika tidak total salah
  const parts = await Promise.all(shards.map(db => db.query('SELECT COALESCE(SUM(balance),0) AS s FROM wallets')));
  const per = parts.map(r => Number(r.rows[0].s));
  res.json({ total: per.reduce((a, b) => a + b, 0), per_shard: per });
}));

app.get('/leaderboard', h(async (req, res) => {          // top-5 per shard (map) -> gabung & urut ulang (reduce)
  const parts = await Promise.all(shards.map((db, i) =>
    db.query('SELECT id, owner, faculty, balance::float AS balance FROM wallets ORDER BY balance DESC LIMIT 5')
      .then(r => r.rows.map(x => ({ ...x, shard: i + 1 })))));
  res.json(parts.flat().sort((a, b) => b.balance - a.balance).slice(0, 5));
}));

app.get('/report', h(async (req, res) => {               // pengeluaran per kategori merchant, lintas shard
  const parts = await Promise.all(shards.map(db => db.query(
    `SELECT m.category, COUNT(*)::int AS n, SUM(t.amount)::float AS total
     FROM transactions t JOIN merchants m ON m.id=t.merchant_id WHERE t.type='PAY' GROUP BY m.category`)));
  const acc = {};
  parts.forEach(p => p.rows.forEach(r => {
    acc[r.category] ??= { category: r.category, n: 0, total: 0 };
    acc[r.category].n += r.n; acc[r.category].total += r.total;
  }));
  res.json(Object.values(acc).sort((a, b) => b.total - a.total));
}));

app.get('/stats', h(async (req, res) => {                // sebaran data + status hidup/mati tiap shard
  const r = await Promise.all(shards.map(async (db, i) => {
    const t = Date.now();
    try {
      const q = await db.query(`SELECT (SELECT count(*) FROM wallets)::int AS wallets,
        (SELECT COALESCE(SUM(balance),0) FROM wallets)::float AS balance,
        (SELECT count(*) FROM transactions)::int AS tx`);
      return { shard: i + 1, port: PORTS[i], up: true, ms: Date.now() - t, ...q.rows[0] };
    } catch { return { shard: i + 1, port: PORTS[i], up: false, ms: Date.now() - t }; }
  }));
  res.json({ n: N, shards: r });
}));

// ---------- Tabel referensi (replikasi penuh) ----------
app.get('/merchants', h(async (req, res) => {            // baca dari replika acak + failover
  const order = [...shards.keys()].sort(() => Math.random() - 0.5);
  for (const i of order) {
    try { return res.json({ served_by: i + 1, rows: (await shards[i].query('SELECT * FROM merchants ORDER BY id')).rows }); }
    catch {}
  }
  throw bad('Semua replika tidak tersedia', 503);
}));

app.post('/merchants', h(async (req, res) => {           // tulis ke SEMUA shard secara atomik (2PC)
  const { id, name, category } = req.body;
  const ops = shards.map((_, s) => ({ shard: s, sql: 'INSERT INTO merchants(id,name,category) VALUES($1,$2,$3)', params: [id, name, category] }));
  res.json(await twoPC(ops));
}));

// ---------- Transfer lintas shard (2PC) ----------
app.post('/transfer', h(async (req, res) => {
  const { from, to, crash } = req.body;
  const a = Number(req.body.amount);
  if (!(a > 0) || String(from) === String(to)) throw bad('Input transfer tidak valid');
  const ref = `${from}->${to}`;
  const ops = [
    { shard: route(from), sql: 'UPDATE wallets SET balance=balance-$1 WHERE id=$2', params: [a, from], must: 'Dompet pengirim tidak ditemukan' },
    { shard: route(from), sql: `INSERT INTO transactions(wallet_id,type,amount,ref) VALUES($1,'TRANSFER_OUT',$2,$3)`, params: [from, a, ref] },
    { shard: route(to), sql: 'UPDATE wallets SET balance=balance+$1 WHERE id=$2', params: [a, to], must: 'Dompet penerima tidak ditemukan' },
    { shard: route(to), sql: `INSERT INTO transactions(wallet_id,type,amount,ref) VALUES($1,'TRANSFER_IN',$2,$3)`, params: [to, a, ref] },
  ];
  const r = await twoPC(ops, !!crash);
  if (r.crashed) {
    res.status(202).json({ ...r, note: 'Koordinator dimatikan setelah fase PREPARE. Server akan berhenti.' });
    setTimeout(() => process.exit(1), 200);
    return;
  }
  res.json(r);
}));

// ---------- Admin: transaksi in-doubt ----------
app.get('/admin/prepared', h(async (req, res) => {
  const r = await Promise.allSettled(shards.map(db => db.query('SELECT gid, prepared FROM pg_prepared_xacts')));
  res.json(r.flatMap((x, i) => x.status === 'fulfilled' ? x.value.rows.map(y => ({ shard: i + 1, gid: y.gid, prepared: y.prepared })) : []));
}));

app.post('/admin/recover', h(async (req, res) => {       // action: commit | rollback (opsional: shard + gid untuk satu saja)
  const act = req.body.action === 'rollback' ? 'ROLLBACK' : 'COMMIT';
  const out = [];
  for (const [i, db] of shards.entries()) {
    if (req.body.shard && req.body.shard !== i + 1) continue;
    const q = await db.query('SELECT gid FROM pg_prepared_xacts');
    for (const { gid } of q.rows) {
      if (req.body.gid && req.body.gid !== gid) continue;
      await db.query(`${act} PREPARED '${gid}'`);
      out.push({ shard: i + 1, gid });
    }
  }
  res.json({ action: act, resolved: out });
}));

const WEB = Number(process.env.PORT || 4100);
app.listen(WEB, () => console.log(`PayKampus berjalan dengan ${N} shard -> http://localhost:${WEB}`));
