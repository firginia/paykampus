// Menjalankan benchmark untuk 1, 2, 3 shard secara otomatis (data di-reset & di-seed ulang tiap konfigurasi)
const { execSync, spawn } = require('child_process');
const { Pool } = require('pg');
const URLS = { 'Satu shard (/wallets/7)': '/wallets/7', 'Scatter-gather (/wallets)': '/wallets', 'Replikasi (/merchants)': '/merchants' };
const sleep = ms => new Promise(r => setTimeout(r, ms));
(async () => {
  const rows = [];
  for (const n of [1, 2, 3]) {
    for (const port of [15433, 15434, 15435]) {
      const p = new Pool({ host: 'localhost', port, user: 'postgres', password: 'secret', database: 'campus' });
      await p.query('TRUNCATE wallets, transactions, merchants'); await p.end();
    }
    const srv = spawn('node', ['server.js'], { env: { ...process.env, SHARDS: String(n) }, stdio: 'ignore' });
    await sleep(2000);
    execSync('node seed.js', { stdio: 'ignore' });
    for (const [name, path] of Object.entries(URLS)) {
      const out = execSync(`npx autocannon -c 20 -d 15 -j http://localhost:4100${path}`, { stdio: ['ignore', 'pipe', 'ignore'], maxBuffer: 1e8 }).toString();
      const j = JSON.parse(out);
      rows.push(`| ${n} | ${name} | ${j.requests.average} | ${j.latency.average} | ${j.latency.p99} |`);
      console.log(rows[rows.length - 1]);
    }
    srv.kill(); await sleep(1000);
  }
  console.log('\n| Shard | Skenario | req/s | rata-rata (ms) | p99 (ms) |\n|---|---|---|---|---|\n' + rows.join('\n'));
})();
