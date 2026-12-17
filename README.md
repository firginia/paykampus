# PayKampus - Dompet Digital Kampus Terdistribusi
Express + PostgreSQL (3 shard, Docker Compose). Hash sharding, replikasi tabel merchants, scatter-gather, 2PC.

## Menjalankan
    npm install
    docker compose up -d
    node server.js          # SHARDS=1|2|3 (default 3)
    node seed.js            # isi data contoh
    # buka http://http://localhost:4100
Benchmark otomatis 1/2/3 shard: `node bench.js`
