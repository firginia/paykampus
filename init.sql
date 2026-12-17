-- dijalankan di setiap shard
CREATE TABLE wallets (            -- di-shard (hash wallet_id)
  id INT PRIMARY KEY,
  owner TEXT NOT NULL,
  faculty TEXT,
  balance NUMERIC NOT NULL DEFAULT 0 CHECK (balance >= 0)
);
CREATE TABLE merchants (          -- tabel referensi (direplikasi penuh)
  id INT PRIMARY KEY,
  name TEXT NOT NULL,
  category TEXT NOT NULL
);
CREATE TABLE transactions (       -- di-shard mengikuti wallet_id (co-location)
  id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  wallet_id INT NOT NULL,
  type TEXT NOT NULL,             -- PAY | TRANSFER_OUT | TRANSFER_IN
  amount NUMERIC NOT NULL,
  merchant_id INT,
  ref TEXT,
  created_at TIMESTAMPTZ DEFAULT now()
);
