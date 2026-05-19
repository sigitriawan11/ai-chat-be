# PostgreSQL Best Practices Knowledge Base

> **Untuk**: AI Data Engineer Agent  
> **Tujuan**: Panduan komprehensif PostgreSQL — dari desain skema hingga optimasi performa  
> **Versi PostgreSQL**: 14+

---

## 1. Database Design

### 1.1 Pemilihan Tipe Data yang Tepat

Memilih tipe data yang tepat berdampak langsung pada performa query, ukuran storage, dan integritas data.

#### Tipe Numerik

| Kebutuhan | Tipe yang Direkomendasikan | Hindari |
|---|---|---|
| Bilangan bulat kecil (0–32767) | `SMALLINT` | `INTEGER` (boros storage) |
| Bilangan bulat standar | `INTEGER` | `BIGINT` jika tidak perlu |
| ID auto-increment besar / foreign key lintas tabel | `BIGINT` | `INTEGER` jika data bisa > 2 miliar |
| Nilai moneter / presisi tinggi | `NUMERIC(precision, scale)` | `FLOAT` / `REAL` (rounding error) |
| Kalkulasi ilmiah / approx | `DOUBLE PRECISION` | `NUMERIC` (terlalu lambat) |

```sql
-- ✅ BENAR: presisi untuk uang
amount NUMERIC(15, 2)

-- ❌ SALAH: floating point tidak cocok untuk uang
amount FLOAT
```

#### Tipe Teks

| Kebutuhan | Tipe yang Direkomendasikan | Catatan |
|---|---|---|
| Panjang tetap (kode negara, kode pos) | `CHAR(n)` | Dipadding dengan spasi |
| Panjang variabel dengan batas | `VARCHAR(n)` | Validasi di level DB |
| Teks bebas tanpa batas | `TEXT` | Performanya sama dengan VARCHAR |

> **Catatan**: Di PostgreSQL, `TEXT` dan `VARCHAR` memiliki performa yang **identik**. Tidak ada overhead menggunakan `TEXT`.

#### Tipe Waktu

```sql
-- Gunakan TIMESTAMPTZ untuk data yang melewati zona waktu (RECOMMENDED)
created_at  TIMESTAMPTZ DEFAULT NOW()

-- Gunakan TIMESTAMP (tanpa tz) hanya jika data sudah dipastikan UTC atau lokal
event_time  TIMESTAMP

-- Gunakan DATE untuk tanggal saja (lebih hemat vs TIMESTAMP)
birth_date  DATE

-- Gunakan TIME WITH TIME ZONE untuk waktu berulang lintas zona
open_time   TIMETZ
```

#### Tipe Khusus yang Sering Diabaikan

```sql
-- Boolean: jangan pakai SMALLINT atau CHAR(1)
is_active   BOOLEAN DEFAULT TRUE

-- UUID: untuk distributed ID
id          UUID DEFAULT gen_random_uuid()

-- JSONB: untuk semi-structured data (lebih cepat dari JSON)
metadata    JSONB

-- Array: untuk set nilai sederhana (hindari relasi many-to-many sederhana)
tags        TEXT[]

-- Enum: untuk set nilai tetap
status      order_status  -- custom ENUM type

-- IP Address
ip_addr     INET  -- bisa juga CIDR untuk subnet
```

```sql
-- Contoh membuat ENUM
CREATE TYPE order_status AS ENUM ('pending', 'processing', 'shipped', 'delivered', 'cancelled');
```

---

### 1.2 Normalization vs Denormalization

#### Normalization (OLTP — Transaksi Harian)

Normalisasi meminimalkan redundansi dan menjaga integritas data.

**Kapan normalize:**
- Sistem OLTP (INSERT/UPDATE/DELETE tinggi)
- Data sering berubah
- Integritas data adalah prioritas utama
- Storage terbatas

```sql
-- ✅ 3NF: data tidak redundan
CREATE TABLE customers (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    email       VARCHAR(255) UNIQUE NOT NULL
);

CREATE TABLE orders (
    id          SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers(id),
    total       NUMERIC(12, 2) NOT NULL,
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE order_items (
    id          SERIAL PRIMARY KEY,
    order_id    INTEGER NOT NULL REFERENCES orders(id),
    product_id  INTEGER NOT NULL REFERENCES products(id),
    quantity    INTEGER NOT NULL,
    unit_price  NUMERIC(10, 2) NOT NULL
);
```

#### Denormalization (OLAP — Analitik)

Denormalisasi sengaja menambah redundansi untuk mempercepat READ.

**Kapan denormalize:**
- Data warehouse / reporting
- Query kompleks dengan banyak JOIN
- Data jarang berubah (append-only atau batch update)
- Performa baca adalah prioritas

```sql
-- ✅ Denormalized: satu tabel untuk analytics, tidak perlu JOIN
CREATE TABLE order_facts (
    order_id        BIGINT,
    order_date      DATE,
    customer_id     BIGINT,
    customer_name   VARCHAR(100),  -- redundan, tapi cepat untuk query
    customer_email  VARCHAR(255),  -- redundan
    product_id      BIGINT,
    product_name    VARCHAR(200),  -- redundan
    category_name   VARCHAR(100),  -- redundan
    quantity        INTEGER,
    unit_price      NUMERIC(10,2),
    total_amount    NUMERIC(12,2)
);
```

**Strategi Hybrid**: Gunakan **Materialized Views** untuk mendapat keuntungan keduanya:

```sql
-- Normalized di tabel asli, denormalized via materialized view
CREATE MATERIALIZED VIEW order_summary AS
SELECT
    o.id AS order_id,
    o.created_at::DATE AS order_date,
    c.name AS customer_name,
    SUM(oi.quantity * oi.unit_price) AS total_amount,
    COUNT(oi.id) AS item_count
FROM orders o
JOIN customers c ON c.id = o.customer_id
JOIN order_items oi ON oi.order_id = o.id
GROUP BY o.id, o.created_at, c.name;

-- Refresh secara berkala (misalnya via pg_cron)
REFRESH MATERIALIZED VIEW CONCURRENTLY order_summary;
```

---

### 1.3 Primary Key: SERIAL vs UUID vs IDENTITY

#### SERIAL (Legacy, PostgreSQL < 10)

```sql
-- SERIAL adalah shorthand untuk sequence + default
id SERIAL PRIMARY KEY
-- Ekuivalen dengan:
id INTEGER NOT NULL DEFAULT nextval('table_id_seq')
```

**Kekurangan SERIAL**: tidak standar SQL, sequence tersembunyi, sulit di-merge dari beberapa sumber.

#### IDENTITY (Direkomendasikan, PostgreSQL 10+)

```sql
-- GENERATED ALWAYS AS IDENTITY: tidak bisa di-override tanpa OVERRIDING SYSTEM VALUE
id INTEGER GENERATED ALWAYS AS IDENTITY PRIMARY KEY

-- GENERATED BY DEFAULT: bisa di-override (lebih fleksibel untuk migrasi data)
id BIGINT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY
```

> **Rekomendasi**: Gunakan `BIGINT GENERATED ALWAYS AS IDENTITY` untuk tabel OLTP baru.

#### UUID

```sql
-- Memerlukan extension pgcrypto atau pg_uuidv7
CREATE EXTENSION IF NOT EXISTS pgcrypto;

id UUID DEFAULT gen_random_uuid() PRIMARY KEY
```

**Kapan pakai UUID:**
- Sistem terdistribusi / microservices (ID tidak bentrok antar node)
- ID tidak boleh bisa ditebak secara sequential
- Data di-merge dari beberapa database

**Kekurangan UUID v4:**
- 16 bytes vs 4-8 bytes untuk integer → index lebih besar
- Random insertion → B-tree fragmentation (index bloat)
- Kurang human-readable

**Solusi: UUID v7** (berurutan berdasarkan waktu, PostgreSQL 17+ native atau via extension):

```sql
-- UUID v7: time-ordered, menghindari index fragmentation
-- Gunakan library: pg_uuidv7
CREATE EXTENSION IF NOT EXISTS pg_uuidv7;
id UUID DEFAULT uuid_generate_v7() PRIMARY KEY
```

#### Perbandingan

| Kriteria | SERIAL/IDENTITY | UUID v4 | UUID v7 |
|---|---|---|---|
| Storage | 4–8 bytes | 16 bytes | 16 bytes |
| Performa INSERT | ✅ Cepat | ⚠️ Lambat (fragmentation) | ✅ Cepat |
| Distributed-safe | ❌ | ✅ | ✅ |
| Human-readable | ✅ | ❌ | ❌ |
| Sequential | ✅ | ❌ | ✅ |

---

### 1.4 Foreign Key & Constraint Best Practices

#### Foreign Key

```sql
-- Selalu definisikan ON DELETE behavior secara eksplisit
ALTER TABLE orders
    ADD CONSTRAINT fk_orders_customer
    FOREIGN KEY (customer_id)
    REFERENCES customers(id)
    ON DELETE RESTRICT    -- mencegah hapus customer yang punya orders
    ON UPDATE CASCADE;    -- update customer_id otomatis propagate

-- Opsi ON DELETE:
-- RESTRICT   : tolak DELETE jika ada child record (default, aman)
-- CASCADE    : hapus child record ikut terhapus (hati-hati!)
-- SET NULL   : set FK ke NULL saat parent dihapus
-- SET DEFAULT: set ke nilai default
-- NO ACTION  : seperti RESTRICT, tapi dicek di akhir transaksi
```

#### Constraints Penting

```sql
CREATE TABLE products (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    sku         VARCHAR(50) NOT NULL,
    name        VARCHAR(200) NOT NULL,
    price       NUMERIC(10, 2) NOT NULL,
    stock       INTEGER NOT NULL DEFAULT 0,
    category_id INTEGER REFERENCES categories(id) ON DELETE SET NULL,

    -- CHECK constraint: validasi logika bisnis di level DB
    CONSTRAINT chk_price_positive  CHECK (price > 0),
    CONSTRAINT chk_stock_non_neg   CHECK (stock >= 0),

    -- UNIQUE constraint (otomatis membuat index)
    CONSTRAINT uq_product_sku      UNIQUE (sku),

    -- Composite UNIQUE
    CONSTRAINT uq_product_name_cat UNIQUE (name, category_id)
);
```

#### NOT NULL vs CHECK

```sql
-- Gunakan NOT NULL untuk kolom wajib
email VARCHAR(255) NOT NULL

-- Gunakan CHECK untuk validasi nilai
CONSTRAINT chk_email_format CHECK (email ~* '^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$')

-- DEFERRABLE constraint: dicek di akhir transaksi (berguna untuk bulk insert circular dependency)
CONSTRAINT fk_self_ref FOREIGN KEY (parent_id) REFERENCES categories(id) DEFERRABLE INITIALLY DEFERRED
```

---

### 1.5 Table Partitioning

Partitioning membagi tabel besar menjadi potongan lebih kecil (partisi), meningkatkan performa query dan manajemen data.

#### Range Partitioning (Paling Umum)

Ideal untuk data time-series (log, transaksi, events).

```sql
-- Tabel induk
CREATE TABLE sales (
    id          BIGINT GENERATED ALWAYS AS IDENTITY,
    sale_date   DATE NOT NULL,
    amount      NUMERIC(12, 2),
    region_id   INTEGER
) PARTITION BY RANGE (sale_date);

-- Buat partisi per bulan
CREATE TABLE sales_2024_01 PARTITION OF sales
    FOR VALUES FROM ('2024-01-01') TO ('2024-02-01');

CREATE TABLE sales_2024_02 PARTITION OF sales
    FOR VALUES FROM ('2024-02-01') TO ('2024-03-01');

-- Otomatis dengan pg_partman (extension)
-- SELECT partman.create_parent('public.sales', 'sale_date', 'native', 'monthly');
```

#### List Partitioning

Ideal untuk data berdasarkan kategori diskrit (region, status, tipe).

```sql
CREATE TABLE orders (
    id      BIGINT GENERATED ALWAYS AS IDENTITY,
    region  VARCHAR(20) NOT NULL,
    amount  NUMERIC(12, 2)
) PARTITION BY LIST (region);

CREATE TABLE orders_asia    PARTITION OF orders FOR VALUES IN ('ID', 'SG', 'MY', 'TH');
CREATE TABLE orders_europe  PARTITION OF orders FOR VALUES IN ('DE', 'FR', 'GB', 'NL');
CREATE TABLE orders_america PARTITION OF orders FOR VALUES IN ('US', 'CA', 'BR', 'MX');

-- Default partition untuk nilai tak terduga
CREATE TABLE orders_other   PARTITION OF orders DEFAULT;
```

#### Hash Partitioning

Ideal untuk distribusi merata tanpa logika bisnis tertentu.

```sql
CREATE TABLE user_events (
    id      BIGINT GENERATED ALWAYS AS IDENTITY,
    user_id BIGINT NOT NULL,
    event   TEXT
) PARTITION BY HASH (user_id);

-- Bagi menjadi 4 partisi (modulus=4)
CREATE TABLE user_events_0 PARTITION OF user_events FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE user_events_1 PARTITION OF user_events FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE user_events_2 PARTITION OF user_events FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE user_events_3 PARTITION OF user_events FOR VALUES WITH (MODULUS 4, REMAINDER 3);
```

#### Tips Partitioning

```sql
-- Index harus dibuat di setiap partisi (atau buat di parent untuk semua sekaligus)
CREATE INDEX ON sales (sale_date);  -- berlaku untuk semua partisi

-- Constraint Exclusion: PostgreSQL otomatis skip partisi yang tidak relevan
-- Pastikan WHERE clause menggunakan kolom partition key
SELECT * FROM sales WHERE sale_date BETWEEN '2024-01-01' AND '2024-01-31';
-- → hanya scan sales_2024_01, skip partisi lainnya

-- Cek partisi yang digunakan
EXPLAIN SELECT * FROM sales WHERE sale_date = '2024-01-15';
```

---

### 1.6 Inheritance Table Pattern

Table inheritance di PostgreSQL memungkinkan tabel anak mewarisi kolom dari tabel induk.

```sql
-- Tabel induk (parent)
CREATE TABLE vehicles (
    id           SERIAL PRIMARY KEY,
    make         VARCHAR(50) NOT NULL,
    model        VARCHAR(100) NOT NULL,
    year         SMALLINT NOT NULL,
    created_at   TIMESTAMPTZ DEFAULT NOW()
);

-- Tabel anak mewarisi semua kolom parent
CREATE TABLE cars (
    doors        SMALLINT,
    trunk_volume NUMERIC(5,1)  -- liter
) INHERITS (vehicles);

CREATE TABLE motorcycles (
    type         VARCHAR(30)   -- sport, cruiser, touring
) INHERITS (vehicles);

-- Query di parent akan include data dari semua anak
SELECT * FROM vehicles;           -- semua kendaraan
SELECT * FROM ONLY vehicles;      -- hanya baris di vehicles, tanpa inheritance
SELECT * FROM cars;               -- hanya mobil

-- Cek tabel asal setiap baris
SELECT tableoid::regclass AS source_table, * FROM vehicles;
```

> **Peringatan**: Table inheritance di PostgreSQL tidak support foreign key dari/ke tabel anak. Untuk kebanyakan kasus modern, **partitioning** lebih direkomendasikan daripada inheritance.

---

## 2. Indexing Strategy

### 2.1 Jenis-Jenis Index: Kapan Pakai Masing-Masing

#### B-tree (Default — Paling Sering Dipakai)

```sql
-- Cocok untuk: =, <, >, <=, >=, BETWEEN, LIKE 'prefix%', ORDER BY, GROUP BY
CREATE INDEX idx_orders_created ON orders (created_at);
CREATE INDEX idx_users_email ON users (email);

-- B-tree TIDAK efektif untuk:
-- LIKE '%suffix' atau LIKE '%middle%'
-- Full-text search
-- Array containment
```

#### Hash Index

```sql
-- Cocok untuk: hanya operator = (equality check)
-- Lebih kecil dan cepat dari B-tree untuk equality-only queries
CREATE INDEX idx_sessions_token ON sessions USING HASH (token);

-- TIDAK cocok untuk: range queries, ORDER BY, LIKE
```

#### GIN (Generalized Inverted Index)

```sql
-- Cocok untuk: JSONB, Array, Full-text search, tsvector
-- Lambat saat INSERT/UPDATE, cepat saat SELECT

-- Untuk JSONB
CREATE INDEX idx_products_metadata ON products USING GIN (metadata);
-- Query: SELECT * FROM products WHERE metadata @> '{"color": "red"}';

-- Untuk Array
CREATE INDEX idx_articles_tags ON articles USING GIN (tags);
-- Query: SELECT * FROM articles WHERE tags @> ARRAY['postgresql'];

-- Untuk Full-text search
CREATE INDEX idx_docs_search ON documents USING GIN (to_tsvector('english', content));
-- Query: SELECT * FROM documents WHERE to_tsvector('english', content) @@ to_tsquery('postgresql');
```

#### GiST (Generalized Search Tree)

```sql
-- Cocok untuk: geometri/PostGIS, range types, full-text search (alternatif GIN)
-- Lebih lambat dari GIN untuk FTS, tapi mendukung lebih banyak operasi

-- Untuk range type
CREATE INDEX idx_bookings_period ON bookings USING GIST (during);
-- Query: SELECT * FROM bookings WHERE during && '[2024-01-01, 2024-01-31]'::daterange;

-- Untuk PostGIS
CREATE INDEX idx_locations_geom ON locations USING GIST (geom);
-- Query: SELECT * FROM locations WHERE ST_DWithin(geom, ST_Point(106.8, -6.2), 5000);
```

#### BRIN (Block Range Index)

```sql
-- Cocok untuk: tabel SANGAT besar dengan data yang berkorelasi dengan urutan fisik
-- (time-series, log, event tables yang di-insert secara sequential)
-- Ukuran index sangat kecil, tapi kurang presisi

CREATE INDEX idx_logs_created ON logs USING BRIN (created_at);
-- Efektif jika data di-insert secara sequential berdasarkan created_at

-- Konfigurasi pages_per_range (default: 128 halaman per range)
CREATE INDEX idx_logs_created ON logs USING BRIN (created_at) WITH (pages_per_range = 64);
```

#### Perbandingan Ringkas

| Tipe Index | Use Case | Ukuran | Build Speed | Query Speed |
|---|---|---|---|---|
| B-tree | General purpose, range, sort | Medium | Fast | Fast |
| Hash | Equality only | Small | Fast | Fast |
| GIN | JSONB, Array, FTS | Large | Slow | Very Fast |
| GiST | Geometry, ranges | Medium | Medium | Medium |
| BRIN | Large sequential data | Very Small | Very Fast | Slow-Medium |

---

### 2.2 Composite Index & Urutan Kolom

Urutan kolom dalam composite index sangat kritis untuk efektivitasnya.

```sql
-- Aturan: letakkan kolom paling selektif DI DEPAN
-- Index (a, b, c) bisa dipakai untuk query:
--   WHERE a = ?
--   WHERE a = ? AND b = ?
--   WHERE a = ? AND b = ? AND c = ?
--   ORDER BY a, b, c
-- TIDAK bisa dipakai untuk:
--   WHERE b = ?  (tanpa a)
--   WHERE c = ?  (tanpa a dan b)

-- Contoh tabel orders
CREATE INDEX idx_orders_status_created
    ON orders (status, created_at DESC);

-- ✅ Pakai index: filter by status + sort by created_at
SELECT * FROM orders WHERE status = 'pending' ORDER BY created_at DESC;

-- ✅ Pakai index: filter by status saja
SELECT * FROM orders WHERE status = 'pending';

-- ❌ Tidak pakai index: skip leading column
SELECT * FROM orders WHERE created_at > '2024-01-01';
-- → Untuk ini, buat index terpisah: CREATE INDEX ON orders (created_at);
```

```sql
-- Equality columns duluan, range/sort columns belakang
CREATE INDEX idx_users_country_created
    ON users (country_code, created_at);

-- Query yang optimal:
SELECT * FROM users
WHERE country_code = 'ID'
  AND created_at BETWEEN '2024-01-01' AND '2024-12-31'
ORDER BY created_at DESC;
```

---

### 2.3 Partial Index & Expression Index

#### Partial Index

Index yang hanya mencakup subset baris — lebih kecil dan lebih cepat.

```sql
-- Hanya index baris aktif (asumsi: 90% baris is_active = FALSE)
CREATE INDEX idx_users_active ON users (email)
    WHERE is_active = TRUE;

-- Query ini akan memakai partial index:
SELECT * FROM users WHERE email = 'user@example.com' AND is_active = TRUE;

-- Partial index untuk soft-delete pattern
CREATE INDEX idx_orders_pending ON orders (created_at)
    WHERE deleted_at IS NULL AND status = 'pending';
```

#### Expression Index (Functional Index)

Index pada ekspresi atau fungsi dari kolom.

```sql
-- Case-insensitive search
CREATE INDEX idx_users_email_lower ON users (LOWER(email));
-- Query: SELECT * FROM users WHERE LOWER(email) = LOWER('User@Example.com');

-- Index pada JSONB field tertentu
CREATE INDEX idx_products_color ON products ((metadata->>'color'));
-- Query: SELECT * FROM products WHERE metadata->>'color' = 'red';

-- Index pada computed value
CREATE INDEX idx_orders_year ON orders (EXTRACT(YEAR FROM created_at));
-- Query: SELECT * FROM orders WHERE EXTRACT(YEAR FROM created_at) = 2024;

-- Index pada text search vector (precomputed)
CREATE INDEX idx_articles_fts ON articles USING GIN (to_tsvector('english', title || ' ' || body));
```

---

### 2.4 Index pada Foreign Key

**Selalu** buat index pada kolom foreign key — PostgreSQL tidak membuat index FK secara otomatis!

```sql
-- Foreign key tanpa index → full table scan saat JOIN atau DELETE parent
CREATE TABLE order_items (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id   BIGINT NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id BIGINT NOT NULL REFERENCES products(id)
);

-- ✅ Wajib buat index untuk setiap FK column
CREATE INDEX idx_order_items_order_id   ON order_items (order_id);
CREATE INDEX idx_order_items_product_id ON order_items (product_id);
```

```sql
-- Script untuk menemukan FK tanpa index (jalankan di production)
SELECT
    tc.table_name,
    kcu.column_name,
    ccu.table_name AS foreign_table
FROM information_schema.table_constraints AS tc
JOIN information_schema.key_column_usage AS kcu
    ON tc.constraint_name = kcu.constraint_name
JOIN information_schema.constraint_column_usage AS ccu
    ON ccu.constraint_name = tc.constraint_name
WHERE tc.constraint_type = 'FOREIGN KEY'
  AND NOT EXISTS (
      SELECT 1 FROM pg_indexes pi
      WHERE pi.tablename = tc.table_name
        AND pi.indexdef LIKE '%' || kcu.column_name || '%'
  );
```

---

### 2.5 Monitoring Index Usage & Unused Index

```sql
-- Index yang tidak pernah dipakai (kandidat untuk dihapus)
SELECT
    schemaname,
    tablename,
    indexname,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size,
    idx_scan AS times_used
FROM pg_stat_user_indexes
WHERE idx_scan = 0
  AND indexrelname NOT LIKE '%pkey%'  -- jangan hapus primary key
ORDER BY pg_relation_size(indexrelid) DESC;

-- Index yang paling sering dipakai
SELECT
    schemaname,
    tablename,
    indexname,
    idx_scan,
    idx_tup_read,
    idx_tup_fetch,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size
FROM pg_stat_user_indexes
ORDER BY idx_scan DESC
LIMIT 20;

-- Ratio index hit vs sequential scan per tabel
SELECT
    relname AS table_name,
    seq_scan,
    idx_scan,
    ROUND(idx_scan::NUMERIC / NULLIF(seq_scan + idx_scan, 0) * 100, 2) AS index_usage_pct
FROM pg_stat_user_tables
ORDER BY seq_scan DESC;
```

---

### 2.6 REINDEX & VACUUM Strategy

#### VACUUM

VACUUM membersihkan dead tuples (baris yang sudah dihapus/diupdate tapi belum dibersihkan).

```sql
-- VACUUM biasa: membersihkan dead tuples, tidak lock tabel
VACUUM orders;

-- VACUUM ANALYZE: bersihkan + update statistik query planner
VACUUM ANALYZE orders;

-- VACUUM FULL: reclaim storage, tapi LOCK tabel! Hindari di production tanpa maintenance window
VACUUM FULL orders;

-- VACUUM VERBOSE: lihat detail proses
VACUUM VERBOSE ANALYZE orders;

-- Cek tabel yang butuh vacuum (dead tuples tinggi)
SELECT
    schemaname,
    relname AS table_name,
    n_dead_tup AS dead_tuples,
    n_live_tup AS live_tuples,
    ROUND(n_dead_tup::NUMERIC / NULLIF(n_live_tup + n_dead_tup, 0) * 100, 2) AS dead_pct,
    last_vacuum,
    last_autovacuum
FROM pg_stat_user_tables
WHERE n_dead_tup > 1000
ORDER BY n_dead_tup DESC;
```

#### Autovacuum Tuning

```sql
-- postgresql.conf — tuning autovacuum untuk tabel aktif
autovacuum = on
autovacuum_vacuum_scale_factor = 0.01   -- trigger vacuum saat 1% baris jadi dead (default: 0.2)
autovacuum_analyze_scale_factor = 0.005 -- trigger analyze saat 0.5% baris berubah (default: 0.1)
autovacuum_vacuum_cost_delay = 2ms      -- kurangi delay untuk tabel aktif (default: 2ms di PG14+)

-- Per-tabel override (untuk tabel sangat aktif)
ALTER TABLE orders SET (
    autovacuum_vacuum_scale_factor = 0.01,
    autovacuum_analyze_scale_factor = 0.005
);
```

#### REINDEX

```sql
-- Rebuild index yang bloated atau corrupt
REINDEX INDEX idx_orders_created;

-- Rebuild semua index di tabel
REINDEX TABLE orders;

-- REINDEX CONCURRENTLY: tidak lock tabel (PostgreSQL 12+)
REINDEX INDEX CONCURRENTLY idx_orders_created;
REINDEX TABLE CONCURRENTLY orders;

-- Cek index bloat (index yang perlu di-reindex)
SELECT
    schemaname,
    tablename,
    indexname,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size,
    round(100 * pg_relation_size(indexrelid)::NUMERIC /
          NULLIF(pg_total_relation_size(indexrelid), 0), 2) AS bloat_pct
FROM pg_stat_user_indexes
ORDER BY pg_relation_size(indexrelid) DESC
LIMIT 20;
```

---

## 3. Query Performance

### 3.1 EXPLAIN & EXPLAIN ANALYZE — Cara Membaca

`EXPLAIN` menampilkan query execution plan tanpa menjalankan query.  
`EXPLAIN ANALYZE` menjalankan query dan menampilkan statistik aktual.

```sql
-- Syntax dasar
EXPLAIN SELECT * FROM orders WHERE customer_id = 123;

-- ANALYZE: jalankan query, tampilkan waktu aktual
EXPLAIN ANALYZE SELECT * FROM orders WHERE customer_id = 123;

-- Format lengkap dengan semua informasi
EXPLAIN (ANALYZE, BUFFERS, VERBOSE, FORMAT TEXT)
SELECT * FROM orders o
JOIN customers c ON c.id = o.customer_id
WHERE o.created_at > NOW() - INTERVAL '7 days';
```

#### Cara Membaca Output EXPLAIN

```
Seq Scan on orders  (cost=0.00..1543.00 rows=500 width=120)
                           ↑           ↑      ↑       ↑
                    startup cost  total cost  estimated rows  row width (bytes)

-- Dengan ANALYZE:
Seq Scan on orders  (cost=0.00..1543.00 rows=500 width=120)
                    (actual time=0.025..15.432 rows=487 loops=1)
                                   ↑         ↑      ↑       ↑
                           first row time  total time  actual rows  iterations
```

#### Node Types yang Perlu Dipahami

| Node | Arti | Kapan Bagus | Kapan Buruk |
|---|---|---|---|
| `Seq Scan` | Full table scan | Tabel kecil atau fetch >10% baris | Tabel besar dengan filter selektif |
| `Index Scan` | Pakai index, fetch row dari heap | Query selektif | — |
| `Index Only Scan` | Pakai index, **tidak** ke heap | ✅ Paling efisien | — |
| `Bitmap Index Scan` | Index scan + bitmap untuk multiple ranges | Multiple conditions | — |
| `Nested Loop` | Join: untuk setiap baris outer, scan inner | Inner table kecil | Inner table besar |
| `Hash Join` | Build hash table, probe | Medium-large tables | Sangat besar (butuh work_mem) |
| `Merge Join` | Join dua sorted input | Sorted data, large tables | — |
| `Sort` | Explicit sort | — | rows >> work_mem → disk spill |
| `Hash` | Build hash table | — | Spill ke disk jika work_mem kurang |

#### Red Flags dalam EXPLAIN Output

```sql
-- ❗ Rows estimate jauh berbeda dari actual (statistik usang → jalankan ANALYZE)
-- estimated: rows=5  actual: rows=50000

-- ❗ Seq Scan pada tabel besar dengan filter selektif → butuh index

-- ❗ Sort dengan "(Disk)" → work_mem kurang
-- Sort  (cost=... rows=...)
--   Sort Method: external merge  Disk: 15432kB   ← problem!

-- ❗ Hash Batches > 1 → work_mem kurang untuk hash join
-- Hash  (cost=...)
--   Buckets: 1024  Batches: 8  Memory Usage: 4096kB   ← batches > 1 = disk

-- ❗ Loops tinggi pada Nested Loop → N+1 query pattern
-- Nested Loop  (actual time=... rows=1 loops=50000)   ← 50000 iterations!
```

---

### 3.2 pg_stat_statements — Monitoring Query Lambat

`pg_stat_statements` adalah extension bawaan untuk melacak statistik semua query.

```sql
-- Aktifkan di postgresql.conf
-- shared_preload_libraries = 'pg_stat_statements'
-- pg_stat_statements.max = 10000
-- pg_stat_statements.track = all

-- Install extension
CREATE EXTENSION IF NOT EXISTS pg_stat_statements;

-- Query paling lambat berdasarkan total waktu
SELECT
    round(total_exec_time::NUMERIC, 2) AS total_ms,
    calls,
    round(mean_exec_time::NUMERIC, 2) AS avg_ms,
    round(stddev_exec_time::NUMERIC, 2) AS stddev_ms,
    rows,
    round(100.0 * shared_blks_hit / NULLIF(shared_blks_hit + shared_blks_read, 0), 2) AS cache_hit_pct,
    query
FROM pg_stat_statements
ORDER BY total_exec_time DESC
LIMIT 20;

-- Query paling lambat per-eksekusi (outlier)
SELECT
    round(mean_exec_time::NUMERIC, 2) AS avg_ms,
    round(max_exec_time::NUMERIC, 2) AS max_ms,
    calls,
    query
FROM pg_stat_statements
WHERE calls > 10  -- abaikan query yang jarang dijalankan
ORDER BY mean_exec_time DESC
LIMIT 20;

-- Query dengan cache hit rendah (banyak disk read)
SELECT
    round(mean_exec_time::NUMERIC, 2) AS avg_ms,
    calls,
    shared_blks_read AS disk_reads,
    shared_blks_hit AS cache_hits,
    round(100.0 * shared_blks_hit / NULLIF(shared_blks_hit + shared_blks_read, 0), 2) AS cache_hit_pct,
    query
FROM pg_stat_statements
WHERE shared_blks_read > 1000
ORDER BY shared_blks_read DESC
LIMIT 20;

-- Reset statistik (setelah tuning)
SELECT pg_stat_statements_reset();
```

#### Log Query Lambat (postgresql.conf)

```ini
# Log query yang lebih lambat dari threshold
log_min_duration_statement = 1000  # log query > 1 detik (dalam ms)
log_min_duration_statement = 0     # log SEMUA query (hanya untuk debugging)

# Format log
log_line_prefix = '%t [%p]: [%l-1] user=%u,db=%d,app=%a,client=%h '
log_checkpoints = on
log_connections = on
log_lock_waits = on
log_temp_files = 0  # log semua penggunaan temp file
```

---

### 3.3 work_mem & shared_buffers Tuning

#### shared_buffers

Cache data PostgreSQL di memory. **Pengaturan paling berpengaruh**.

```ini
# postgresql.conf

# Rekomendasi: 25% dari total RAM
# Server 16GB RAM → shared_buffers = 4GB
shared_buffers = 4GB

# Rekomendasi: 75% dari total RAM (petunjuk untuk OS page cache)
effective_cache_size = 12GB
```

```sql
-- Cek cache hit ratio (target: > 99%)
SELECT
    sum(heap_blks_read) AS heap_read,
    sum(heap_blks_hit) AS heap_hit,
    round(100.0 * sum(heap_blks_hit) / NULLIF(sum(heap_blks_hit) + sum(heap_blks_read), 0), 2) AS cache_hit_pct
FROM pg_statio_user_tables;

-- Jika cache_hit_pct < 95% → pertimbangkan naikkan shared_buffers
```

#### work_mem

Memory untuk operasi sorting dan hashing **per operasi** (bukan per koneksi).

```ini
# Default: 4MB (terlalu kecil untuk query analitik)
# Hati-hati: satu query kompleks bisa punya banyak sort/hash nodes
# Formula: (total_RAM * 0.25) / (max_connections * 2)

# Untuk OLTP (banyak koneksi)
work_mem = 16MB

# Untuk analitik (sedikit koneksi, query kompleks)
work_mem = 256MB
```

```sql
-- Set work_mem per session untuk query analitik berat
SET work_mem = '512MB';
SELECT ... FROM large_table GROUP BY ... ORDER BY ...;
RESET work_mem;

-- Set untuk satu transaction
BEGIN;
SET LOCAL work_mem = '256MB';
SELECT ...; -- pakai 256MB
COMMIT;     -- kembali ke default
```

#### Parameter Lainnya

```ini
# Ukuran WAL buffer (tulis WAL ke disk)
wal_buffers = 64MB   # default: auto (sekitar 3% shared_buffers)

# Checkpoint settings (batch write ke disk)
checkpoint_completion_target = 0.9    # tulis secara bertahap (lebih smooth I/O)
checkpoint_timeout = 15min            # max interval antar checkpoint
max_wal_size = 4GB                    # batasi ukuran WAL sebelum checkpoint dipaksa

# Untuk SSD (bukan HDD)
random_page_cost = 1.1                # default 4.0 (cocok HDD), SSD = 1.1
effective_io_concurrency = 200        # SSD parallelism (default: 1)
```

---

### 3.4 Connection Pooling dengan PgBouncer

Setiap koneksi PostgreSQL = 1 proses OS ≈ 5–10 MB RAM. Connection pooling wajib untuk aplikasi production.

#### Mode PgBouncer

| Mode | Cara Kerja | Cocok Untuk |
|---|---|---|
| **Session** | 1 client = 1 server connection selama session | Kompatibilitas penuh (prepared statements, SET, LISTEN) |
| **Transaction** | Server connection dikembalikan ke pool setelah setiap transaksi | OLTP — **paling umum dipakai** |
| **Statement** | Server connection dikembalikan setelah setiap statement | Tidak support multi-statement transactions |

#### Konfigurasi pgbouncer.ini

```ini
[databases]
myapp_db = host=localhost port=5432 dbname=myapp

[pgbouncer]
listen_port = 6432
listen_addr = 127.0.0.1
auth_type = scram-sha-256
auth_file = /etc/pgbouncer/userlist.txt

# Pool mode: transaction adalah default terbaik untuk OLTP
pool_mode = transaction

# Koneksi ke PostgreSQL
max_client_conn = 1000        # maksimum client yang bisa connect ke pgbouncer
default_pool_size = 20        # koneksi ke postgres per database/user pair
min_pool_size = 5             # koneksi minimal yang dijaga
reserve_pool_size = 5         # koneksi cadangan saat pool penuh

# Timeout
server_idle_timeout = 600     # tutup idle server connection setelah 10 menit
client_idle_timeout = 0       # 0 = tidak ada timeout untuk client idle
query_timeout = 0             # 0 = tidak ada timeout query

# Logging
log_connections = 0
log_disconnections = 0
log_pooler_errors = 1

# Admin
admin_users = postgres
stats_users = stats_user
```

#### Monitoring PgBouncer

```sql
-- Connect ke pgbouncer admin (port 6432, database "pgbouncer")
SHOW POOLS;      -- status setiap pool
SHOW STATS;      -- statistik traffic
SHOW CLIENTS;    -- semua client connections
SHOW SERVERS;    -- semua server connections
SHOW CONFIG;     -- konfigurasi aktif
```

#### Best Practices PgBouncer

```python
# Hindari fitur ini di transaction mode:
# ❌ SET statement (gunakan search_path di connection string)
# ❌ LISTEN/NOTIFY (gunakan session mode untuk ini)
# ❌ Advisory locks (sesi-spesifik)
# ❌ Prepared statements (atau aktifkan: server_reset_query = DEALLOCATE ALL)

# ✅ Connection string yang aman
DATABASE_URL="postgresql://user:pass@localhost:6432/myapp?options=-csearch_path%3Dmyschema"
```

---

### 3.5 Parallel Query Execution

PostgreSQL dapat membagi satu query ke beberapa worker processes untuk mempercepat operasi besar.

#### Konfigurasi

```ini
# postgresql.conf

# Jumlah maksimum worker untuk seluruh server
max_worker_processes = 8

# Jumlah worker per query (default: 2)
max_parallel_workers_per_gather = 4

# Total worker untuk parallel queries di seluruh server
max_parallel_workers = 8

# Minimum ukuran tabel untuk dipertimbangkan parallel (default: 8MB)
min_parallel_table_scan_size = 8MB
min_parallel_index_scan_size = 512kB

# Cost untuk memulai parallel worker (kurangi untuk lebih agresif)
parallel_setup_cost = 1000    # default: 1000
parallel_tuple_cost = 0.1     # default: 0.1
```

#### Cara Kerja & Contoh

```sql
-- Cek apakah query menggunakan parallel execution
EXPLAIN ANALYZE
SELECT region, SUM(amount) FROM sales GROUP BY region;

-- Output yang menunjukkan parallel execution:
-- Finalize GroupAggregate  (cost=...)
--   ->  Gather  (cost=... workers planned: 3)    ← 3 workers + 1 leader = 4 proses
--         ->  Partial HashAggregate  (cost=...)
--               ->  Parallel Seq Scan on sales  (cost=...)

-- Paksa parallel untuk session tertentu (testing)
SET max_parallel_workers_per_gather = 4;
SET parallel_setup_cost = 0;

-- Matikan parallel untuk query tertentu
SET max_parallel_workers_per_gather = 0;
```

#### Operasi yang Bisa Parallel

```sql
-- ✅ Parallel Seq Scan
SELECT COUNT(*) FROM large_table;

-- ✅ Parallel Hash Join (PG 11+)
SELECT * FROM orders o JOIN customers c ON c.id = o.customer_id;

-- ✅ Parallel Aggregation
SELECT category, AVG(price) FROM products GROUP BY category;

-- ✅ Parallel Sort (PG 14+)
SELECT * FROM events ORDER BY timestamp DESC;

-- ❌ Tidak bisa parallel:
-- Subquery yang mengembalikan SRF (set-returning functions)
-- Queries dengan LIMIT tanpa ORDER BY yang jelas
-- CTE dengan MATERIALIZED
-- Queries yang memodifikasi data (INSERT/UPDATE/DELETE)
```

#### Parallel untuk CREATE INDEX

```sql
-- Gunakan multiple workers saat membuat index besar
SET max_parallel_maintenance_workers = 4;
CREATE INDEX idx_sales_date ON sales (sale_date);

-- Atau per-index
CREATE INDEX idx_sales_date ON sales (sale_date)
    WITH (parallel_workers = 4);
```

---

## 4. Data Types PostgreSQL

### 4.1 JSONB vs JSON — Kapan Pakai Mana

| Aspek | `JSON` | `JSONB` |
|---|---|---|
| Storage | Teks asli (verbatim) | Binary terdekomposisi |
| Validasi | ✅ Saat INSERT | ✅ Saat INSERT |
| Indexing | ❌ Tidak bisa GIN/GiST | ✅ Bisa GIN, expression index |
| Query speed | Lambat (re-parse tiap query) | Cepat (sudah binary) |
| Write speed | Sedikit lebih cepat | Sedikit lebih lambat |
| Preserves order | ✅ Ya | ❌ Tidak (key diurutkan ulang) |
| Duplicate keys | ✅ Disimpan semua | ❌ Key terakhir menang |

**Rekomendasi: Selalu pakai `JSONB`** kecuali kamu butuh menjaga urutan key atau duplikat key.

```sql
-- ✅ Gunakan JSONB
CREATE TABLE products (
    id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name     VARCHAR(200) NOT NULL,
    metadata JSONB        -- attributes, tags, extra fields
);

-- Insert
INSERT INTO products (name, metadata) VALUES
('Laptop Pro', '{"brand": "Dell", "ram_gb": 16, "tags": ["laptop", "pro"]}');

-- Query operator JSONB
SELECT * FROM products WHERE metadata->>'brand' = 'Dell';           -- value sebagai TEXT
SELECT * FROM products WHERE metadata->'ram_gb' = '16'::jsonb;     -- value sebagai JSONB
SELECT * FROM products WHERE metadata @> '{"brand": "Dell"}';       -- containment (GIN-friendly)
SELECT * FROM products WHERE metadata ? 'brand';                    -- key exists
SELECT * FROM products WHERE metadata ?| ARRAY['brand', 'color'];  -- any key exists
SELECT * FROM products WHERE metadata ?& ARRAY['brand', 'ram_gb']; -- all keys exist

-- Nested access
SELECT metadata->'specs'->>'cpu' FROM products;
SELECT metadata#>>'{specs,cpu}' FROM products;  -- path operator

-- Modifikasi
UPDATE products SET metadata = metadata || '{"color": "silver"}'::jsonb WHERE id = 1;
UPDATE products SET metadata = metadata - 'color' WHERE id = 1;  -- hapus key

-- Expand JSONB ke baris (jsonb_each)
SELECT key, value FROM products, jsonb_each(metadata) WHERE id = 1;

-- Index GIN untuk query @>, ?, ?|, ?&
CREATE INDEX idx_products_meta ON products USING GIN (metadata);

-- Index GIN pada operator jsonb_path_ops (lebih kecil, hanya support @>)
CREATE INDEX idx_products_meta_path ON products USING GIN (metadata jsonb_path_ops);

-- Expression index untuk satu field spesifik (lebih efisien jika query sering)
CREATE INDEX idx_products_brand ON products ((metadata->>'brand'));
```

#### JSONPath (PostgreSQL 12+)

```sql
-- JSONPath: query XPath-style untuk JSONB
SELECT jsonb_path_query(metadata, '$.tags[*]') FROM products;

-- Filter dengan JSONPath
SELECT * FROM products
WHERE jsonb_path_exists(metadata, '$.tags[*] ? (@ == "laptop")');

-- Gunakan di WHERE dengan operator @?
SELECT * FROM products WHERE metadata @? '$.ram_gb ? (@ > 8)';
```

---

### 4.2 ARRAY Type & Operatornya

Array di PostgreSQL adalah first-class type — bisa digunakan di kolom, index, dan query.

```sql
-- Deklarasi kolom array
CREATE TABLE articles (
    id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    title    TEXT NOT NULL,
    tags     TEXT[],             -- array 1D
    scores   INTEGER[],
    matrix   INTEGER[][]         -- array 2D (jarang dipakai)
);

-- Insert array
INSERT INTO articles (title, tags, scores) VALUES
('PostgreSQL Guide', ARRAY['postgresql', 'database', 'sql'], ARRAY[95, 87, 92]),
('Redis Basics', '{"redis", "cache", "nosql"}', '{80, 75}');  -- syntax alternatif

-- Akses elemen (1-indexed!)
SELECT tags[1] FROM articles;           -- elemen pertama
SELECT tags[1:2] FROM articles;         -- slice: elemen 1 dan 2
SELECT array_length(tags, 1) FROM articles;  -- panjang dimensi 1

-- Operator array
SELECT * FROM articles WHERE tags @> ARRAY['postgresql'];   -- contains (superset)
SELECT * FROM articles WHERE tags <@ ARRAY['postgresql', 'database', 'sql', 'extra']; -- contained by (subset)
SELECT * FROM articles WHERE tags && ARRAY['postgresql', 'redis'];  -- overlap (ada irisan)
SELECT * FROM articles WHERE 'postgresql' = ANY(tags);     -- elemen exists
SELECT * FROM articles WHERE 'postgresql' != ALL(tags);    -- tidak ada elemen ini

-- Manipulasi array
SELECT array_append(tags, 'new-tag') FROM articles;        -- tambah elemen
SELECT array_prepend('first-tag', tags) FROM articles;     -- tambah di depan
SELECT array_cat(tags, ARRAY['x', 'y']) FROM articles;     -- gabungkan
SELECT array_remove(tags, 'postgresql') FROM articles;     -- hapus elemen
SELECT array_replace(tags, 'old', 'new') FROM articles;    -- ganti elemen

-- Unnest: array ke baris
SELECT id, unnest(tags) AS tag FROM articles;

-- Aggregate ke array
SELECT array_agg(name ORDER BY name) FROM users;

-- Index GIN untuk operator @>, &&, <@
CREATE INDEX idx_articles_tags ON articles USING GIN (tags);
```

---

### 4.3 ENUM Type

ENUM adalah tipe data dengan set nilai tetap yang telah terdefinisi.

```sql
-- Buat tipe ENUM
CREATE TYPE order_status AS ENUM ('pending', 'processing', 'shipped', 'delivered', 'cancelled');
CREATE TYPE user_role    AS ENUM ('guest', 'member', 'moderator', 'admin');
CREATE TYPE priority_lvl AS ENUM ('low', 'medium', 'high', 'critical');

-- Gunakan di tabel
CREATE TABLE orders (
    id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    status  order_status NOT NULL DEFAULT 'pending'
);

-- Query ENUM
SELECT * FROM orders WHERE status = 'pending';
SELECT * FROM orders WHERE status > 'pending';   -- perbandingan ordinal (sesuai urutan definisi)
SELECT * FROM orders WHERE status IN ('pending', 'processing');

-- Casting
SELECT 'pending'::order_status;

-- Lihat nilai ENUM yang ada
SELECT enumlabel FROM pg_enum
JOIN pg_type ON pg_type.oid = pg_enum.enumtypid
WHERE pg_type.typname = 'order_status'
ORDER BY enumsortorder;

-- Tambah nilai baru (tidak bisa hapus atau reorder tanpa recreate)
ALTER TYPE order_status ADD VALUE 'on_hold' AFTER 'processing';
ALTER TYPE order_status ADD VALUE 'returned' BEFORE 'cancelled';

-- Rename nilai (PostgreSQL 10+)
ALTER TYPE order_status RENAME VALUE 'cancelled' TO 'canceled';
```

**Kelebihan ENUM:**
- Storage efisien (4 bytes, bukan TEXT)
- Validasi otomatis di level DB
- Nilai terurut secara ordinal

**Kekurangan ENUM:**
- Sulit dimodifikasi (tambah nilai bisa, hapus tidak bisa tanpa recreate)
- Tidak fleksibel untuk set nilai yang sering berubah
- Alternatif: tabel lookup + FK (lebih fleksibel, lebih relasional)

---

### 4.4 UUID

UUID (Universally Unique Identifier) adalah 128-bit identifier yang unik secara global.

```sql
-- Extension yang tersedia
CREATE EXTENSION IF NOT EXISTS pgcrypto;   -- gen_random_uuid() (v4)
CREATE EXTENSION IF NOT EXISTS "uuid-ossp"; -- uuid_generate_v4(), uuid_generate_v1(), dll

-- UUID v4: random, tidak berurutan
id UUID DEFAULT gen_random_uuid() PRIMARY KEY

-- UUID v7: time-ordered (butuh extension pg_uuidv7, atau PostgreSQL 17 native)
-- Sangat direkomendasikan untuk mengganti UUID v4 di tabel aktif
CREATE EXTENSION IF NOT EXISTS pg_uuidv7;
id UUID DEFAULT uuid_generate_v7() PRIMARY KEY

-- Contoh UUID
SELECT gen_random_uuid();
-- → 550e8400-e29b-41d4-a716-446655440000

-- Casting dari string
SELECT '550e8400-e29b-41d4-a716-446655440000'::UUID;

-- UUID sebagai FK
CREATE TABLE sessions (
    id          UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    user_id     UUID NOT NULL REFERENCES users(id),
    created_at  TIMESTAMPTZ DEFAULT NOW()
);
```

**UUID di Aplikasi Node.js/TypeScript:**

```typescript
import { randomUUID } from 'crypto';  // Node.js 14.17+

const id = randomUUID();  // lebih cepat dari DB-generated untuk insert massal
```

---

### 4.5 TIMESTAMP vs TIMESTAMPTZ

Perbedaan krusial yang sering menyebabkan bug di aplikasi multi-timezone.

| Aspek | `TIMESTAMP` | `TIMESTAMPTZ` |
|---|---|---|
| Nama lengkap | TIMESTAMP WITHOUT TIME ZONE | TIMESTAMP WITH TIME ZONE |
| Storage | 8 bytes | 8 bytes |
| Timezone aware | ❌ Tidak | ✅ Ya |
| Disimpan sebagai | Nilai literal (no conversion) | UTC di storage |
| Ditampilkan sebagai | Nilai apa adanya | Sesuai timezone session |

```sql
-- TIMESTAMPTZ: direkomendasikan untuk hampir semua kasus
-- Disimpan sebagai UTC, ditampilkan sesuai timezone session
SET timezone = 'Asia/Jakarta';  -- UTC+7

CREATE TABLE events (
    id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name       TEXT NOT NULL,
    happens_at TIMESTAMPTZ NOT NULL  -- ✅ timezone-aware
);

INSERT INTO events (name, happens_at) VALUES
('Meeting', '2024-06-01 09:00:00+07');  -- input WIB

-- Query: ditampilkan dalam timezone session (Asia/Jakarta)
SELECT happens_at FROM events;
-- → 2024-06-01 09:00:00+07

-- Ubah timezone display
SET timezone = 'UTC';
SELECT happens_at FROM events;
-- → 2024-06-01 02:00:00+00  (sama titik waktu, beda representasi)

-- AT TIME ZONE: konversi eksplisit
SELECT happens_at AT TIME ZONE 'America/New_York' FROM events;

-- TIMESTAMP: pakai hanya jika sudah yakin data selalu UTC atau lokal tanpa konversi
-- Misalnya: nilai yang diinput user untuk "waktu lokal mereka" tanpa info TZ
appointment_time TIMESTAMP  -- "Jam 9 pagi" tanpa peduli TZ mana

-- NOW() vs CURRENT_TIMESTAMP vs LOCALTIMESTAMP
SELECT NOW();               -- TIMESTAMPTZ: waktu sekarang dengan TZ
SELECT CURRENT_TIMESTAMP;   -- sama dengan NOW()
SELECT LOCALTIMESTAMP;      -- TIMESTAMP: waktu sekarang tanpa TZ

-- Manipulasi waktu
SELECT NOW() + INTERVAL '7 days';
SELECT NOW() - INTERVAL '1 hour 30 minutes';
SELECT DATE_TRUNC('month', NOW());   -- awal bulan ini
SELECT EXTRACT(HOUR FROM NOW());     -- jam sekarang
SELECT AGE(NOW(), '2000-01-01'::DATE);  -- selisih waktu
```

---

### 4.6 NUMERIC vs FLOAT vs DECIMAL

#### Perbandingan

| Tipe | Presisi | Storage | Kecepatan | Use Case |
|---|---|---|---|---|
| `SMALLINT` | Exact, integer | 2 bytes | Sangat cepat | Angka kecil |
| `INTEGER` | Exact, integer | 4 bytes | Sangat cepat | Counter, ID |
| `BIGINT` | Exact, integer | 8 bytes | Cepat | ID besar, counter |
| `NUMERIC(p,s)` | Exact, decimal | Variable | Lambat | Uang, akuntansi |
| `DECIMAL(p,s)` | Exact, decimal | Variable | Lambat | Alias NUMERIC |
| `REAL` | Approx, 6 digit | 4 bytes | Sangat cepat | Kalkulasi ilmiah |
| `DOUBLE PRECISION` | Approx, 15 digit | 8 bytes | Cepat | Kalkulasi ilmiah |

```sql
-- NUMERIC(precision, scale)
-- precision = total digit, scale = digit setelah koma
price    NUMERIC(10, 2)  -- max: 99999999.99
tax_rate NUMERIC(5, 4)   -- max: 9.9999 (persentase)
quantity NUMERIC(15, 3)  -- presisi tinggi untuk inventory

-- NUMERIC tanpa parameter = presisi tidak terbatas (lebih lambat)
big_number NUMERIC  -- hindari di kolom yang sering di-query

-- Float: JANGAN untuk uang! Rounding error!
SELECT 0.1::FLOAT + 0.2::FLOAT;
-- → 0.30000000000000004  ❌ SALAH!

SELECT 0.1::NUMERIC + 0.2::NUMERIC;
-- → 0.3  ✅ BENAR

-- Kasus di mana FLOAT/DOUBLE PRECISION OK:
-- - Koordinat GPS (latitude, longitude)
-- - Nilai sensor fisik
-- - Kalkulasi statistik/ML
-- - Persentase non-kritis

lat  DOUBLE PRECISION,  -- -90 to 90
lng  DOUBLE PRECISION   -- -180 to 180

-- Konversi aman
SELECT round(0.1::FLOAT + 0.2::FLOAT, 10)::NUMERIC;  -- konversi ke NUMERIC setelah kalkulasi
```

---

## 5. PostgreSQL Specific Features

### 5.1 CTE (WITH Clause) & Recursive CTE

CTE (Common Table Expressions) membuat query kompleks lebih mudah dibaca dan dipelihara.

#### CTE Dasar

```sql
-- CTE dasar: nama query sementara dalam satu statement
WITH
active_customers AS (
    SELECT id, name, email
    FROM customers
    WHERE is_active = TRUE
),
recent_orders AS (
    SELECT customer_id, COUNT(*) AS order_count, SUM(total) AS total_spent
    FROM orders
    WHERE created_at > NOW() - INTERVAL '90 days'
    GROUP BY customer_id
)
SELECT
    c.name,
    c.email,
    COALESCE(o.order_count, 0) AS orders_last_90d,
    COALESCE(o.total_spent, 0) AS spent_last_90d
FROM active_customers c
LEFT JOIN recent_orders o ON o.customer_id = c.id
ORDER BY total_spent DESC NULLS LAST;
```

#### CTE vs Subquery

```sql
-- Subquery: bisa di-optimize oleh planner (di-"inline")
SELECT * FROM orders
WHERE customer_id IN (SELECT id FROM customers WHERE country = 'ID');

-- CTE MATERIALIZED: selalu dieksekusi terpisah (materialized, tidak di-inline)
-- Berguna untuk "optimization fence" atau ketika hasil CTE dipakai beberapa kali
WITH top_customers AS MATERIALIZED (
    SELECT id FROM customers ORDER BY lifetime_value DESC LIMIT 1000
)
SELECT * FROM orders WHERE customer_id IN (SELECT id FROM top_customers);

-- CTE NOT MATERIALIZED: eksplisit minta planner untuk inline (default di PG12+)
WITH filtered AS NOT MATERIALIZED (
    SELECT * FROM products WHERE category = 'electronics'
)
SELECT * FROM filtered WHERE price < 1000000;
```

#### Recursive CTE

Digunakan untuk hierarchical/tree data (kategori, org chart, BOM, graph traversal).

```sql
-- Contoh: kategori hierarkis (tree structure)
CREATE TABLE categories (
    id        INTEGER PRIMARY KEY,
    name      VARCHAR(100) NOT NULL,
    parent_id INTEGER REFERENCES categories(id)  -- NULL = root
);

-- Ambil seluruh subtree dari kategori tertentu
WITH RECURSIVE category_tree AS (
    -- Anchor: node awal
    SELECT id, name, parent_id, 0 AS depth, ARRAY[id] AS path
    FROM categories
    WHERE id = 1  -- mulai dari category id=1

    UNION ALL

    -- Recursive: join ke anak-anaknya
    SELECT c.id, c.name, c.parent_id, ct.depth + 1, ct.path || c.id
    FROM categories c
    JOIN category_tree ct ON ct.id = c.parent_id
    WHERE NOT c.id = ANY(ct.path)  -- cycle detection!
)
SELECT
    repeat('  ', depth) || name AS tree_view,
    depth,
    path
FROM category_tree
ORDER BY path;

-- Contoh output:
-- Electronics          (depth 0)
--   Computers          (depth 1)
--     Laptops          (depth 2)
--     Desktops         (depth 2)
--   Phones             (depth 1)
```

```sql
-- Contoh: graph traversal (cari semua rute dari A ke B)
WITH RECURSIVE routes AS (
    SELECT from_city, to_city, distance, ARRAY[from_city, to_city] AS visited
    FROM roads
    WHERE from_city = 'Jakarta'

    UNION ALL

    SELECT r.from_city, r.to_city, rt.distance + r.distance, rt.visited || r.to_city
    FROM roads r
    JOIN routes rt ON rt.to_city = r.from_city
    WHERE NOT r.to_city = ANY(rt.visited)  -- hindari cycle
      AND array_length(rt.visited, 1) < 10  -- batasi kedalaman
)
SELECT visited, distance FROM routes WHERE to_city = 'Surabaya'
ORDER BY distance;
```

---

### 5.2 Window Functions

Window functions menghitung nilai berdasarkan "jendela" (set baris terkait) tanpa melakukan GROUP BY.

```sql
-- Sintaks dasar
function_name() OVER (
    [PARTITION BY column]  -- reset per kelompok
    [ORDER BY column]      -- urutan dalam window
    [ROWS/RANGE BETWEEN ...]  -- definisi frame
)
```

#### Ranking Functions

```sql
SELECT
    name,
    department,
    salary,
    ROW_NUMBER()   OVER (PARTITION BY department ORDER BY salary DESC) AS row_num,
    RANK()         OVER (PARTITION BY department ORDER BY salary DESC) AS rank,        -- ada gap saat tie
    DENSE_RANK()   OVER (PARTITION BY department ORDER BY salary DESC) AS dense_rank,  -- tidak ada gap
    PERCENT_RANK() OVER (PARTITION BY department ORDER BY salary DESC) AS pct_rank,   -- 0.0 - 1.0
    NTILE(4)       OVER (PARTITION BY department ORDER BY salary DESC) AS quartile     -- bagi ke N bucket
FROM employees;

-- Filter top-N per group (ROW_NUMBER trick)
SELECT * FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) AS rn
    FROM employees
) ranked
WHERE rn <= 3;  -- top 3 gaji per departemen
```

#### Aggregate Window Functions

```sql
SELECT
    order_date,
    amount,
    SUM(amount)  OVER (ORDER BY order_date) AS running_total,           -- cumulative sum
    AVG(amount)  OVER (ORDER BY order_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS moving_avg_7d,
    SUM(amount)  OVER (PARTITION BY DATE_TRUNC('month', order_date)) AS monthly_total,
    amount / SUM(amount) OVER (PARTITION BY DATE_TRUNC('month', order_date)) AS pct_of_month
FROM orders;
```

#### Lead/Lag & First/Last Value

```sql
SELECT
    sale_date,
    amount,
    LAG(amount, 1)  OVER (ORDER BY sale_date) AS prev_day,      -- nilai baris sebelumnya
    LEAD(amount, 1) OVER (ORDER BY sale_date) AS next_day,      -- nilai baris berikutnya
    amount - LAG(amount, 1) OVER (ORDER BY sale_date) AS day_over_day_change,

    FIRST_VALUE(amount) OVER (PARTITION BY DATE_TRUNC('month', sale_date) ORDER BY sale_date) AS month_first,
    LAST_VALUE(amount)  OVER (
        PARTITION BY DATE_TRUNC('month', sale_date)
        ORDER BY sale_date
        ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING  -- penting untuk LAST_VALUE!
    ) AS month_last
FROM daily_sales;
```

#### Frame Specification

```sql
-- ROWS BETWEEN: berdasarkan jumlah baris fisik
-- RANGE BETWEEN: berdasarkan nilai (dengan ORDER BY)

ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW    -- dari awal sampai baris ini
ROWS BETWEEN 3 PRECEDING AND 1 FOLLOWING            -- 3 baris sebelum sampai 1 setelah
ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING    -- dari baris ini sampai akhir
RANGE BETWEEN INTERVAL '7 days' PRECEDING AND CURRENT ROW  -- 7 hari terakhir (butuh ORDER BY TIMESTAMPTZ)
```

---

### 5.3 LATERAL JOIN

`LATERAL` memungkinkan subquery di sebelah kanan JOIN untuk referensi kolom dari tabel di sebelah kiri.

```sql
-- Tanpa LATERAL: subquery tidak bisa referensi tabel luar
-- Dengan LATERAL: seperti "for each row, run this subquery"

-- Contoh: ambil 3 order terbaru untuk setiap customer
SELECT c.name, recent.*
FROM customers c
LEFT JOIN LATERAL (
    SELECT id, total, created_at
    FROM orders o
    WHERE o.customer_id = c.id       -- ← referensi c.id dari outer query
    ORDER BY created_at DESC
    LIMIT 3
) recent ON TRUE;

-- Tanpa LATERAL (cara lama: ROW_NUMBER trick — lebih lambat)
SELECT c.name, o.id, o.total, o.created_at
FROM customers c
LEFT JOIN (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY created_at DESC) AS rn
    FROM orders
) o ON o.customer_id = c.id AND o.rn <= 3;
```

```sql
-- LATERAL dengan set-returning function
SELECT u.name, log_entry.*
FROM users u
LEFT JOIN LATERAL jsonb_array_elements(u.activity_log) AS log_entry ON TRUE;

-- LATERAL untuk kalkulasi per-baris
SELECT
    p.name,
    stats.avg_price,
    stats.order_count
FROM products p
LEFT JOIN LATERAL (
    SELECT
        AVG(oi.unit_price) AS avg_price,
        COUNT(*) AS order_count
    FROM order_items oi
    WHERE oi.product_id = p.id
      AND oi.created_at > NOW() - INTERVAL '30 days'
) stats ON TRUE;

-- LATERAL dengan UNNEST (expand array per row)
SELECT t.id, tag
FROM articles t, LATERAL UNNEST(t.tags) AS tag
WHERE tag LIKE 'post%';
```

---

### 5.4 UPSERT dengan ON CONFLICT

INSERT + UPDATE dalam satu atomic statement.

```sql
-- ON CONFLICT DO NOTHING: abaikan jika konflik
INSERT INTO users (email, name)
VALUES ('user@example.com', 'John')
ON CONFLICT (email) DO NOTHING;

-- ON CONFLICT DO UPDATE: update jika konflik (true UPSERT)
INSERT INTO users (email, name, updated_at)
VALUES ('user@example.com', 'John Updated', NOW())
ON CONFLICT (email)
DO UPDATE SET
    name       = EXCLUDED.name,       -- EXCLUDED = nilai yang dicoba di-insert
    updated_at = EXCLUDED.updated_at;

-- ON CONFLICT pada composite unique constraint
INSERT INTO product_inventory (product_id, warehouse_id, quantity)
VALUES (1, 5, 100)
ON CONFLICT (product_id, warehouse_id)
DO UPDATE SET
    quantity   = product_inventory.quantity + EXCLUDED.quantity,  -- increment
    updated_at = NOW();

-- ON CONFLICT dengan constraint name
INSERT INTO orders (id, status)
VALUES (123, 'processing')
ON CONFLICT ON CONSTRAINT orders_pkey
DO UPDATE SET status = EXCLUDED.status
WHERE orders.status != 'shipped';  -- WHERE: hanya update jika kondisi terpenuhi

-- Cek apakah row baru di-insert atau di-update
INSERT INTO counters (key, count)
VALUES ('page_views', 1)
ON CONFLICT (key)
DO UPDATE SET count = counters.count + 1
RETURNING *, (xmax = 0) AS is_inserted;  -- xmax = 0 berarti baru di-insert
```

---

### 5.5 RETURNING Clause

`RETURNING` mengembalikan data dari baris yang dimodifikasi — tanpa perlu SELECT terpisah.

```sql
-- INSERT ... RETURNING
INSERT INTO users (name, email)
VALUES ('Alice', 'alice@example.com')
RETURNING id, name, created_at;
-- → langsung dapat id yang di-generate

-- UPDATE ... RETURNING
UPDATE orders SET status = 'shipped', shipped_at = NOW()
WHERE id = 42
RETURNING id, status, shipped_at, customer_id;

-- DELETE ... RETURNING (berguna untuk soft-delete atau audit)
DELETE FROM sessions
WHERE expires_at < NOW()
RETURNING id, user_id, created_at;  -- log session yang expired

-- RETURNING dengan CTE: powerful pattern untuk chaining
WITH deleted_items AS (
    DELETE FROM cart_items
    WHERE cart_id = 99
    RETURNING product_id, quantity, unit_price
),
order_insert AS (
    INSERT INTO orders (customer_id, status)
    VALUES (42, 'pending')
    RETURNING id
)
INSERT INTO order_items (order_id, product_id, quantity, unit_price)
SELECT oi.id, di.product_id, di.quantity, di.unit_price
FROM order_insert oi, deleted_items di;
-- → Pindahkan cart ke order dalam satu roundtrip!

-- Bulk insert dengan RETURNING
INSERT INTO products (name, price)
SELECT name, price FROM product_staging
RETURNING id, name;
```

---

### 5.6 Generated Columns

Kolom yang nilainya otomatis dihitung dari kolom lain — selalu konsisten, tidak perlu trigger.

```sql
-- GENERATED ALWAYS AS ... STORED: dihitung saat INSERT/UPDATE, disimpan di disk
CREATE TABLE products (
    id            BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name          VARCHAR(200) NOT NULL,
    price_cents   INTEGER NOT NULL,            -- harga dalam sen
    tax_rate      NUMERIC(4, 2) NOT NULL DEFAULT 0.11,

    -- Generated column: otomatis dihitung
    price_rupiah  NUMERIC(12, 2) GENERATED ALWAYS AS (price_cents / 100.0) STORED,
    price_with_tax NUMERIC(12, 2) GENERATED ALWAYS AS (price_cents / 100.0 * (1 + tax_rate)) STORED
);

-- Insert: tidak perlu isi generated columns
INSERT INTO products (name, price_cents, tax_rate)
VALUES ('Laptop', 1500000, 0.11);

-- Otomatis tersedia
SELECT name, price_rupiah, price_with_tax FROM products;
-- → 15000.00, 16650.00

-- Contoh lain: full-text search vector (sangat berguna!)
CREATE TABLE articles (
    id       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    title    TEXT NOT NULL,
    body     TEXT NOT NULL,
    search_vector TSVECTOR GENERATED ALWAYS AS (
        setweight(to_tsvector('english', COALESCE(title, '')), 'A') ||
        setweight(to_tsvector('english', COALESCE(body, '')), 'B')
    ) STORED
);

CREATE INDEX idx_articles_fts ON articles USING GIN (search_vector);

-- Query FTS yang selalu up-to-date
SELECT title FROM articles
WHERE search_vector @@ to_tsquery('english', 'postgresql & performance');

-- Contoh: normalisasi nama
CREATE TABLE customers (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_name  VARCHAR(100) NOT NULL,
    last_name   VARCHAR(100) NOT NULL,
    full_name   TEXT GENERATED ALWAYS AS (first_name || ' ' || last_name) STORED,
    email       VARCHAR(255) NOT NULL,
    email_lower TEXT GENERATED ALWAYS AS (LOWER(email)) STORED  -- untuk case-insensitive search
);

CREATE UNIQUE INDEX idx_customers_email ON customers (email_lower);
```

**Batasan Generated Columns:**
- Hanya `STORED` (bukan `VIRTUAL`) yang didukung PostgreSQL saat ini
- Tidak bisa referensi kolom generated lain
- Tidak bisa punya nilai DEFAULT
- Tidak bisa di-INSERT/UPDATE secara manual

---

### 5.7 Table Inheritance (Revisited — PostgreSQL-Specific)

Selain yang telah dibahas di bagian 1.6, berikut penggunaan lanjutan inheritance.

```sql
-- Multi-level inheritance
CREATE TABLE animals (
    id          SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    weight_kg   NUMERIC(6, 2)
);

CREATE TABLE mammals (
    fur_color   VARCHAR(50)
) INHERITS (animals);

CREATE TABLE dogs (
    breed       VARCHAR(100),
    is_trained  BOOLEAN DEFAULT FALSE
) INHERITS (mammals);

-- dogs mewarisi: id, name, weight_kg (dari animals) + fur_color (dari mammals)
INSERT INTO dogs (name, weight_kg, fur_color, breed)
VALUES ('Rex', 28.5, 'brown', 'German Shepherd');

-- Query hierarchical
SELECT * FROM animals;          -- semua: animals + mammals + dogs
SELECT * FROM ONLY animals;     -- hanya baris di animals (tidak termasuk anak)
SELECT * FROM dogs;             -- hanya dogs

-- tableoid untuk tahu asal tabel
SELECT tableoid::regclass AS source, name FROM animals;

-- Cek inheritance tree
SELECT
    parent.relname AS parent_table,
    child.relname  AS child_table
FROM pg_inherits i
JOIN pg_class parent ON parent.oid = i.inhparent
JOIN pg_class child  ON child.oid  = i.inhrelid;
```

**Kapan Table Inheritance vs Partitioning:**

| Kriteria | Inheritance | Partitioning |
|---|---|---|
| Tujuan | Model OOP/subtype | Split data besar |
| Foreign key ke parent | ❌ Tidak bisa | ✅ Bisa (via parent) |
| Unique constraint across partitions | ❌ Tidak bisa | ✅ Bisa di PostgreSQL 11+ |
| Query pruning otomatis | ❌ Manual | ✅ Otomatis (constraint exclusion) |
| Index shared | ❌ Tiap tabel sendiri | ✅ Bisa di parent |
| Use case modern | Jarang | ✅ Direkomendasikan |

> **Rekomendasi 2024+**: Gunakan **declarative partitioning** untuk split data besar. Gunakan **inheritance** hanya untuk polymorphic data model yang membutuhkan kolom berbeda per subtype.

---

## 6. Maintenance & Administration

### 6.1 VACUUM & AUTOVACUUM Tuning

#### Mengapa VACUUM Diperlukan

PostgreSQL menggunakan MVCC (Multi-Version Concurrency Control): UPDATE tidak menimpa baris lama, melainkan membuat versi baru. Baris lama yang sudah tidak terpakai disebut **dead tuples** — VACUUM-lah yang membersihkannya.

```sql
-- Cek kondisi vacuum setiap tabel
SELECT
    schemaname,
    relname                         AS table_name,
    n_live_tup                      AS live_rows,
    n_dead_tup                      AS dead_rows,
    round(n_dead_tup::NUMERIC / NULLIF(n_live_tup + n_dead_tup, 0) * 100, 2) AS dead_pct,
    last_vacuum::DATE,
    last_autovacuum::DATE,
    last_analyze::DATE,
    last_autoanalyze::DATE,
    vacuum_count,
    autovacuum_count
FROM pg_stat_user_tables
ORDER BY n_dead_tup DESC
LIMIT 20;
```

#### Perintah VACUUM

```sql
-- VACUUM biasa: bersihkan dead tuples, tidak kunci tabel, tidak kembalikan disk space ke OS
VACUUM orders;

-- VACUUM ANALYZE: bersihkan + update statistik planner (paling sering dipakai manual)
VACUUM ANALYZE orders;

-- VACUUM FULL: kembalikan space ke OS, tapi EKSKLUSIF LOCK tabel → hindari di production!
-- Gunakan hanya saat maintenance window atau pakai alternatif: pg_repack
VACUUM FULL orders;

-- VACUUM VERBOSE: tampilkan detail proses
VACUUM VERBOSE ANALYZE orders;

-- Cek apakah VACUUM aktif berjalan
SELECT pid, query, state, now() - query_start AS duration
FROM pg_stat_activity
WHERE query ILIKE '%vacuum%';
```

#### Autovacuum Tuning (postgresql.conf)

```ini
# Global settings
autovacuum = on                          # jangan pernah matikan!
autovacuum_max_workers = 5               # default: 3 — naikkan untuk server sibuk
autovacuum_naptime = 30s                 # seberapa sering autovacuum check (default: 1min)

# Threshold trigger vacuum: threshold + scale_factor * n_live_tup
autovacuum_vacuum_threshold = 50         # minimal dead tuples (default: 50)
autovacuum_vacuum_scale_factor = 0.02    # 2% dari tabel (default: 0.2 = 20%)

# Threshold trigger analyze
autovacuum_analyze_threshold = 50
autovacuum_analyze_scale_factor = 0.01   # 1% (default: 0.1 = 10%)

# Cost-based throttling (hindari autovacuum menguras I/O)
autovacuum_vacuum_cost_delay = 2ms       # jeda antar vacuum "cost unit" (default: 2ms PG14+)
autovacuum_vacuum_cost_limit = 400       # budget cost per naptime (default: -1 = ikuti vacuum_cost_limit=200)

# Freeze tuning (cegah transaction ID wraparound — SANGAT PENTING)
autovacuum_freeze_max_age = 200000000    # default: 200 juta (jangan naikkan terlalu tinggi)
```

```sql
-- Override per-tabel untuk tabel sangat aktif (misalnya: orders, events, logs)
ALTER TABLE orders SET (
    autovacuum_vacuum_scale_factor   = 0.01,
    autovacuum_analyze_scale_factor  = 0.005,
    autovacuum_vacuum_cost_delay     = 2,
    autovacuum_vacuum_cost_limit     = 800
);

-- Cek setting per-tabel
SELECT relname, reloptions FROM pg_class WHERE reloptions IS NOT NULL;
```

#### pg_repack — Alternatif VACUUM FULL

```bash
# Install pg_repack (tidak lock tabel seperti VACUUM FULL)
# pg_repack membangun ulang tabel di background, lalu swap atomic
pg_repack -d mydb -t orders           # repack tabel orders
pg_repack -d mydb --only-indexes -t orders  # repack hanya index
pg_repack -d mydb                     # repack seluruh database
```

---

### 6.2 ANALYZE — Kapan Dijalankan

`ANALYZE` mengumpulkan statistik distribusi data yang digunakan query planner untuk memilih execution plan terbaik.

```sql
-- ANALYZE manual (tidak lock tabel)
ANALYZE orders;
ANALYZE;  -- seluruh database

-- ANALYZE kolom tertentu (lebih cepat)
ANALYZE orders (customer_id, created_at, status);

-- Cek kapan terakhir di-analyze
SELECT relname, last_analyze, last_autoanalyze, n_mod_since_analyze
FROM pg_stat_user_tables
WHERE n_mod_since_analyze > 10000  -- banyak perubahan sejak analyze terakhir
ORDER BY n_mod_since_analyze DESC;
```

**Kapan ANALYZE perlu dijalankan manual:**
- Setelah bulk INSERT/UPDATE/DELETE besar (misal: data migration)
- Setelah `COPY` sejumlah besar data
- Setelah membuat tabel baru dan mengisi data
- Ketika query planner memilih plan yang buruk (suspicious seq scan pada tabel besar)
- Setelah mengubah `default_statistics_target`

```ini
# Naikkan statistik untuk kolom dengan distribusi tidak merata (default: 100)
# postgresql.conf
default_statistics_target = 100  # default sudah cukup untuk kebanyakan kasus
```

```sql
-- Naikkan target untuk kolom spesifik yang sering di-filter
ALTER TABLE orders ALTER COLUMN status SET STATISTICS 500;
ANALYZE orders (status);

-- Cek current statistics target per kolom
SELECT attname, attstattarget
FROM pg_attribute
WHERE attrelid = 'orders'::regclass AND attnum > 0;
```

---

### 6.3 Table Bloat — Deteksi & Fix

Bloat terjadi ketika space dari dead tuples atau versi lama tidak digunakan ulang dengan efisien.

```sql
-- Deteksi table bloat (query dari pgstattuple atau estimasi)
CREATE EXTENSION IF NOT EXISTS pgstattuple;

-- Cek bloat satu tabel (akurat tapi FULL SCAN)
SELECT * FROM pgstattuple('orders');
-- → tuple_count, free_percent, dead_tuple_percent, dead_tuple_len

-- Estimasi bloat semua tabel (tanpa full scan — dari statistik)
SELECT
    schemaname,
    tablename,
    pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS total_size,
    pg_size_pretty(
        pg_total_relation_size(schemaname||'.'||tablename) -
        pg_relation_size(schemaname||'.'||tablename)
    ) AS index_size,
    round(100 * n_dead_tup::NUMERIC / NULLIF(n_live_tup + n_dead_tup, 0), 2) AS dead_pct
FROM pg_stat_user_tables
WHERE pg_total_relation_size(schemaname||'.'||tablename) > 10 * 1024 * 1024  -- > 10MB
ORDER BY dead_pct DESC NULLS LAST
LIMIT 20;

-- Deteksi index bloat
SELECT
    schemaname,
    tablename,
    indexname,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size,
    idx_scan
FROM pg_stat_user_indexes
WHERE pg_relation_size(indexrelid) > 5 * 1024 * 1024  -- > 5MB
ORDER BY pg_relation_size(indexrelid) DESC;
```

#### Fix Bloat

```sql
-- Opsi 1: VACUUM (rutin, tidak mengembalikan disk ke OS)
VACUUM ANALYZE orders;

-- Opsi 2: VACUUM FULL (kembalikan disk, tapi LOCK — butuh maintenance window)
VACUUM FULL orders;

-- Opsi 3: pg_repack (tidak lock — DIREKOMENDASIKAN untuk production)
-- Jalankan dari command line:
-- pg_repack -d mydb -t orders

-- Opsi 4: CLUSTER (rebuild tabel sesuai urutan index, tapi LOCK)
CLUSTER orders USING idx_orders_created_at;

-- Opsi 5: Recreate index yang bloated
REINDEX INDEX CONCURRENTLY idx_orders_status;
```

---

### 6.4 pg_dump & Restore Best Practices

```bash
# =====================
# BACKUP
# =====================

# Custom format (direkomendasikan): compressed, bisa restore tabel/schema tertentu
pg_dump -Fc -d mydb -f mydb_backup.dump
# -Fc: custom format
# -d: database name
# -f: output file

# Dengan koneksi string
pg_dump -Fc "postgresql://user:pass@host:5432/mydb" -f mydb.dump

# Opsi berguna
pg_dump -Fc -d mydb \
    --no-owner \           # jangan dump owner (berguna saat restore ke user berbeda)
    --no-privileges \      # jangan dump GRANT/REVOKE
    --schema=public \      # hanya schema public
    -f mydb.dump

# Hanya struktur (schema), tanpa data
pg_dump -Fc -d mydb --schema-only -f mydb_schema.dump

# Hanya data, tanpa struktur
pg_dump -Fc -d mydb --data-only -f mydb_data.dump

# Backup tabel tertentu
pg_dump -Fc -d mydb -t orders -t order_items -f orders_backup.dump

# Plain SQL (human-readable, tapi tidak bisa parallel restore)
pg_dump -d mydb -f mydb.sql

# Directory format (mendukung parallel restore)
pg_dump -Fd -d mydb -j 4 -f mydb_dir/   # -j 4: 4 parallel jobs

# =====================
# RESTORE
# =====================

# Restore dari custom format
pg_restore -d newdb mydb.dump

# Restore dengan parallel jobs (hanya Fc dan Fd format)
pg_restore -d newdb -j 4 mydb.dump

# Restore tabel tertentu
pg_restore -d newdb -t orders mydb.dump

# Restore hanya schema (tanpa data)
pg_restore -d newdb --schema-only mydb.dump

# Restore dengan verbose + stop on error
pg_restore -d newdb -v --exit-on-error mydb.dump

# Restore plain SQL
psql -d newdb -f mydb.sql

# =====================
# BACKUP SELURUH CLUSTER (semua database + global objects)
# =====================
pg_dumpall -f all_databases.sql       # termasuk roles, tablespaces
pg_dumpall --globals-only -f globals.sql  # hanya roles & tablespaces
```

#### Automasi Backup dengan Rotation

```bash
#!/bin/bash
# backup_postgres.sh — jalankan via cron

BACKUP_DIR="/backups/postgres"
DATE=$(date +%Y%m%d_%H%M%S)
KEEP_DAYS=7

mkdir -p "$BACKUP_DIR"

# Backup semua database
for DB in $(psql -c "SELECT datname FROM pg_database WHERE datname NOT IN ('template0','template1');" -t -A); do
    pg_dump -Fc -d "$DB" -f "$BACKUP_DIR/${DB}_${DATE}.dump"
done

# Hapus backup lebih dari 7 hari
find "$BACKUP_DIR" -name "*.dump" -mtime +$KEEP_DAYS -delete

echo "Backup selesai: $DATE"
```

---

### 6.5 Monitoring dengan pg_stat_* Views

```sql
-- =====================
-- Aktivitas koneksi aktif
-- =====================
SELECT
    pid,
    usename,
    application_name,
    client_addr,
    state,
    wait_event_type,
    wait_event,
    now() - query_start AS query_duration,
    left(query, 100) AS query_snippet
FROM pg_stat_activity
WHERE state != 'idle'
  AND pid != pg_backend_pid()
ORDER BY query_duration DESC;

-- Kill query yang stuck (lebih dari 5 menit)
SELECT pg_cancel_backend(pid)          -- cancel query (graceful)
FROM pg_stat_activity
WHERE state = 'active'
  AND now() - query_start > INTERVAL '5 minutes';

SELECT pg_terminate_backend(pid)       -- terminate koneksi (paksa)
FROM pg_stat_activity
WHERE state = 'idle in transaction'
  AND now() - state_change > INTERVAL '10 minutes';

-- =====================
-- Statistik tabel
-- =====================
SELECT
    relname                                          AS table_name,
    seq_scan,
    idx_scan,
    n_tup_ins                                        AS inserts,
    n_tup_upd                                        AS updates,
    n_tup_del                                        AS deletes,
    n_live_tup                                       AS live_rows,
    n_dead_tup                                       AS dead_rows,
    pg_size_pretty(pg_total_relation_size(relid))    AS total_size
FROM pg_stat_user_tables
ORDER BY seq_scan DESC
LIMIT 20;

-- =====================
-- Cache hit ratio per tabel (target: > 99%)
-- =====================
SELECT
    relname,
    heap_blks_read                                                       AS disk_reads,
    heap_blks_hit                                                        AS cache_hits,
    round(heap_blks_hit::NUMERIC / NULLIF(heap_blks_hit + heap_blks_read, 0) * 100, 2) AS cache_hit_pct
FROM pg_statio_user_tables
WHERE heap_blks_hit + heap_blks_read > 0
ORDER BY cache_hit_pct ASC
LIMIT 20;

-- =====================
-- Lock monitoring
-- =====================
SELECT
    pg_stat_activity.pid,
    pg_stat_activity.usename,
    pg_stat_activity.state,
    pg_locks.locktype,
    pg_locks.relation::regclass  AS locked_table,
    pg_locks.mode,
    pg_locks.granted,
    left(pg_stat_activity.query, 80) AS query
FROM pg_locks
JOIN pg_stat_activity ON pg_stat_activity.pid = pg_locks.pid
WHERE NOT pg_locks.granted  -- hanya tampilkan yang MENUNGGU lock
ORDER BY pg_stat_activity.query_start;

-- =====================
-- Replication lag (jika ada replica)
-- =====================
SELECT
    client_addr,
    state,
    sent_lsn,
    write_lsn,
    flush_lsn,
    replay_lsn,
    write_lag,
    flush_lag,
    replay_lag
FROM pg_stat_replication;

-- =====================
-- Ukuran database & tabel
-- =====================
-- Top 20 tabel terbesar
SELECT
    schemaname,
    relname                                          AS table_name,
    pg_size_pretty(pg_total_relation_size(relid))    AS total_size,
    pg_size_pretty(pg_relation_size(relid))          AS table_size,
    pg_size_pretty(pg_indexes_size(relid))           AS index_size
FROM pg_stat_user_tables
ORDER BY pg_total_relation_size(relid) DESC
LIMIT 20;

-- Ukuran semua database
SELECT datname, pg_size_pretty(pg_database_size(datname)) AS size
FROM pg_database
ORDER BY pg_database_size(datname) DESC;
```

---

### 6.6 Log Configuration untuk Debugging

```ini
# postgresql.conf — konfigurasi logging

# ========================
# Destination & format
# ========================
log_destination = 'csvlog'               # csvlog: mudah di-parse; juga bisa 'stderr', 'syslog'
logging_collector = on                   # collect log ke file (wajib untuk csvlog)
log_directory = 'log'                    # relatif dari data directory
log_filename = 'postgresql-%Y-%m-%d.log' # rotasi harian
log_rotation_age = 1d
log_rotation_size = 100MB
log_truncate_on_rotation = on

# ========================
# Informasi per baris log
# ========================
log_line_prefix = '%t [%p]: [%l-1] user=%u,db=%d,app=%a,client=%h '
# %t = timestamp
# %p = PID
# %l = line number per session
# %u = username
# %d = database name
# %a = application name
# %h = client host

# ========================
# Query logging
# ========================
log_min_duration_statement = 1000   # log query > 1 detik (ms). 0 = semua, -1 = matikan
log_min_duration_sample = 500       # sampling: log query > 500ms tapi tidak semua (PG13+)
log_statement_sample_rate = 0.1     # 10% dari query yang memenuhi sample threshold

# ========================
# DDL dan koneksi
# ========================
log_connections = on           # log setiap koneksi baru
log_disconnections = on        # log setiap pemutusan koneksi
log_duration = off             # jangan log durasi terpisah (sudah di log_min_duration)
log_statement = 'ddl'          # log semua DDL (CREATE, ALTER, DROP) — 'none','ddl','mod','all'

# ========================
# Lock & checkpoint
# ========================
log_lock_waits = on            # log jika menunggu lock > deadlock_timeout (default: 1s)
log_checkpoints = on           # log setiap checkpoint
log_temp_files = 10240         # log jika temp file > 10MB (kB, 0 = semua)
log_autovacuum_min_duration = 250ms  # log autovacuum yang butuh > 250ms

# ========================
# Error level
# ========================
log_min_messages = warning     # minimum: DEBUG5, DEBUG4..DEBUG1, INFO, NOTICE, WARNING, ERROR, LOG, FATAL, PANIC
log_min_error_statement = error # log SQL yang menyebabkan error level ini atau lebih tinggi
```

```bash
# Analisis log dengan pgBadger (tool laporan HTML)
pgbadger /var/log/postgresql/postgresql-2024-06-01.log -o report.html
pgbadger /var/log/postgresql/*.log -o report.html --jobs 4

# Parse log CSV dengan psql
CREATE FOREIGN TABLE pg_log (
    log_time TIMESTAMPTZ, user_name TEXT, database_name TEXT, process_id INT,
    connection_from TEXT, session_id TEXT, session_line_num BIGINT,
    command_tag TEXT, session_start_time TIMESTAMPTZ, virtual_transaction_id TEXT,
    transaction_id BIGINT, error_severity TEXT, sql_state_code TEXT,
    message TEXT, detail TEXT, hint TEXT, internal_query TEXT,
    internal_query_pos INT, context TEXT, query TEXT, query_pos INT,
    location TEXT, application_name TEXT
) SERVER log_server OPTIONS (filename '/var/log/postgresql/postgresql-2024-06-01.csv', format 'csv');
```

---

## 7. Concurrency & Transactions

### 7.1 Isolation Levels

PostgreSQL mendukung 4 isolation level SQL standard, tapi implementasinya menggunakan MVCC sehingga perilakunya sedikit berbeda.

| Isolation Level | Dirty Read | Non-Repeatable Read | Phantom Read | Serialization Anomaly |
|---|---|---|---|---|
| READ UNCOMMITTED | ❌ (tidak terjadi di PG) | ✅ Bisa | ✅ Bisa | ✅ Bisa |
| **READ COMMITTED** (default) | ✅ Tidak | ✅ Bisa | ✅ Bisa | ✅ Bisa |
| **REPEATABLE READ** | ✅ Tidak | ✅ Tidak | ✅ Tidak (di PG) | ✅ Bisa |
| **SERIALIZABLE** | ✅ Tidak | ✅ Tidak | ✅ Tidak | ✅ Tidak |

#### READ COMMITTED (Default)

Setiap statement melihat snapshot terbaru yang sudah committed **saat statement dimulai**.

```sql
-- Session A                          -- Session B
BEGIN;
SELECT balance FROM accounts          
WHERE id = 1;  -- → 1000

                                      BEGIN;
                                      UPDATE accounts SET balance = 500 WHERE id = 1;
                                      COMMIT;

SELECT balance FROM accounts
WHERE id = 1;  -- → 500 (BERUBAH! non-repeatable read)
COMMIT;
```

#### REPEATABLE READ

Satu transaksi melihat snapshot yang konsisten sejak transaksi dimulai.

```sql
SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;

-- Session A                          -- Session B
BEGIN ISOLATION LEVEL REPEATABLE READ;
SELECT balance FROM accounts
WHERE id = 1;  -- → 1000

                                      UPDATE accounts SET balance = 500 WHERE id = 1;
                                      COMMIT;

SELECT balance FROM accounts
WHERE id = 1;  -- → 1000 (SAMA! snapshot di-hold)
COMMIT;

-- Cocok untuk: laporan, export data, analitik yang butuh konsistensi
```

#### SERIALIZABLE

Transaksi dijalankan seolah-olah serial (satu per satu), meski sebenarnya concurrent. Jika ada konflik, salah satu transaksi di-rollback dengan error serialization failure.

```sql
SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;

-- Contoh: transfer uang yang benar
BEGIN ISOLATION LEVEL SERIALIZABLE;

UPDATE accounts SET balance = balance - 500 WHERE id = 1;
UPDATE accounts SET balance = balance + 500 WHERE id = 2;

COMMIT;  -- bisa dapat error: ERROR: could not serialize access
         -- → aplikasi HARUS retry!

-- Aplikasi perlu retry logic
DO $$
DECLARE
    retry_count INT := 0;
BEGIN
    LOOP
        BEGIN
            -- business logic di sini
            UPDATE accounts SET balance = balance - 500 WHERE id = 1;
            UPDATE accounts SET balance = balance + 500 WHERE id = 2;
            COMMIT;
            EXIT;  -- sukses, keluar loop
        EXCEPTION
            WHEN serialization_failure OR deadlock_detected THEN
                retry_count := retry_count + 1;
                IF retry_count > 5 THEN RAISE; END IF;
                PERFORM pg_sleep(0.1 * retry_count);  -- exponential backoff
        END;
    END LOOP;
END $$;
```

---

### 7.2 Deadlock — Penyebab & Cara Hindari

Deadlock terjadi saat dua transaksi saling menunggu lock yang dipegang oleh transaksi lainnya.

```sql
-- Contoh deadlock klasik:
-- Session A: UPDATE accounts WHERE id=1, lalu WHERE id=2
-- Session B: UPDATE accounts WHERE id=2, lalu WHERE id=1
-- → saling tunggu → PostgreSQL detect & rollback salah satu

-- ✅ SOLUSI: Selalu akses resource dalam urutan yang KONSISTEN

-- ❌ SALAH (bisa deadlock)
-- Session A: UPDATE WHERE id IN (1, 2) — processed as 1 then 2
-- Session B: UPDATE WHERE id IN (2, 1) — processed as 2 then 1

-- ✅ BENAR: Sort ID sebelum update (di aplikasi)
-- Session A: UPDATE WHERE id IN (1, 2) ORDER BY id  -- 1, 2
-- Session B: UPDATE WHERE id IN (1, 2) ORDER BY id  -- 1, 2 (sama!)

-- Atau gunakan SELECT ... FOR UPDATE dengan ORDER BY
BEGIN;
SELECT id FROM accounts
WHERE id IN (1, 2)
ORDER BY id              -- ← urutan konsisten!
FOR UPDATE;

UPDATE accounts SET balance = balance - 500 WHERE id = 1;
UPDATE accounts SET balance = balance + 500 WHERE id = 2;
COMMIT;
```

```sql
-- Konfigurasi deadlock timeout
-- postgresql.conf
deadlock_timeout = 1s   -- berapa lama tunggu sebelum deadlock check (default: 1s)
                        -- kurangi untuk deteksi lebih cepat, tapi overhead lebih tinggi

-- Monitoring deadlock di log
log_lock_waits = on     -- log setiap kali menunggu lock > deadlock_timeout

-- Query untuk cek lock yang sedang berlangsung
SELECT
    blocked.pid                                      AS blocked_pid,
    blocked_activity.usename                         AS blocked_user,
    blocking.pid                                     AS blocking_pid,
    blocking_activity.usename                        AS blocking_user,
    blocked_activity.wait_event,
    left(blocked_activity.query, 60)                 AS blocked_query,
    left(blocking_activity.query, 60)                AS blocking_query
FROM pg_catalog.pg_locks blocked
JOIN pg_catalog.pg_stat_activity blocked_activity   ON blocked_activity.pid = blocked.pid
JOIN pg_catalog.pg_locks blocking                   ON blocking.relation = blocked.relation
                                                    AND blocking.locktype = blocked.locktype
                                                    AND blocking.pid != blocked.pid
                                                    AND blocking.granted
JOIN pg_catalog.pg_stat_activity blocking_activity  ON blocking_activity.pid = blocking.pid
WHERE NOT blocked.granted;
```

**Best practices menghindari deadlock:**
1. Akses tabel dan baris dalam **urutan yang sama** di semua transaksi
2. Batasi **durasi transaksi** — jangan open transaction sambil tunggu user input
3. Gunakan **`SELECT ... FOR UPDATE NOWAIT`** atau **`FOR UPDATE SKIP LOCKED`** untuk fail-fast
4. Gunakan **`FOR NO KEY UPDATE`** jika tidak perlu lock level FK

---

### 7.3 Advisory Locks

Advisory locks adalah mekanisme lock custom yang dikelola oleh aplikasi — PostgreSQL hanya menyediakan infrastrukturnya.

```sql
-- Session-level advisory lock (rilis saat koneksi tutup)
SELECT pg_advisory_lock(12345);         -- acquire (block jika sudah di-lock)
SELECT pg_try_advisory_lock(12345);     -- try (return FALSE jika gagal, tidak block)
SELECT pg_advisory_unlock(12345);       -- release
SELECT pg_advisory_unlock_all();        -- release semua lock di session ini

-- Transaction-level advisory lock (rilis otomatis saat COMMIT/ROLLBACK)
BEGIN;
SELECT pg_advisory_xact_lock(12345);       -- block sampai dapat lock
SELECT pg_try_advisory_xact_lock(12345);   -- try, return FALSE jika gagal
COMMIT;  -- lock otomatis dilepas

-- Shared advisory lock (banyak reader, satu writer)
SELECT pg_advisory_lock_shared(12345);     -- shared lock (bisa concurrent dengan shared lain)
SELECT pg_advisory_lock(12345);            -- exclusive lock (block semua)

-- Key dengan dua integer (namespace + key)
SELECT pg_advisory_lock(42, 100);   -- lebih aman untuk menghindari tabrakan key

-- Use case: job locking (pastikan cron job tidak berjalan duplikat)
DO $$
BEGIN
    IF pg_try_advisory_lock(hashtext('daily_report_job')) THEN
        -- Jalankan job
        RAISE NOTICE 'Running daily report job';
        PERFORM pg_sleep(2);  -- simulasi job
        PERFORM pg_advisory_unlock(hashtext('daily_report_job'));
    ELSE
        RAISE NOTICE 'Job already running, skipping';
    END IF;
END $$;

-- Cek advisory locks yang aktif
SELECT pid, classid, objid, mode, granted
FROM pg_locks
WHERE locktype = 'advisory';
```

---

### 7.4 SKIP LOCKED Pattern untuk Queue

`SKIP LOCKED` memungkinkan implementasi queue yang efisien — worker mengambil baris yang belum di-lock oleh worker lain.

```sql
-- Setup tabel queue
CREATE TABLE job_queue (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payload     JSONB NOT NULL,
    status      VARCHAR(20) NOT NULL DEFAULT 'pending',  -- pending, processing, done, failed
    attempts    SMALLINT NOT NULL DEFAULT 0,
    created_at  TIMESTAMPTZ DEFAULT NOW(),
    scheduled_at TIMESTAMPTZ DEFAULT NOW(),
    processed_at TIMESTAMPTZ
);

CREATE INDEX idx_job_queue_pending ON job_queue (scheduled_at)
    WHERE status = 'pending';  -- partial index untuk efisiensi

-- Worker mengambil satu job (atomic, aman untuk concurrent workers)
WITH next_job AS (
    SELECT id
    FROM job_queue
    WHERE status = 'pending'
      AND scheduled_at <= NOW()
    ORDER BY scheduled_at ASC
    LIMIT 1
    FOR UPDATE SKIP LOCKED    -- ← skip baris yang sudah di-lock worker lain
)
UPDATE job_queue
SET
    status = 'processing',
    attempts = attempts + 1
WHERE id = (SELECT id FROM next_job)
RETURNING *;

-- Worker selesai
UPDATE job_queue
SET status = 'done', processed_at = NOW()
WHERE id = $1;

-- Worker gagal (dengan retry)
UPDATE job_queue
SET
    status = CASE WHEN attempts >= 3 THEN 'failed' ELSE 'pending' END,
    scheduled_at = NOW() + INTERVAL '5 minutes' * attempts  -- exponential backoff
WHERE id = $1;

-- Batch processing: ambil banyak job sekaligus
WITH next_jobs AS (
    SELECT id
    FROM job_queue
    WHERE status = 'pending'
      AND scheduled_at <= NOW()
    ORDER BY scheduled_at ASC
    LIMIT 10
    FOR UPDATE SKIP LOCKED
)
UPDATE job_queue
SET status = 'processing', attempts = attempts + 1
WHERE id IN (SELECT id FROM next_jobs)
RETURNING *;

-- Monitor queue health
SELECT
    status,
    COUNT(*) AS count,
    MIN(created_at) AS oldest,
    AVG(EXTRACT(EPOCH FROM (NOW() - created_at))) AS avg_wait_seconds
FROM job_queue
GROUP BY status;
```

---

### 7.5 Long Running Transaction — Dampak & Cara Deteksi

Transaksi yang berjalan lama adalah salah satu masalah paling merusak di PostgreSQL production.

**Dampak transaksi panjang:**
- **Bloat**: autovacuum tidak bisa membersihkan dead tuples yang masih "terlihat" oleh transaksi lama
- **Replication lag**: WAL menumpuk karena transaksi lama belum commit
- **Lock contention**: jika menahan lock, memblokir transaksi lain
- **Transaction ID wraparound**: jika transaksi sangat lama (> 2 miliar XID)

```sql
-- Deteksi transaksi lama
SELECT
    pid,
    usename,
    application_name,
    state,
    xact_start,
    now() - xact_start                AS transaction_age,
    query_start,
    now() - query_start               AS query_age,
    wait_event_type,
    wait_event,
    left(query, 100)                  AS current_query
FROM pg_stat_activity
WHERE xact_start IS NOT NULL
  AND now() - xact_start > INTERVAL '5 minutes'
ORDER BY xact_start ASC;

-- Deteksi "idle in transaction" (berbahaya: punya open transaction tapi tidak aktif)
SELECT pid, usename, state, now() - state_change AS idle_duration, left(query, 80)
FROM pg_stat_activity
WHERE state = 'idle in transaction'
  AND now() - state_change > INTERVAL '2 minutes'
ORDER BY idle_duration DESC;

-- Terminate idle in transaction yang terlalu lama
SELECT pg_terminate_backend(pid)
FROM pg_stat_activity
WHERE state = 'idle in transaction'
  AND now() - state_change > INTERVAL '10 minutes';

-- Cek xmin horizon (seberapa jauh vacuum bisa membersihkan)
SELECT
    pid,
    usename,
    backend_xmin,
    age(backend_xmin)  AS xmin_age     -- semakin besar, semakin banyak bloat tertahan
FROM pg_stat_activity
WHERE backend_xmin IS NOT NULL
ORDER BY age(backend_xmin) DESC;
```

```ini
# postgresql.conf — batasi durasi transaksi idle
idle_in_transaction_session_timeout = 600000   # 10 menit (ms) — terminate idle in transaction
statement_timeout = 30000                       # 30 detik per statement (set di level aplikasi)
lock_timeout = 5000                             # 5 detik menunggu lock

# Di level aplikasi (Node.js pg)
# await client.query("SET statement_timeout = '30s'");
# await client.query("SET idle_in_transaction_session_timeout = '5min'");
```

---

## 8. Replication & High Availability

### 8.1 Streaming Replication

Streaming replication mengirim WAL (Write-Ahead Log) records dari primary ke satu atau lebih standby secara real-time.

#### Setup Primary (postgresql.conf)

```ini
# postgresql.conf — Primary server

# WAL settings
wal_level = replica             # minimal: replica (bisa juga: logical untuk logical replication)
max_wal_senders = 10            # maksimum koneksi replikasi dari standby
wal_keep_size = 1GB             # berapa besar WAL yang disimpan untuk standby lambat (PG13+)
wal_sender_timeout = 60s        # timeout jika standby tidak merespons

# Replication slots (optional, tapi lebih aman untuk lag)
# max_replication_slots = 10    # aktifkan jika pakai replication slots
```

```sql
-- Buat replication user di primary
CREATE USER replicator REPLICATION LOGIN ENCRYPTED PASSWORD 'securepassword';

-- Buat replication slot (mencegah WAL dihapus sebelum standby ambil)
-- ⚠️ Hati-hati: jika standby mati lama, disk primary bisa penuh!
SELECT pg_create_physical_replication_slot('standby1_slot');

-- Cek replication slots
SELECT slot_name, active, restart_lsn, wal_status FROM pg_replication_slots;
```

```ini
# pg_hba.conf — izinkan replication dari standby IP
# TYPE  DATABASE    USER        ADDRESS             METHOD
host    replication replicator  192.168.1.100/32    scram-sha-256
```

#### Setup Standby

```bash
# Inisialisasi standby dari primary menggunakan pg_basebackup
pg_basebackup \
    -h primary_host \
    -U replicator \
    -D /var/lib/postgresql/data \
    -P \                    # tampilkan progress
    -Xs \                   # stream WAL selama backup
    -R \                    # buat recovery config otomatis
    -S standby1_slot        # pakai replication slot
```

```ini
# postgresql.conf — Standby server (otomatis dibuat oleh pg_basebackup -R)
# Atau buat manual di postgresql.conf:

# PG12+: standby.signal file cukup (tidak perlu recovery.conf)
# Buat file: touch /var/lib/postgresql/data/standby.signal

primary_conninfo = 'host=primary_host port=5432 user=replicator password=securepassword application_name=standby1'
primary_slot_name = 'standby1_slot'    # pakai replication slot
recovery_target_timeline = 'latest'   # ikuti timeline terbaru
hot_standby = on                       # izinkan READ query di standby

# Standby-only settings
hot_standby_feedback = on              # beritahu primary tentang query di standby (hindari bloat di primary akibat standby)
max_standby_streaming_delay = 30s      # berapa lama tunggu sebelum cancel query di standby karena conflict
```

```sql
-- Monitoring replication di primary
SELECT
    application_name,
    client_addr,
    state,                  -- streaming, catchup, backup
    sent_lsn,
    write_lsn,
    flush_lsn,
    replay_lsn,
    write_lag,              -- lag di write (network)
    flush_lag,              -- lag di flush (disk standby)
    replay_lag,             -- lag di apply (total replication lag)
    sync_state              -- async, sync, quorum
FROM pg_stat_replication;

-- Cek lag dari standby itu sendiri
SELECT
    now() - pg_last_xact_replay_timestamp() AS replication_lag,
    pg_is_in_recovery()                     AS is_standby,
    pg_last_wal_receive_lsn()               AS received_lsn,
    pg_last_wal_replay_lsn()                AS replayed_lsn;
```

#### Synchronous Replication

```ini
# postgresql.conf — Primary
# Tunggu standby1 confirm sebelum commit di-ack ke client
synchronous_standby_names = 'FIRST 1 (standby1, standby2)'
# FIRST 1: tunggu salah satu dari 2 standby terdaftar
# ANY 1: tunggu standby manapun (lebih toleran)
# 'standby1': tunggu standby1 spesifik

synchronous_commit = on    # on: tunggu flush standby; remote_write: lebih longgar; off: async
```

---

### 8.2 Logical Replication

Logical replication mereplikasi **perubahan data** (bukan WAL bytes) — lebih fleksibel, bisa lintas versi PostgreSQL.

```sql
-- =====================
-- Setup di PUBLISHER (source)
-- =====================

-- postgresql.conf
-- wal_level = logical   ← wajib!

-- Buat publikasi (publish semua tabel atau tertentu)
CREATE PUBLICATION my_pub FOR ALL TABLES;

-- Atau tabel tertentu
CREATE PUBLICATION orders_pub FOR TABLE orders, order_items;

-- Atau dengan filter (PG15+)
CREATE PUBLICATION active_orders_pub FOR TABLE orders
    WHERE (status != 'cancelled');

-- Buat user untuk subscriber
CREATE USER logical_rep_user REPLICATION LOGIN PASSWORD 'password';
GRANT SELECT ON ALL TABLES IN SCHEMA public TO logical_rep_user;

-- =====================
-- Setup di SUBSCRIBER (destination)
-- =====================

-- Buat subscription
CREATE SUBSCRIPTION my_sub
    CONNECTION 'host=primary_host dbname=mydb user=logical_rep_user password=password'
    PUBLICATION my_pub;

-- Monitoring subscription
SELECT * FROM pg_stat_subscription;
SELECT * FROM pg_subscription;

-- Refresh setelah ada tabel baru di publisher
ALTER SUBSCRIPTION my_sub REFRESH PUBLICATION;

-- Pause/resume replication
ALTER SUBSCRIPTION my_sub DISABLE;
ALTER SUBSCRIPTION my_sub ENABLE;
```

**Use cases logical replication:**
- Upgrade PostgreSQL versi major (zero-downtime migration)
- Replikasi sebagian tabel (bukan semua)
- Replikasi ke database berbeda (analytics, data warehouse)
- CDC (Change Data Capture) untuk event streaming

---

### 8.3 Failover & Switchover

#### Switchover (Planned — Zero Data Loss)

```bash
# 1. Di primary: pastikan semua transaksi committed
# (biasanya dilakukan via load balancer: stop routing write traffic ke primary)

# 2. Di primary: aktifkan sync replication sementara (optional tapi aman)
# psql -c "SET synchronous_standby_names = '*';"

# 3. Di primary: promote trigger atau gunakan pg_ctl
# Tunggu standby fully caught up:
# psql -h standby -c "SELECT pg_last_wal_receive_lsn() = pg_last_wal_replay_lsn();"

# 4. Di primary: graceful shutdown
pg_ctl stop -D /var/lib/postgresql/data -m fast

# 5. Di standby: promote menjadi primary
pg_ctl promote -D /var/lib/postgresql/data
# atau:
# psql -c "SELECT pg_promote();"

# 6. Update koneksi aplikasi ke standby (sekarang primary baru)
```

#### Failover (Unplanned)

```bash
# Primary crash → promote standby
pg_ctl promote -D /var/lib/postgresql/data

# Cek apakah sudah promote
psql -c "SELECT pg_is_in_recovery();"
# → FALSE = sudah menjadi primary

# Old primary (jika recovered): ubah menjadi standby baru
# Gunakan pg_rewind untuk sync WAL dari primary baru
pg_rewind \
    --target-pgdata=/var/lib/postgresql/data \
    --source-server="host=new_primary_host user=postgres dbname=postgres"

# Buat standby.signal
touch /var/lib/postgresql/data/standby.signal
# Update primary_conninfo di postgresql.conf ke primary baru
# Start PostgreSQL
pg_ctl start -D /var/lib/postgresql/data
```

#### Tools Otomasi Failover

| Tool | Keterangan |
|---|---|
| **Patroni** | HA manager berbasis etcd/consul/ZooKeeper — paling populer |
| **repmgr** | Lightweight failover manager dari EnterpriseDB |
| **pg_auto_failover** | Solusi dari Microsoft/Citus — simple 2-node setup |
| **Stolon** | Kubernetes-native HA untuk PostgreSQL |

---

### 8.4 Read Replica Pattern

Read replica adalah standby yang digunakan untuk offload READ queries dari primary.

#### Routing di Aplikasi (Node.js/TypeScript)

```typescript
import { Pool } from 'pg';

// Connection pools
const primaryPool = new Pool({
    host: process.env.PG_PRIMARY_HOST,
    database: process.env.PG_DATABASE,
    user: process.env.PG_USER,
    password: process.env.PG_PASSWORD,
    max: 20,
});

const replicaPool = new Pool({
    host: process.env.PG_REPLICA_HOST,  // bisa Round-Robin ke beberapa replica
    database: process.env.PG_DATABASE,
    user: process.env.PG_USER,
    password: process.env.PG_PASSWORD,
    max: 30,  // replica biasanya punya lebih banyak connections untuk read
});

// Helper: gunakan replica untuk read, primary untuk write
async function query(sql: string, params?: unknown[], opts?: { write?: boolean }) {
    const pool = opts?.write ? primaryPool : replicaPool;
    const { rows } = await pool.query(sql, params);
    return rows;
}

// Contoh penggunaan
const users    = await query('SELECT * FROM users WHERE id = $1', [userId]);        // → replica
const newOrder = await query('INSERT INTO orders ... RETURNING *', [...], { write: true }); // → primary
```

#### Routing dengan PgBouncer Multi-Pool

```ini
# pgbouncer.ini — pisah pool untuk primary dan replica
[databases]
mydb_write = host=primary_host  port=5432 dbname=mydb
mydb_read  = host=replica_host  port=5432 dbname=mydb

[pgbouncer]
listen_port = 6432
pool_mode = transaction
max_client_conn = 2000
default_pool_size = 25
```

#### Pertimbangan Read Replica

```sql
-- ⚠️ Replication lag: data di replica bisa sedikit ketinggalan
-- Cek lag di replica
SELECT now() - pg_last_xact_replay_timestamp() AS replica_lag;

-- Pola: Read-your-own-writes
-- Setelah INSERT/UPDATE di primary, baca dari primary (bukan replica)
-- untuk memastikan user melihat data mereka sendiri
-- Implementasi: track last write timestamp, jika recent → pakai primary

-- Atau gunakan synchronous_commit = remote_apply di primary
-- untuk memastikan replica sudah apply sebelum primary commit di-ack
```

```sql
-- Konfigurasi hot_standby di replica
-- Jika ada konflik antara query di replica dan recovery (misal: vakum di primary),
-- PostgreSQL akan cancel query di replica
-- postgresql.conf (replica):
max_standby_streaming_delay = 30s  -- tunggu 30 detik sebelum cancel query replica
hot_standby_feedback = on          -- informasikan primary tentang xmin replica (hindari vacuum conflict)
```

---

## 9. Security

### 9.1 Role & Privilege Management

PostgreSQL menggunakan model RBAC (Role-Based Access Control). Semua user adalah role — perbedaannya hanya role dengan LOGIN privilege.

#### Hierarki Role yang Direkomendasikan

```sql
-- =====================
-- 1. Buat group roles (tanpa LOGIN)
-- =====================
CREATE ROLE app_readonly;   -- hanya bisa SELECT
CREATE ROLE app_readwrite;  -- bisa SELECT, INSERT, UPDATE, DELETE
CREATE ROLE app_admin;      -- bisa DDL (ALTER, CREATE, DROP)

-- Berikan privilege ke group roles
-- readonly
GRANT CONNECT ON DATABASE mydb TO app_readonly;
GRANT USAGE ON SCHEMA public TO app_readonly;
GRANT SELECT ON ALL TABLES IN SCHEMA public TO app_readonly;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO app_readonly;

-- readwrite
GRANT app_readonly TO app_readwrite;  -- inherit semua privilege readonly
GRANT INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO app_readwrite;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA public TO app_readwrite;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT INSERT, UPDATE, DELETE ON TABLES TO app_readwrite;
ALTER DEFAULT PRIVILEGES IN SCHEMA public
    GRANT USAGE ON SEQUENCES TO app_readwrite;

-- admin
GRANT app_readwrite TO app_admin;
GRANT CREATE ON SCHEMA public TO app_admin;

-- =====================
-- 2. Buat user aplikasi (dengan LOGIN)
-- =====================
CREATE USER api_service    LOGIN PASSWORD 'strong_password_1' IN ROLE app_readwrite;
CREATE USER report_service LOGIN PASSWORD 'strong_password_2' IN ROLE app_readonly;
CREATE USER migration_user LOGIN PASSWORD 'strong_password_3' IN ROLE app_admin;

-- User khusus untuk monitoring (minimal privilege)
CREATE USER monitoring LOGIN PASSWORD 'monitoring_pass';
GRANT pg_monitor TO monitoring;  -- built-in role PG10+: akses pg_stat_* tanpa superuser
```

```sql
-- =====================
-- Principle of Least Privilege
-- =====================

-- ❌ JANGAN berikan superuser ke aplikasi
CREATE USER myapp SUPERUSER;  -- berbahaya!

-- ✅ Berikan hanya yang dibutuhkan
CREATE USER myapp LOGIN PASSWORD 'pass' IN ROLE app_readwrite;

-- Revoke privilege publik yang tidak perlu (PostgreSQL default: PUBLIC bisa connect)
REVOKE CONNECT ON DATABASE mydb FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;  -- PG15+ sudah default

-- Lihat privilege yang ada
\dp tablename              -- di psql
SELECT * FROM information_schema.role_table_grants WHERE table_name = 'orders';

-- Cek membership role
SELECT rolname, member::regrole, admin_option
FROM pg_auth_members m
JOIN pg_roles r ON r.oid = m.roleid
ORDER BY rolname;
```

```sql
-- =====================
-- Password Policy
-- =====================

-- Atur expiry password
ALTER USER api_service VALID UNTIL '2025-12-31';

-- Gunakan scram-sha-256 (lebih aman dari md5)
-- postgresql.conf:
-- password_encryption = scram-sha-256

-- Reset password
ALTER USER api_service PASSWORD 'new_secure_password';

-- Lock user sementara
ALTER USER api_service NOLOGIN;
ALTER USER api_service LOGIN;  -- unlock

-- Audit: lihat semua user dan role mereka
SELECT
    r.rolname,
    r.rolsuper,
    r.rolinherit,
    r.rolcreaterole,
    r.rolcreatedb,
    r.rolcanlogin,
    r.rolreplication,
    r.rolconnlimit,
    r.rolvaliduntil,
    ARRAY(
        SELECT b.rolname FROM pg_catalog.pg_auth_members m
        JOIN pg_catalog.pg_roles b ON m.roleid = b.oid
        WHERE m.member = r.oid
    ) AS member_of
FROM pg_catalog.pg_roles r
ORDER BY r.rolname;
```

---

### 9.2 Row Level Security (RLS)

RLS memungkinkan PostgreSQL memfilter baris secara otomatis berdasarkan user yang login — tanpa perubahan di query aplikasi.

```sql
-- =====================
-- Setup RLS dasar
-- =====================

-- Aktifkan RLS pada tabel
ALTER TABLE orders ENABLE ROW LEVEL SECURITY;

-- Buat policy: user hanya bisa lihat order miliknya sendiri
CREATE POLICY orders_tenant_isolation ON orders
    FOR ALL  -- berlaku untuk SELECT, INSERT, UPDATE, DELETE
    USING (customer_id = current_setting('app.current_user_id')::BIGINT);

-- Policy terpisah per operasi
CREATE POLICY orders_select ON orders
    FOR SELECT
    USING (customer_id = current_setting('app.current_user_id')::BIGINT);

CREATE POLICY orders_insert ON orders
    FOR INSERT
    WITH CHECK (customer_id = current_setting('app.current_user_id')::BIGINT);

-- =====================
-- Multi-tenant: tenant_id di setiap tabel
-- =====================
ALTER TABLE products ENABLE ROW LEVEL SECURITY;

CREATE POLICY products_tenant ON products
    USING (tenant_id = current_setting('app.tenant_id')::INTEGER);

-- Set tenant_id di awal setiap request (dari aplikasi)
-- Node.js:
-- await client.query("SET app.tenant_id = $1", [tenantId]);
-- SELECT * FROM products;  -- otomatis hanya produk tenant ini
```

```sql
-- =====================
-- BYPASSRLS: admin bisa bypass
-- =====================
ALTER USER migration_user BYPASSRLS;  -- bypass semua policy

-- Atau per-tabel: policy dengan FORCE tidak di-bypass superuser
ALTER TABLE orders FORCE ROW LEVEL SECURITY;  -- berlaku bahkan untuk superuser

-- =====================
-- Policy untuk role berbeda
-- =====================
-- Admin bisa lihat semua
CREATE POLICY orders_admin_all ON orders
    FOR ALL
    TO app_admin
    USING (TRUE);  -- tidak ada filter → lihat semua

-- User biasa hanya lihat miliknya
CREATE POLICY orders_user_own ON orders
    FOR ALL
    TO app_readwrite
    USING (customer_id = current_setting('app.current_user_id')::BIGINT);

-- =====================
-- Cek policy yang aktif
-- =====================
SELECT schemaname, tablename, policyname, permissive, roles, cmd, qual, with_check
FROM pg_policies
WHERE tablename = 'orders';
```

---

### 9.3 SSL Connection

SSL memastikan data terenkripsi saat transit antara client dan PostgreSQL server.

```ini
# postgresql.conf — aktifkan SSL
ssl = on
ssl_cert_file = 'server.crt'       # sertifikat server
ssl_key_file  = 'server.key'        # private key
ssl_ca_file   = 'root.crt'          # CA certificate (untuk mutual TLS)

# Cipher yang direkomendasikan
ssl_ciphers = 'HIGH:!aNULL:!MD5'
ssl_prefer_server_ciphers = on
ssl_min_protocol_version = 'TLSv1.2'  # minimal TLS 1.2
```

```ini
# pg_hba.conf — paksa SSL untuk semua koneksi non-lokal
# TYPE  DATABASE  USER      ADDRESS          METHOD
local   all       all                        trust           # lokal socket (tidak perlu SSL)
host    all       all       127.0.0.1/32     scram-sha-256  # localhost tanpa SSL (opsional)
hostssl all       all       0.0.0.0/0        scram-sha-256  # semua host lain WAJIB SSL
# hostnossl: blokir koneksi tanpa SSL
hostnossl all     all       0.0.0.0/0        reject
```

```bash
# Generate self-signed certificate (untuk development)
openssl req -new -x509 -days 365 -nodes \
    -keyout server.key -out server.crt \
    -subj "/CN=postgres-server"

chmod 600 server.key
chown postgres:postgres server.key server.crt

# Connection string dengan SSL (dari aplikasi)
postgresql://user:pass@host:5432/db?sslmode=require
postgresql://user:pass@host:5432/db?sslmode=verify-full&sslrootcert=/path/to/root.crt
```

```typescript
// Node.js — koneksi dengan SSL
import { Pool } from 'pg';
import { readFileSync } from 'fs';

const pool = new Pool({
    connectionString: process.env.DATABASE_URL,
    ssl: {
        rejectUnauthorized: true,           // verifikasi sertifikat server
        ca: readFileSync('/path/to/root.crt').toString(),
        // cert: readFileSync('/path/to/client.crt').toString(),  // untuk mutual TLS
        // key:  readFileSync('/path/to/client.key').toString(),
    },
});
```

```sql
-- Cek apakah koneksi menggunakan SSL
SELECT ssl, version, cipher, bits FROM pg_stat_ssl WHERE pid = pg_backend_pid();
```

---

### 9.4 pg_hba.conf Best Practices

`pg_hba.conf` mengontrol siapa yang boleh connect, dari mana, dan dengan metode autentikasi apa.

```ini
# pg_hba.conf — Template production yang aman
# Format: TYPE  DATABASE  USER  ADDRESS  METHOD  [OPTIONS]

# =====================
# Local connections (Unix socket)
# =====================
local   all             postgres                    peer        # OS user postgres → DB postgres
local   all             all                         scram-sha-256

# =====================
# Localhost (TCP)
# =====================
host    all             all         127.0.0.1/32    scram-sha-256
host    all             all         ::1/128         scram-sha-256

# =====================
# Application servers (IP spesifik — JANGAN pakai 0.0.0.0/0)
# =====================
hostssl mydb            api_service 10.0.1.10/32    scram-sha-256
hostssl mydb            api_service 10.0.1.11/32    scram-sha-256

# =====================
# Monitoring server
# =====================
hostssl all             monitoring  10.0.0.5/32     scram-sha-256

# =====================
# Replication
# =====================
hostssl replication     replicator  10.0.2.100/32   scram-sha-256

# =====================
# Blokir semua akses lain (default deny)
# =====================
host    all             all         0.0.0.0/0       reject
host    all             all         ::/0            reject
```

**Metode autentikasi dari paling ke kurang aman:**

| Metode | Keterangan | Rekomendasi |
|---|---|---|
| `scram-sha-256` | Hash modern, aman | ✅ Production |
| `md5` | Hash lama, masih OK | ⚠️ Legacy |
| `peer` | Cocokkan OS user (lokal saja) | ✅ Lokal admin |
| `cert` | Mutual TLS certificate | ✅ High security |
| `ldap` | Integrasi LDAP/Active Directory | ✅ Enterprise |
| `password` | Plain text (!) | ❌ Jangan |
| `trust` | Tanpa password | ❌ Hanya lokal dev |
| `reject` | Selalu tolak | ✅ Default deny |

```bash
# Reload pg_hba.conf tanpa restart
psql -c "SELECT pg_reload_conf();"
# atau
pg_ctl reload -D /var/lib/postgresql/data
```

---

### 9.5 Audit Logging

Audit logging mencatat siapa melakukan apa dan kapan — penting untuk compliance (GDPR, SOC2, ISO27001).

```ini
# postgresql.conf — Audit logging dasar
log_connections    = on    # catat setiap login
log_disconnections = on    # catat setiap logout
log_statement      = 'ddl' # catat semua DDL (ALTER, CREATE, DROP, TRUNCATE)
log_line_prefix    = '%t [%p]: user=%u,db=%d,app=%a,client=%h '
```

#### pgaudit — Extension Audit Komprehensif

```bash
# Install pgaudit
# Ubuntu: sudo apt install postgresql-16-pgaudit
# Tambahkan ke postgresql.conf:
# shared_preload_libraries = 'pgaudit'
```

```ini
# postgresql.conf — pgaudit config
pgaudit.log = 'write, ddl'    # log: read, write, function, role, ddl, misc, all
pgaudit.log_catalog = off     # jangan log query ke pg_catalog (terlalu noise)
pgaudit.log_relation = on     # log nama tabel/view yang diakses
pgaudit.log_statement_once = off
pgaudit.log_parameter = on    # log parameter query (hati-hati: bisa expose data sensitif)
```

```sql
-- Install extension
CREATE EXTENSION IF NOT EXISTS pgaudit;

-- Per-role audit (lebih granular)
-- Audit semua query user tertentu
ALTER ROLE api_service SET pgaudit.log = 'all';

-- Audit tabel sensitif via object audit
-- Di postgresql.conf: pgaudit.log = 'none'  (matikan global)
-- Aktifkan per-objek:
SET pgaudit.log = 'read, write';
SELECT * FROM users;   -- akan di-audit
RESET pgaudit.log;
```

```sql
-- =====================
-- Audit table manual (tanpa pgaudit) — via trigger
-- =====================
CREATE TABLE audit_log (
    id          BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    table_name  TEXT NOT NULL,
    operation   TEXT NOT NULL,  -- INSERT, UPDATE, DELETE
    user_name   TEXT NOT NULL DEFAULT current_user,
    timestamp   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    old_data    JSONB,
    new_data    JSONB,
    app_user    TEXT  -- set via SET app.current_user = '...'
);

CREATE OR REPLACE FUNCTION audit_trigger_func()
RETURNS TRIGGER AS $$
BEGIN
    INSERT INTO audit_log (table_name, operation, old_data, new_data, app_user)
    VALUES (
        TG_TABLE_NAME,
        TG_OP,
        CASE WHEN TG_OP IN ('UPDATE', 'DELETE') THEN to_jsonb(OLD) END,
        CASE WHEN TG_OP IN ('UPDATE', 'INSERT') THEN to_jsonb(NEW) END,
        current_setting('app.current_user', TRUE)
    );
    RETURN COALESCE(NEW, OLD);
END;
$$ LANGUAGE plpgsql SECURITY DEFINER;

-- Pasang trigger ke tabel sensitif
CREATE TRIGGER audit_users
    AFTER INSERT OR UPDATE OR DELETE ON users
    FOR EACH ROW EXECUTE FUNCTION audit_trigger_func();

CREATE TRIGGER audit_orders
    AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION audit_trigger_func();
```

---

## 10. Anti-patterns

### 10.1 SELECT * di Production Query

```sql
-- ❌ ANTI-PATTERN: SELECT *
SELECT * FROM orders JOIN customers ON customers.id = orders.customer_id;
-- Masalah:
-- 1. Network overhead: kirim kolom yang tidak dipakai
-- 2. Menghambat Index Only Scan (harus ke heap untuk ambil semua kolom)
-- 3. Breaking changes: jika kolom baru ditambah, code bisa rusak
-- 4. Memory overhead di aplikasi

-- ✅ BENAR: select kolom yang dibutuhkan saja
SELECT
    o.id, o.created_at, o.total,
    c.name AS customer_name, c.email
FROM orders o
JOIN customers c ON c.id = o.customer_id
WHERE o.status = 'pending';
```

---

### 10.2 Tidak Pakai Connection Pooling

```typescript
// ❌ ANTI-PATTERN: buat koneksi baru per request
app.get('/users', async (req, res) => {
    const client = new Client({ connectionString: DATABASE_URL }); // baru tiap request!
    await client.connect();
    const { rows } = await client.query('SELECT * FROM users');
    await client.end();
    res.json(rows);
});
// Masalah: setiap request = 1 proses OS baru di PostgreSQL (~10MB RAM, ~50ms overhead)
// 100 concurrent requests = 100 proses = ~1GB RAM hanya untuk koneksi!

// ✅ BENAR: gunakan Pool yang di-share
import { Pool } from 'pg';
const pool = new Pool({ connectionString: DATABASE_URL, max: 20 }); // singleton!

app.get('/users', async (req, res) => {
    const { rows } = await pool.query('SELECT * FROM users');
    res.json(rows);
});
```

```
❌ Tanpa pooling:  100 requests → 100 PG connections
✅ Pool size 20:   100 requests → 20 PG connections (queue sisanya)
✅ + PgBouncer:    1000 requests → 20 PG connections (transaction mode)
```

---

### 10.3 Index pada Setiap Kolom

```sql
-- ❌ ANTI-PATTERN: over-indexing
CREATE INDEX ON users (first_name);
CREATE INDEX ON users (last_name);
CREATE INDEX ON users (phone);
CREATE INDEX ON users (address);
CREATE INDEX ON users (created_at);
CREATE INDEX ON users (updated_at);
CREATE INDEX ON users (is_active);    -- boolean dengan 2 nilai: indeks hampir tidak berguna!
CREATE INDEX ON users (country_code); -- kardinalitas rendah: sedikit nilai unik

-- Masalah:
-- 1. Setiap INSERT/UPDATE/DELETE harus update semua index → lambat
-- 2. Lebih banyak disk space
-- 3. Autovacuum bekerja lebih keras
-- 4. PostgreSQL bingung memilih index yang tepat (planner overhead)

-- ✅ BENAR: index berdasarkan query aktual
-- Analisis query yang sering: EXPLAIN ANALYZE + pg_stat_statements
-- Index hanya pada kolom yang sering di-WHERE, JOIN, ORDER BY
-- Gunakan composite index daripada banyak single-column index
-- Gunakan partial index untuk kardinalitas rendah

-- Boolean column: partial index lebih efisien
CREATE INDEX ON users (email) WHERE is_active = TRUE;  -- hanya user aktif
-- Bukan: CREATE INDEX ON users (is_active);  -- tidak berguna

-- Cek index yang tidak pernah dipakai
SELECT tablename, indexname, idx_scan
FROM pg_stat_user_indexes
WHERE idx_scan = 0
  AND indexrelname NOT LIKE '%pkey%'
ORDER BY pg_relation_size(indexrelid) DESC;
```

---

### 10.4 Tidak Ada VACUUM Schedule

```sql
-- ❌ ANTI-PATTERN: biarkan autovacuum default tanpa tuning
-- Default autovacuum_vacuum_scale_factor = 0.2 (20%)
-- Tabel dengan 10 juta baris → butuh 2 juta dead tuples sebelum vacuum!
-- → table bloat besar, query makin lambat

-- Gejala tidak ada vacuum yang cukup:
SELECT relname, n_dead_tup, n_live_tup,
       round(n_dead_tup::numeric / nullif(n_live_tup, 0) * 100, 1) AS dead_pct
FROM pg_stat_user_tables
WHERE n_dead_tup > 100000
ORDER BY n_dead_tup DESC;

-- ✅ BENAR:
-- 1. Tuning autovacuum scale_factor untuk tabel besar/aktif
ALTER TABLE orders SET (
    autovacuum_vacuum_scale_factor  = 0.01,   -- vacuum saat 1% dead (bukan 20%)
    autovacuum_analyze_scale_factor = 0.005
);

-- 2. Jadwalkan VACUUM ANALYZE manual setelah bulk operation
-- (via pg_cron atau cron job OS)
-- Contoh pg_cron:
CREATE EXTENSION pg_cron;
SELECT cron.schedule('vacuum-orders', '0 3 * * *', 'VACUUM ANALYZE orders');

-- 3. Monitor dead tuple ratio secara regular
-- Alert jika dead_pct > 10% di tabel besar
```

---

### 10.5 Hardcode Credentials di Aplikasi

```typescript
// ❌ ANTI-PATTERN: credentials di kode
const pool = new Pool({
    host: 'prod-db.example.com',
    password: 'SuperSecret123!',    // commit ke git → exposed!
    database: 'production_db',
});

// ❌ Juga buruk: .env yang di-commit ke git
// DATABASE_URL=postgresql://admin:password@prod-host/db

// ✅ BENAR: environment variables (tidak pernah commit ke git)
const pool = new Pool({
    connectionString: process.env.DATABASE_URL,  // dari .env (di .gitignore)
    ssl: { rejectUnauthorized: true },
});

// ✅ Lebih baik: secrets manager
// AWS Secrets Manager, HashiCorp Vault, GCP Secret Manager
import { SecretsManagerClient, GetSecretValueCommand } from '@aws-sdk/client-secrets-manager';

async function getDatabaseUrl(): Promise<string> {
    const client = new SecretsManagerClient({ region: 'ap-southeast-1' });
    const response = await client.send(
        new GetSecretValueCommand({ SecretId: 'prod/myapp/database' })
    );
    const secret = JSON.parse(response.SecretString!);
    return `postgresql://${secret.username}:${secret.password}@${secret.host}/${secret.dbname}`;
}
```

```bash
# ✅ .gitignore wajib ada:
.env
.env.local
.env.production
*.pem
*.key

# ✅ Gunakan .env.example (tanpa nilai sensitif) sebagai template
# DATABASE_URL=postgresql://user:password@host:5432/dbname
```

---

### 10.6 Tidak Pakai Prepared Statements

```typescript
// ❌ ANTI-PATTERN: string concatenation (SQL Injection vulnerability!)
const userId = req.params.id;
const query = `SELECT * FROM users WHERE id = ${userId}`;
// Jika userId = "1; DROP TABLE users; --" → SQL Injection!

// ❌ Juga buruk: string interpolation
const query = `SELECT * FROM users WHERE email = '${email}'`;

// ✅ BENAR: parameterized query (prepared statement)
const { rows } = await pool.query(
    'SELECT * FROM users WHERE id = $1',
    [userId]
);

// ✅ Named prepared statement (untuk query yang sering diulang)
await pool.query({
    name: 'get-user-by-id',          // cache query plan di client
    text: 'SELECT * FROM users WHERE id = $1',
    values: [userId],
});

// ✅ Multiple params
await pool.query(
    'INSERT INTO users (name, email, role) VALUES ($1, $2, $3) RETURNING id',
    [name, email, role]
);
```

```sql
-- Di PostgreSQL langsung: PREPARE ... EXECUTE
PREPARE get_user (BIGINT) AS
    SELECT id, name, email FROM users WHERE id = $1;

EXECUTE get_user(42);

DEALLOCATE get_user;  -- hapus dari server cache

-- Manfaat prepared statements:
-- 1. Proteksi SQL Injection
-- 2. Query plan di-cache → lebih cepat untuk query berulang
-- 3. Tipe data otomatis tervalidasi
```

---

## 11. Best Practices Checklist

### 11.1 Checklist Desain Tabel Baru

Gunakan checklist ini setiap kali membuat tabel baru di PostgreSQL.

```
SKEMA & TIPE DATA
─────────────────
[ ] Primary key menggunakan BIGINT GENERATED ALWAYS AS IDENTITY (atau UUID v7 untuk distributed)
[ ] Semua kolom NOT NULL jika memang tidak boleh kosong
[ ] Tipe data dipilih sesuai kebutuhan (NUMERIC untuk uang, TIMESTAMPTZ untuk waktu, TEXT untuk teks bebas)
[ ] Tidak ada kolom dengan tipe FLOAT/REAL untuk nilai moneter
[ ] ENUM dibuat untuk kolom dengan set nilai tetap (status, tipe)
[ ] JSONB dipakai (bukan JSON) untuk semi-structured data
[ ] Kolom waktu menggunakan TIMESTAMPTZ (bukan TIMESTAMP)
[ ] created_at TIMESTAMPTZ DEFAULT NOW() ada di setiap tabel
[ ] updated_at TIMESTAMPTZ ada dan di-update via trigger atau aplikasi

CONSTRAINT & INTEGRITAS
────────────────────────
[ ] Foreign key didefinisikan dengan ON DELETE behavior yang tepat (RESTRICT/CASCADE/SET NULL)
[ ] CHECK constraint untuk validasi logika bisnis (price > 0, stock >= 0)
[ ] UNIQUE constraint untuk kolom yang harus unik (email, SKU, slug)
[ ] Tidak ada data duplikat yang diizinkan tanpa constraint

INDEX
─────
[ ] Index dibuat pada semua kolom foreign key
[ ] Index dibuat pada kolom yang sering di-filter (WHERE, JOIN condition)
[ ] Composite index dengan urutan kolom yang tepat (equality dulu, range kemudian)
[ ] Partial index untuk query dengan kondisi tetap (WHERE is_active = TRUE)
[ ] Tidak ada over-indexing (index hanya jika ada query yang membutuhkan)
[ ] GIN index untuk kolom JSONB, ARRAY, atau full-text search

PARTITIONING (untuk tabel > 100 juta baris)
────────────────────────────────────────────
[ ] Pertimbangkan range partitioning untuk data time-series
[ ] Partition key sesuai dengan kolom filter paling umum
[ ] Setiap partisi punya index yang tepat

AUTOVACUUM
──────────
[ ] Tabel dengan UPDATE/DELETE tinggi: override autovacuum_vacuum_scale_factor = 0.01
[ ] Tabel append-only: pertimbangkan autovacuum_enabled = false (hanya jika yakin)

KEAMANAN
─────────
[ ] Tidak ada data sensitif (password, token) disimpan plain text
[ ] Password di-hash dengan bcrypt/argon2 di aplikasi, bukan di DB
[ ] RLS diaktifkan untuk tabel multi-tenant
[ ] User aplikasi tidak punya privilege lebih dari yang dibutuhkan
```

---

### 11.2 Checklist Sebelum Deploy Query ke Production

```
CORRECTNESS
────────────
[ ] Query sudah ditest dengan data representatif (bukan hanya dev data kecil)
[ ] Edge cases ditangani (NULL, empty string, nilai 0, data kosong)
[ ] Transaksi digunakan untuk operasi multi-step yang harus atomic
[ ] RETURNING digunakan daripada SELECT terpisah setelah INSERT/UPDATE

PERFORMANCE
────────────
[ ] EXPLAIN ANALYZE sudah dijalankan di environment dengan data mirip production
[ ] Tidak ada Seq Scan pada tabel besar (> 10 juta baris) dengan filter selektif
[ ] Tidak ada Sort Method: "external merge Disk" → work_mem perlu dinaikkan
[ ] Tidak ada Nested Loop dengan loops yang sangat tinggi (N+1 query)
[ ] Index sudah dibuat untuk semua kolom di WHERE, JOIN, ORDER BY
[ ] Query tidak menggunakan SELECT * (pilih kolom yang diperlukan saja)
[ ] LIMIT dipakai untuk query yang bisa return banyak baris

KEAMANAN
─────────
[ ] Semua input user menggunakan parameterized query ($1, $2, ...)
[ ] Tidak ada string concatenation untuk membangun SQL
[ ] Query tidak expose data yang tidak perlu (SELECT hanya kolom yang diperlukan)
[ ] Kalau DDL: sudah di-test di staging, ada rollback plan

MAINTENANCE
────────────
[ ] Query kompleks didokumentasikan (komentar SQL atau catatan di code review)
[ ] Migrasi bisa di-rollback (ada DOWN migration)
[ ] Perubahan besar (ALTER TABLE, DROP COLUMN) dilakukan secara bertahap di production:
    [ ] Tambah kolom baru dengan default → backfill data → ganti referensi → hapus kolom lama
[ ] Index baru dibuat dengan CONCURRENTLY (tidak lock tabel)
[ ] Constraint baru ditambah sebagai NOT VALID dulu, lalu VALIDATE CONSTRAINT terpisah
```

```sql
-- Contoh: tambah kolom NOT NULL dengan aman di production (zero-downtime)
-- ❌ BERBAHAYA: table lock lama!
ALTER TABLE orders ADD COLUMN notes TEXT NOT NULL DEFAULT '';

-- ✅ AMAN di production:
-- Step 1: tambah kolom nullable (instant)
ALTER TABLE orders ADD COLUMN notes TEXT;

-- Step 2: isi nilai default secara batch (tidak lock)
UPDATE orders SET notes = '' WHERE notes IS NULL AND id BETWEEN 1 AND 100000;
-- ulangi untuk batch berikutnya...

-- Step 3: tambahkan NOT NULL constraint dengan VALIDATE yang terpisah (PG11+)
ALTER TABLE orders ALTER COLUMN notes SET DEFAULT '';
ALTER TABLE orders ADD CONSTRAINT orders_notes_not_null
    CHECK (notes IS NOT NULL) NOT VALID;  -- skip validasi baris lama
ALTER TABLE orders VALIDATE CONSTRAINT orders_notes_not_null;  -- validasi incremental

-- Step 4 (opsional): ubah ke NOT NULL setelah semua baris ter-backfill
ALTER TABLE orders ALTER COLUMN notes SET NOT NULL;
ALTER TABLE orders DROP CONSTRAINT orders_notes_not_null;
```

---

### 11.3 Checklist Maintenance Bulanan

```
VACUUM & BLOAT
──────────────
[ ] Cek dead tuple ratio di semua tabel (target: < 5%)
    SELECT relname, n_dead_tup, n_live_tup,
           round(n_dead_tup::numeric/nullif(n_live_tup,0)*100,1) AS dead_pct
    FROM pg_stat_user_tables WHERE n_dead_tup > 10000 ORDER BY dead_pct DESC;

[ ] Cek tabel yang tidak ter-vacuum dalam 1 minggu
    SELECT relname, last_autovacuum, last_vacuum FROM pg_stat_user_tables
    WHERE (last_autovacuum < NOW() - INTERVAL '7 days' OR last_autovacuum IS NULL)
    ORDER BY last_autovacuum NULLS FIRST;

[ ] Jalankan VACUUM ANALYZE pada tabel dengan bloat tinggi
[ ] Pertimbangkan pg_repack untuk tabel dengan bloat > 30%

INDEX HEALTH
────────────
[ ] Cek unused index (tidak pernah di-scan sejak restart terakhir)
    SELECT tablename, indexname, idx_scan FROM pg_stat_user_indexes
    WHERE idx_scan = 0 AND indexrelname NOT LIKE '%pkey%'
    ORDER BY pg_relation_size(indexrelid) DESC;

[ ] Cek index bloat (kandidat REINDEX CONCURRENTLY)
[ ] Cek apakah ada FK baru tanpa index

QUERY PERFORMANCE
─────────────────
[ ] Review pg_stat_statements: top 10 query by total_exec_time
[ ] Review pg_stat_statements: top 10 query by mean_exec_time
[ ] Cek cache hit ratio (target: > 99%)
    SELECT round(sum(heap_blks_hit)::numeric /
           nullif(sum(heap_blks_hit)+sum(heap_blks_read),0)*100,2) AS cache_hit_pct
    FROM pg_statio_user_tables;

[ ] Reset pg_stat_statements setelah review: SELECT pg_stat_statements_reset();

CAPACITY & GROWTH
─────────────────
[ ] Cek pertumbuhan ukuran database dan tabel terbesar
[ ] Estimasi kapan disk akan penuh (trend 30 hari)
[ ] Cek replication slot lag (pastikan tidak menumpuk WAL)
    SELECT slot_name, active, pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn) AS lag_bytes
    FROM pg_replication_slots;

[ ] Cek transaction ID age (alert jika mendekati 1.5 miliar)
    SELECT datname, age(datfrozenxid) AS xid_age FROM pg_database
    ORDER BY xid_age DESC;

SECURITY & BACKUP
─────────────────
[ ] Verifikasi backup terbaru bisa di-restore (test restore ke environment terpisah)
[ ] Cek user/role: hapus user yang sudah tidak aktif
[ ] Rotate password service account jika policy mengharuskan
[ ] Review pg_hba.conf: hapus akses yang sudah tidak diperlukan
[ ] Cek log untuk pola akses mencurigakan atau error berulang

REPLICATION (jika ada)
──────────────────────
[ ] Cek replication lag di semua standby (target: < 1 detik)
[ ] Cek status pg_stat_replication untuk koneksi standby aktif
[ ] Verifikasi standby bisa di-promote (test failover di staging)
[ ] Cek hot_standby_feedback aktif untuk hindari conflict
```

---

## Referensi Cepat

### Koneksi & Konfigurasi

```bash
# Koneksi ke database
psql -h host -p 5432 -U user -d dbname
psql "postgresql://user:pass@host:5432/dbname"

# Lihat konfigurasi aktif
SHOW ALL;
SHOW shared_buffers;
SELECT name, setting, unit, context FROM pg_settings WHERE name LIKE '%vacuum%';

# Reload config tanpa restart (untuk parameter yang non-restart)
SELECT pg_reload_conf();

# Cek parameter yang butuh restart
SELECT name, setting, pending_restart FROM pg_settings WHERE pending_restart = TRUE;
```

### Informasi Schema

```sql
-- Semua tabel di schema public
SELECT tablename, pg_size_pretty(pg_total_relation_size(tablename::regclass))
FROM pg_tables WHERE schemaname = 'public' ORDER BY pg_total_relation_size(tablename::regclass) DESC;

-- Struktur tabel
\d+ tablename  -- di psql
SELECT column_name, data_type, is_nullable, column_default
FROM information_schema.columns WHERE table_name = 'orders' ORDER BY ordinal_position;

-- Semua index di tabel
SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'orders';

-- Semua constraint di tabel
SELECT conname, contype, pg_get_constraintdef(oid)
FROM pg_constraint WHERE conrelid = 'orders'::regclass;
```

### One-liners Berguna

```sql
-- Ukuran database saat ini
SELECT pg_size_pretty(pg_database_size(current_database()));

-- Versi PostgreSQL
SELECT version();

-- Uptime server
SELECT now() - pg_postmaster_start_time() AS uptime;

-- Jumlah koneksi aktif
SELECT count(*), state FROM pg_stat_activity GROUP BY state;

-- Estimasi jumlah baris tabel (cepat, tidak akurat 100%)
SELECT reltuples::BIGINT AS estimated_rows FROM pg_class WHERE relname = 'orders';

-- Baris exact (lambat, akurat)
SELECT COUNT(*) FROM orders;

-- Cek apakah tabel sedang di-lock
SELECT pid, mode, granted FROM pg_locks WHERE relation = 'orders'::regclass;
```

---

*Knowledge base ini adalah referensi living document — update seiring perkembangan praktik dan versi PostgreSQL.*
