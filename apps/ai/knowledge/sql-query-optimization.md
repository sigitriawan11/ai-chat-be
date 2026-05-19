# SQL & Query Optimization Knowledge Base

> **Dialect**: PostgreSQL 15+  
> **Audience**: AI Data Engineer Agent — gunakan dokumen ini sebagai referensi utama untuk menjawab pertanyaan tentang SQL, query tuning, dan database performance.

---

## 1. SQL Fundamentals

### 1.1 SELECT, WHERE, JOIN, GROUP BY, HAVING, ORDER BY

Urutan logis eksekusi SQL (bukan urutan penulisan):

```
FROM → JOIN → WHERE → GROUP BY → HAVING → SELECT → DISTINCT → ORDER BY → LIMIT
```

Memahami urutan ini krusial untuk menulis query yang benar dan efisien.

#### SELECT
```sql
-- Pilih kolom spesifik, bukan *
SELECT
    e.employee_id,
    e.full_name,
    d.department_name,
    e.salary
FROM employees e
JOIN departments d ON e.department_id = d.department_id;
```

#### WHERE — Filter sebelum agregasi
```sql
-- Hanya ambil karyawan aktif dengan gaji > 5000
SELECT employee_id, full_name, salary
FROM employees
WHERE is_active = TRUE
  AND salary > 5000
  AND hire_date >= '2020-01-01';
```

#### JOIN — Inner, Left, Right, Full
```sql
-- INNER JOIN: hanya baris yang match di kedua tabel
SELECT o.order_id, c.customer_name, o.total_amount
FROM orders o
INNER JOIN customers c ON o.customer_id = c.customer_id;

-- LEFT JOIN: semua baris dari tabel kiri, NULL jika tidak ada match
SELECT c.customer_name, COUNT(o.order_id) AS total_orders
FROM customers c
LEFT JOIN orders o ON c.customer_id = o.customer_id
GROUP BY c.customer_name;

-- FULL OUTER JOIN: semua baris dari kedua tabel
SELECT e.full_name, d.department_name
FROM employees e
FULL OUTER JOIN departments d ON e.department_id = d.department_id;
```

#### GROUP BY & HAVING
```sql
-- GROUP BY mengelompokkan, HAVING memfilter hasil agregasi
SELECT
    d.department_name,
    COUNT(e.employee_id)    AS total_employees,
    AVG(e.salary)           AS avg_salary,
    MAX(e.salary)           AS max_salary
FROM employees e
JOIN departments d ON e.department_id = d.department_id
WHERE e.is_active = TRUE                  -- filter SEBELUM agregasi
GROUP BY d.department_name
HAVING COUNT(e.employee_id) >= 5          -- filter SETELAH agregasi
ORDER BY avg_salary DESC;
```

> **Rule**: `WHERE` menyaring baris individual, `HAVING` menyaring grup hasil `GROUP BY`.

#### ORDER BY
```sql
-- Multi-column sort, ascending/descending
SELECT product_name, category, price
FROM products
ORDER BY
    category ASC,
    price DESC NULLS LAST;   -- NULLS LAST/FIRST: PostgreSQL-specific
```

---

### 1.2 Subquery vs CTE (WITH clause)

#### Subquery
```sql
-- Subquery di WHERE
SELECT employee_id, full_name, salary
FROM employees
WHERE salary > (
    SELECT AVG(salary) FROM employees WHERE department_id = 3
);

-- Subquery di FROM (derived table)
SELECT dept_stats.department_id, dept_stats.avg_sal
FROM (
    SELECT department_id, AVG(salary) AS avg_sal
    FROM employees
    GROUP BY department_id
) AS dept_stats
WHERE dept_stats.avg_sal > 70000;
```

#### CTE (Common Table Expression)
```sql
-- CTE lebih readable untuk query kompleks
WITH dept_avg AS (
    SELECT department_id, AVG(salary) AS avg_salary
    FROM employees
    WHERE is_active = TRUE
    GROUP BY department_id
),
high_paying_depts AS (
    SELECT department_id
    FROM dept_avg
    WHERE avg_salary > 70000
)
SELECT e.full_name, e.salary, d.department_name
FROM employees e
JOIN departments d ON e.department_id = d.department_id
WHERE e.department_id IN (SELECT department_id FROM high_paying_depts);
```

#### CTE Rekursif
```sql
-- Hierarchical data: employee → manager → senior manager
WITH RECURSIVE org_chart AS (
    -- Base case: CEO (no manager)
    SELECT employee_id, full_name, manager_id, 0 AS level
    FROM employees
    WHERE manager_id IS NULL

    UNION ALL

    -- Recursive case: subordinates
    SELECT e.employee_id, e.full_name, e.manager_id, oc.level + 1
    FROM employees e
    JOIN org_chart oc ON e.manager_id = oc.employee_id
)
SELECT level, full_name, employee_id
FROM org_chart
ORDER BY level, full_name;
```

**CTE vs Subquery — Kapan pakai apa?**

| Situasi | Gunakan |
|---|---|
| Query dipakai lebih dari sekali | CTE |
| Logic kompleks, multi-step | CTE |
| Simple satu kali pakai | Subquery |
| Recursive / hierarchical data | CTE RECURSIVE |
| Performance kritis (PostgreSQL: CTE bisa jadi optimization fence) | Subquery atau `MATERIALIZED`/`NOT MATERIALIZED` hint |

```sql
-- PostgreSQL 12+: kontrol materialisasi CTE
WITH dept_data AS NOT MATERIALIZED (  -- planner bisa inline
    SELECT * FROM departments WHERE is_active = TRUE
)
SELECT * FROM dept_data WHERE region = 'Asia';
```

---

### 1.3 Window Functions

Window functions melakukan kalkulasi across baris terkait **tanpa mengurangi jumlah baris** (berbeda dengan `GROUP BY`).

**Syntax dasar:**
```sql
function_name(args) OVER (
    [PARTITION BY col1, col2]
    [ORDER BY col3 ASC/DESC]
    [ROWS/RANGE frame_clause]
)
```

#### ROW_NUMBER, RANK, DENSE_RANK
```sql
SELECT
    employee_id,
    full_name,
    department_id,
    salary,
    ROW_NUMBER() OVER (PARTITION BY department_id ORDER BY salary DESC) AS row_num,
    RANK()       OVER (PARTITION BY department_id ORDER BY salary DESC) AS rank,
    DENSE_RANK() OVER (PARTITION BY department_id ORDER BY salary DESC) AS dense_rank
FROM employees;

-- ROW_NUMBER:  1, 2, 3, 4 (tidak ada tie)
-- RANK:        1, 2, 2, 4 (skip setelah tie)
-- DENSE_RANK:  1, 2, 2, 3 (tidak skip setelah tie)
```

#### LAG & LEAD — Akses baris sebelum/sesudah
```sql
SELECT
    order_date,
    total_revenue,
    LAG(total_revenue, 1, 0)  OVER (ORDER BY order_date) AS prev_day_revenue,
    LEAD(total_revenue, 1, 0) OVER (ORDER BY order_date) AS next_day_revenue,
    total_revenue - LAG(total_revenue, 1, 0) OVER (ORDER BY order_date) AS day_over_day_change
FROM daily_revenue
ORDER BY order_date;
```

#### SUM OVER & AVG OVER — Running calculations
```sql
SELECT
    order_date,
    daily_sales,
    SUM(daily_sales) OVER (ORDER BY order_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_total,
    AVG(daily_sales) OVER (ORDER BY order_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)         AS rolling_7day_avg,
    SUM(daily_sales) OVER (PARTITION BY DATE_TRUNC('month', order_date)) AS monthly_total
FROM daily_sales
ORDER BY order_date;
```

#### NTILE, PERCENT_RANK, CUME_DIST
```sql
SELECT
    employee_id,
    salary,
    NTILE(4) OVER (ORDER BY salary)             AS salary_quartile,   -- 1=bottom, 4=top
    PERCENT_RANK() OVER (ORDER BY salary)       AS percent_rank,      -- 0.0 to 1.0
    CUME_DIST() OVER (ORDER BY salary)          AS cumulative_dist    -- fraction of rows <= current
FROM employees;
```

#### FIRST_VALUE, LAST_VALUE, NTH_VALUE
```sql
SELECT
    department_id,
    employee_id,
    salary,
    FIRST_VALUE(salary) OVER (PARTITION BY department_id ORDER BY salary DESC) AS dept_max_salary,
    LAST_VALUE(salary)  OVER (
        PARTITION BY department_id ORDER BY salary DESC
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS dept_min_salary
FROM employees;
```

---

### 1.4 Set Operations: UNION, INTERSECT, EXCEPT

```sql
-- UNION ALL: gabungkan semua baris (lebih cepat, tidak dedup)
SELECT customer_id, 'retail'    AS channel FROM retail_customers
UNION ALL
SELECT customer_id, 'wholesale' AS channel FROM wholesale_customers;

-- UNION: gabungkan dan hapus duplikat (lebih lambat karena sort/hash)
SELECT email FROM newsletter_subscribers
UNION
SELECT email FROM active_customers;

-- INTERSECT: baris yang ada di kedua set
SELECT product_id FROM warehouse_a_inventory
INTERSECT
SELECT product_id FROM warehouse_b_inventory;

-- EXCEPT: baris di set pertama tapi tidak di set kedua
SELECT customer_id FROM all_customers
EXCEPT
SELECT customer_id FROM churned_customers;
```

> **Performance**: Prefer `UNION ALL` daripada `UNION` jika duplikat tidak masalah atau sudah ditangani. `UNION` membutuhkan deduplication step.

---

## 2. Query Optimization Techniques

### 2.1 Cara Kerja Query Planner

PostgreSQL Query Planner melakukan langkah berikut:
1. **Parse** — SQL → parse tree
2. **Rewrite** — view expansion, rule application
3. **Plan** — generate candidate plans berdasarkan statistik
4. **Optimize** — pilih plan dengan estimated cost terendah
5. **Execute** — jalankan plan terpilih

Statistik dikumpulkan oleh `ANALYZE` dan disimpan di `pg_statistic`. Planner mempertimbangkan:
- **Selectivity**: berapa banyak baris yang lolos filter
- **Row count estimates**: dari `pg_class.reltuples`
- **Cost constants**: `seq_page_cost`, `random_page_cost`, `cpu_tuple_cost`

```sql
-- Update statistik tabel
ANALYZE employees;

-- Update statistik seluruh database
ANALYZE;

-- Cek statistik kolom
SELECT attname, n_distinct, correlation
FROM pg_stats
WHERE tablename = 'employees';
```

---

### 2.2 INDEX vs FULL SCAN

**Sequential Scan (Full Scan)** cocok untuk:
- Tabel kecil (< 1000 baris)
- Query mengambil > 5-10% baris tabel
- Tidak ada index yang relevan

**Index Scan** cocok untuk:
- Selectivity tinggi (mengambil sedikit baris)
- Kolom dalam WHERE, JOIN ON, ORDER BY
- Tabel besar dengan filter spesifik

```sql
-- Paksa planner untuk explain: lihat apakah pakai index atau seq scan
EXPLAIN (ANALYZE, BUFFERS)
SELECT * FROM orders WHERE customer_id = 12345;

-- Jika Seq Scan padahal tabel besar: pertimbangkan buat index
CREATE INDEX idx_orders_customer_id ON orders(customer_id);
```

---

### 2.3 Avoid SELECT *

```sql
-- ❌ DON'T: Ambil semua kolom
SELECT * FROM orders o JOIN customers c ON o.customer_id = c.customer_id;

-- ✅ DO: Pilih kolom yang dibutuhkan saja
SELECT
    o.order_id,
    o.order_date,
    o.total_amount,
    c.customer_name,
    c.email
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id;
```

**Mengapa SELECT * buruk:**
- Membaca kolom yang tidak diperlukan → lebih banyak I/O
- Mencegah **index-only scan** (query terpenuhi dari index tanpa baca heap)
- Meningkatkan network transfer ke aplikasi
- Fragile: struktur tabel berubah → aplikasi bisa break

---

### 2.4 Filter Early — WHERE Sebelum JOIN

```sql
-- ❌ DON'T: Join dulu, filter kemudian
SELECT o.order_id, c.customer_name
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.status = 'completed'
  AND o.order_date >= '2024-01-01';

-- ✅ DO: Untuk derived tables / subqueries, filter di dalam
SELECT o.order_id, c.customer_name
FROM (
    SELECT order_id, customer_id
    FROM orders
    WHERE status = 'completed'
      AND order_date >= '2024-01-01'
) o
JOIN customers c ON o.customer_id = c.customer_id;
```

> **Catatan**: Untuk simple JOIN, PostgreSQL planner biasanya sudah otomatis memindahkan WHERE ke bawah (predicate pushdown). Tapi untuk subquery / view yang kompleks, eksplisit filter early lebih aman.

---

### 2.5 Optimize JOIN Order

PostgreSQL secara default menggunakan **genetic query optimizer (GEQO)** untuk query dengan banyak JOIN. Tapi untuk query dengan sedikit JOIN:

```sql
-- Prinsip: join tabel kecil (atau yang paling banyak memfilter) lebih dulu

-- ❌ DON'T: Join tabel besar tanpa filter lebih dulu
SELECT *
FROM order_items oi          -- 10 juta baris
JOIN orders o ON oi.order_id = o.order_id    -- 1 juta baris
JOIN customers c ON o.customer_id = c.customer_id  -- 100k baris
WHERE c.country = 'Indonesia';

-- ✅ DO: Mulai dari tabel yang paling tersaring
SELECT oi.product_id, oi.quantity, o.order_date
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
JOIN order_items oi ON o.order_id = oi.order_id
WHERE c.country = 'Indonesia'
  AND o.order_date >= '2024-01-01';
```

```sql
-- Nonaktifkan join reordering untuk debug (jangan di production)
SET join_collapse_limit = 1;
SET from_collapse_limit = 1;
```

---

### 2.6 Avoid Functions on Indexed Columns

```sql
-- ❌ DON'T: Function pada kolom yang di-index → index tidak bisa dipakai
SELECT * FROM orders WHERE EXTRACT(YEAR FROM order_date) = 2024;
SELECT * FROM customers WHERE LOWER(email) = 'user@example.com';
SELECT * FROM products WHERE TRIM(product_code) = 'ABC123';

-- ✅ DO: Rewrite agar kolom bersih, function pada literal
SELECT * FROM orders
WHERE order_date >= '2024-01-01' AND order_date < '2025-01-01';

-- Atau buat functional index:
CREATE INDEX idx_customers_email_lower ON customers(LOWER(email));
SELECT * FROM customers WHERE LOWER(email) = 'user@example.com';

-- ✅ DO: Untuk LIKE, gunakan prefix match (sargable)
SELECT * FROM products WHERE product_name LIKE 'iPhone%';  -- pakai index
-- Hindari:
SELECT * FROM products WHERE product_name LIKE '%iPhone%'; -- tidak bisa pakai index
```

---

## 3. Index Strategy

### 3.1 Tipe Index di PostgreSQL

#### B-tree (default)
Cocok untuk: `=`, `<`, `>`, `<=`, `>=`, `BETWEEN`, `IN`, `IS NULL`, `LIKE 'prefix%'`, `ORDER BY`

```sql
CREATE INDEX idx_orders_customer_id ON orders(customer_id);
CREATE INDEX idx_employees_salary ON employees(salary DESC NULLS LAST);
```

#### Hash
Cocok untuk: hanya equality (`=`). Lebih cepat dari B-tree untuk pure equality, tapi tidak support range.

```sql
CREATE INDEX idx_sessions_token ON user_sessions USING hash(session_token);
```

#### GIN (Generalized Inverted Index)
Cocok untuk: array, JSONB, full-text search, `@>`, `?`, `@@`

```sql
-- JSONB queries
CREATE INDEX idx_products_attributes ON products USING gin(attributes);
SELECT * FROM products WHERE attributes @> '{"color": "red"}';

-- Full-text search
CREATE INDEX idx_articles_fts ON articles USING gin(to_tsvector('english', content));
SELECT * FROM articles WHERE to_tsvector('english', content) @@ to_tsquery('postgresql & optimization');

-- Array containment
CREATE INDEX idx_tags ON posts USING gin(tags);
SELECT * FROM posts WHERE tags @> ARRAY['postgresql', 'performance'];
```

#### GiST (Generalized Search Tree)
Cocok untuk: geometric types, range types, fuzzy string matching (pg_trgm)

```sql
-- Range overlap
CREATE INDEX idx_reservations_period ON reservations USING gist(reservation_period);
SELECT * FROM reservations WHERE reservation_period && '[2024-01-01, 2024-01-07]'::daterange;

-- Trigram similarity (partial match)
CREATE EXTENSION pg_trgm;
CREATE INDEX idx_products_name_trgm ON products USING gist(product_name gist_trgm_ops);
SELECT * FROM products WHERE product_name % 'iphone';  -- similarity search
SELECT * FROM products WHERE product_name LIKE '%phone%';  -- LIKE dengan trigram index
```

#### BRIN (Block Range Index)
Cocok untuk: kolom yang berkorelasi tinggi dengan physical storage (timestamp, auto-increment ID)

```sql
-- Untuk tabel very large (log tables, time-series)
CREATE INDEX idx_logs_created_at ON system_logs USING brin(created_at);
-- BRIN sangat kecil tapi hanya efektif jika data naturally ordered
```

---

### 3.2 Kapan Buat Index, Kapan Tidak Perlu

**Buat index jika:**
- Kolom sering muncul di `WHERE`, `JOIN ON`, `ORDER BY`, `GROUP BY`
- Selectivity tinggi (banyak unique values — high cardinality)
- Tabel besar (> 10.000 baris)
- Query yang sama sering dieksekusi

**Jangan buat index jika:**
- Tabel kecil (planner akan pilih seq scan anyway)
- Kolom low cardinality (`is_active` boolean, `status` dengan 3-4 nilai)
- Kolom yang jarang di-query
- Tabel yang sangat sering di-INSERT/UPDATE/DELETE (index maintenance overhead)

```sql
-- Cek penggunaan index yang ada
SELECT
    schemaname,
    tablename,
    indexname,
    idx_scan,
    idx_tup_read,
    idx_tup_fetch
FROM pg_stat_user_indexes
ORDER BY idx_scan ASC;  -- index dengan scan = 0: kandidat untuk di-drop

-- Cek index yang tidak pernah dipakai
SELECT indexname, tablename
FROM pg_stat_user_indexes
WHERE idx_scan = 0
  AND schemaname = 'public';
```

---

### 3.3 Composite Index — Urutan Kolom Penting

Urutan kolom dalam composite index mengikuti **leftmost prefix rule**:
Index `(a, b, c)` bisa dipakai oleh query filter pada `(a)`, `(a, b)`, `(a, b, c)`, tapi **tidak** `(b)` atau `(b, c)`.

```sql
-- Index composite
CREATE INDEX idx_orders_status_date ON orders(status, order_date);

-- ✅ Pakai index (prefix match)
SELECT * FROM orders WHERE status = 'completed';
SELECT * FROM orders WHERE status = 'completed' AND order_date >= '2024-01-01';

-- ❌ Tidak pakai index (bukan leftmost prefix)
SELECT * FROM orders WHERE order_date >= '2024-01-01';  -- hanya kolom ke-2
```

**Aturan urutan kolom composite index:**
1. Kolom dengan **equality filter** lebih dulu (`=`)
2. Kolom dengan **range filter** terakhir (`>`, `<`, `BETWEEN`)
3. Kolom yang dipakai di **ORDER BY** di akhir (jika arah sama)

```sql
-- Query: WHERE status = 'active' AND created_at >= '2024-01-01' ORDER BY created_at
-- Index optimal:
CREATE INDEX idx_users_status_created ON users(status, created_at);
-- ✅ status (equality) → created_at (range + sort) — index covers everything
```

---

### 3.4 Partial Index

Index hanya mencakup subset baris yang memenuhi kondisi tertentu. Lebih kecil, lebih cepat.

```sql
-- Hanya index orders yang belum selesai (status 'pending')
-- Asumsi: 95% orders adalah 'completed' → tidak perlu di-index
CREATE INDEX idx_orders_pending ON orders(created_at)
WHERE status = 'pending';

-- Query harus include kondisi partial index agar dipakai
SELECT * FROM orders WHERE status = 'pending' AND created_at < NOW() - INTERVAL '7 days';

-- Index untuk soft delete: hanya row yang aktif
CREATE INDEX idx_users_active_email ON users(email)
WHERE deleted_at IS NULL;

SELECT * FROM users WHERE email = 'user@example.com' AND deleted_at IS NULL;
```

---

### 3.5 Index Bloat — Deteksi dan Fix

Index bloat terjadi akibat UPDATE/DELETE yang meninggalkan dead tuples.

```sql
-- Deteksi index bloat (butuh pgstattuple extension)
CREATE EXTENSION pgstattuple;

SELECT
    indexname,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size,
    leaf_fragmentation
FROM pg_stat_user_indexes
JOIN (
    SELECT indexrelid, (pgstattuple(indexrelid)).leaf_fragmentation
    FROM pg_stat_user_indexes
    WHERE schemaname = 'public'
) bloat_data USING (indexrelid)
ORDER BY pg_relation_size(indexrelid) DESC;

-- Cara fix bloat:
-- 1. REINDEX (blocks reads/writes)
REINDEX INDEX idx_orders_customer_id;

-- 2. REINDEX CONCURRENTLY (PostgreSQL 12+, tidak lock)
REINDEX INDEX CONCURRENTLY idx_orders_customer_id;

-- 3. Routine VACUUM (mencegah bloat)
VACUUM ANALYZE orders;

-- Automate dengan maintenance settings
ALTER TABLE orders SET (autovacuum_vacuum_scale_factor = 0.01);  -- vacuum lebih agresif
```

---

## 4. EXPLAIN & EXPLAIN ANALYZE

### 4.1 Cara Membaca Execution Plan

```sql
-- EXPLAIN: tampilkan plan tanpa eksekusi (estimasi)
EXPLAIN SELECT * FROM orders WHERE customer_id = 123;

-- EXPLAIN ANALYZE: jalankan query dan bandingkan estimasi vs aktual
EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT)
SELECT o.order_id, c.customer_name
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.status = 'completed';
```

**Output format:**
```
Nested Loop  (cost=0.43..16.49 rows=3 width=52) (actual time=0.082..0.091 rows=3 loops=1)
  ->  Index Scan using idx_orders_customer on orders  (cost=0.43..8.45 rows=3 width=28)
        Index Cond: (customer_id = 123)
  ->  Index Scan using customers_pkey on customers  (cost=0.29..2.67 rows=1 width=24)
        Index Cond: (customer_id = orders.customer_id)
Planning Time: 0.5 ms
Execution Time: 0.2 ms
```

**Membaca cost tuple `(cost=start..total rows=N width=W)`:**
- `cost=0.43..16.49` — estimated cost (start cost .. total cost) dalam arbitrary units
- `rows=3` — estimated row count
- `width=52` — estimated average row size in bytes
- `actual time=0.082..0.091` — actual milliseconds (start..end)
- `loops=1` — berapa kali node ini dieksekusi

---

### 4.2 Node Types

#### Seq Scan
```
Seq Scan on orders  (cost=0.00..18540.00 rows=1000000 width=80)
  Filter: (status = 'completed')
  Rows Removed by Filter: 500000
```
- Membaca seluruh tabel secara sequential
- Wajar untuk tabel kecil atau query yang mengambil banyak baris
- Problem jika `Rows Removed by Filter` sangat besar → butuh index

#### Index Scan
```
Index Scan using idx_orders_customer_id on orders
  Index Cond: (customer_id = 123)
```
- Menggunakan index untuk lookup, lalu fetch heap pages
- Cocok untuk selectivity tinggi
- `Index Cond` = kondisi yang dievaluasi di index

#### Index Only Scan
```
Index Only Scan using idx_orders_status_date on orders
  Index Cond: ((status = 'completed') AND (order_date > '2024-01-01'))
  Heap Fetches: 0
```
- Query terpenuhi dari index saja (covering index)
- `Heap Fetches: 0` = sangat efisien, tidak perlu baca heap

#### Bitmap Index Scan + Bitmap Heap Scan
```
Bitmap Heap Scan on orders
  Recheck Cond: (customer_id = ANY ('{123,456,789}'))
  ->  Bitmap Index Scan on idx_orders_customer_id
        Index Cond: (customer_id = ANY ('{123,456,789}'))
```
- Dipakai ketika banyak baris dengan index → lebih efisien dari multiple Index Scan
- Build bitmap of pages, lalu baca heap pages sekali

#### Hash Join
```
Hash Join  (cost=1500.00..35000.00 rows=50000 width=80)
  Hash Cond: (orders.customer_id = customers.customer_id)
  ->  Seq Scan on orders
  ->  Hash
        ->  Seq Scan on customers
```
- Build hash table dari tabel lebih kecil, probe dengan tabel lebih besar
- Cocok untuk large tables, equality join

#### Nested Loop
```
Nested Loop  (cost=0.43..100.00 rows=10 width=52)
  ->  Index Scan on orders  (rows=10)
  ->  Index Scan on customers  (Index Cond: customer_id = orders.customer_id)
```
- Untuk setiap baris dari outer, cari di inner
- Efisien jika outer kecil dan inner punya index

#### Merge Join
```
Merge Join  (cost=25000.00..50000.00 rows=100000 width=80)
  Merge Cond: (orders.customer_id = customers.customer_id)
  ->  Sort on orders.customer_id
  ->  Sort on customers.customer_id
```
- Kedua input di-sort lalu di-merge
- Cocok jika kedua sisi sudah ter-sort (ada index yang sesuai)

---

### 4.3 Identifikasi Bottleneck

```sql
-- Aktifkan auto_explain untuk query lambat
LOAD 'auto_explain';
SET auto_explain.log_min_duration = 1000;  -- log query > 1 detik
SET auto_explain.log_analyze = TRUE;
```

**Tanda-tanda bottleneck:**

| Indicator | Masalah | Solusi |
|---|---|---|
| `Seq Scan` pada tabel besar | Tidak ada index | Buat index |
| `Rows Removed by Filter` besar | Filter tidak efisien | Perbaiki kondisi / buat partial index |
| `actual rows` >> `rows` (estimasi jauh meleset) | Statistik outdara | Jalankan `ANALYZE` |
| `Sort` yang mahal | Tidak ada index untuk ORDER BY | Tambahkan kolom ke index |
| `Hash Batches > 1` | `work_mem` kurang, spill ke disk | Naikkan `work_mem` |
| `loops` sangat besar pada Nested Loop | N+1 problem | Ganti ke Hash Join atau perbaiki query |

```sql
-- Naikkan work_mem untuk session tertentu (hati-hati di production)
SET work_mem = '256MB';

-- Cek query lambat
SELECT
    query,
    calls,
    total_exec_time,
    mean_exec_time,
    rows,
    shared_blks_hit,
    shared_blks_read
FROM pg_stat_statements
ORDER BY mean_exec_time DESC
LIMIT 20;
```

---

### 4.4 Contoh Before/After Optimization

#### Contoh 1: Menambah Index
```sql
-- BEFORE: Seq Scan pada tabel 1 juta baris
EXPLAIN ANALYZE
SELECT * FROM orders WHERE customer_id = 5000;
-- Seq Scan on orders  (cost=0.00..25000.00 rows=10 width=80)
--   actual time=120.5..125.3 ms
--   Filter: (customer_id = 5000)
--   Rows Removed by Filter: 999990

-- Solusi: buat index
CREATE INDEX idx_orders_customer_id ON orders(customer_id);

-- AFTER: Index Scan
-- Index Scan using idx_orders_customer_id on orders
--   actual time=0.08..0.12 ms   ← 1000x lebih cepat
```

#### Contoh 2: Perbaiki Function on Column
```sql
-- BEFORE: function pada indexed column
EXPLAIN ANALYZE
SELECT * FROM customers WHERE LOWER(email) = 'user@example.com';
-- Seq Scan, Filter: (lower((email)) = 'user@example.com')

-- Solusi: functional index
CREATE INDEX idx_customers_lower_email ON customers(LOWER(email));

-- AFTER: Index Scan using idx_customers_lower_email
```

#### Contoh 3: CTE vs Subquery Performance
```sql
-- BEFORE: Correlated subquery (berjalan N kali)
SELECT
    d.department_name,
    (SELECT AVG(salary) FROM employees WHERE department_id = d.department_id) AS avg_salary
FROM departments d;

-- AFTER: JOIN dengan agregasi (berjalan 1 kali)
SELECT d.department_name, dept_avg.avg_salary
FROM departments d
JOIN (
    SELECT department_id, AVG(salary) AS avg_salary
    FROM employees
    GROUP BY department_id
) dept_avg ON d.department_id = dept_avg.department_id;
```

---

## 5. Common Query Patterns

### 5.1 Top N per Group

```sql
-- Pattern 1: ROW_NUMBER() — pilih tepat N baris per grup
WITH ranked_employees AS (
    SELECT
        department_id,
        employee_id,
        full_name,
        salary,
        ROW_NUMBER() OVER (PARTITION BY department_id ORDER BY salary DESC) AS rn
    FROM employees
    WHERE is_active = TRUE
)
SELECT department_id, employee_id, full_name, salary
FROM ranked_employees
WHERE rn <= 3;  -- top 3 per department

-- Pattern 2: DISTINCT ON (PostgreSQL-specific, lebih cepat untuk top 1)
SELECT DISTINCT ON (department_id)
    department_id, employee_id, full_name, salary
FROM employees
WHERE is_active = TRUE
ORDER BY department_id, salary DESC;
```

---

### 5.2 Running Total

```sql
-- Running total dengan window function
SELECT
    order_date,
    order_id,
    amount,
    SUM(amount) OVER (
        ORDER BY order_date, order_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_total,
    SUM(amount) OVER (
        PARTITION BY DATE_TRUNC('month', order_date)
        ORDER BY order_date, order_id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS monthly_running_total
FROM orders
ORDER BY order_date, order_id;
```

---

### 5.3 Gap and Island Problem

Menemukan rentang tanggal yang berkesinambungan (islands) dan jeda (gaps).

```sql
-- Data: login dates per user
-- Islands: consecutive login streaks

WITH numbered AS (
    SELECT
        user_id,
        login_date,
        ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY login_date) AS rn
    FROM user_logins
),
groups AS (
    SELECT
        user_id,
        login_date,
        -- Tanggal dikurangi row number menghasilkan konstanta untuk island yang sama
        login_date - (rn * INTERVAL '1 day') AS island_group
    FROM numbered
)
SELECT
    user_id,
    MIN(login_date) AS streak_start,
    MAX(login_date) AS streak_end,
    COUNT(*)        AS streak_length
FROM groups
GROUP BY user_id, island_group
ORDER BY user_id, streak_start;

-- Gap detection: temukan hari yang tidak ada login
WITH date_series AS (
    SELECT generate_series(
        '2024-01-01'::date,
        '2024-12-31'::date,
        '1 day'::interval
    )::date AS dt
),
user_logins_agg AS (
    SELECT DISTINCT user_id, login_date FROM user_logins WHERE user_id = 42
)
SELECT ds.dt AS missing_date
FROM date_series ds
LEFT JOIN user_logins_agg ul ON ds.dt = ul.login_date
WHERE ul.login_date IS NULL;
```

---

### 5.4 Deduplication

```sql
-- Hapus duplikat, keep yang paling baru (highest id)
DELETE FROM customers
WHERE customer_id NOT IN (
    SELECT MAX(customer_id)
    FROM customers
    GROUP BY email
);

-- Lebih efisien dengan CTE:
WITH duplicates AS (
    SELECT
        customer_id,
        ROW_NUMBER() OVER (PARTITION BY email ORDER BY customer_id DESC) AS rn
    FROM customers
)
DELETE FROM customers
WHERE customer_id IN (
    SELECT customer_id FROM duplicates WHERE rn > 1
);

-- SELECT tanpa duplikat tanpa menghapus data:
SELECT DISTINCT ON (email) *
FROM customers
ORDER BY email, customer_id DESC;
```

---

### 5.5 Pivot / Unpivot

#### Pivot (Rows → Columns) dengan CASE + GROUP BY
```sql
-- Monthly sales per product category
SELECT
    DATE_TRUNC('month', order_date)::date AS month,
    SUM(CASE WHEN category = 'Electronics' THEN amount ELSE 0 END) AS electronics,
    SUM(CASE WHEN category = 'Clothing'    THEN amount ELSE 0 END) AS clothing,
    SUM(CASE WHEN category = 'Food'        THEN amount ELSE 0 END) AS food,
    SUM(amount) AS total
FROM orders o
JOIN products p ON o.product_id = p.product_id
GROUP BY DATE_TRUNC('month', order_date)
ORDER BY month;
```

#### Pivot dengan crosstab (tablefunc extension)
```sql
CREATE EXTENSION tablefunc;

SELECT *
FROM crosstab(
    'SELECT month, category, total_sales
     FROM monthly_category_sales
     ORDER BY 1, 2',
    'SELECT DISTINCT category FROM monthly_category_sales ORDER BY 1'
) AS ct(month date, electronics numeric, clothing numeric, food numeric);
```

#### Unpivot (Columns → Rows) dengan UNION ALL
```sql
-- Denormalize wide table menjadi tall table
SELECT order_id, 'qty_s'   AS size, qty_s   AS quantity FROM inventory
UNION ALL
SELECT order_id, 'qty_m'   AS size, qty_m   AS quantity FROM inventory
UNION ALL
SELECT order_id, 'qty_l'   AS size, qty_l   AS quantity FROM inventory
UNION ALL
SELECT order_id, 'qty_xl'  AS size, qty_xl  AS quantity FROM inventory
ORDER BY order_id, size;
```

---

## 6. Anti-patterns yang Harus Dihindari

### 6.1 N+1 Query Problem

```sql
-- ❌ N+1: 1 query untuk list customers + N query untuk setiap customer's orders
-- Di aplikasi: untuk setiap customer, jalankan SELECT dari orders
-- Hasilnya: 1 + N queries

-- ✅ Solusi: Satu query dengan JOIN atau lateral join
SELECT
    c.customer_id,
    c.customer_name,
    recent_orders.order_count,
    recent_orders.last_order_date
FROM customers c
LEFT JOIN LATERAL (
    SELECT
        COUNT(*)   AS order_count,
        MAX(order_date) AS last_order_date
    FROM orders o
    WHERE o.customer_id = c.customer_id
      AND o.order_date >= NOW() - INTERVAL '30 days'
) recent_orders ON TRUE
WHERE c.is_active = TRUE;
```

---

### 6.2 Implicit Type Conversion

```sql
-- ❌ DON'T: Kolom integer, literal string — implicit cast → index tidak dipakai
SELECT * FROM orders WHERE order_id = '12345';  -- order_id adalah INTEGER

-- ❌ Kolom date, perbandingan dengan string
SELECT * FROM orders WHERE order_date = '2024-01-15';  -- mungkin berhasil tapi tidak ideal

-- ✅ DO: Gunakan tipe yang tepat
SELECT * FROM orders WHERE order_id = 12345;
SELECT * FROM orders WHERE order_date = '2024-01-15'::date;
SELECT * FROM orders WHERE order_date = DATE '2024-01-15';
```

---

### 6.3 LIKE '%keyword' (Non-sargable)

```sql
-- ❌ Leading wildcard: tidak bisa pakai B-tree index
SELECT * FROM products WHERE product_name LIKE '%phone%';
SELECT * FROM customers WHERE email LIKE '%@gmail.com';

-- ✅ Solusi 1: Trailing wildcard saja (prefix search) — pakai B-tree
SELECT * FROM products WHERE product_name LIKE 'iPhone%';

-- ✅ Solusi 2: Full-text search untuk content search
ALTER TABLE products ADD COLUMN name_fts tsvector
    GENERATED ALWAYS AS (to_tsvector('english', product_name)) STORED;
CREATE INDEX idx_products_fts ON products USING gin(name_fts);

SELECT * FROM products
WHERE name_fts @@ to_tsquery('english', 'phone');

-- ✅ Solusi 3: Trigram index (pg_trgm) untuk substring search
CREATE EXTENSION pg_trgm;
CREATE INDEX idx_products_name_trgm ON products USING gin(product_name gin_trgm_ops);
SELECT * FROM products WHERE product_name LIKE '%phone%';  -- sekarang pakai index!
```

---

### 6.4 Correlated Subquery yang Bisa Diganti JOIN

```sql
-- ❌ Correlated subquery: dieksekusi untuk setiap baris
SELECT
    e.employee_id,
    e.full_name,
    e.salary,
    (SELECT AVG(salary) FROM employees e2
     WHERE e2.department_id = e.department_id) AS dept_avg_salary
FROM employees e;

-- ✅ Solusi: Window function (single pass)
SELECT
    employee_id,
    full_name,
    salary,
    AVG(salary) OVER (PARTITION BY department_id) AS dept_avg_salary
FROM employees;

-- ✅ Atau: JOIN dengan subquery (dihitung sekali)
SELECT e.employee_id, e.full_name, e.salary, d.dept_avg_salary
FROM employees e
JOIN (
    SELECT department_id, AVG(salary) AS dept_avg_salary
    FROM employees
    GROUP BY department_id
) d ON e.department_id = d.department_id;
```

---

### 6.5 Over-indexing

```sql
-- ❌ Terlalu banyak index:
-- - Setiap INSERT/UPDATE/DELETE harus update semua index
-- - Lebih banyak disk space
-- - Planner bisa bingung (statistik conflict)

-- Contoh over-indexed table:
CREATE INDEX idx_orders_1 ON orders(customer_id);
CREATE INDEX idx_orders_2 ON orders(status);
CREATE INDEX idx_orders_3 ON orders(order_date);
CREATE INDEX idx_orders_4 ON orders(customer_id, status);       -- redundant dengan idx_1
CREATE INDEX idx_orders_5 ON orders(customer_id, order_date);   -- mungkin redundant
CREATE INDEX idx_orders_6 ON orders(status, order_date);

-- ✅ Audit dan hapus index yang tidak dipakai atau redundant
SELECT indexname, idx_scan
FROM pg_stat_user_indexes
WHERE tablename = 'orders'
  AND schemaname = 'public'
ORDER BY idx_scan;

-- Drop index yang tidak pernah dipakai (idx_scan = 0 setelah periode panjang)
DROP INDEX CONCURRENTLY idx_orders_redundant;
```

---

## 7. Best Practices

### 7.1 Naming Convention untuk Alias

```sql
-- ✅ Gunakan alias yang deskriptif dan konsisten
SELECT
    e.employee_id,
    e.full_name         AS employee_name,
    d.department_name,
    m.full_name         AS manager_name,
    COUNT(t.task_id)    AS active_task_count
FROM employees      e               -- abbreviated table name
JOIN departments    d ON e.department_id = d.department_id
LEFT JOIN employees m ON e.manager_id = m.employee_id
LEFT JOIN tasks     t ON e.employee_id = t.assignee_id
    AND t.status = 'active'
GROUP BY e.employee_id, e.full_name, d.department_name, m.full_name;

-- ❌ Alias tidak jelas
SELECT a.id, b.name, c.x
FROM employees a JOIN departments b ON a.dep = b.id JOIN tasks c ON a.id = c.a;

-- Konvensi penamaan:
-- - Tabel: singkatan 1-3 huruf (e=employees, d=departments, o=orders)
-- - Column alias: snake_case, deskriptif (avg_salary, total_orders, last_login_date)
-- - CTE: noun phrase yang jelas (ranked_employees, monthly_totals, active_sessions)
```

---

### 7.2 Formatting Standar SQL

```sql
-- ✅ SQL yang well-formatted
SELECT
    c.customer_id,
    c.customer_name,
    c.email,
    SUM(o.total_amount)                             AS lifetime_value,
    COUNT(o.order_id)                               AS total_orders,
    MAX(o.order_date)                               AS last_order_date,
    AVG(o.total_amount)                             AS avg_order_value
FROM customers          c
JOIN orders             o   ON c.customer_id = o.customer_id
JOIN order_items        oi  ON o.order_id = oi.order_id
WHERE
    c.is_active = TRUE
    AND c.registration_date >= '2022-01-01'
    AND o.status IN ('completed', 'shipped')
GROUP BY
    c.customer_id,
    c.customer_name,
    c.email
HAVING
    SUM(o.total_amount) > 1000000
ORDER BY
    lifetime_value DESC
LIMIT 100;

-- Prinsip formatting:
-- 1. Keywords uppercase (SELECT, FROM, WHERE, JOIN, GROUP BY)
-- 2. Satu kolom per baris di SELECT
-- 3. Align ON dengan JOIN
-- 4. Indent subquery/CTE 4 spasi
-- 5. Comment untuk logic yang tidak obvious
```

---

### 7.3 Kapan Pakai Stored Procedure vs Query Biasa

**Gunakan Stored Procedure / Function jika:**
- Logic bisnis yang sama dipakai di banyak tempat
- Multi-step operation yang perlu atomicity
- Logic yang terlalu kompleks untuk single query
- Security: batasi akses ke tabel, expose hanya melalui function

```sql
-- Contoh function untuk kalkulasi yang sering dipakai
CREATE OR REPLACE FUNCTION get_customer_tier(p_customer_id INTEGER)
RETURNS TEXT
LANGUAGE plpgsql
STABLE  -- tidak modifikasi database, boleh di-cache
AS $$
DECLARE
    v_lifetime_value NUMERIC;
BEGIN
    SELECT COALESCE(SUM(total_amount), 0)
    INTO v_lifetime_value
    FROM orders
    WHERE customer_id = p_customer_id
      AND status = 'completed';

    RETURN CASE
        WHEN v_lifetime_value >= 10000000 THEN 'platinum'
        WHEN v_lifetime_value >= 5000000  THEN 'gold'
        WHEN v_lifetime_value >= 1000000  THEN 'silver'
        ELSE 'bronze'
    END;
END;
$$;

-- Pemakaian
SELECT customer_id, customer_name, get_customer_tier(customer_id) AS tier
FROM customers
WHERE is_active = TRUE;
```

**Gunakan query biasa jika:**
- One-off analysis atau reporting
- Query sederhana yang mudah dipahami langsung
- Perlu flexibility (kolom, filter berubah-ubah)
- Tim tidak semua familiar dengan stored procedure

---

### 7.4 Transaction Management

```sql
-- Basic transaction
BEGIN;

UPDATE accounts SET balance = balance - 500000 WHERE account_id = 1;
UPDATE accounts SET balance = balance + 500000 WHERE account_id = 2;

-- Validasi sebelum commit
DO $$
BEGIN
    IF (SELECT balance FROM accounts WHERE account_id = 1) < 0 THEN
        RAISE EXCEPTION 'Insufficient balance';
    END IF;
END $$;

COMMIT;  -- atau ROLLBACK jika ada error

-- SAVEPOINT untuk partial rollback
BEGIN;

INSERT INTO orders (customer_id, total_amount) VALUES (123, 500000);
SAVEPOINT after_order;

INSERT INTO order_items (order_id, product_id, quantity) VALUES (LASTVAL(), 456, 2);

-- Jika insert items gagal, rollback ke savepoint saja (jangan batalkan order)
-- ROLLBACK TO SAVEPOINT after_order;

COMMIT;
```

#### Isolation Levels
```sql
-- READ COMMITTED (default PostgreSQL): tidak baca dirty reads
-- Cocok untuk: sebagian besar OLTP

-- REPEATABLE READ: snapshot tetap selama transaksi
-- Cocok untuk: report yang perlu consistent view
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ;
SELECT SUM(balance) FROM accounts;  -- consistent snapshot
SELECT COUNT(*) FROM transactions WHERE date = CURRENT_DATE;
COMMIT;

-- SERIALIZABLE: transaksi dieksekusi seolah serial
-- Cocok untuk: financial ledger, booking system
BEGIN TRANSACTION ISOLATION LEVEL SERIALIZABLE;
-- ... critical operations
COMMIT;
```

#### Locking Best Practices
```sql
-- Gunakan SELECT FOR UPDATE untuk row-level lock
BEGIN;
SELECT * FROM inventory WHERE product_id = 42 FOR UPDATE;
UPDATE inventory SET quantity = quantity - 1 WHERE product_id = 42;
COMMIT;

-- Advisory locks untuk distributed coordination
SELECT pg_advisory_lock(12345);      -- session-level lock
-- ... critical section
SELECT pg_advisory_unlock(12345);

-- Non-blocking lock attempt
SELECT pg_try_advisory_lock(12345);  -- returns false jika gagal (tidak block)

-- Cek locks yang ada
SELECT
    pid,
    locktype,
    relation::regclass AS table_name,
    mode,
    granted,
    query
FROM pg_locks
JOIN pg_stat_activity USING (pid)
WHERE NOT granted
ORDER BY pid;
```

---

## Quick Reference Cheatsheet

### Index Decision Tree
```
Query lambat?
├── EXPLAIN menunjukkan Seq Scan pada tabel besar?
│   ├── Filter kolom ada index? → Cek apakah index dipakai
│   │   ├── Function pada kolom? → Buat functional index
│   │   ├── Leading wildcard LIKE? → Pakai pg_trgm atau FTS
│   │   └── Tidak ada index? → CREATE INDEX
│   └── Mengambil banyak baris (>10%)? → Seq Scan normal, optimasi query
├── Estimasi rows jauh meleset? → ANALYZE table
├── Sort mahal? → Tambah kolom ke index untuk ORDER BY
└── Hash Batches > 1? → Naikkan work_mem
```

### Window Function vs GROUP BY
| Kebutuhan | Gunakan |
|---|---|
| Agregasi + hilangkan baris | `GROUP BY` |
| Agregasi + pertahankan semua baris | Window Function |
| Ranking dalam grup | `ROW_NUMBER() OVER (PARTITION BY ...)` |
| Perbandingan antar baris | `LAG()` / `LEAD()` |
| Running total | `SUM() OVER (ORDER BY ...)` |

### JOIN Type Reference
| Tipe | Hasil |
|---|---|
| `INNER JOIN` | Hanya baris yang match di kedua tabel |
| `LEFT JOIN` | Semua baris kiri + match kanan (NULL jika tidak ada) |
| `RIGHT JOIN` | Semua baris kanan + match kiri (NULL jika tidak ada) |
| `FULL OUTER JOIN` | Semua baris kedua tabel |
| `CROSS JOIN` | Cartesian product |
| `LATERAL JOIN` | Subquery bisa referensi kolom dari tabel sebelah kiri |
