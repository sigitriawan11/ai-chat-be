# Data Warehouse & Schema Design Knowledge Base

> **Untuk**: AI Data Engineer Agent  
> **Tujuan**: Panduan komprehensif Data Warehouse & Schema Design — dari konsep dasar hingga implementasi production  
> **Coverage**: OLTP vs OLAP, Star/Snowflake/Galaxy Schema, Fact & Dimension Table Design, SCD, ETL, dan best practices

---

## 1. Konsep Data Warehouse

### 1.1 Perbedaan OLTP vs OLAP

OLTP (Online Transaction Processing) dan OLAP (Online Analytical Processing) adalah dua paradigma berbeda dengan tujuan, desain, dan karakteristik yang sangat berbeda.

```
OLTP (Operational)                   OLAP (Analytical)
───────────────────────────────────  ────────────────────────────────────
Tujuan:   Jalankan operasi bisnis    Tujuan:   Analisis & pengambilan keputusan
Contoh:   Proses order, login user   Contoh:   "Revenue per region bulan ini"
Query:    Simple, per-row            Query:    Complex, aggregasi jutaan baris
Latency:  < 10ms                     Latency:  Detik hingga menit (acceptable)
Volume:   Ribuan tx/detik            Volume:   Batch load, jutaan baris/query
Data:     Current state              Data:     Historical (bulan/tahun)
Update:   INSERT/UPDATE/DELETE       Update:   Bulk INSERT (mostly append-only)
Schema:   Normalized (3NF)           Schema:   Denormalized (star/snowflake)
Join:     Banyak FK join             Join:     Sedikit (denormalized)
Index:    Per column (banyak)        Index:    Columnstore, partial
Tables:   Ratusan tabel kecil        Tables:   Sedikit tabel besar
Users:    Developer, aplikasi        Users:    Analyst, BI tools, eksekutif
```

```sql
-- OLTP Query: cari satu order beserta detailnya
SELECT o.id, o.created_at, c.name, c.email,
       oi.product_id, p.name AS product_name, oi.quantity, oi.unit_price
FROM orders o
JOIN customers c  ON c.id = o.customer_id
JOIN order_items oi ON oi.order_id = o.id
JOIN products p   ON p.id = oi.product_id
WHERE o.id = 98765;
-- → Milisecond, ambil 1 row dari jutaan

-- OLAP Query: revenue per kategori per bulan (6 bulan terakhir)
SELECT
    d.year, d.month_name,
    pc.category_name,
    SUM(fs.revenue)        AS total_revenue,
    COUNT(fs.order_sk)     AS total_orders,
    AVG(fs.revenue)        AS avg_order_value
FROM fact_sales fs
JOIN dim_date      d   ON d.date_sk      = fs.date_sk
JOIN dim_product   p   ON p.product_sk   = fs.product_sk
JOIN dim_prod_cat  pc  ON pc.category_sk = p.category_sk
WHERE d.date_actual >= CURRENT_DATE - INTERVAL '6 months'
GROUP BY d.year, d.month_name, d.month_num, pc.category_name
ORDER BY d.year, d.month_num, total_revenue DESC;
-- → Detik, scan jutaan baris fact table
```

**Mengapa tidak pakai OLTP database untuk analitik?**

```
MASALAH menjalankan query analitik di OLTP database:
1. Row-based storage → scan seluruh baris meski hanya butuh 3 kolom dari 40
2. Heavy aggregation query memblokir/memperlambat query operasional (lock contention)
3. Schema ternormalisasi → query analitik butuh 10–20 JOIN
4. Tidak ada query optimizer untuk scan besar
5. No columnar compression → data lebih besar di disk
6. Indeks banyak → write overhead, space overhead

SOLUSI: Pisahkan ke Data Warehouse
  OLTP → (ETL/CDC) → Data Warehouse → Analitik tools
```

---

### 1.2 Data Warehouse vs Data Lake vs Data Lakehouse

```
DATA WAREHOUSE
──────────────
Storage:    Structured, schema-on-write (schema ditentukan sebelum data masuk)
Format:     Proprietary columnar (Redshift, BigQuery) atau PostgreSQL
Data type:  Clean, transformed, business-ready
Query:      SQL standar, performa tinggi
Users:      Analyst, BI tools, eksekutif
Latency:    Menit hingga batch (T+1)
Cost:       Lebih mahal per GB (tapi query lebih cepat)
Examples:   Amazon Redshift, Google BigQuery, Snowflake, PostgreSQL DWH

DATA LAKE
──────────────
Storage:    Raw data, schema-on-read (schema baru ditentukan saat query)
Format:     Parquet, ORC, JSON, CSV, Avro, binary
Data type:  Raw, unprocessed, semua jenis (structured/unstructured/semi-structured)
Query:      SQL (Athena, Hive), Python, Spark
Users:      Data scientist, ML engineer, data engineer
Latency:    Real-time hingga batch
Cost:       Murah per GB (object storage: S3, GCS, Azure Blob)
Examples:   AWS S3 + Athena, Azure Data Lake, GCS + BigQuery external tables

DATA LAKEHOUSE
──────────────
Gabungan keduanya: storage murah seperti data lake + query performa tinggi seperti DWH
Format:     Delta Lake, Apache Iceberg, Apache Hudi (ACID di atas object storage)
Kemampuan: ACID transactions, schema enforcement, time travel, efficient upserts
Examples:   Databricks Delta Lake, Apache Iceberg + Trino, Dremio

PERBANDINGAN:
┌───────────────┬──────────────┬──────────────┬──────────────┐
│ Aspek         │ Data Warehouse│ Data Lake    │ Data Lakehouse│
├───────────────┼──────────────┼──────────────┼──────────────┤
│ Schema        │ On-write      │ On-read      │ On-write     │
│ Data quality  │ High          │ Variable     │ High         │
│ Query speed   │ Fast          │ Slow-Medium  │ Fast         │
│ Cost/GB       │ High          │ Low          │ Low          │
│ Data types    │ Structured    │ Any          │ Any          │
│ ACID          │ Yes           │ No (raw)     │ Yes (Delta)  │
│ ML/AI ready   │ Limited       │ Yes          │ Yes          │
│ Complexity    │ Medium        │ High         │ Medium       │
└───────────────┴──────────────┴──────────────┴──────────────┘
```

```
ARSITEKTUR MODERN: LAKEHOUSE PATTERN

[Source Systems]
  └─ OLTP databases, APIs, logs, IoT
         │
         ▼
[Ingestion Layer]                     ← Kafka, Debezium, Airbyte, Fivetran
         │
         ▼
[Raw Zone / Bronze Layer]             ← S3/GCS, format asli, tidak diubah
  └─ s3://data-lake/raw/orders/2024/06/01/*.parquet
         │
         ▼
[Cleaned Zone / Silver Layer]         ← Spark/dbt, clean & standardize
  └─ s3://data-lake/silver/orders/*.parquet (schema enforced, null handled)
         │
         ▼
[Curated Zone / Gold Layer]           ← dbt, business-ready aggregations
  └─ s3://data-lake/gold/fact_sales/*.parquet
         │
         ▼
[Serving Layer]
  ├─ Data Warehouse (SQL analytics)   ← Redshift/BigQuery/Snowflake
  ├─ BI Tools (Metabase/Superset)
  └─ ML Feature Store
```

---

### 1.3 Karakteristik Data Warehouse (Bill Inmon's 4 Properties)

#### Subject-Oriented (Berorientasi Subjek)

```
Data diorganisir berdasarkan SUBJEK BISNIS, bukan berdasarkan sistem aplikasi.

OLTP (system-oriented):         DWH (subject-oriented):
  └─ orders_app                   └─ Sales
       ├─ orders                       ├─ fact_sales
       ├─ order_items                  └─ dim_product
  └─ inventory_app                └─ Customer
       ├─ products                     ├─ dim_customer
       ├─ stock                        └─ fact_customer_activity
  └─ crm_app                      └─ Inventory
       ├─ customers                    ├─ fact_inventory_snapshot
       └─ contacts                     └─ dim_warehouse

Semua data tentang "Sales" dari berbagai sistem dikumpulkan
dalam satu subject area, bukan tersebar di sistem-sistem berbeda.
```

#### Integrated (Terintegrasi)

```
Data dari berbagai sistem distandarisasi ke definisi TUNGGAL.

Masalah tanpa integrasi:
  CRM:         gender = "M" / "F"
  HR:          gender = "Male" / "Female"
  Survey app:  gender = 1 / 2

Di DWH (setelah integrasi):
  dim_customer: gender = "Male" / "Female"  ← satu standar

Contoh lain:
  App A: currency = "USD"
  App B: currency = "US Dollar"
  App C: currency = 840 (ISO 4217)
  DWH:   currency_code = "USD", currency_name = "US Dollar"  ← satu standar
```

```sql
-- ETL transformation untuk integrasi
INSERT INTO dim_customer (
    customer_sk, customer_id, full_name, gender, gender_code
)
SELECT
    nextval('dim_customer_sk_seq'),
    c.id,
    TRIM(c.first_name || ' ' || c.last_name),
    CASE
        WHEN UPPER(c.gender) IN ('M', 'MALE', '1')   THEN 'Male'
        WHEN UPPER(c.gender) IN ('F', 'FEMALE', '2') THEN 'Female'
        ELSE 'Unknown'
    END AS gender,
    CASE WHEN UPPER(c.gender) IN ('M', 'MALE', '1') THEN 'M'
         WHEN UPPER(c.gender) IN ('F', 'FEMALE', '2') THEN 'F'
         ELSE 'U'
    END AS gender_code
FROM crm.customers c;
```

#### Time-Variant (Berbasis Waktu)

```
Setiap record di DWH punya KONTEKS WAKTU — data historis dipertahankan.

OLTP: hanya simpan state SEKARANG
  UPDATE customers SET city = 'Surabaya' WHERE id = 42;
  → Jakarta hilang dari sejarah!

DWH: simpan state SETIAP PERUBAHAN (Slowly Changing Dimension)
  dim_customer:
  ┌─────────┬─────────────┬──────────┬───────────┬────────────┐
  │ cust_sk │ customer_id │ city     │ valid_from│ valid_to   │
  ├─────────┼─────────────┼──────────┼───────────┼────────────┤
  │   101   │     42      │ Jakarta  │ 2022-01-01│ 2024-05-31 │
  │   102   │     42      │ Surabaya │ 2024-06-01│ 9999-12-31 │
  └─────────┴─────────────┴──────────┴───────────┴────────────┘

  Query: "Di kota mana customer 42 saat melakukan order bulan Maret 2023?"
  → JOIN ke dim_customer WHERE '2023-03-15' BETWEEN valid_from AND valid_to
  → Jawaban: Jakarta ✓
```

#### Non-Volatile (Tidak Mudah Berubah)

```
Data DWH bersifat READ-ONLY setelah di-load. Tidak ada UPDATE/DELETE operasional.

OPERASI yang diizinkan:
  ✅ INSERT (load data baru dari ETL)
  ✅ SELECT (query analitik)
  ⚠️  UPDATE hanya untuk SCD (koreksi data, bukan operasional)
  ⚠️  DELETE hanya untuk data purge / GDPR compliance

BUKAN tempat untuk:
  ❌ Real-time transaction updates
  ❌ Aplikasi yang butuh write latency rendah
  ❌ Live operational data

Konsekuensi:
  + Query optimizer bisa pakai columnar index tanpa khawatir write contention
  + Data konsisten (tidak berubah saat query berjalan)
  + Mudah di-backup dan di-replicate (append-only)
```

---

### 1.4 Kapan Butuh Data Warehouse

```
BUTUH DATA WAREHOUSE jika:

1. REPORTING LAMBAT DI OLTP
   Query analitik memperlambat aplikasi production
   "Laporan bulanan butuh 10 menit dan bikin checkout error"

2. DATA DARI BANYAK SISTEM
   Butuh gabungkan data dari PostgreSQL + MySQL + Salesforce + Google Analytics
   DWH sebagai single source of truth untuk analytics

3. HISTORICAL ANALYSIS DIPERLUKAN
   "Revenue bulan ini vs tahun lalu per kota"
   "Customer retention rate per cohort"
   OLTP biasanya hanya simpan data N bulan terakhir

4. SELF-SERVICE ANALYTICS
   Business analyst ingin query sendiri tanpa minta developer
   BI tools (Tableau, Metabase, Power BI) perlu layer analitik yang optimal

5. COMPLEX METRICS & KPIs
   "Customer Lifetime Value per akuisisi channel"
   "Gross Margin per product subcategory per region per quarter"
   Sulit dan lambat dihitung langsung dari OLTP

6. COMPLIANCE & AUDIT
   Butuh data historis yang immutable untuk audit trail
   Regulasi: simpan data transaksi 7 tahun

BELUM BUTUH DATA WAREHOUSE jika:
  - Data dari satu sistem dan volume kecil (< 10GB)
  - Reporting sederhana (1–2 dashboard)
  - Tim kecil tanpa analyst
  - Startup tahap awal — fokus product dulu

  → Mulai dengan: PostgreSQL + dbt + Metabase (tanpa DWH khusus)
  → Scale ke: dedicated DWH (Redshift/BigQuery/Snowflake) saat needed
```

---

## 2. Schema Design

### 2.1 Star Schema

Star Schema adalah pendekatan paling umum di Data Warehouse. Satu **fact table** di tengah dikelilingi oleh **dimension tables** — membentuk pola bintang.

```
STAR SCHEMA — E-commerce Sales:

                    dim_date
                  ┌──────────────┐
                  │ date_sk (PK) │
                  │ date_actual  │
                  │ day_of_week  │
                  │ month_name   │
                  │ quarter      │
                  │ year         │
                  └──────┬───────┘
                         │
  dim_customer            │         dim_product
  ┌────────────┐    ┌─────▼──────────────┐    ┌─────────────┐
  │customer_sk │────│    fact_sales      │────│ product_sk  │
  │customer_id │    │                    │    │ product_id  │
  │full_name   │    │ sale_sk (PK)       │    │ product_name│
  │city        │    │ date_sk (FK)       │    │ category    │
  │segment     │    │ customer_sk (FK)   │    │ brand       │
  └────────────┘    │ product_sk (FK)    │    │ unit_cost   │
                    │ store_sk (FK)      │    └─────────────┘
                    │ quantity           │
                    │ unit_price         │    dim_store
                    │ revenue            │    ┌────────────┐
                    │ cost_of_goods      │────│ store_sk   │
                    │ discount_amount    │    │ store_id   │
                    └────────────────────┘    │ store_name │
                                              │ city       │
                                              │ region     │
                                              └────────────┘
```

```sql
-- Star Schema: DDL lengkap
-- ── Dimension Tables ──────────────────────────────────────────

CREATE TABLE dim_date (
    date_sk         INT PRIMARY KEY,           -- surrogate key: YYYYMMDD
    date_actual     DATE NOT NULL UNIQUE,
    day_of_week     SMALLINT NOT NULL,          -- 1=Mon, 7=Sun
    day_name        VARCHAR(10) NOT NULL,
    day_of_month    SMALLINT NOT NULL,
    day_of_year     SMALLINT NOT NULL,
    week_of_year    SMALLINT NOT NULL,
    month_num       SMALLINT NOT NULL,
    month_name      VARCHAR(10) NOT NULL,
    quarter         SMALLINT NOT NULL,
    quarter_name    CHAR(2) NOT NULL,           -- Q1, Q2, Q3, Q4
    year            SMALLINT NOT NULL,
    is_weekend      BOOLEAN NOT NULL,
    is_holiday      BOOLEAN NOT NULL DEFAULT FALSE,
    fiscal_year     SMALLINT NOT NULL,          -- fiscal year mungkin berbeda
    fiscal_quarter  SMALLINT NOT NULL
);

-- Populate dim_date untuk 10 tahun
INSERT INTO dim_date
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT                         AS date_sk,
    d::DATE                                              AS date_actual,
    EXTRACT(ISODOW FROM d)::SMALLINT                     AS day_of_week,
    TO_CHAR(d, 'Day')                                    AS day_name,
    EXTRACT(DAY FROM d)::SMALLINT                        AS day_of_month,
    EXTRACT(DOY FROM d)::SMALLINT                        AS day_of_year,
    EXTRACT(WEEK FROM d)::SMALLINT                       AS week_of_year,
    EXTRACT(MONTH FROM d)::SMALLINT                      AS month_num,
    TO_CHAR(d, 'Month')                                  AS month_name,
    EXTRACT(QUARTER FROM d)::SMALLINT                    AS quarter,
    'Q' || EXTRACT(QUARTER FROM d)::TEXT                 AS quarter_name,
    EXTRACT(YEAR FROM d)::SMALLINT                       AS year,
    EXTRACT(ISODOW FROM d) IN (6, 7)                     AS is_weekend,
    FALSE                                                AS is_holiday,
    EXTRACT(YEAR FROM d)::SMALLINT                       AS fiscal_year,
    EXTRACT(QUARTER FROM d)::SMALLINT                    AS fiscal_quarter
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day') d;


CREATE TABLE dim_customer (
    customer_sk     BIGSERIAL PRIMARY KEY,      -- surrogate key
    customer_id     VARCHAR(50) NOT NULL,       -- natural key dari source
    full_name       VARCHAR(200),
    email           VARCHAR(200),
    phone           VARCHAR(50),
    city            VARCHAR(100),
    province        VARCHAR(100),
    country         CHAR(2) DEFAULT 'ID',
    customer_segment VARCHAR(50),              -- Retail, Wholesale, Premium
    acquisition_channel VARCHAR(100),
    first_order_date DATE,
    -- SCD Type 2 fields
    valid_from      DATE NOT NULL,
    valid_to        DATE NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN NOT NULL DEFAULT TRUE,
    -- Audit
    created_at      TIMESTAMPTZ DEFAULT NOW(),
    updated_at      TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_dim_customer_id      ON dim_customer (customer_id);
CREATE INDEX idx_dim_customer_current ON dim_customer (customer_id) WHERE is_current;


CREATE TABLE dim_product (
    product_sk      BIGSERIAL PRIMARY KEY,
    product_id      VARCHAR(100) NOT NULL,
    sku             VARCHAR(100),
    product_name    VARCHAR(500) NOT NULL,
    category_name   VARCHAR(200),
    subcategory_name VARCHAR(200),
    brand_name      VARCHAR(200),
    unit_of_measure VARCHAR(50),
    unit_cost       NUMERIC(15, 4),             -- cost saat produk diload ke DWH
    is_active       BOOLEAN DEFAULT TRUE,
    -- SCD Type 2
    valid_from      DATE NOT NULL,
    valid_to        DATE NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN DEFAULT TRUE
);


CREATE TABLE dim_store (
    store_sk        BIGSERIAL PRIMARY KEY,
    store_id        VARCHAR(50) NOT NULL,
    store_name      VARCHAR(200),
    store_type      VARCHAR(50),               -- Physical, Online, Pop-up
    city            VARCHAR(100),
    province        VARCHAR(100),
    region          VARCHAR(100),              -- West Java, East Java, etc.
    is_active       BOOLEAN DEFAULT TRUE,
    opened_date     DATE,
    closed_date     DATE
);


-- ── Fact Table ────────────────────────────────────────────────
CREATE TABLE fact_sales (
    sale_sk         BIGSERIAL PRIMARY KEY,
    -- Foreign keys ke dimension
    date_sk         INT NOT NULL,
    customer_sk     BIGINT NOT NULL,
    product_sk      BIGINT NOT NULL,
    store_sk        BIGINT NOT NULL,
    -- Degenerate dimension (no dimension table)
    order_id        VARCHAR(100),               -- degenerate dimension
    order_item_id   VARCHAR(100),               -- degenerate dimension
    -- Measures (facts)
    quantity        INT NOT NULL,
    unit_price      NUMERIC(15, 4) NOT NULL,
    unit_cost       NUMERIC(15, 4) NOT NULL,
    discount_amount NUMERIC(15, 4) NOT NULL DEFAULT 0,
    revenue         NUMERIC(15, 4) NOT NULL GENERATED ALWAYS AS
                    (quantity * unit_price - discount_amount) STORED,
    cost_of_goods   NUMERIC(15, 4) NOT NULL GENERATED ALWAYS AS
                    (quantity * unit_cost) STORED,
    gross_profit    NUMERIC(15, 4) GENERATED ALWAYS AS
                    (quantity * unit_price - discount_amount - quantity * unit_cost) STORED,
    -- Audit
    loaded_at       TIMESTAMPTZ DEFAULT NOW(),
    source_system   VARCHAR(100) DEFAULT 'orders_app',
    -- Constraints
    CONSTRAINT fk_fact_sales_date     FOREIGN KEY (date_sk)     REFERENCES dim_date (date_sk),
    CONSTRAINT fk_fact_sales_customer FOREIGN KEY (customer_sk) REFERENCES dim_customer (customer_sk),
    CONSTRAINT fk_fact_sales_product  FOREIGN KEY (product_sk)  REFERENCES dim_product (product_sk),
    CONSTRAINT fk_fact_sales_store    FOREIGN KEY (store_sk)    REFERENCES dim_store (store_sk)
);

-- Index untuk query patterns yang umum
CREATE INDEX idx_fact_sales_date     ON fact_sales (date_sk);
CREATE INDEX idx_fact_sales_customer ON fact_sales (customer_sk);
CREATE INDEX idx_fact_sales_product  ON fact_sales (product_sk);
CREATE INDEX idx_fact_sales_store    ON fact_sales (store_sk);
-- Composite index untuk query pattern paling umum
CREATE INDEX idx_fact_sales_date_product ON fact_sales (date_sk, product_sk);
```

```sql
-- Contoh OLAP query di Star Schema
-- "Top 10 produk berdasarkan revenue bulan ini, dengan margin %"
SELECT
    p.product_name,
    p.category_name,
    SUM(fs.quantity)      AS total_units_sold,
    SUM(fs.revenue)       AS total_revenue,
    SUM(fs.gross_profit)  AS total_gross_profit,
    ROUND(
        SUM(fs.gross_profit) / NULLIF(SUM(fs.revenue), 0) * 100, 2
    )                     AS gross_margin_pct
FROM fact_sales fs
JOIN dim_date    d ON d.date_sk    = fs.date_sk
JOIN dim_product p ON p.product_sk = fs.product_sk
WHERE d.year  = EXTRACT(YEAR  FROM CURRENT_DATE)::INT
  AND d.month_num = EXTRACT(MONTH FROM CURRENT_DATE)::INT
GROUP BY p.product_name, p.category_name
ORDER BY total_revenue DESC
LIMIT 10;
```

---

### 2.2 Snowflake Schema

Snowflake Schema adalah variasi Star Schema di mana dimension tables **dinormalisasi** lebih lanjut — memecah dimension menjadi sub-dimension.

```
SNOWFLAKE SCHEMA — Dimensi product dinormalisasi:

  dim_brand           dim_category
  ┌──────────┐        ┌────────────────┐
  │brand_sk  │        │category_sk     │
  │brand_name│        │category_name   │
  │country   │        └───────┬────────┘
  └────┬─────┘                │
       │            dim_subcategory
       │            ┌─────────────────┐
       │            │subcategory_sk   │
       │            │subcategory_name │
       │            │category_sk (FK) │
       │            └───────┬─────────┘
       │                    │
  dim_product (normalized)
  ┌─────────────────────────────┐
  │ product_sk  (PK)            │
  │ product_id                  │
  │ product_name                │
  │ brand_sk    (FK) ────────────┘
  │ subcategory_sk (FK) ─────────┘
  │ unit_cost                   │
  └──────────────┬──────────────┘
                 │
          fact_sales (center)
```

```sql
-- Snowflake Schema: normalized product dimension
CREATE TABLE dim_brand (
    brand_sk    BIGSERIAL PRIMARY KEY,
    brand_id    VARCHAR(50) NOT NULL UNIQUE,
    brand_name  VARCHAR(200) NOT NULL,
    country     CHAR(2),
    parent_brand VARCHAR(200)
);

CREATE TABLE dim_category (
    category_sk   BIGSERIAL PRIMARY KEY,
    category_id   VARCHAR(50) NOT NULL UNIQUE,
    category_name VARCHAR(200) NOT NULL,
    department    VARCHAR(100)
);

CREATE TABLE dim_subcategory (
    subcategory_sk   BIGSERIAL PRIMARY KEY,
    subcategory_id   VARCHAR(50) NOT NULL UNIQUE,
    subcategory_name VARCHAR(200) NOT NULL,
    category_sk      BIGINT NOT NULL REFERENCES dim_category (category_sk)
);

CREATE TABLE dim_product_snowflake (
    product_sk      BIGSERIAL PRIMARY KEY,
    product_id      VARCHAR(100) NOT NULL,
    product_name    VARCHAR(500) NOT NULL,
    brand_sk        BIGINT REFERENCES dim_brand (brand_sk),
    subcategory_sk  BIGINT REFERENCES dim_subcategory (subcategory_sk),
    unit_cost       NUMERIC(15, 4),
    is_current      BOOLEAN DEFAULT TRUE
);

-- Query snowflake: lebih banyak join
SELECT
    b.brand_name,
    c.category_name,
    sc.subcategory_name,
    SUM(fs.revenue) AS total_revenue
FROM fact_sales fs
JOIN dim_product_snowflake p  ON p.product_sk      = fs.product_sk
JOIN dim_brand             b  ON b.brand_sk         = p.brand_sk
JOIN dim_subcategory       sc ON sc.subcategory_sk  = p.subcategory_sk
JOIN dim_category          c  ON c.category_sk      = sc.category_sk
JOIN dim_date              d  ON d.date_sk           = fs.date_sk
WHERE d.year = 2024
GROUP BY b.brand_name, c.category_name, sc.subcategory_name
ORDER BY total_revenue DESC;
```

---

### 2.3 Galaxy Schema (Fact Constellation)

Galaxy Schema memiliki **multiple fact tables** yang berbagi dimension tables yang sama — cocok untuk domain bisnis yang kompleks dengan banyak proses bisnis.

```
GALAXY SCHEMA — Sales + Inventory:

  dim_date ──────────────────────────────────── dim_date
       │                                              │
  dim_customer        dim_product              dim_warehouse
       │                   │                         │
       └──── fact_sales ───┘         ┌──── fact_inventory_snapshot ───┘
              │                      │
              │ (shared dimensions)  │
              └──── dim_product ─────┘
              └──── dim_store ───────┘

fact_sales:              fact_inventory_snapshot:
  sale_sk                  snapshot_sk
  date_sk (FK)             date_sk (FK)
  customer_sk (FK)         product_sk (FK)
  product_sk (FK)          warehouse_sk (FK)
  store_sk (FK)            quantity_on_hand
  revenue                  quantity_committed
  quantity                 days_of_supply
  ...                      ...
```

```sql
-- Galaxy Schema: dua fact table yang share dim_product
CREATE TABLE fact_inventory_snapshot (
    snapshot_sk         BIGSERIAL PRIMARY KEY,
    date_sk             INT NOT NULL REFERENCES dim_date (date_sk),
    product_sk          BIGINT NOT NULL REFERENCES dim_product (product_sk),
    warehouse_sk        BIGINT NOT NULL,
    -- Measures
    quantity_on_hand    INT NOT NULL DEFAULT 0,
    quantity_reserved   INT NOT NULL DEFAULT 0,
    quantity_available  INT GENERATED ALWAYS AS (quantity_on_hand - quantity_reserved) STORED,
    unit_cost_avg       NUMERIC(15, 4),          -- semi-additive (tidak bisa SUM antar tanggal)
    inventory_value     NUMERIC(15, 4),          -- unit_cost_avg * quantity_on_hand
    days_of_supply      NUMERIC(8, 2),           -- non-additive (rata-rata, bukan jumlah)
    reorder_point       INT,
    is_below_reorder    BOOLEAN GENERATED ALWAYS AS (quantity_on_hand < reorder_point) STORED
);

-- Cross-fact query: produk dengan penjualan tinggi tapi stok rendah (low-stock risk)
SELECT
    p.product_name,
    p.category_name,
    SUM(fs.quantity)            AS monthly_units_sold,
    latest_inv.quantity_on_hand AS current_stock,
    latest_inv.days_of_supply   AS days_of_supply
FROM fact_sales fs
JOIN dim_product p ON p.product_sk = fs.product_sk
JOIN dim_date    d ON d.date_sk    = fs.date_sk
JOIN LATERAL (
    -- Ambil snapshot inventory terbaru per produk
    SELECT quantity_on_hand, days_of_supply
    FROM fact_inventory_snapshot inv
    WHERE inv.product_sk = fs.product_sk
    ORDER BY inv.date_sk DESC
    LIMIT 1
) latest_inv ON TRUE
WHERE d.year = 2024 AND d.month_num = EXTRACT(MONTH FROM CURRENT_DATE)
GROUP BY p.product_name, p.category_name,
         latest_inv.quantity_on_hand, latest_inv.days_of_supply
HAVING latest_inv.days_of_supply < 14     -- stok habis dalam 2 minggu
   AND SUM(fs.quantity) > 100             -- tapi penjualan aktif
ORDER BY days_of_supply ASC;
```

---

### 2.4 Perbandingan: Kapan Pakai Masing-masing

| Aspek | Star Schema | Snowflake Schema | Galaxy Schema |
|---|---|---|---|
| **Kompleksitas desain** | Rendah | Sedang | Tinggi |
| **Query complexity** | Sederhana (few JOINs) | Lebih banyak JOINs | Tergantung |
| **Query performance** | ✅ Terbaik | Lebih lambat (JOINs) | Tergantung |
| **Storage** | Lebih besar (denorm) | Lebih hemat (norm) | Tergantung |
| **Maintainability** | Mudah | Lebih mudah update dim | Kompleks |
| **BI tools support** | ✅ Semua tools | Baik | Membutuhkan mapping |
| **Cocok untuk** | Kebanyakan use case | DWH ukuran besar | Multi-subject area |
| **Tim** | Semua ukuran | Tim berpengalaman | Tim DWH dedicated |

```
REKOMENDASI PRAKTIS:

Star Schema:    Default choice untuk hampir semua DWH
                Analyst mudah memahami, BI tools auto-detect relationship
                Denormalisasi tidak masalah karena DWH storage murah

Snowflake:      Jika dimensi punya BANYAK atribut yang saling terkait
                Jika ada kebutuhan update dimensi yang granular
                Contoh: dim_product sangat besar (100+ kolom) → split ke sub-dimension

Galaxy:         Enterprise DWH dengan banyak subject area
                Misalnya: Sales, Finance, Inventory, HR dalam satu DWH
                Gunakan konvensi naming yang konsisten untuk shared dimensions
```

---

## 3. Fact Table Design

### 3.1 Types of Fact Tables

#### Transactional Fact Table

```
Rekam SATU EVENT pada satu titik waktu.
Grain: satu row per transaksi/event.
Karakteristik:
  - Paling granular (detail tertinggi)
  - Jumlah row bertambah terus (append-only)
  - Semua measure bersifat additive
  - Bisa di-aggregate ke granularity apapun

Contoh:
  - fact_sales:          satu row per item dalam order
  - fact_page_views:     satu row per halaman yang dikunjungi
  - fact_support_ticket_events: satu row per perubahan status tiket
```

```sql
-- Transactional fact: satu row per item dalam order
CREATE TABLE fact_sales_transactions (
    sale_sk         BIGSERIAL PRIMARY KEY,
    date_sk         INT NOT NULL,
    time_sk         INT,                        -- opsional: waktu jam
    customer_sk     BIGINT NOT NULL,
    product_sk      BIGINT NOT NULL,
    store_sk        BIGINT NOT NULL,
    promo_sk        BIGINT,                     -- NULL jika tidak ada promo
    -- Degenerate dimensions
    order_id        VARCHAR(100) NOT NULL,
    order_item_id   VARCHAR(100) NOT NULL,
    -- Measures (semua additive)
    quantity        INT NOT NULL,
    unit_price      NUMERIC(15,4) NOT NULL,
    discount_pct    NUMERIC(5,2) DEFAULT 0,
    discount_amount NUMERIC(15,4) DEFAULT 0,
    revenue         NUMERIC(15,4) NOT NULL,     -- quantity * unit_price - discount
    cogs            NUMERIC(15,4) NOT NULL,     -- cost of goods sold
    gross_profit    NUMERIC(15,4) NOT NULL      -- revenue - cogs
);
```

#### Periodic Snapshot Fact Table

```
Rekam STATE pada interval waktu tertentu (harian, mingguan, bulanan).
Grain: satu row per entitas per periode.
Karakteristik:
  - Cocok untuk trend analysis
  - Menyimpan state meskipun tidak ada transaksi
  - Measure bisa semi-additive (tidak bisa SUM antar periode)
  - NULL values untuk periode tanpa aktivitas biasanya diisi 0

Contoh:
  - fact_account_daily_balance: saldo akun setiap hari
  - fact_inventory_snapshot:    stok produk setiap hari
  - fact_monthly_sales_summary: ringkasan penjualan per bulan per toko
```

```sql
-- Periodic snapshot: saldo akun harian
CREATE TABLE fact_account_daily_balance (
    snapshot_sk        BIGSERIAL PRIMARY KEY,
    date_sk            INT NOT NULL,
    account_sk         BIGINT NOT NULL,
    customer_sk        BIGINT NOT NULL,
    -- Measures
    opening_balance    NUMERIC(18,4) NOT NULL,  -- SEMI-ADDITIVE
    closing_balance    NUMERIC(18,4) NOT NULL,  -- SEMI-ADDITIVE (jangan SUM antar hari)
    daily_deposits     NUMERIC(18,4) NOT NULL DEFAULT 0,   -- ADDITIVE
    daily_withdrawals  NUMERIC(18,4) NOT NULL DEFAULT 0,   -- ADDITIVE
    transaction_count  INT NOT NULL DEFAULT 0,             -- ADDITIVE
    UNIQUE (date_sk, account_sk)
);

-- ✅ Query benar: saldo HARI INI (snapshot, bukan SUM)
SELECT a.account_name, f.closing_balance
FROM fact_account_daily_balance f
JOIN dim_account a ON a.account_sk = f.account_sk
JOIN dim_date    d ON d.date_sk    = f.date_sk
WHERE d.date_actual = CURRENT_DATE;

-- ✅ Query benar: total deposits bulan ini (additive measure)
SELECT SUM(f.daily_deposits)
FROM fact_account_daily_balance f
JOIN dim_date d ON d.date_sk = f.date_sk
WHERE d.year = 2024 AND d.month_num = 6;

-- ❌ Query SALAH: jangan SUM closing_balance lintas tanggal!
-- SELECT SUM(closing_balance) -- SALAH: double counting balance!
```

#### Accumulating Snapshot Fact Table

```
Rekam LIFECYCLE satu entitas dari awal hingga akhir.
Satu row PER ENTITAS (di-UPDATE seiring proses berjalan).
Grain: satu row per order / claim / proses bisnis.
Karakteristik:
  - Di-UPDATE berulang kali (berbeda dari 2 tipe lainnya)
  - Punya multiple date columns (milestone dates)
  - Cocok untuk pipeline / funnel tracking
  - Punya lag measures (waktu antar milestone)

Contoh:
  - fact_order_pipeline:    order_created → paid → shipped → delivered → returned
  - fact_claim_processing:  claim filed → reviewed → approved → paid
  - fact_loan_lifecycle:    application → review → approval → disbursement → repaid
```

```sql
-- Accumulating snapshot: order pipeline tracking
CREATE TABLE fact_order_pipeline (
    pipeline_sk          BIGSERIAL PRIMARY KEY,
    -- Degenerate dimension
    order_id             VARCHAR(100) NOT NULL UNIQUE,
    -- Dimensions untuk setiap milestone
    created_date_sk      INT,
    paid_date_sk         INT,
    shipped_date_sk      INT,
    delivered_date_sk    INT,
    returned_date_sk     INT,
    customer_sk          BIGINT,
    -- Milestone timestamps (detail waktu)
    created_at           TIMESTAMPTZ,
    paid_at              TIMESTAMPTZ,
    shipped_at           TIMESTAMPTZ,
    delivered_at         TIMESTAMPTZ,
    returned_at          TIMESTAMPTZ,
    -- Lag measures (waktu antar milestone, dalam jam)
    hours_to_payment     NUMERIC(10,2),      -- paid_at - created_at
    hours_to_shipment    NUMERIC(10,2),      -- shipped_at - paid_at
    hours_to_delivery    NUMERIC(10,2),      -- delivered_at - shipped_at
    -- Status
    current_status       VARCHAR(50) NOT NULL DEFAULT 'created',
    is_completed         BOOLEAN DEFAULT FALSE,
    is_returned          BOOLEAN DEFAULT FALSE,
    -- Measures
    order_total          NUMERIC(15,4),
    items_count          INT,
    -- Audit
    last_updated_at      TIMESTAMPTZ DEFAULT NOW()
);

-- ETL: UPDATE saat status berubah (bukan INSERT baru)
UPDATE fact_order_pipeline
SET
    paid_date_sk  = TO_CHAR(NOW(), 'YYYYMMDD')::INT,
    paid_at       = NOW(),
    hours_to_payment = EXTRACT(EPOCH FROM (NOW() - created_at)) / 3600.0,
    current_status   = 'paid',
    last_updated_at  = NOW()
WHERE order_id = '98765';

-- Query: funnel analysis — berapa % order selesai di tiap stage
SELECT
    COUNT(*)                                           AS total_orders,
    COUNT(paid_date_sk)                                AS reached_payment,
    COUNT(shipped_date_sk)                             AS reached_shipping,
    COUNT(delivered_date_sk)                           AS reached_delivery,
    ROUND(COUNT(paid_date_sk)::NUMERIC / COUNT(*) * 100, 1) AS payment_rate_pct,
    ROUND(COUNT(delivered_date_sk)::NUMERIC / COUNT(*) * 100, 1) AS completion_rate_pct,
    ROUND(AVG(hours_to_delivery), 1)                   AS avg_delivery_hours
FROM fact_order_pipeline
WHERE created_date_sk BETWEEN 20240601 AND 20240630;
```

| Tipe | Grain | Update? | Measure | Contoh |
|---|---|---|---|---|
| **Transactional** | Per event/transaksi | Tidak (append-only) | Additive | Penjualan, klik, event log |
| **Periodic Snapshot** | Per entitas per periode | Tidak (periode baru = row baru) | Semi-additive | Saldo, stok harian |
| **Accumulating Snapshot** | Per lifecycle entity | Ya (di-UPDATE per milestone) | Lag/duration | Order pipeline, klaim |

---

### 3.2 Grain — Cara Menentukan Level of Detail

```
GRAIN = Level detail TERKECIL yang disimpan di fact table.
Menentukan grain adalah keputusan desain PALING PENTING di DWH.

PRINSIP: Declare the grain SEBELUM pilih dimensi atau measure.

PERTANYAAN untuk menentukan grain:
  "Satu row di fact table ini merepresentasikan apa?"
  "Seberapa detail kita perlu bisa analisis data?"
  "Bisakah kita agregasikan dari level ini ke level yang diinginkan?"
```

```
CONTOH GRAIN UNTUK PENJUALAN:

Grain 1: Per ORDER (terlalu kasar untuk product analysis)
  ├─ order_id, customer, store, date, total_revenue ← tidak bisa analisis per produk

Grain 2: Per ORDER LINE ITEM (✅ paling umum, cukup granular)
  ├─ order_id, order_item_id, customer, product, store, date, quantity, revenue

Grain 3: Per UNIT SOLD (terlalu granular, biasanya tidak perlu)
  ├─ order_id, item_id, unit_serial, customer, product, store, date, price
  ├─ Jika 1 order 100 item → 100 row → sangat besar

REKOMENDASI: Pilih grain paling granular yang MASUK AKAL untuk bisnis
  Granular = fleksibel (bisa aggregate ke apapun)
  Kasar    = tidak bisa "drill down" ke level lebih detail

JANGAN CAMPUR GRAIN dalam satu fact table!
  ❌ SALAH: fact_sales dengan campuran order-level dan line-level measures
  ✅ BENAR: buat dua tabel terpisah jika butuh dua grain berbeda
```

```sql
-- ✅ BENAR: grain konsisten — satu row per order line item
CREATE TABLE fact_sales (
    sale_sk       BIGSERIAL PRIMARY KEY,
    order_id      VARCHAR(100),       -- degenerate dimension (order level)
    order_item_id VARCHAR(100),       -- degenerate dimension (line item level)
    product_sk    BIGINT,
    customer_sk   BIGINT,
    quantity      INT,                -- line item level measure
    revenue       NUMERIC(15,4)       -- line item level measure
    -- Grain: satu row per order line item
);

-- ❌ SALAH: campur grain — order total di tabel yang grain-nya per line item
CREATE TABLE fact_sales_bad (
    sale_sk          BIGSERIAL PRIMARY KEY,
    order_id         VARCHAR(100),
    order_item_id    VARCHAR(100),
    product_sk       BIGINT,
    quantity         INT,           -- line item measure ✓
    revenue          NUMERIC(15,4), -- line item measure ✓
    order_total      NUMERIC(15,4), -- ← ORDER LEVEL measure! Beda grain!
    order_item_count INT            -- ← ORDER LEVEL measure! Campur grain!
    -- Masalah: order_total akan duplikat setiap line item → double counting!
);

-- Verifikasi grain konsisten:
-- Pastikan (order_id, order_item_id) adalah UNIQUE
ALTER TABLE fact_sales ADD CONSTRAINT uq_fact_sales_grain
    UNIQUE (order_id, order_item_id);
```

---

### 3.3 Additive, Semi-additive, Non-additive Measures

```
ADDITIVE MEASURES:
  Bisa di-SUM ke semua dimensi (tanggal, produk, region, dll.)
  Paling umum dan paling mudah dipakai.
  Contoh: revenue, quantity, cost, profit, jumlah transaksi
  SUM revenue per hari = total revenue periode ✓
  SUM revenue per region = total revenue region ✓

SEMI-ADDITIVE MEASURES:
  Bisa di-SUM ke BEBERAPA dimensi, tapi TIDAK SEMUA (terutama TIME).
  Paling umum di snapshot fact tables.
  Contoh: saldo akun, jumlah stok, headcount
  SUM saldo per customer hari ini = total saldo semua customer ✓
  SUM saldo lintas 30 hari = SALAH (bukan total, tapi hitungan 30x)

NON-ADDITIVE MEASURES:
  TIDAK BISA di-SUM ke dimensi manapun — selalu perlu recalculate.
  Contoh: harga per unit, margin %, rasio, rata-rata
  SUM unit_price = tidak bermakna
  SUM gross_margin_pct = tidak bermakna
  → Harus recalculate: SUM(gross_profit) / SUM(revenue) * 100
```

```sql
-- Contoh penanganan tiap tipe measure dalam query

-- ADDITIVE: SUM langsung aman
SELECT
    d.month_name,
    SUM(fs.revenue)       AS total_revenue,      -- additive ✓
    SUM(fs.quantity)      AS total_units,         -- additive ✓
    SUM(fs.gross_profit)  AS total_gross_profit   -- additive ✓
FROM fact_sales fs
JOIN dim_date d ON d.date_sk = fs.date_sk
WHERE d.year = 2024
GROUP BY d.month_name, d.month_num
ORDER BY d.month_num;


-- SEMI-ADDITIVE: SUM per customer OK, tapi jangan SUM lintas tanggal
-- ✅ BENAR: saldo total semua customer HARI INI
SELECT SUM(closing_balance) AS total_portfolio_today
FROM fact_account_daily_balance
WHERE date_sk = TO_CHAR(CURRENT_DATE, 'YYYYMMDD')::INT;

-- ✅ BENAR: trend saldo rata-rata satu customer selama 30 hari (AVG, bukan SUM)
SELECT d.date_actual, f.closing_balance
FROM fact_account_daily_balance f
JOIN dim_date d ON d.date_sk = f.date_sk
WHERE f.account_sk = 101
  AND d.date_actual >= CURRENT_DATE - 30
ORDER BY d.date_actual;

-- ❌ SALAH: SUM closing_balance lintas tanggal untuk satu akun
-- SELECT SUM(closing_balance) ← ini menghitung total saldo 30 hari, bukan bermakna!


-- NON-ADDITIVE: selalu recalculate dari komponen additive
-- ✅ BENAR: gross margin % yang akurat
SELECT
    p.category_name,
    SUM(fs.revenue)                                     AS total_revenue,
    SUM(fs.gross_profit)                                AS total_gross_profit,
    -- Non-additive measure: recalculate dari komponen additive
    ROUND(SUM(fs.gross_profit) / NULLIF(SUM(fs.revenue), 0) * 100, 2) AS gross_margin_pct,
    -- Weighted average selling price (bukan simple AVG!)
    ROUND(SUM(fs.revenue) / NULLIF(SUM(fs.quantity), 0), 2)           AS avg_selling_price
FROM fact_sales fs
JOIN dim_product p ON p.product_sk = fs.product_sk
JOIN dim_date    d ON d.date_sk    = fs.date_sk
WHERE d.year = 2024
GROUP BY p.category_name;

-- ❌ SALAH: AVG unit_price tidak bermakna (tidak weight by quantity)
-- SELECT AVG(unit_price) -- ini simple average, bukan weighted average!
```

---

### 3.4 Degenerate Dimension

```
DEGENERATE DIMENSION = Atribut yang berperilaku seperti dimension
(digunakan untuk filter/group) tapi tidak punya dimension table sendiri.

Biasanya berupa: order_id, invoice_number, ticket_id, transaction_id
Karakteristik:
  - Tidak punya deskripsi tambahan (tidak ada dim_order dengan banyak kolom)
  - Nilai unik (natural key dari transaksi)
  - Hanya berguna sebagai identifier untuk drill-through ke OLTP

Kenapa tidak buat dim_order?
  - dim_order hanya akan punya 1 kolom (order_id) — tidak perlu tabel sendiri
  - Atau jika punya beberapa kolom → pertimbangkan untuk dimasukkan ke fact table
```

```sql
-- Degenerate dimensions di fact table (bukan di dimension table terpisah)
CREATE TABLE fact_sales (
    sale_sk       BIGSERIAL PRIMARY KEY,
    -- FK ke dimension tables
    date_sk       INT REFERENCES dim_date (date_sk),
    customer_sk   BIGINT REFERENCES dim_customer (customer_sk),
    product_sk    BIGINT REFERENCES dim_product (product_sk),
    -- Degenerate dimensions (tidak ada dim_order atau dim_invoice)
    order_id      VARCHAR(100),      -- untuk drill-through ke OLTP system
    invoice_number VARCHAR(100),     -- untuk audit/compliance lookup
    pos_terminal_id VARCHAR(50),     -- untuk store-level analysis
    -- Measures
    quantity      INT,
    revenue       NUMERIC(15,4)
);

-- Penggunaan degenerate dimension: drill-through query
-- "Tampilkan detail order 98765" → pakai order_id untuk join ke OLTP
SELECT fs.*, o.shipping_address, o.payment_method
FROM fact_sales fs
LEFT JOIN oltp_db.orders o ON o.id = fs.order_id  -- cross-database join
WHERE fs.order_id = '98765';

-- Atau: group by degenerate dimension untuk order-level analysis
SELECT
    order_id,
    SUM(revenue)   AS order_total,
    SUM(quantity)  AS total_items,
    COUNT(*)       AS line_items
FROM fact_sales
WHERE date_sk BETWEEN 20240601 AND 20240630
GROUP BY order_id
ORDER BY order_total DESC
LIMIT 10;
```

---

### 3.5 Surrogate Key vs Natural Key

```
NATURAL KEY:  Identifier dari sistem sumber (customer_id dari OLTP)
              Contoh: customer_id = "CUST-00042", product_sku = "SKU-A123"

SURROGATE KEY: Integer yang di-generate di DWH (tidak ada artinya di source)
              Contoh: customer_sk = 101, product_sk = 5

MENGAPA SURROGATE KEY DI DWH?

1. HANDLE SLOWLY CHANGING DIMENSIONS (SCD)
   Customer 42 pindah dari Jakarta ke Surabaya.
   Di OLTP: UPDATE customer 42, Jakarta hilang.
   Di DWH dengan surrogate key:
     customer_sk=101: customer_id=42, city=Jakarta, valid_to=2024-05-31
     customer_sk=102: customer_id=42, city=Surabaya, valid_from=2024-06-01
   fact_sales masih join ke customer_sk=101 untuk order lama (Jakarta) ✓

2. ISOLASI DARI PERUBAHAN NATURAL KEY
   Sumber sistem rename product_id dari "SKU-A123" ke "PRD-A123"
   Surrogate key (product_sk=5) tidak berubah → fact table tidak perlu di-update

3. PERFORMANCE
   INT/BIGINT join jauh lebih cepat dari VARCHAR join
   Terutama di fact table dengan miliaran baris

4. INTEGRASI MULTIPLE SOURCE SYSTEMS
   PostgreSQL customer_id=42 vs MySQL customer_id=42 → beda customer!
   Dengan surrogate key: bisa di-merge ke satu dim_customer
```

```sql
-- Contoh: Surrogate key dengan SCD Type 2
-- Customer pindah kota → INSERT row baru, UPDATE row lama

-- Lookup surrogate key untuk fact table loading
CREATE OR REPLACE FUNCTION get_or_create_customer_sk(
    p_customer_id VARCHAR,
    p_lookup_date DATE DEFAULT CURRENT_DATE
) RETURNS BIGINT AS $$
DECLARE
    v_sk BIGINT;
BEGIN
    -- Cari surrogate key untuk customer_id pada tanggal tertentu
    SELECT customer_sk INTO v_sk
    FROM dim_customer
    WHERE customer_id = p_customer_id
      AND p_lookup_date BETWEEN valid_from AND valid_to
      AND is_current = (p_lookup_date = CURRENT_DATE);

    IF v_sk IS NULL THEN
        -- Customer belum ada → insert dengan placeholder
        INSERT INTO dim_customer (customer_id, full_name, valid_from, valid_to, is_current)
        VALUES (p_customer_id, 'Unknown', p_lookup_date, '9999-12-31', TRUE)
        RETURNING customer_sk INTO v_sk;
    END IF;

    RETURN v_sk;
END;
$$ LANGUAGE plpgsql;


-- ETL: Load fact sales menggunakan surrogate key lookup
INSERT INTO fact_sales (date_sk, customer_sk, product_sk, store_sk, order_id, quantity, revenue)
SELECT
    TO_CHAR(s.order_date, 'YYYYMMDD')::INT              AS date_sk,
    get_or_create_customer_sk(s.customer_id::VARCHAR, s.order_date) AS customer_sk,
    p.product_sk,
    st.store_sk,
    s.order_id,
    s.quantity,
    s.unit_price * s.quantity - s.discount               AS revenue
FROM staging.sales_raw s
JOIN dim_product p  ON p.product_id  = s.product_id  AND p.is_current
JOIN dim_store   st ON st.store_id   = s.store_id    AND st.is_active
WHERE s.loaded_at > (SELECT MAX(loaded_at) FROM fact_sales)   -- incremental load
ON CONFLICT (order_id, order_item_id) DO NOTHING;             -- idempotent
```

---

## 4. Dimension Table Design

### 4.1 Slowly Changing Dimension (SCD)

SCD adalah teknik untuk menangani perubahan data dimensi dari waktu ke waktu — misalnya pelanggan pindah kota, produk berubah kategori, atau karyawan naik jabatan.

#### SCD Type 0 — Retain Original (Tidak Berubah)

```
Nilai TIDAK pernah berubah meskipun sumber berubah.
Cocok untuk: birth_date, original_registration_date, national_id
```

```sql
-- Type 0: kolom yang selalu retain nilai pertama kali diisi
CREATE TABLE dim_customer (
    customer_sk       BIGSERIAL PRIMARY KEY,
    customer_id       VARCHAR(50) NOT NULL,
    birth_date        DATE,              -- SCD Type 0: tidak pernah di-update
    registration_date DATE,             -- SCD Type 0: tanggal pertama daftar
    current_city      VARCHAR(100),     -- SCD Type 1: overwrite jika pindah
    current_segment   VARCHAR(50)       -- SCD Type 2: track history
);
```

---

#### SCD Type 1 — Overwrite (Tidak Simpan History)

```
Nilai LAMA di-overwrite dengan nilai baru. History HILANG.
Cocok untuk: koreksi typo, data tidak kritis, atribut yang tidak perlu di-track
```

```sql
-- SCD Type 1: UPDATE langsung, tidak ada history
-- Contoh: koreksi email customer yang salah ketik

UPDATE dim_customer
SET
    email      = 'correct_email@example.com',
    updated_at = NOW()
WHERE customer_id = 'CUST-00042'
  AND is_current  = TRUE;

-- ETL: UPSERT untuk SCD Type 1
INSERT INTO dim_customer (customer_id, full_name, email, phone, city, updated_at)
SELECT
    s.customer_id,
    s.full_name,
    s.email,
    s.phone,
    s.city,
    NOW()
FROM staging.customers_updated s
ON CONFLICT (customer_id) DO UPDATE SET
    full_name  = EXCLUDED.full_name,
    email      = EXCLUDED.email,
    phone      = EXCLUDED.phone,
    city       = EXCLUDED.city,
    updated_at = NOW()
-- History tidak disimpan → nilai lama hilang
WHERE dim_customer.email    != EXCLUDED.email
   OR dim_customer.phone    != EXCLUDED.phone
   OR dim_customer.city     != EXCLUDED.city;
```

---

#### SCD Type 2 — Add Row (Simpan Full History)

```
Setiap perubahan = INSERT row BARU. Row lama di-mark sebagai expired.
History lengkap tersimpan. Paling umum dipakai di DWH.
Cocok untuk: perubahan yang perlu dianalisis historis (pindah kota, naik segmen, ganti category)

Implementasi:
  - valid_from / valid_to: rentang waktu berlaku
  - is_current: flag apakah ini versi aktif saat ini
  - Surrogate key berubah, natural key tetap sama
```

```sql
-- SCD Type 2: full history tracking
CREATE TABLE dim_customer (
    customer_sk   BIGSERIAL PRIMARY KEY,    -- surrogate key (berubah per versi)
    customer_id   VARCHAR(50) NOT NULL,     -- natural key (tetap sama)
    full_name     VARCHAR(200),
    email         VARCHAR(200),
    city          VARCHAR(100),
    province      VARCHAR(100),
    segment       VARCHAR(50),              -- Premium, Regular, VIP
    -- SCD Type 2 tracking columns
    valid_from    DATE NOT NULL,
    valid_to      DATE NOT NULL DEFAULT '9999-12-31',
    is_current    BOOLEAN NOT NULL DEFAULT TRUE,
    -- Audit
    dwh_created_at  TIMESTAMPTZ DEFAULT NOW(),
    dwh_updated_at  TIMESTAMPTZ DEFAULT NOW(),
    source_system   VARCHAR(100)
);

CREATE UNIQUE INDEX idx_dim_customer_current ON dim_customer (customer_id)
    WHERE is_current = TRUE;    -- hanya satu row current per customer_id

CREATE INDEX idx_dim_customer_nk ON dim_customer (customer_id);
CREATE INDEX idx_dim_customer_validity ON dim_customer (valid_from, valid_to);


-- ETL Function: Apply SCD Type 2
CREATE OR REPLACE FUNCTION apply_scd2_customer(
    p_customer_id VARCHAR,
    p_full_name   VARCHAR,
    p_email       VARCHAR,
    p_city        VARCHAR,
    p_segment     VARCHAR,
    p_effective_date DATE DEFAULT CURRENT_DATE
) RETURNS void AS $$
DECLARE
    v_current RECORD;
    v_changed BOOLEAN := FALSE;
BEGIN
    -- 1. Ambil versi current
    SELECT * INTO v_current
    FROM dim_customer
    WHERE customer_id = p_customer_id AND is_current = TRUE;

    -- 2. Cek apakah ada perubahan
    IF FOUND THEN
        v_changed := (
            v_current.city    IS DISTINCT FROM p_city    OR
            v_current.segment IS DISTINCT FROM p_segment OR
            v_current.email   IS DISTINCT FROM p_email
        );

        IF NOT v_changed THEN
            -- Tidak ada perubahan — update nama saja (Type 1 untuk atribut non-tracked)
            UPDATE dim_customer SET full_name = p_full_name, dwh_updated_at = NOW()
            WHERE customer_sk = v_current.customer_sk;
            RETURN;
        END IF;

        -- 3. Expire versi lama
        UPDATE dim_customer
        SET
            valid_to       = p_effective_date - 1,
            is_current     = FALSE,
            dwh_updated_at = NOW()
        WHERE customer_sk = v_current.customer_sk;
    END IF;

    -- 4. Insert versi baru
    INSERT INTO dim_customer (
        customer_id, full_name, email, city, segment,
        valid_from, valid_to, is_current
    ) VALUES (
        p_customer_id, p_full_name, p_email, p_city, p_segment,
        p_effective_date, '9999-12-31', TRUE
    );
END;
$$ LANGUAGE plpgsql;


-- Penggunaan:
SELECT apply_scd2_customer('CUST-00042', 'Alice Tan', 'alice@example.com',
                           'Surabaya', 'Premium', '2024-06-01');

-- Query: beli di mana customer pada Maret 2023 (sebelum pindah)?
SELECT c.city, COUNT(*) AS orders, SUM(fs.revenue) AS revenue
FROM fact_sales fs
JOIN dim_customer c ON c.customer_sk = fs.customer_sk
JOIN dim_date     d ON d.date_sk     = fs.date_sk
WHERE d.year = 2023 AND d.month_num = 3
  -- fact_sales sudah join ke customer_sk yang berlaku saat order → otomatis benar
GROUP BY c.city;
```

---

#### SCD Type 3 — Add Column (Simpan Previous Value)

```
Tambah kolom baru untuk menyimpan SATU versi sebelumnya saja.
Simpel, tapi hanya menyimpan 1 level history.
Cocok untuk: atribut yang hanya butuh "current vs previous" (reorg jabatan, reorganisasi region)
```

```sql
-- SCD Type 3: tambah kolom _previous
CREATE TABLE dim_employee (
    employee_sk          BIGSERIAL PRIMARY KEY,
    employee_id          VARCHAR(50) NOT NULL UNIQUE,
    full_name            VARCHAR(200),
    -- SCD Type 3: current dan previous department
    current_department   VARCHAR(100),
    previous_department  VARCHAR(100),   -- hanya 1 level history
    department_changed_at DATE,
    -- SCD Type 3: current dan previous title
    current_title        VARCHAR(100),
    previous_title       VARCHAR(100),
    title_changed_at     DATE
);

-- ETL: update dengan geser ke previous
UPDATE dim_employee
SET
    previous_department  = current_department,
    current_department   = 'Engineering',       -- department baru
    department_changed_at = CURRENT_DATE
WHERE employee_id = 'EMP-001'
  AND current_department != 'Engineering';     -- hanya jika benar berubah

-- Query: berapa karyawan yang pindah dari departemen sebelumnya
SELECT
    previous_department AS from_dept,
    current_department  AS to_dept,
    COUNT(*)            AS employee_count
FROM dim_employee
WHERE previous_department IS NOT NULL
  AND department_changed_at >= CURRENT_DATE - INTERVAL '90 days'
GROUP BY 1, 2
ORDER BY 3 DESC;
```

---

#### SCD Type 4 — History Table (Mini-Dimension)

```
History disimpan di TABEL TERPISAH, tabel utama hanya current.
Cocok untuk: dimensi besar dengan frequent changes (harga produk harian, exchange rate)
```

```sql
-- SCD Type 4: main table (current only) + history table
CREATE TABLE dim_product (
    product_sk    BIGSERIAL PRIMARY KEY,
    product_id    VARCHAR(100) NOT NULL UNIQUE,
    product_name  VARCHAR(500),
    category_name VARCHAR(200),
    current_price NUMERIC(15,4),       -- hanya current
    updated_at    TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE dim_product_history (
    history_sk    BIGSERIAL PRIMARY KEY,
    product_id    VARCHAR(100) NOT NULL,
    product_name  VARCHAR(500),
    price         NUMERIC(15,4),
    category_name VARCHAR(200),
    effective_date DATE NOT NULL,
    end_date       DATE,
    changed_by    VARCHAR(100),
    recorded_at   TIMESTAMPTZ DEFAULT NOW()
);

CREATE INDEX idx_product_hist_id_date ON dim_product_history (product_id, effective_date);

-- ETL: update main + insert history
WITH prev AS (
    SELECT current_price FROM dim_product WHERE product_id = 'SKU-A123'
)
INSERT INTO dim_product_history (product_id, price, effective_date)
SELECT 'SKU-A123', prev.current_price, CURRENT_DATE
FROM prev
WHERE prev.current_price != 135000;   -- hanya jika harga berubah

UPDATE dim_product
SET current_price = 135000, updated_at = NOW()
WHERE product_id = 'SKU-A123';

-- Query historis: harga produk 6 bulan lalu
SELECT h.price
FROM dim_product_history h
WHERE h.product_id = 'SKU-A123'
  AND h.effective_date <= CURRENT_DATE - INTERVAL '6 months'
ORDER BY h.effective_date DESC
LIMIT 1;
```

---

#### SCD Type 6 — Hybrid (Type 1 + 2 + 3)

```
Kombinasi Type 1 + 2 + 3:
  - Type 2: insert row baru per perubahan (full history)
  - Type 1: update current_* di SEMUA row (termasuk yang expired) ← Type 1 overlay
  - Type 3: tambah kolom original_* untuk nilai pertama kali

Keuntungan: bisa query "current value" tanpa filter is_current
           sekaligus tetap tracking history
```

```sql
-- SCD Type 6: Hybrid
CREATE TABLE dim_customer_scd6 (
    customer_sk      BIGSERIAL PRIMARY KEY,
    customer_id      VARCHAR(50) NOT NULL,
    -- SCD Type 3: original (tidak pernah berubah)
    original_city    VARCHAR(100),
    original_segment VARCHAR(50),
    -- SCD Type 1 overlay: current value (di-update di semua row)
    current_city     VARCHAR(100),
    current_segment  VARCHAR(50),
    -- Versi historis (SCD Type 2)
    row_city         VARCHAR(100),      -- nilai city SAAT row ini berlaku
    row_segment      VARCHAR(50),
    -- SCD Type 2 tracking
    valid_from       DATE NOT NULL,
    valid_to         DATE NOT NULL DEFAULT '9999-12-31',
    is_current       BOOLEAN DEFAULT TRUE
);

-- ETL: Update Type 6 — insert baru + update current_* di semua row
BEGIN;
    -- Expire current row
    UPDATE dim_customer_scd6
    SET valid_to = CURRENT_DATE - 1, is_current = FALSE
    WHERE customer_id = 'CUST-00042' AND is_current = TRUE;

    -- Insert versi baru
    INSERT INTO dim_customer_scd6
        (customer_id, original_city, original_segment,
         current_city, current_segment, row_city, row_segment,
         valid_from, is_current)
    SELECT
        'CUST-00042',
        original_city,       -- retain dari row sebelumnya (Type 3)
        original_segment,
        'Surabaya',          -- current_* (Type 1 overlay)
        'Premium',
        'Surabaya',          -- row_* (Type 2 — nilai saat ini)
        'Premium',
        CURRENT_DATE, TRUE
    FROM dim_customer_scd6
    WHERE customer_id = 'CUST-00042'
    ORDER BY valid_from DESC LIMIT 1;

    -- Update current_* di SEMUA row historis customer ini (Type 1 overlay)
    UPDATE dim_customer_scd6
    SET current_city = 'Surabaya', current_segment = 'Premium'
    WHERE customer_id = 'CUST-00042';
COMMIT;

-- Keuntungan: query tanpa perlu filter tanggal untuk "current value"
SELECT f.*, c.current_city, c.row_city AS city_at_purchase
FROM fact_sales f
JOIN dim_customer_scd6 c ON c.customer_sk = f.customer_sk;
-- current_city = city SEKARANG; row_city = city SAAT beli
```

| SCD Type | History | Kompleksitas | Storage | Cocok untuk |
|---|---|---|---|---|
| **Type 0** | Tidak ada | Minimal | Minimal | Data immutable (birth_date) |
| **Type 1** | Tidak | Rendah | Rendah | Koreksi data, atribut tidak kritis |
| **Type 2** | Penuh | Sedang | Sedang–Tinggi | Default pilihan, analisis historis |
| **Type 3** | 1 level prev | Rendah | Rendah | Hanya butuh "current vs previous" |
| **Type 4** | Di tabel terpisah | Sedang | Sedang | Perubahan frequent, tabel besar |
| **Type 6** | Penuh + overlay | Tinggi | Tinggi | Butuh current + history sekaligus |

---

### 4.2 Conformed Dimension

```
CONFORMED DIMENSION = Dimension yang SAMA digunakan oleh multiple fact tables
atau multiple subject areas.

Tujuan: satu definisi tunggal → konsistensi analitik lintas area bisnis

Contoh: dim_date, dim_customer, dim_product
  fact_sales        → JOIN ke dim_customer (customer yang beli)
  fact_support      → JOIN ke dim_customer (customer yang komplain)
  fact_marketing    → JOIN ke dim_customer (customer yang di-target)

  Semua pakai dim_customer yang SAMA → bisa cross-subject analysis!
  "Pelanggan yang beli > 1jt bulan lalu, apakah pernah komplain?"
```

```sql
-- Conformed dim_customer digunakan lintas subject area
-- fact_sales
CREATE TABLE fact_sales (
    sale_sk      BIGSERIAL PRIMARY KEY,
    customer_sk  BIGINT REFERENCES dim_customer (customer_sk),  -- conformed
    date_sk      INT    REFERENCES dim_date (date_sk),          -- conformed
    product_sk   BIGINT REFERENCES dim_product (product_sk),    -- conformed
    revenue      NUMERIC(15,4)
);

-- fact_support_tickets (subject area berbeda)
CREATE TABLE fact_support_tickets (
    ticket_sk    BIGSERIAL PRIMARY KEY,
    customer_sk  BIGINT REFERENCES dim_customer (customer_sk),  -- SAMA conformed dim!
    created_date_sk INT REFERENCES dim_date (date_sk),          -- SAMA conformed dim!
    product_sk   BIGINT REFERENCES dim_product (product_sk),    -- SAMA conformed dim!
    resolution_date_sk INT REFERENCES dim_date (date_sk),
    ticket_id    VARCHAR(100),    -- degenerate dimension
    priority     VARCHAR(20),
    status       VARCHAR(30),
    hours_to_resolve NUMERIC(8,2)
);

-- Cross-subject query karena pakai conformed dimensions
-- "High-value customer yang sering komplain bulan ini"
SELECT
    c.full_name,
    c.customer_id,
    SUM(fs.revenue)         AS monthly_revenue,
    COUNT(DISTINCT ft.ticket_sk) AS open_tickets,
    ROUND(AVG(ft.hours_to_resolve), 1) AS avg_resolve_hours
FROM dim_customer c
JOIN fact_sales fs ON fs.customer_sk = c.customer_sk
JOIN dim_date ds   ON ds.date_sk     = fs.date_sk
    AND ds.year = 2024 AND ds.month_num = 6
LEFT JOIN fact_support_tickets ft ON ft.customer_sk = c.customer_sk
LEFT JOIN dim_date dt ON dt.date_sk = ft.created_date_sk
    AND dt.year = 2024 AND dt.month_num = 6
WHERE c.is_current = TRUE
GROUP BY c.full_name, c.customer_id
HAVING SUM(fs.revenue) > 1000000    -- high value
   AND COUNT(DISTINCT ft.ticket_sk) > 3   -- sering komplain
ORDER BY monthly_revenue DESC;
```

---

### 4.3 Junk Dimension

```
JUNK DIMENSION = Kumpulan flag / indicator boolean / low-cardinality attributes
yang di-bundle menjadi SATU dimension table.

MASALAH tanpa junk dimension:
  fact_orders dengan 10 flag kolom:
    is_first_order, is_promotion_used, is_gift_wrap, is_express_shipping,
    payment_method (3 nilai), order_channel (4 nilai), device_type (3 nilai)
  → fact table jadi lebar, nilai berulang, cardinal explosion jika di-normalize semua

SOLUSI: Junk Dimension
  Kombinasikan semua flag ke dim_order_flags (2^10 = 1024 kombinasi max)
  Fact table hanya punya 1 FK ke dim_order_flags
```

```sql
-- Junk Dimension: bundle flags & low-cardinality attributes
CREATE TABLE dim_order_flags (
    order_flags_sk      BIGSERIAL PRIMARY KEY,
    -- Boolean flags
    is_first_order      BOOLEAN NOT NULL,
    is_promo_used       BOOLEAN NOT NULL,
    is_gift_wrap        BOOLEAN NOT NULL,
    is_express_shipping BOOLEAN NOT NULL,
    is_loyalty_member   BOOLEAN NOT NULL,
    -- Low-cardinality attributes
    payment_method      VARCHAR(30) NOT NULL,   -- credit_card, bank_transfer, wallet
    order_channel       VARCHAR(30) NOT NULL,   -- web, mobile_app, marketplace
    device_type         VARCHAR(20) NOT NULL,   -- desktop, mobile, tablet
    UNIQUE (is_first_order, is_promo_used, is_gift_wrap, is_express_shipping,
            is_loyalty_member, payment_method, order_channel, device_type)
);

-- Pre-populate semua kombinasi yang mungkin
INSERT INTO dim_order_flags
    (is_first_order, is_promo_used, is_gift_wrap, is_express_shipping,
     is_loyalty_member, payment_method, order_channel, device_type)
SELECT f1, f2, f3, f4, f5, pm, oc, dt
FROM
    (VALUES (true), (false)) AS t1(f1),
    (VALUES (true), (false)) AS t2(f2),
    (VALUES (true), (false)) AS t3(f3),
    (VALUES (true), (false)) AS t4(f4),
    (VALUES (true), (false)) AS t5(f5),
    (VALUES ('credit_card'), ('bank_transfer'), ('wallet')) AS t6(pm),
    (VALUES ('web'), ('mobile_app'), ('marketplace')) AS t7(oc),
    (VALUES ('desktop'), ('mobile'), ('tablet')) AS t8(dt)
ON CONFLICT DO NOTHING;

-- Fact table jauh lebih bersih
CREATE TABLE fact_orders (
    order_sk        BIGSERIAL PRIMARY KEY,
    date_sk         INT NOT NULL,
    customer_sk     BIGINT NOT NULL,
    order_flags_sk  BIGINT NOT NULL REFERENCES dim_order_flags (order_flags_sk),
    order_id        VARCHAR(100),   -- degenerate dimension
    order_total     NUMERIC(15,4),
    items_count     INT
);

-- ETL: lookup atau insert flags
CREATE OR REPLACE FUNCTION get_order_flags_sk(
    p_is_first_order BOOLEAN, p_is_promo_used BOOLEAN, p_is_gift_wrap BOOLEAN,
    p_is_express BOOLEAN, p_is_loyalty BOOLEAN,
    p_payment VARCHAR, p_channel VARCHAR, p_device VARCHAR
) RETURNS BIGINT AS $$
DECLARE v_sk BIGINT;
BEGIN
    SELECT order_flags_sk INTO v_sk FROM dim_order_flags
    WHERE is_first_order = p_is_first_order AND is_promo_used = p_is_promo_used
      AND is_gift_wrap = p_is_gift_wrap AND is_express_shipping = p_is_express
      AND is_loyalty_member = p_is_loyalty AND payment_method = p_payment
      AND order_channel = p_channel AND device_type = p_device;
    RETURN v_sk;
END;
$$ LANGUAGE plpgsql STABLE;

-- Query: analisis konversi berdasarkan kombinasi flags
SELECT
    f.is_promo_used,
    f.payment_method,
    f.order_channel,
    COUNT(*)             AS order_count,
    AVG(o.order_total)   AS avg_order_value,
    SUM(o.order_total)   AS total_revenue
FROM fact_orders o
JOIN dim_order_flags f ON f.order_flags_sk = o.order_flags_sk
JOIN dim_date        d ON d.date_sk        = o.date_sk
WHERE d.year = 2024 AND d.quarter = 2
GROUP BY f.is_promo_used, f.payment_method, f.order_channel
ORDER BY total_revenue DESC;
```

---

### 4.4 Role-Playing Dimension

```
ROLE-PLAYING DIMENSION = Satu dimension table yang digunakan BERKALI-KALI
dalam fact table dengan peran berbeda.

Contoh paling umum: dim_date digunakan sebagai:
  - order_date_sk   (tanggal order)
  - ship_date_sk    (tanggal pengiriman)
  - delivery_date_sk (tanggal diterima)
  Semuanya JOIN ke dim_date yang SAMA

Implementasi via DATABASE VIEWS atau alias JOIN
```

```sql
-- Role-playing dim_date: satu tabel, beberapa peran
CREATE TABLE fact_order_timeline (
    timeline_sk          BIGSERIAL PRIMARY KEY,
    order_id             VARCHAR(100),
    customer_sk          BIGINT,
    product_sk           BIGINT,
    -- Multiple roles dari dim_date yang sama
    order_date_sk        INT REFERENCES dim_date (date_sk),
    payment_date_sk      INT REFERENCES dim_date (date_sk),
    ship_date_sk         INT REFERENCES dim_date (date_sk),
    delivery_date_sk     INT REFERENCES dim_date (date_sk),
    -- Measures
    order_total          NUMERIC(15,4),
    days_to_ship         INT GENERATED ALWAYS AS (ship_date_sk - order_date_sk) STORED,
    days_to_deliver      INT GENERATED ALWAYS AS (delivery_date_sk - ship_date_sk) STORED
);

-- Query: pakai ALIAS untuk setiap role
SELECT
    ord_d.date_actual    AS order_date,
    ship_d.date_actual   AS ship_date,
    del_d.date_actual    AS delivery_date,
    f.days_to_ship,
    f.days_to_deliver,
    f.order_total
FROM fact_order_timeline f
-- Alias untuk setiap role
JOIN dim_date ord_d  ON ord_d.date_sk  = f.order_date_sk
JOIN dim_date ship_d ON ship_d.date_sk = f.ship_date_sk
JOIN dim_date del_d  ON del_d.date_sk  = f.delivery_date_sk
WHERE ord_d.year = 2024 AND ord_d.month_num = 6;

-- Best practice: buat VIEW alias untuk tiap role (lebih readable)
CREATE VIEW dim_order_date     AS SELECT * FROM dim_date;
CREATE VIEW dim_ship_date      AS SELECT * FROM dim_date;
CREATE VIEW dim_delivery_date  AS SELECT * FROM dim_date;

-- Query menjadi lebih self-documenting
SELECT
    od.date_actual   AS order_date,
    sd.date_actual   AS ship_date,
    dd.date_actual   AS delivery_date
FROM fact_order_timeline f
JOIN dim_order_date    od ON od.date_sk = f.order_date_sk
JOIN dim_ship_date     sd ON sd.date_sk = f.ship_date_sk
JOIN dim_delivery_date dd ON dd.date_sk = f.delivery_date_sk;
```

---

### 4.5 Date & Time Dimension — Best Practices

```
dim_date adalah CONFORMED DIMENSION paling penting di hampir semua DWH.
SELALU pre-build untuk range 10–20 tahun, jangan generate on-the-fly.

KENAPA date_sk sebagai INT (YYYYMMDD)?
  - Join performance: INT lebih cepat dari DATE join
  - Human-readable: 20240601 jelas dibaca
  - Easy range filter: date_sk BETWEEN 20240101 AND 20240630
  - Sorted: ORDER BY date_sk = ORDER BY tanggal
  - Partition key yang natural
```

```sql
-- dim_date yang komprehensif (sekali build, dipakai selamanya)
CREATE TABLE dim_date (
    date_sk           INT PRIMARY KEY,        -- YYYYMMDD: 20240601
    date_actual       DATE NOT NULL UNIQUE,
    -- Day attributes
    day_of_week_num   SMALLINT NOT NULL,       -- 1=Mon (ISO), 7=Sun
    day_of_week_name  VARCHAR(10) NOT NULL,    -- Monday
    day_of_week_abbr  VARCHAR(3) NOT NULL,     -- Mon
    day_of_month      SMALLINT NOT NULL,
    day_of_quarter    SMALLINT NOT NULL,
    day_of_year       SMALLINT NOT NULL,
    -- Week attributes
    week_of_year      SMALLINT NOT NULL,
    week_of_month     SMALLINT NOT NULL,
    -- Month attributes
    month_num         SMALLINT NOT NULL,       -- 1–12
    month_name        VARCHAR(10) NOT NULL,    -- January
    month_abbr        CHAR(3) NOT NULL,        -- Jan
    days_in_month     SMALLINT NOT NULL,
    first_day_of_month DATE NOT NULL,
    last_day_of_month  DATE NOT NULL,
    -- Quarter attributes
    quarter_num       SMALLINT NOT NULL,       -- 1–4
    quarter_name      CHAR(2) NOT NULL,        -- Q1
    first_day_of_quarter DATE NOT NULL,
    last_day_of_quarter  DATE NOT NULL,
    -- Year attributes
    year              SMALLINT NOT NULL,
    is_leap_year      BOOLEAN NOT NULL,
    -- Flags
    is_weekend        BOOLEAN NOT NULL,
    is_weekday        BOOLEAN NOT NULL,
    is_last_day_of_month BOOLEAN NOT NULL,
    is_first_day_of_month BOOLEAN NOT NULL,
    is_holiday        BOOLEAN NOT NULL DEFAULT FALSE,
    holiday_name      VARCHAR(100),
    -- Fiscal calendar (sesuaikan dengan FY perusahaan, misal Apr–Mar)
    fiscal_year       SMALLINT NOT NULL,
    fiscal_quarter    SMALLINT NOT NULL,
    fiscal_month      SMALLINT NOT NULL,
    fiscal_week       SMALLINT NOT NULL,
    -- Relative (berguna untuk "tahun lalu" filter)
    days_ago          INT GENERATED ALWAYS AS
                      (CURRENT_DATE - date_actual) STORED,
    is_current_month  BOOLEAN GENERATED ALWAYS AS
                      (EXTRACT(YEAR FROM date_actual) = EXTRACT(YEAR FROM CURRENT_DATE)
                    AND EXTRACT(MONTH FROM date_actual) = EXTRACT(MONTH FROM CURRENT_DATE)) STORED,
    is_current_year   BOOLEAN GENERATED ALWAYS AS
                      (EXTRACT(YEAR FROM date_actual) = EXTRACT(YEAR FROM CURRENT_DATE)) STORED
);

-- Populate dim_date
INSERT INTO dim_date
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT                                AS date_sk,
    d::DATE                                                    AS date_actual,
    EXTRACT(ISODOW FROM d)::SMALLINT                           AS day_of_week_num,
    TO_CHAR(d, 'Day')                                         AS day_of_week_name,
    TO_CHAR(d, 'Dy')                                          AS day_of_week_abbr,
    EXTRACT(DAY FROM d)::SMALLINT                             AS day_of_month,
    (d - DATE_TRUNC('quarter', d))::INT + 1                   AS day_of_quarter,
    EXTRACT(DOY FROM d)::SMALLINT                             AS day_of_year,
    EXTRACT(WEEK FROM d)::SMALLINT                            AS week_of_year,
    CEIL(EXTRACT(DAY FROM d) / 7.0)::SMALLINT                 AS week_of_month,
    EXTRACT(MONTH FROM d)::SMALLINT                           AS month_num,
    TO_CHAR(d, 'Month')                                       AS month_name,
    TO_CHAR(d, 'Mon')                                         AS month_abbr,
    EXTRACT(DAY FROM (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day'))::SMALLINT AS days_in_month,
    DATE_TRUNC('month', d)::DATE                              AS first_day_of_month,
    (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::DATE AS last_day_of_month,
    EXTRACT(QUARTER FROM d)::SMALLINT                         AS quarter_num,
    'Q' || EXTRACT(QUARTER FROM d)::TEXT                       AS quarter_name,
    DATE_TRUNC('quarter', d)::DATE                            AS first_day_of_quarter,
    (DATE_TRUNC('quarter', d) + INTERVAL '3 months - 1 day')::DATE AS last_day_of_quarter,
    EXTRACT(YEAR FROM d)::SMALLINT                            AS year,
    (EXTRACT(YEAR FROM d)::INT % 4 = 0 AND
     (EXTRACT(YEAR FROM d)::INT % 100 != 0 OR EXTRACT(YEAR FROM d)::INT % 400 = 0)) AS is_leap_year,
    EXTRACT(ISODOW FROM d) >= 6                                AS is_weekend,
    EXTRACT(ISODOW FROM d) < 6                                 AS is_weekday,
    d::DATE = (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::DATE AS is_last_day_of_month,
    EXTRACT(DAY FROM d) = 1                                    AS is_first_day_of_month,
    FALSE                                                      AS is_holiday,
    NULL::VARCHAR                                              AS holiday_name,
    -- Fiscal year: April start (FY2024 = Apr2024–Mar2025)
    CASE WHEN EXTRACT(MONTH FROM d) >= 4 THEN EXTRACT(YEAR FROM d)::SMALLINT
         ELSE (EXTRACT(YEAR FROM d) - 1)::SMALLINT END         AS fiscal_year,
    CASE WHEN EXTRACT(MONTH FROM d) IN (4,5,6)   THEN 1
         WHEN EXTRACT(MONTH FROM d) IN (7,8,9)   THEN 2
         WHEN EXTRACT(MONTH FROM d) IN (10,11,12) THEN 3
         ELSE 4 END::SMALLINT                                  AS fiscal_quarter,
    CASE WHEN EXTRACT(MONTH FROM d) >= 4
         THEN (EXTRACT(MONTH FROM d) - 3)::SMALLINT
         ELSE (EXTRACT(MONTH FROM d) + 9)::SMALLINT END        AS fiscal_month,
    EXTRACT(WEEK FROM d)::SMALLINT                             AS fiscal_week
FROM generate_series('2015-01-01'::DATE, '2035-12-31'::DATE, '1 day') AS d;

-- Update hari libur nasional secara manual atau via API
UPDATE dim_date SET is_holiday = TRUE, holiday_name = 'Kemerdekaan RI'
WHERE date_actual = '2024-08-17';
```

```sql
-- dim_time: untuk analisis per jam (opsional, hanya jika grain butuh waktu)
CREATE TABLE dim_time (
    time_sk      INT PRIMARY KEY,   -- HHMM: 0930 = 09:30
    time_actual  TIME NOT NULL UNIQUE,
    hour_24      SMALLINT NOT NULL,
    minute       SMALLINT NOT NULL,
    time_period  VARCHAR(20) NOT NULL,  -- 'Morning', 'Afternoon', 'Evening', 'Night'
    is_business_hour BOOLEAN NOT NULL,
    hour_12      SMALLINT NOT NULL,
    am_pm        CHAR(2) NOT NULL
);

INSERT INTO dim_time
SELECT
    (EXTRACT(HOUR FROM t) * 100 + EXTRACT(MINUTE FROM t))::INT  AS time_sk,
    t::TIME                                                       AS time_actual,
    EXTRACT(HOUR FROM t)::SMALLINT                                AS hour_24,
    EXTRACT(MINUTE FROM t)::SMALLINT                              AS minute,
    CASE
        WHEN EXTRACT(HOUR FROM t) BETWEEN 5  AND 11 THEN 'Morning'
        WHEN EXTRACT(HOUR FROM t) BETWEEN 12 AND 17 THEN 'Afternoon'
        WHEN EXTRACT(HOUR FROM t) BETWEEN 18 AND 21 THEN 'Evening'
        ELSE 'Night'
    END                                                           AS time_period,
    EXTRACT(HOUR FROM t) BETWEEN 8 AND 17                        AS is_business_hour,
    CASE WHEN EXTRACT(HOUR FROM t) % 12 = 0 THEN 12
         ELSE (EXTRACT(HOUR FROM t) % 12)::SMALLINT END           AS hour_12,
    CASE WHEN EXTRACT(HOUR FROM t) < 12 THEN 'AM' ELSE 'PM' END  AS am_pm
FROM generate_series('00:00'::TIME, '23:59'::TIME, '1 minute') AS t;
```

---

## 5. Medallion Architecture

### 5.1 Konsep Medallion (Bronze → Silver → Gold)

```
Medallion Architecture = Pola multi-layer untuk organize data pipeline:
setiap layer semakin "bersih", terstruktur, dan siap pakai.

Dipopulerkan oleh Databricks, tapi applicable di platform manapun termasuk PostgreSQL.

┌──────────────────────────────────────────────────────────────────┐
│                    DATA PIPELINE                                  │
├──────────────┬───────────────────┬──────────────────────────────┤
│   BRONZE     │      SILVER       │           GOLD               │
│  Raw Layer   │   Clean Layer     │      Business Layer          │
├──────────────┼───────────────────┼──────────────────────────────┤
│ Raw ingested │ Validated,        │ Aggregated, conformed,       │
│ data, as-is  │ standardized,     │ business-ready, optimized    │
│ from source  │ deduplicated      │ for analytics & BI           │
├──────────────┼───────────────────┼──────────────────────────────┤
│ Schema: loose│ Schema: enforced  │ Schema: star/snowflake       │
│ Type: any    │ Type: typed       │ Type: fact + dimension       │
│ Dupes: yes   │ Dupes: removed    │ Dupes: none                  │
│ Nulls: yes   │ Nulls: handled    │ Nulls: min / replaced        │
│ History: all │ History: current  │ History: SCD per design      │
├──────────────┼───────────────────┼──────────────────────────────┤
│ Retention:   │ Retention:        │ Retention: indefinite        │
│ permanent    │ permanent         │ (aggregate)                  │
└──────────────┴───────────────────┴──────────────────────────────┘

PRINSIP: Data di layer bawah TIDAK PERNAH dihapus.
         Gold di-rebuild dari Silver; Silver di-rebuild dari Bronze.
         Bisa reprocess dari mana saja jika ada bug atau perubahan logika.
```

---

### 5.2 Bronze Layer — Raw Data

```
TUJUAN: Simpan data PERSIS seperti dari sumber — tidak ada transformasi.
PRINSIP:
  - Append-only (tidak di-update)
  - Tambahkan hanya metadata ingestion (loaded_at, source_system, batch_id)
  - Simpan semua record meskipun ada error / invalid
  - Partisi berdasarkan tanggal ingestion untuk query dan purge efisien
```

```sql
-- Bronze layer: skema PostgreSQL
CREATE SCHEMA IF NOT EXISTS bronze;

-- Bronze orders: raw dari OLTP, tidak ada transformasi
CREATE TABLE bronze.orders_raw (
    -- Metadata ingestion (TIDAK ada di sumber)
    _ingestion_id    BIGSERIAL,
    _loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_system   VARCHAR(100) NOT NULL DEFAULT 'orders_app',
    _batch_id        VARCHAR(100),                  -- identifier batch ETL run
    _source_file     VARCHAR(500),                  -- jika dari file CSV/JSON
    _is_valid        BOOLEAN DEFAULT NULL,          -- diisi oleh Silver layer
    -- Raw data columns (persis dari sumber, tipe data varchar/jsonb)
    order_id         TEXT,                          -- biarkan TEXT, validasi di Silver
    customer_id      TEXT,
    product_id       TEXT,
    quantity         TEXT,                          -- mungkin berisi "N/A" atau null
    unit_price       TEXT,
    discount         TEXT,
    order_status     TEXT,
    created_at       TEXT,                          -- mungkin format tidak konsisten
    raw_payload      JSONB,                         -- simpan raw JSON asli sebagai backup
    PRIMARY KEY (_ingestion_id)
) PARTITION BY RANGE (_loaded_at);

-- Partition per bulan untuk retention & query performance
CREATE TABLE bronze.orders_raw_2024_06 PARTITION OF bronze.orders_raw
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');

CREATE TABLE bronze.orders_raw_2024_07 PARTITION OF bronze.orders_raw
    FOR VALUES FROM ('2024-07-01') TO ('2024-08-01');

-- Ingestion function: simpan raw tanpa transformasi
CREATE OR REPLACE FUNCTION bronze.ingest_orders(
    p_records JSONB,
    p_source  VARCHAR DEFAULT 'orders_app',
    p_batch   VARCHAR DEFAULT NULL
) RETURNS INT AS $$
DECLARE
    v_count INT;
BEGIN
    INSERT INTO bronze.orders_raw (
        _source_system, _batch_id, order_id, customer_id, product_id,
        quantity, unit_price, discount, order_status, created_at, raw_payload
    )
    SELECT
        p_source,
        COALESCE(p_batch, 'batch_' || TO_CHAR(NOW(), 'YYYYMMDD_HH24MISS')),
        r->>'order_id', r->>'customer_id', r->>'product_id',
        r->>'quantity', r->>'unit_price', r->>'discount',
        r->>'status',   r->>'created_at',
        r
    FROM jsonb_array_elements(p_records) AS r;

    GET DIAGNOSTICS v_count = ROW_COUNT;
    RETURN v_count;
END;
$$ LANGUAGE plpgsql;
```

---

### 5.3 Silver Layer — Cleaned & Validated

```
TUJUAN: Data bersih, valid, ter-deduplikasi, tipe data konsisten.
PRINSIP:
  - Validasi dan reject (tandai) record tidak valid
  - Standarisasi tipe data (TEXT → INT, TIMESTAMPTZ, NUMERIC)
  - Deduplikasi (hapus duplikat berdasarkan natural key)
  - Handle NULL: isi default, atau flag sebagai unknown
  - Simpan verifikasi terkini (upsert berdasarkan natural key)
  - Reference Silver dari Bronze — tidak pernah dari Gold ke Bronze langsung
```

```sql
CREATE SCHEMA IF NOT EXISTS silver;

-- Silver orders: clean & typed
CREATE TABLE silver.orders (
    order_id         VARCHAR(100) NOT NULL,
    customer_id      VARCHAR(50) NOT NULL,
    product_id       VARCHAR(100) NOT NULL,
    quantity         INT NOT NULL,
    unit_price       NUMERIC(15, 4) NOT NULL,
    discount_pct     NUMERIC(5, 2) NOT NULL DEFAULT 0,
    order_status     VARCHAR(50) NOT NULL,
    created_at       TIMESTAMPTZ NOT NULL,
    -- Derived columns (dibuat di Silver)
    order_date       DATE NOT NULL GENERATED ALWAYS AS (created_at::DATE) STORED,
    net_amount       NUMERIC(15, 4) NOT NULL,
    -- Audit
    _bronze_id       BIGINT NOT NULL,           -- referensi ke Bronze record
    _loaded_at       TIMESTAMPTZ DEFAULT NOW(),
    _updated_at      TIMESTAMPTZ DEFAULT NOW(),
    _source_system   VARCHAR(100),
    _dq_flags        TEXT[],                    -- data quality flags
    PRIMARY KEY (order_id)
);

CREATE INDEX idx_silver_orders_customer  ON silver.orders (customer_id);
CREATE INDEX idx_silver_orders_date      ON silver.orders (order_date);
CREATE INDEX idx_silver_orders_status    ON silver.orders (order_status);


-- ETL: Bronze → Silver transformation
CREATE OR REPLACE PROCEDURE silver.load_orders_from_bronze(
    p_batch_id VARCHAR DEFAULT NULL
) LANGUAGE plpgsql AS $$
BEGIN
    -- Validasi + Transform + Upsert ke Silver
    INSERT INTO silver.orders (
        order_id, customer_id, product_id, quantity, unit_price,
        discount_pct, order_status, created_at, net_amount,
        _bronze_id, _source_system, _dq_flags
    )
    SELECT
        b.order_id,
        b.customer_id,
        b.product_id,
        -- Cast dan validasi quantity
        CASE
            WHEN b.quantity ~ '^\d+$' AND b.quantity::INT > 0
            THEN b.quantity::INT
            ELSE 1  -- default jika tidak valid
        END AS quantity,
        -- Cast unit_price
        CASE
            WHEN b.unit_price ~ '^\d+(\.\d+)?$'
            THEN b.unit_price::NUMERIC
            ELSE 0
        END AS unit_price,
        -- Discount
        COALESCE(NULLIF(b.discount, '')::NUMERIC, 0) AS discount_pct,
        -- Standarisasi status
        CASE UPPER(TRIM(b.order_status))
            WHEN 'PENDING'   THEN 'pending'
            WHEN 'PAID'      THEN 'paid'
            WHEN 'SHIPPED'   THEN 'shipped'
            WHEN 'DELIVERED' THEN 'delivered'
            WHEN 'CANCELLED' THEN 'cancelled'
            ELSE 'unknown'
        END AS order_status,
        -- Parse created_at dengan multiple format
        COALESCE(
            b.created_at::TIMESTAMPTZ,
            TO_TIMESTAMP(b.created_at, 'DD/MM/YYYY HH24:MI:SS'),
            TO_TIMESTAMP(b.created_at, 'YYYY-MM-DD')
        ) AS created_at,
        -- Net amount
        CASE WHEN b.unit_price ~ '^\d+(\.\d+)?$' AND b.quantity ~ '^\d+$'
             THEN b.unit_price::NUMERIC * b.quantity::INT *
                  (1 - COALESCE(NULLIF(b.discount,'')::NUMERIC, 0) / 100)
             ELSE 0
        END AS net_amount,
        b._ingestion_id,
        b._source_system,
        -- Data quality flags
        ARRAY_REMOVE(ARRAY[
            CASE WHEN b.quantity !~ '^\d+$' THEN 'invalid_quantity' END,
            CASE WHEN b.unit_price !~ '^\d+(\.\d+)?$' THEN 'invalid_price' END,
            CASE WHEN b.order_status IS NULL THEN 'missing_status' END,
            CASE WHEN b.customer_id IS NULL THEN 'missing_customer' END
        ], NULL)
    FROM bronze.orders_raw b
    WHERE (p_batch_id IS NULL OR b._batch_id = p_batch_id)
      AND b._is_valid IS NULL     -- hanya proses yang belum divalidasi
      AND b.order_id IS NOT NULL  -- skip jika tidak ada natural key

    ON CONFLICT (order_id) DO UPDATE SET
        quantity       = EXCLUDED.quantity,
        unit_price     = EXCLUDED.unit_price,
        discount_pct   = EXCLUDED.discount_pct,
        order_status   = EXCLUDED.order_status,
        net_amount     = EXCLUDED.net_amount,
        _updated_at    = NOW(),
        _dq_flags      = EXCLUDED._dq_flags;

    -- Update Bronze: tandai sudah diproses
    UPDATE bronze.orders_raw b
    SET _is_valid = (
        SELECT COALESCE(array_length(s._dq_flags, 1), 0) = 0
        FROM silver.orders s WHERE s._bronze_id = b._ingestion_id
    )
    WHERE (p_batch_id IS NULL OR b._batch_id = p_batch_id)
      AND b._is_valid IS NULL AND b.order_id IS NOT NULL;
END;
$$;
```

---

### 5.4 Gold Layer — Business-Ready

```
TUJUAN: Fact & Dimension tables yang dioptimalkan untuk analitik.
PRINSIP:
  - Star/Snowflake schema (lihat Section 2)
  - Semua dimensi di-conform (SCD diterapkan)
  - Surrogate keys
  - Partition untuk performa query
  - View untuk abstraksi kompleksitas
  - Diisi dari Silver (bukan Bronze langsung)
```

```sql
CREATE SCHEMA IF NOT EXISTS gold;

-- Gold: transform Silver → Fact Table
CREATE OR REPLACE PROCEDURE gold.load_fact_sales() LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO gold.fact_sales (
        date_sk, customer_sk, product_sk, store_sk,
        order_id, quantity, unit_price, discount_amount, revenue, cost_of_goods
    )
    SELECT
        -- Surrogate key lookup
        TO_CHAR(s.order_date, 'YYYYMMDD')::INT              AS date_sk,
        COALESCE(c.customer_sk, 0)                          AS customer_sk,  -- 0 = unknown
        COALESCE(p.product_sk, 0)                           AS product_sk,
        COALESCE(st.store_sk, 0)                            AS store_sk,
        s.order_id,
        s.quantity,
        s.unit_price,
        s.unit_price * s.quantity * s.discount_pct / 100    AS discount_amount,
        s.net_amount                                         AS revenue,
        s.quantity * COALESCE(p.unit_cost, 0)               AS cost_of_goods
    FROM silver.orders s
    LEFT JOIN gold.dim_customer c  ON c.customer_id = s.customer_id AND c.is_current
    LEFT JOIN gold.dim_product  p  ON p.product_id  = s.product_id  AND p.is_current
    LEFT JOIN gold.dim_store    st ON st.store_id   = s.store_id    AND st.is_active
    WHERE s.order_date >= (
        SELECT COALESCE(MAX(fs._silver_loaded_at), '1970-01-01')
        FROM gold.fact_sales fs   -- incremental: hanya yang baru di Silver
    )
    AND array_length(s._dq_flags, 1) IS NULL   -- hanya record bersih

    ON CONFLICT (order_id) DO UPDATE SET
        quantity       = EXCLUDED.quantity,
        unit_price     = EXCLUDED.unit_price,
        revenue        = EXCLUDED.revenue,
        cost_of_goods  = EXCLUDED.cost_of_goods;
END;
$$;


-- Gold: Aggregated view untuk BI tools (materialized view)
CREATE MATERIALIZED VIEW gold.mv_sales_monthly AS
SELECT
    d.year,
    d.month_num,
    d.month_name,
    d.quarter_name,
    c.segment        AS customer_segment,
    p.category_name,
    st.region,
    -- Additive measures
    COUNT(fs.sale_sk)           AS transaction_count,
    SUM(fs.quantity)            AS total_units,
    SUM(fs.revenue)             AS total_revenue,
    SUM(fs.cost_of_goods)       AS total_cogs,
    SUM(fs.revenue - fs.cost_of_goods) AS total_gross_profit,
    -- Non-additive (recalculated)
    ROUND(SUM(fs.revenue - fs.cost_of_goods) /
          NULLIF(SUM(fs.revenue), 0) * 100, 2) AS gross_margin_pct,
    COUNT(DISTINCT fs.customer_sk)              AS unique_customers,
    ROUND(SUM(fs.revenue) /
          NULLIF(COUNT(DISTINCT fs.customer_sk), 0), 2) AS revenue_per_customer
FROM gold.fact_sales fs
JOIN gold.dim_date     d  ON d.date_sk     = fs.date_sk
JOIN gold.dim_customer c  ON c.customer_sk = fs.customer_sk
JOIN gold.dim_product  p  ON p.product_sk  = fs.product_sk
JOIN gold.dim_store    st ON st.store_sk   = fs.store_sk
GROUP BY d.year, d.month_num, d.month_name, d.quarter_name,
         d.fiscal_year, d.fiscal_quarter,
         c.segment, p.category_name, st.region;

-- Refresh MV setiap hari (via cron atau pg_cron)
-- SELECT cron.schedule('refresh-mv-sales', '0 2 * * *',
--     'REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_sales_monthly');
CREATE INDEX ON gold.mv_sales_monthly (year, month_num, category_name);
```

---

### 5.5 Data Flow Antar Layer

```
FULL PIPELINE FLOW:

[Source Systems]
  PostgreSQL OLTP, MySQL, APIs, Files (CSV/JSON), Kafka events
         │
         │  (Airbyte / Debezium / custom ETL)
         ▼
[BRONZE Layer: bronze schema]
  ├─ Append-only, no transformation
  ├─ Add: _loaded_at, _batch_id, _source_system
  ├─ Partition by: _loaded_at (monthly)
  └─ Retention: permanent (delete via partition drop after N years)
         │
         │  silver.load_orders_from_bronze()
         │  (Validation + Casting + Deduplication)
         ▼
[SILVER Layer: silver schema]
  ├─ Clean, typed, deduplicated
  ├─ Upsert by natural key
  ├─ _dq_flags[] for data quality tracking
  └─ Reference back to Bronze (_bronze_id)
         │
         │  gold.load_fact_sales()
         │  (Surrogate key lookup + Star Schema assembly)
         ▼
[GOLD Layer: gold schema]
  ├─ fact_* tables (star schema)
  ├─ dim_* tables (conformed, SCD)
  ├─ mv_* materialized views (pre-aggregated)
  └─ Optimized: partitioned, indexed
         │
         ▼
[Serving Layer]
  ├─ BI Tools: Metabase, Superset, Tableau (query Gold directly)
  ├─ APIs: /api/reports/* (query MV for fast response)
  └─ Exports: CSV/Excel untuk stakeholder

SCHEDULE (via pg_cron atau Airflow):
  Every minute:  Bronze ingestion (real-time data)
  Every 5 min:   Silver processing (bronze → silver)
  Every 30 min:  Gold loading (silver → fact tables)
  Every hour:    Refresh materialized views
  Daily 02:00:   Full SCD2 dimension refresh
  Monthly 01:00: Partition maintenance, statistics update
```

```sql
-- Orchestration via PostgreSQL stored procedure
CREATE OR REPLACE PROCEDURE run_etl_pipeline(p_batch_id VARCHAR DEFAULT NULL)
LANGUAGE plpgsql AS $$
DECLARE
    v_start TIMESTAMPTZ := NOW();
    v_bronze_count INT;
    v_silver_count INT;
BEGIN
    RAISE NOTICE 'Pipeline start: %', v_start;

    -- Step 1: Bronze → Silver
    CALL silver.load_orders_from_bronze(p_batch_id);
    GET DIAGNOSTICS v_silver_count = ROW_COUNT;
    RAISE NOTICE 'Silver loaded: % rows', v_silver_count;

    -- Step 2: Silver → Gold Dimensions (SCD)
    CALL gold.refresh_dim_customers();
    CALL gold.refresh_dim_products();

    -- Step 3: Silver → Gold Fact
    CALL gold.load_fact_sales();
    RAISE NOTICE 'Gold fact loaded';

    -- Step 4: Refresh Materialized Views
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_sales_monthly;

    -- Step 5: Update pipeline log
    INSERT INTO etl_pipeline_log (batch_id, started_at, completed_at, status, rows_processed)
    VALUES (p_batch_id, v_start, NOW(), 'success', v_silver_count);

    RAISE NOTICE 'Pipeline complete in %s', AGE(NOW(), v_start);

EXCEPTION WHEN OTHERS THEN
    INSERT INTO etl_pipeline_log (batch_id, started_at, completed_at, status, error_message)
    VALUES (p_batch_id, v_start, NOW(), 'failed', SQLERRM);
    RAISE;
END;
$$;
```

---

## 6. Data Modeling Best Practices

### 6.1 Naming Convention

```
PRINSIP: Konsisten, self-documenting, mudah dibaca manusia
```

```sql
-- TABEL NAMING CONVENTION
-- Fact tables: fact_{subject}  atau fact_{subject}_{type}
fact_sales
fact_sales_daily_snapshot
fact_order_pipeline          -- accumulating snapshot
fact_account_monthly_balance -- periodic snapshot

-- Dimension tables: dim_{entity}
dim_customer
dim_product
dim_date
dim_store

-- Bronze/Silver: {schema}.{entity}_{suffix}
bronze.orders_raw
bronze.customers_raw
silver.orders
silver.customers

-- Materialized views: mv_{subject}_{grain}
mv_sales_monthly
mv_inventory_daily
mv_customer_cohort_monthly

-- Staging tables: stg_{source}_{entity}
stg_erp_orders
stg_crm_customers

-- Lookup/reference tables: lkp_{entity}
lkp_country_codes
lkp_currency_rates

-- ❌ Hindari:
orders_fact           -- fact_ harus prefix
tbl_dim_customer      -- tbl_ redundan
CUSTOMER              -- uppercase nama tabel
dim-customer          -- hyphen tidak valid di SQL tanpa quote
```

```sql
-- KOLOM NAMING CONVENTION

-- Surrogate keys: {table_name_abbreviated}_sk
customer_sk, product_sk, date_sk, store_sk

-- Natural keys: {entity}_id
customer_id, product_id, order_id

-- Foreign keys: {referenced_dim}_sk  (sama dengan SK di dim)
-- Di fact table:
date_sk      REFERENCES dim_date (date_sk)
customer_sk  REFERENCES dim_customer (customer_sk)

-- Boolean flags: is_{condition} atau has_{condition}
is_active, is_current, is_deleted, is_holiday
has_discount, has_promotion

-- Date columns: {context}_date, {context}_at
created_at, updated_at, valid_from, valid_to
order_date, ship_date, delivery_date
first_order_date, last_activity_date

-- Measure columns: {noun}_{unit_or_type} (jika perlu)
revenue_usd, cost_idr, quantity_units
hours_to_delivery, days_of_supply

-- Audit/metadata columns: prefix underscore untuk internal
_loaded_at, _batch_id, _source_system, _is_valid, _dq_flags

-- ❌ Hindari:
dt          -- terlalu singkat, tidak jelas
cust        -- abbreviasi tidak perlu
order_dt    -- gunakan order_date atau ordered_at
flag1, flag2  -- tidak deskriptif
val         -- nilai apa?
```

```sql
-- CONSTRAINT NAMING CONVENTION
-- Primary key: pk_{table}
CONSTRAINT pk_fact_sales PRIMARY KEY (sale_sk)
CONSTRAINT pk_dim_customer PRIMARY KEY (customer_sk)

-- Foreign key: fk_{table}_{referenced_table}
CONSTRAINT fk_fact_sales_date     FOREIGN KEY (date_sk) REFERENCES dim_date (date_sk)
CONSTRAINT fk_fact_sales_customer FOREIGN KEY (customer_sk) REFERENCES dim_customer (customer_sk)

-- Unique: uq_{table}_{columns}
CONSTRAINT uq_dim_customer_current UNIQUE (customer_id) -- WHERE is_current
CONSTRAINT uq_fact_sales_grain UNIQUE (order_id, order_item_id)

-- Check: ck_{table}_{column_or_condition}
CONSTRAINT ck_fact_sales_quantity   CHECK (quantity > 0)
CONSTRAINT ck_fact_sales_revenue    CHECK (revenue >= 0)
CONSTRAINT ck_dim_date_month        CHECK (month_num BETWEEN 1 AND 12)

-- Index: idx_{table}_{columns}
CREATE INDEX idx_fact_sales_date     ON fact_sales (date_sk);
CREATE INDEX idx_fact_sales_customer ON fact_sales (customer_sk);
CREATE INDEX idx_fact_sales_date_product ON fact_sales (date_sk, product_sk);
-- Partial index: idx_{table}_{column}_{condition_abbreviation}
CREATE INDEX idx_dim_customer_active ON dim_customer (customer_id) WHERE is_current = TRUE;
```

---

### 6.2 Surrogate Key Strategy

```
ATURAN SURROGATE KEY DI DWH:

1. SELALU pakai surrogate key di dimension tables
   Alasan: SCD Type 2, isolasi dari source perubahan, performance

2. Gunakan BIGSERIAL atau IDENTITY untuk auto-increment
   BIGINT cukup untuk miliaran baris (SERIAL = INT = max 2B, kurang aman)

3. JANGAN expose surrogate key ke user / API
   Surrogate key adalah internal DWH — tidak ada artinya di luar DWH

4. Natural key TETAP ADA sebagai kolom terpisah
   Untuk join ke sumber dan untuk idempotency check

5. Fact table: surrogate key opsional jika punya candidate key yang kuat
   Atau pakai BIGSERIAL untuk simplicity

6. Handle "unknown" atau "not applicable" dengan reserved SKs:
   0 = Unknown / Not Available
  -1 = Not Applicable
```

```sql
-- Reserved surrogate keys untuk dimension tables
-- Ini adalah record "dummy" yang dipakai jika fact record
-- tidak bisa di-lookup ke dimensi yang sesuai

-- Unknown customer (jika customer_id tidak ada di dim_customer)
INSERT INTO dim_customer (customer_sk, customer_id, full_name, city, segment,
                          valid_from, valid_to, is_current)
OVERRIDING SYSTEM VALUE
VALUES (0, 'UNKNOWN', 'Unknown Customer', 'Unknown', 'Unknown',
        '1900-01-01', '9999-12-31', TRUE);

-- Not applicable date (untuk event yang tidak punya tanggal)
INSERT INTO dim_date (date_sk, date_actual, year, month_num, month_name,
                      quarter_num, quarter_name, day_of_week_num, day_of_week_name,
                      day_of_month, day_of_year, week_of_year, days_in_month,
                      first_day_of_month, last_day_of_month,
                      first_day_of_quarter, last_day_of_quarter,
                      day_of_quarter, week_of_month, month_abbr, day_of_week_abbr,
                      is_weekend, is_weekday, is_leap_year,
                      is_first_day_of_month, is_last_day_of_month,
                      is_holiday, fiscal_year, fiscal_quarter, fiscal_month, fiscal_week)
OVERRIDING SYSTEM VALUE
VALUES (-1, '1900-01-01', 1900, 1, 'N/A', 1, 'Q1', 1, 'N/A',
        1, 1, 1, 1, '1900-01-01', '1900-01-01',
        '1900-01-01', '1900-01-01',
        1, 1, 'N/A', 'N/A',
        FALSE, FALSE, FALSE,
        FALSE, FALSE, FALSE,
        1900, 1, 1, 1);

-- ETL: gunakan COALESCE dengan reserved key
INSERT INTO fact_sales (..., customer_sk, ...)
SELECT ..., COALESCE(c.customer_sk, 0), ...   -- 0 = unknown customer
FROM silver.orders s
LEFT JOIN dim_customer c ON c.customer_id = s.customer_id AND c.is_current;
```

---

### 6.3 Handling NULL di Warehouse

```
NULL di DWH berbeda makna dari NULL di OLTP.
PRINSIP UMUM:
  - Hindari NULL di measure columns → ganti dengan 0 atau 0.0
  - Hindari NULL di dimension columns → ganti dengan 'Unknown', 'N/A', atau ''
  - NULL di FK columns → ganti dengan reserved surrogate key (0 atau -1)
  - NULL di date columns → ganti dengan reserved date SK (-1)
  - NULL boleh ada di SCD tracking columns (valid_to untuk row terbaru bisa NULL atau 9999-12-31)
```

```sql
-- Penanganan NULL per kasus

-- 1. Measures: gunakan COALESCE(x, 0)
CREATE TABLE fact_sales (
    quantity         INT NOT NULL DEFAULT 0,        -- tidak boleh NULL
    revenue          NUMERIC(15,4) NOT NULL DEFAULT 0,
    discount_amount  NUMERIC(15,4) NOT NULL DEFAULT 0,
    cogs             NUMERIC(15,4) NOT NULL DEFAULT 0
);

-- 2. Dimension FK: gunakan reserved key
CREATE TABLE fact_sales (
    customer_sk  BIGINT NOT NULL DEFAULT 0 REFERENCES dim_customer (customer_sk),
    promo_sk     BIGINT NOT NULL DEFAULT 0,   -- 0 = tidak ada promo (not applicable)
    store_sk     BIGINT NOT NULL DEFAULT 0
);

-- 3. Dimension text columns: gunakan standar placeholder
CREATE TABLE dim_customer (
    city         VARCHAR(100) NOT NULL DEFAULT 'Unknown',
    province     VARCHAR(100) NOT NULL DEFAULT 'Unknown',
    country      CHAR(2)      NOT NULL DEFAULT 'XX',       -- XX = Unknown country
    segment      VARCHAR(50)  NOT NULL DEFAULT 'Unclassified',
    email        VARCHAR(200),                              -- boleh NULL (privat)
    phone        VARCHAR(50)                               -- boleh NULL (privat)
);

-- 4. Query: selalu handle NULL dengan COALESCE di output
SELECT
    COALESCE(c.city, 'Unknown')             AS customer_city,
    COALESCE(p.category_name, 'Uncategorized') AS category,
    SUM(COALESCE(fs.revenue, 0))            AS total_revenue,
    COUNT(fs.sale_sk)                        AS order_count
FROM fact_sales fs
LEFT JOIN dim_customer c ON c.customer_sk = fs.customer_sk
LEFT JOIN dim_product  p ON p.product_sk  = fs.product_sk
GROUP BY 1, 2;

-- 5. NOT NULL constraint untuk kolom kritis
ALTER TABLE fact_sales
    ALTER COLUMN date_sk     SET NOT NULL,
    ALTER COLUMN customer_sk SET NOT NULL,
    ALTER COLUMN product_sk  SET NOT NULL,
    ALTER COLUMN quantity    SET NOT NULL,
    ALTER COLUMN revenue     SET NOT NULL;
```

---

### 6.4 Audit Columns

```
SETIAP tabel di DWH wajib punya audit columns untuk:
  - Debugging dan troubleshooting
  - Incremental load (WHERE _loaded_at > last_run)
  - Lineage tracking
  - Compliance & audit
```

```sql
-- Template audit columns yang wajib ada

-- Untuk DIMENSION tables
CREATE TABLE dim_template (
    -- Business columns...

    -- SCD columns (untuk dim dengan SCD)
    valid_from      DATE NOT NULL DEFAULT CURRENT_DATE,
    valid_to        DATE NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN NOT NULL DEFAULT TRUE,

    -- Audit columns
    dwh_created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    dwh_updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_system   VARCHAR(100) NOT NULL,    -- 'erp_v2', 'crm_salesforce', 'manual'
    source_row_id   VARCHAR(200),             -- ID di sumber untuk tracing
    etl_batch_id    VARCHAR(100),             -- batch run identifier
    etl_version     VARCHAR(20) DEFAULT '1.0' -- versi logic ETL
);

-- Untuk FACT tables
CREATE TABLE fact_template (
    -- Business columns (FK + measures)...

    -- Audit columns
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_system  VARCHAR(100) NOT NULL,
    _batch_id       VARCHAR(100),
    _silver_row_id  BIGINT,                   -- referensi ke Silver table
    _is_correction  BOOLEAN DEFAULT FALSE     -- TRUE jika ini koreksi data
);

-- Trigger untuk auto-update dwh_updated_at
CREATE OR REPLACE FUNCTION update_dwh_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.dwh_updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_dim_customer_updated
    BEFORE UPDATE ON dim_customer
    FOR EACH ROW EXECUTE FUNCTION update_dwh_updated_at();

-- Query: debug incremental load
SELECT source_system, etl_batch_id, COUNT(*) AS rows_loaded, MAX(dwh_created_at) AS last_load
FROM dim_customer
GROUP BY source_system, etl_batch_id
ORDER BY MAX(dwh_created_at) DESC
LIMIT 10;
```

---

### 6.5 Partitioning Strategy untuk Tabel Besar

```
PostgreSQL native partitioning untuk fact tables dengan jutaan+ baris.

KAPAN partisi diperlukan?
  - Tabel > 10GB atau > 50M baris
  - Query selalu filter berdasarkan tanggal/bulan
  - Butuh hapus data lama secara efisien (partition drop vs DELETE)
  - Parallel query scan yang lebih efisien

STRATEGI PARTISI DI DWH:
  fact tables → PARTITION BY RANGE (date_sk) — bulanan atau tahunan
  Bronze/Silver → PARTITION BY RANGE (_loaded_at) — bulanan
  Snapshot tables → PARTITION BY RANGE (date_sk) — tahunan
```

```sql
-- Fact table dengan partisi bulanan
CREATE TABLE fact_sales (
    sale_sk      BIGSERIAL,
    date_sk      INT NOT NULL,
    customer_sk  BIGINT NOT NULL,
    product_sk   BIGINT NOT NULL,
    store_sk     BIGINT NOT NULL,
    order_id     VARCHAR(100),
    quantity     INT NOT NULL DEFAULT 0,
    revenue      NUMERIC(15,4) NOT NULL DEFAULT 0,
    _loaded_at   TIMESTAMPTZ DEFAULT NOW()
) PARTITION BY RANGE (date_sk);

-- Buat partisi per bulan (atau bisa per kuartal untuk tabel lebih kecil)
CREATE TABLE fact_sales_2024_01 PARTITION OF fact_sales
    FOR VALUES FROM (20240101) TO (20240201);

CREATE TABLE fact_sales_2024_02 PARTITION OF fact_sales
    FOR VALUES FROM (20240201) TO (20240301);

-- ... dst

-- Tambah partisi future secara otomatis dengan pg_cron
CREATE OR REPLACE FUNCTION create_fact_sales_partition(p_date DATE)
RETURNS void AS $$
DECLARE
    v_start INT := TO_CHAR(DATE_TRUNC('month', p_date), 'YYYYMMDD')::INT;
    v_end   INT := TO_CHAR(DATE_TRUNC('month', p_date) + INTERVAL '1 month', 'YYYYMMDD')::INT;
    v_name  TEXT := 'fact_sales_' || TO_CHAR(p_date, 'YYYY_MM');
BEGIN
    EXECUTE FORMAT(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF fact_sales FOR VALUES FROM (%s) TO (%s)',
        v_name, v_start, v_end
    );
    -- Buat local indexes di partisi baru
    EXECUTE FORMAT('CREATE INDEX IF NOT EXISTS %I ON %I (customer_sk)', 'idx_' || v_name || '_cust', v_name);
    EXECUTE FORMAT('CREATE INDEX IF NOT EXISTS %I ON %I (product_sk)',  'idx_' || v_name || '_prod', v_name);
    RAISE NOTICE 'Created partition: %', v_name;
END;
$$ LANGUAGE plpgsql;

-- Buat partisi untuk 3 bulan ke depan (jalankan setiap bulan)
SELECT create_fact_sales_partition(CURRENT_DATE + (n * INTERVAL '1 month'))
FROM generate_series(0, 2) AS n;

-- Hapus partisi lama (data retention policy — misal simpan 2 tahun)
DROP TABLE fact_sales_2022_01;  -- jauh lebih cepat dari DELETE

-- Query dengan partition pruning (PostgreSQL otomatis pilih partisi)
EXPLAIN SELECT * FROM fact_sales WHERE date_sk BETWEEN 20240601 AND 20240630;
-- → Scan hanya fact_sales_2024_06, bukan seluruh tabel!


-- Index strategy pada partitioned table
-- Index di parent table = berlaku di semua partisi (PostgreSQL 11+)
CREATE INDEX idx_fact_sales_customer ON fact_sales (customer_sk);
CREATE INDEX idx_fact_sales_product  ON fact_sales (product_sk);

-- Partial index per partisi untuk kolom dengan selektivitas tinggi
-- Hanya di partisi tertentu jika diperlukan:
CREATE INDEX idx_fact_sales_2024_06_high_value
    ON fact_sales_2024_06 (customer_sk, revenue)
    WHERE revenue > 1000000;    -- hanya track transaksi besar

-- Cek partition info
SELECT
    schemaname,
    tablename,
    pg_size_pretty(pg_total_relation_size(schemaname||'.'||tablename)) AS size,
    pg_total_relation_size(schemaname||'.'||tablename) AS size_bytes
FROM pg_tables
WHERE tablename LIKE 'fact_sales_%'
ORDER BY size_bytes DESC;
```

```sql
-- Partitioning tips & do/don't

-- ✅ Selalu sertakan partition key di WHERE clause
SELECT * FROM fact_sales WHERE date_sk = 20240601;   -- ← partition pruning!
SELECT * FROM fact_sales WHERE date_sk BETWEEN 20240601 AND 20240630;

-- ❌ Query tanpa partition key = scan SEMUA partisi
SELECT * FROM fact_sales WHERE customer_sk = 101;  -- full scan jika tidak ada index

-- ✅ Gunakan COPY untuk bulk load ke partisi tertentu (jauh lebih cepat)
COPY fact_sales_2024_06 FROM '/data/sales_june.csv' WITH CSV HEADER;

-- ✅ VACUUM dan ANALYZE per partisi untuk kontrol lebih granular
VACUUM ANALYZE fact_sales_2024_06;

-- ✅ Cek partition pruning dengan EXPLAIN
EXPLAIN (ANALYZE, BUFFERS)
SELECT SUM(revenue) FROM fact_sales WHERE date_sk BETWEEN 20240101 AND 20240630;
-- Lihat: "Partitions selected: 6" — bukan scan 24 partisi (2 tahun data)
```

---

---

## 4. Dimension Table Design

### 4.1 Slowly Changing Dimension (SCD)

SCD adalah teknik untuk mengelola bagaimana **perubahan pada atribut dimension** disimpan di Data Warehouse. Pilihan SCD type menentukan apakah history dipertahankan.

#### SCD Type 1 — Overwrite (Tanpa History)

```
Atribut di-UPDATE langsung, nilai lama hilang.
Kapan pakai: Koreksi data (typo, salah input), atribut yang tidak relevan historis
             (misalnya: nomor telepon, email yang diupdate karena salah ketik)

SEBELUM:  customer_sk=101, customer_id=42, email='ali@lama.com'
SETELAH:  customer_sk=101, customer_id=42, email='ali@baru.com'

✅ Simple — hanya UPDATE
✅ Query tidak perlu filter is_current
❌ History hilang — tidak bisa tahu nilai lama
```

```sql
-- SCD Type 1: UPDATE langsung
UPDATE dim_customer
SET
    email      = 'ali.baru@email.com',
    phone      = '08123456789',
    updated_at = NOW()
WHERE customer_id = '42'
  AND is_current = TRUE;

-- ETL UPSERT pattern untuk SCD Type 1
INSERT INTO dim_customer (customer_id, full_name, email, phone, valid_from, valid_to, is_current)
SELECT
    s.customer_id,
    s.full_name,
    s.email,
    s.phone,
    CURRENT_DATE,
    '9999-12-31',
    TRUE
FROM staging.customers s
ON CONFLICT (customer_id) WHERE is_current
DO UPDATE SET
    full_name  = EXCLUDED.full_name,
    email      = EXCLUDED.email,
    phone      = EXCLUDED.phone,
    updated_at = NOW();
```

#### SCD Type 2 — Add New Row (Full History)

```
Setiap perubahan → INSERT row baru, UPDATE row lama (close valid_to).
History LENGKAP dipertahankan.
Kapan pakai: Atribut yang berpengaruh pada analisis historis
             (kota domisili, segmen customer, kategori produk, harga)

SEBELUM:  sk=101, id=42, city=Jakarta, valid_from=2022-01-01, valid_to=9999-12-31, is_current=T

SETELAH INSERT:
  sk=101, id=42, city=Jakarta,  valid_from=2022-01-01, valid_to=2024-05-31, is_current=F
  sk=102, id=42, city=Surabaya, valid_from=2024-06-01, valid_to=9999-12-31, is_current=T

fact_sales lama → JOIN ke sk=101 → city=Jakarta (correct!) ✓
fact_sales baru → JOIN ke sk=102 → city=Surabaya ✓
```

```sql
-- SCD Type 2: Full implementation
CREATE TABLE dim_customer (
    customer_sk  BIGSERIAL PRIMARY KEY,
    customer_id  VARCHAR(50) NOT NULL,
    full_name    VARCHAR(200),
    city         VARCHAR(100),
    segment      VARCHAR(50),
    -- SCD Type 2 tracking columns
    valid_from   DATE NOT NULL DEFAULT CURRENT_DATE,
    valid_to     DATE NOT NULL DEFAULT '9999-12-31',
    is_current   BOOLEAN NOT NULL DEFAULT TRUE,
    -- Checksum untuk detect perubahan (optional tapi sangat berguna)
    row_hash     VARCHAR(64),
    -- Audit
    created_at   TIMESTAMPTZ DEFAULT NOW(),
    updated_at   TIMESTAMPTZ DEFAULT NOW()
);

-- Unique constraint: hanya satu current row per customer_id
CREATE UNIQUE INDEX uq_dim_customer_current ON dim_customer (customer_id)
    WHERE is_current = TRUE;

-- Procedure SCD Type 2 upsert
CREATE OR REPLACE PROCEDURE upsert_customer_scd2(
    p_customer_id  VARCHAR,
    p_full_name    VARCHAR,
    p_city         VARCHAR,
    p_segment      VARCHAR,
    p_change_date  DATE DEFAULT CURRENT_DATE
) AS $$
DECLARE
    v_existing_hash VARCHAR(64);
    v_new_hash      VARCHAR(64);
    v_existing_sk   BIGINT;
BEGIN
    -- Hash kolom yang di-track untuk SCD2
    v_new_hash := MD5(COALESCE(p_full_name,'') || '|' || COALESCE(p_city,'') || '|' || COALESCE(p_segment,''));

    SELECT customer_sk, row_hash INTO v_existing_sk, v_existing_hash
    FROM dim_customer
    WHERE customer_id = p_customer_id AND is_current = TRUE;

    IF NOT FOUND THEN
        -- Customer baru: INSERT pertama kali
        INSERT INTO dim_customer (customer_id, full_name, city, segment, valid_from, valid_to, is_current, row_hash)
        VALUES (p_customer_id, p_full_name, p_city, p_segment, p_change_date, '9999-12-31', TRUE, v_new_hash);

    ELSIF v_existing_hash != v_new_hash THEN
        -- Ada perubahan: close baris lama, insert baris baru
        UPDATE dim_customer
        SET valid_to   = p_change_date - 1,
            is_current = FALSE,
            updated_at = NOW()
        WHERE customer_sk = v_existing_sk;

        INSERT INTO dim_customer (customer_id, full_name, city, segment, valid_from, valid_to, is_current, row_hash)
        VALUES (p_customer_id, p_full_name, p_city, p_segment, p_change_date, '9999-12-31', TRUE, v_new_hash);
    END IF;
    -- Else: tidak ada perubahan, tidak melakukan apa-apa
END;
$$ LANGUAGE plpgsql;

-- Penggunaan: point-in-time query
-- "Di segmen mana customer 42 pada saat pembelian bulan Maret 2023?"
SELECT fs.*, c.city, c.segment
FROM fact_sales fs
JOIN dim_customer c ON c.customer_sk = fs.customer_sk
-- Tidak perlu filter waktu! customer_sk sudah merujuk ke versi yang benar
WHERE fs.date_sk BETWEEN 20230301 AND 20230331
  AND c.customer_id = '42';
```

#### SCD Type 3 — Add New Column (Limited History)

```
Tambah kolom baru untuk simpan nilai SEBELUMNYA.
Hanya track SATU perubahan terakhir.
Kapan pakai: Butuh compare "before vs after" satu perubahan spesifik
             Contoh: reorganisasi sales territory — track lama vs baru

SEBELUM:  customer_sk=101, city=Jakarta, prev_city=NULL
SETELAH:  customer_sk=101, city=Surabaya, prev_city=Jakarta

❌ Hanya simpan 1 histori (tidak bisa track 3+ perubahan)
❌ Query "di mana 2 tahun lalu?" tidak bisa dijawab jika ada >1 perubahan
✅ Mudah query compare: WHERE city != prev_city
```

```sql
-- SCD Type 3: kolom prev_ untuk track satu level history
ALTER TABLE dim_customer
    ADD COLUMN prev_city    VARCHAR(100),
    ADD COLUMN prev_segment VARCHAR(50),
    ADD COLUMN changed_at   DATE;

-- Update dengan shift: current → prev, baru → current
UPDATE dim_customer
SET
    prev_city    = city,
    prev_segment = segment,
    city         = 'Surabaya',
    segment      = 'Premium',
    changed_at   = CURRENT_DATE
WHERE customer_id = '42' AND is_current = TRUE;

-- Query: berapa customer yang pindah segment dalam 6 bulan?
SELECT
    segment      AS current_segment,
    prev_segment AS previous_segment,
    COUNT(*)     AS customer_count
FROM dim_customer
WHERE prev_segment IS NOT NULL
  AND prev_segment != segment
  AND changed_at >= CURRENT_DATE - 180
GROUP BY segment, prev_segment
ORDER BY customer_count DESC;
```

#### SCD Type 4 — History Table

```
Pisahkan current state dan history ke DUA tabel berbeda.
Kapan pakai: Dimensi yang sangat sering berubah (> harian)
             Butuh query current state yang sangat cepat
             History di tabel terpisah untuk query historis

dim_customer         (current state — query cepat)
dim_customer_history (full history — query lebih lambat tapi lengkap)
```

```sql
-- SCD Type 4: current + history table
CREATE TABLE dim_customer_current (
    customer_sk BIGSERIAL PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL UNIQUE,   -- no SCD fields needed
    full_name   VARCHAR(200),
    city        VARCHAR(100),
    segment     VARCHAR(50),
    updated_at  TIMESTAMPTZ DEFAULT NOW()
);

CREATE TABLE dim_customer_history (
    history_sk  BIGSERIAL PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    full_name   VARCHAR(200),
    city        VARCHAR(100),
    segment     VARCHAR(50),
    valid_from  DATE NOT NULL,
    valid_to    DATE NOT NULL DEFAULT '9999-12-31',
    changed_by  VARCHAR(100),
    created_at  TIMESTAMPTZ DEFAULT NOW()
);

-- Update: mirror ke history, update current
CREATE OR REPLACE FUNCTION update_customer_with_history()
RETURNS TRIGGER AS $$
BEGIN
    -- Arsipkan ke history sebelum update
    INSERT INTO dim_customer_history (customer_id, full_name, city, segment, valid_from, valid_to)
    SELECT OLD.customer_id, OLD.full_name, OLD.city, OLD.segment,
           CURRENT_DATE - 1, CURRENT_DATE - 1;  -- close kemarin
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_customer_history
    BEFORE UPDATE ON dim_customer_current
    FOR EACH ROW WHEN (OLD.city IS DISTINCT FROM NEW.city OR OLD.segment IS DISTINCT FROM NEW.segment)
    EXECUTE FUNCTION update_customer_with_history();
```

#### SCD Type 6 — Hybrid (1 + 2 + 3)

```
Kombinasi Type 1 + 2 + 3 dalam satu tabel:
  - Kolom current_ : nilai terbaru (Type 1 — selalu di-update)
  - SCD Type 2    : row baru per perubahan (full history)
  - Kolom original_: nilai pertama (Type 3 — tidak pernah berubah)

Manfaat: Dari satu JOIN, bisa tahu nilai SEKARANG dan nilai SAAT TRANSAKSI

CONTOH:
  Row 1 (lama):
    customer_sk=101, city=Jakarta, current_city=Surabaya, original_city=Jakarta, is_current=F
  Row 2 (baru):
    customer_sk=102, city=Surabaya, current_city=Surabaya, original_city=Jakarta, is_current=T

  Query JOIN ke sk=101 (dari fact tabel lama):
    → city=Jakarta (nilai saat transaksi) ✓
    → current_city=Surabaya (nilai terbaru) ✓
    → original_city=Jakarta (nilai pertama, tidak berubah) ✓
```

```sql
CREATE TABLE dim_customer_scd6 (
    customer_sk    BIGSERIAL PRIMARY KEY,
    customer_id    VARCHAR(50) NOT NULL,
    -- SCD Type 2: nilai SAAT berlaku (historical context)
    city           VARCHAR(100),
    segment        VARCHAR(50),
    -- SCD Type 3 / Type 1: nilai TERBARU (untuk cross-historical comparison)
    current_city   VARCHAR(100),
    current_segment VARCHAR(50),
    -- SCD Type 3: nilai PERTAMA (baseline)
    original_city  VARCHAR(100),
    original_segment VARCHAR(50),
    -- SCD Type 2 tracking
    valid_from     DATE NOT NULL,
    valid_to       DATE NOT NULL DEFAULT '9999-12-31',
    is_current     BOOLEAN NOT NULL DEFAULT TRUE
);

-- Query SCD6: berapa revenue dari customer Jakarta (nilai asli) yang kini di Surabaya?
SELECT
    c.original_city,
    c.current_city,
    SUM(fs.revenue) AS total_revenue
FROM fact_sales fs
JOIN dim_customer_scd6 c ON c.customer_sk = fs.customer_sk
WHERE c.original_city = 'Jakarta'
  AND c.current_city  = 'Surabaya'   -- sekarang di Surabaya
GROUP BY c.original_city, c.current_city;
```

| SCD Type | History | Storage | Complexity | Kapan Pakai |
|---|---|---|---|---|
| **Type 1** | Tidak | Paling hemat | Rendah | Koreksi data, atribut tidak penting historis |
| **Type 2** | Penuh | Bertambah setiap perubahan | Sedang | Default untuk atribut analitis penting |
| **Type 3** | 1 perubahan | Kolom tambahan | Rendah | Reorganisasi satu kali yang perlu di-compare |
| **Type 4** | Penuh (tabel terpisah) | Dua tabel | Sedang | Dimensi berubah sangat sering |
| **Type 6** | Penuh + current + original | Paling besar | Tinggi | Butuh semua konteks sekaligus |

---

### 4.2 Conformed Dimension

```
CONFORMED DIMENSION = Dimension yang IDENTIK atau kompatibel di beberapa fact table.
Memungkinkan analisis lintas fact table (cross-subject area drill-through).

Tanpa conformed dimension:
  fact_sales.dim_customer → customer hanya dari sales system
  fact_support.dim_customer → customer hanya dari CRM
  → Tidak bisa join: "revenue vs support tickets per customer"

Dengan conformed dimension:
  fact_sales.customer_sk    ─┐
  fact_support.customer_sk  ─┤──→ dim_customer (SAMA, conformed)
  fact_orders.customer_sk   ─┘
  → Bisa join: full customer 360° view
```

```sql
-- dim_date adalah conformed dimension paling universal
-- Digunakan di SEMUA fact table untuk enable cross-fact date analysis

-- Conformed customer dimension: dipakai di sales, support, orders
CREATE TABLE dim_customer (
    customer_sk  BIGSERIAL PRIMARY KEY,
    customer_id  VARCHAR(50) NOT NULL,
    full_name    VARCHAR(200),
    city         VARCHAR(100),
    segment      VARCHAR(50),
    is_current   BOOLEAN DEFAULT TRUE
);

-- fact_sales menggunakan dim_customer
-- fact_support_tickets juga menggunakan dim_customer yang SAMA
CREATE TABLE fact_support_tickets (
    ticket_sk      BIGSERIAL PRIMARY KEY,
    date_sk        INT REFERENCES dim_date (date_sk),
    customer_sk    BIGINT REFERENCES dim_customer (customer_sk),  -- CONFORMED!
    product_sk     BIGINT REFERENCES dim_product (product_sk),    -- CONFORMED!
    ticket_id      VARCHAR(100),
    resolution_hours NUMERIC(10,2),
    csat_score     SMALLINT,
    is_resolved    BOOLEAN
);

-- Cross-fact query menggunakan conformed dimensions
-- "Customer dengan revenue tinggi tapi juga banyak komplain (support tickets)"
SELECT
    c.full_name,
    c.segment,
    SUM(fs.revenue)              AS total_revenue,
    COUNT(DISTINCT ft.ticket_sk) AS support_tickets,
    AVG(ft.csat_score)           AS avg_csat
FROM dim_customer c
JOIN fact_sales          fs ON fs.customer_sk = c.customer_sk
JOIN fact_support_tickets ft ON ft.customer_sk = c.customer_sk
JOIN dim_date             d  ON d.date_sk = fs.date_sk
WHERE c.is_current = TRUE
  AND d.year = 2024
GROUP BY c.full_name, c.segment
HAVING SUM(fs.revenue) > 1000000    -- revenue > 1M
   AND COUNT(DISTINCT ft.ticket_sk) > 5  -- lebih dari 5 tiket
ORDER BY total_revenue DESC;
```

---

### 4.3 Junk Dimension

```
JUNK DIMENSION = Gabungan dari beberapa atribut LOW-CARDINALITY (sedikit nilai unik)
yang tidak cukup besar untuk punya dimension table sendiri.

Daripada:
  fact_sales dengan 5–10 kolom flag:
    is_gift_wrap, is_express_delivery, payment_method, order_channel, promo_type
    → Membengkakkan fact table dengan banyak kolom

Lebih baik:
  Buat dim_order_attributes (junk dimension):
    Setiap kombinasi nilai unik = satu row
    fact_sales hanya punya 1 FK ke dim_order_attributes

KEUNTUNGAN:
  Kurangi lebar fact table (lebih sedikit kolom)
  Semua low-cardinality flags terorganisir di satu tempat
  Mudah filter: WHERE oa.is_gift_wrap = TRUE
```

```sql
-- Tanpa junk dimension: fact table "gemuk"
CREATE TABLE fact_sales_fat (
    sale_sk          BIGSERIAL PRIMARY KEY,
    date_sk          INT,
    customer_sk      BIGINT,
    product_sk       BIGINT,
    -- Banyak flag langsung di fact table ← TIDAK IDEAL
    order_channel    VARCHAR(20),    -- Online, Store, Mobile
    payment_method   VARCHAR(20),    -- Credit, Debit, COD, Wallet
    is_gift_wrap     BOOLEAN,
    is_express       BOOLEAN,
    is_promo_applied BOOLEAN,
    promo_type       VARCHAR(20),    -- Discount, Voucher, Bundle
    -- Measures
    revenue          NUMERIC(15,4)
);

-- Dengan junk dimension: fact table lebih ramping
CREATE TABLE dim_order_attributes (
    order_attr_sk    BIGSERIAL PRIMARY KEY,
    order_channel    VARCHAR(20) NOT NULL,    -- Online, Store, Mobile
    payment_method   VARCHAR(20) NOT NULL,    -- Credit, Debit, COD, Wallet
    is_gift_wrap     BOOLEAN NOT NULL,
    is_express       BOOLEAN NOT NULL,
    is_promo_applied BOOLEAN NOT NULL,
    promo_type       VARCHAR(20)              -- NULL jika bukan promo
);

-- Pre-populate semua kombinasi yang mungkin (cardinality: 3×4×2×2×2×4 = 384 rows max)
-- Atau insert-on-demand saat ETL menemukan kombinasi baru
INSERT INTO dim_order_attributes (order_channel, payment_method, is_gift_wrap, is_express, is_promo_applied, promo_type)
SELECT DISTINCT order_channel, payment_method, is_gift_wrap, is_express, is_promo_applied, promo_type
FROM staging.orders
ON CONFLICT DO NOTHING;

CREATE TABLE fact_sales_clean (
    sale_sk        BIGSERIAL PRIMARY KEY,
    date_sk        INT,
    customer_sk    BIGINT,
    product_sk     BIGINT,
    order_attr_sk  BIGINT REFERENCES dim_order_attributes (order_attr_sk),  -- 1 FK saja
    revenue        NUMERIC(15,4)
);
```

---

### 4.4 Role-Playing Dimension

```
ROLE-PLAYING DIMENSION = Satu dimension table yang digunakan BEBERAPA KALI
dalam satu fact table, tapi dengan PERAN (role) yang berbeda.

Paling umum: dim_date dipakai untuk multiple date columns dalam satu fact table.

CONTOH: fact_order_lifecycle
  order_date_sk     → "kapan order dibuat"     → JOIN ke dim_date as order_date
  ship_date_sk      → "kapan order dikirim"    → JOIN ke dim_date as ship_date
  delivery_date_sk  → "kapan order diterima"   → JOIN ke dim_date as delivery_date

Hanya SATU tabel dim_date, tapi dipakai dengan 3 alias (role) berbeda.
```

```sql
-- fact_orders dengan role-playing date dimension
CREATE TABLE fact_orders (
    order_sk         BIGSERIAL PRIMARY KEY,
    order_date_sk    INT REFERENCES dim_date (date_sk),    -- role: order date
    ship_date_sk     INT REFERENCES dim_date (date_sk),    -- role: ship date
    delivery_date_sk INT REFERENCES dim_date (date_sk),    -- role: delivery date
    customer_sk      BIGINT,
    -- Measures
    order_value      NUMERIC(15,4),
    shipping_cost    NUMERIC(15,4)
);

-- Query dengan role-playing dimension: multi-alias JOIN
SELECT
    ord.year            AS order_year,
    ord.month_name      AS order_month,
    ship.month_name     AS ship_month,
    ROUND(AVG(EXTRACT(DAY FROM (dlv.date_actual - ord.date_actual))), 1) AS avg_days_to_delivery,
    COUNT(*)            AS order_count
FROM fact_orders fo
JOIN dim_date ord ON ord.date_sk = fo.order_date_sk       -- role: order date
JOIN dim_date ship ON ship.date_sk = fo.ship_date_sk      -- role: ship date
JOIN dim_date dlv ON dlv.date_sk = fo.delivery_date_sk    -- role: delivery date
WHERE ord.year = 2024
GROUP BY ord.year, ord.month_name, ord.month_num, ship.month_name
ORDER BY ord.month_num;

-- Contoh lain: dim_employee sebagai role-playing dimension
CREATE TABLE fact_support_tickets (
    ticket_sk       BIGSERIAL PRIMARY KEY,
    date_sk         INT,
    customer_sk     BIGINT,
    assigned_emp_sk BIGINT REFERENCES dim_employee (emp_sk),  -- role: assigned agent
    resolved_emp_sk BIGINT REFERENCES dim_employee (emp_sk),  -- role: resolver
    escalated_to_sk BIGINT REFERENCES dim_employee (emp_sk),  -- role: escalation manager
    resolution_hours NUMERIC(10,2)
);
```

---

### 4.5 Date & Time Dimension — Best Practices

#### Date Dimension

```sql
-- Date dimension lengkap untuk DWH production
CREATE TABLE dim_date (
    date_sk          INT PRIMARY KEY,        -- YYYYMMDD — mudah dibaca & debug
    date_actual      DATE NOT NULL UNIQUE,
    -- Day attributes
    day_of_week      SMALLINT NOT NULL,       -- 1=Mon, 7=Sun (ISO)
    day_name         CHAR(9) NOT NULL,        -- Monday, Tuesday, ...
    day_abbrev       CHAR(3) NOT NULL,        -- Mon, Tue, ...
    day_of_month     SMALLINT NOT NULL,
    day_of_year      SMALLINT NOT NULL,
    -- Week attributes
    week_of_year     SMALLINT NOT NULL,
    week_start_date  DATE NOT NULL,           -- Senin di awal minggu ini
    -- Month attributes
    month_num        SMALLINT NOT NULL,
    month_name       CHAR(9) NOT NULL,
    month_abbrev     CHAR(3) NOT NULL,
    month_start_date DATE NOT NULL,           -- tanggal 1 bulan ini
    month_end_date   DATE NOT NULL,           -- tanggal terakhir bulan ini
    -- Quarter attributes
    quarter          SMALLINT NOT NULL,
    quarter_name     CHAR(2) NOT NULL,        -- Q1, Q2, Q3, Q4
    quarter_start_date DATE NOT NULL,
    -- Year attributes
    year             SMALLINT NOT NULL,
    year_start_date  DATE NOT NULL,
    year_end_date    DATE NOT NULL,
    -- Fiscal calendar (sesuaikan dengan fiscal year perusahaan)
    fiscal_year      SMALLINT NOT NULL,       -- misal: FY2024 = Apr2023 - Mar2024
    fiscal_quarter   SMALLINT NOT NULL,
    fiscal_month     SMALLINT NOT NULL,
    fiscal_week      SMALLINT NOT NULL,
    -- Boolean flags
    is_weekend       BOOLEAN NOT NULL,
    is_weekday       BOOLEAN NOT NULL GENERATED ALWAYS AS (NOT is_weekend) STORED,
    is_holiday       BOOLEAN NOT NULL DEFAULT FALSE,
    holiday_name     VARCHAR(100),
    is_business_day  BOOLEAN GENERATED ALWAYS AS (NOT is_weekend AND NOT is_holiday) STORED,
    -- Relative date flags (update harian via scheduled job)
    is_today         BOOLEAN DEFAULT FALSE,
    is_current_week  BOOLEAN DEFAULT FALSE,
    is_current_month BOOLEAN DEFAULT FALSE,
    is_current_quarter BOOLEAN DEFAULT FALSE,
    is_current_year  BOOLEAN DEFAULT FALSE
);

-- Populate dim_date (10 tahun)
INSERT INTO dim_date (
    date_sk, date_actual, day_of_week, day_name, day_abbrev,
    day_of_month, day_of_year, week_of_year, week_start_date,
    month_num, month_name, month_abbrev, month_start_date, month_end_date,
    quarter, quarter_name, quarter_start_date,
    year, year_start_date, year_end_date,
    fiscal_year, fiscal_quarter, fiscal_month, fiscal_week,
    is_weekend, is_holiday
)
SELECT
    TO_CHAR(d, 'YYYYMMDD')::INT,
    d::DATE,
    EXTRACT(ISODOW FROM d)::SMALLINT,
    TRIM(TO_CHAR(d, 'Day')),
    TRIM(TO_CHAR(d, 'Dy')),
    EXTRACT(DAY FROM d)::SMALLINT,
    EXTRACT(DOY FROM d)::SMALLINT,
    EXTRACT(WEEK FROM d)::SMALLINT,
    (d - (EXTRACT(ISODOW FROM d)::INT - 1) * INTERVAL '1 day')::DATE,
    EXTRACT(MONTH FROM d)::SMALLINT,
    TRIM(TO_CHAR(d, 'Month')),
    TRIM(TO_CHAR(d, 'Mon')),
    DATE_TRUNC('month', d)::DATE,
    (DATE_TRUNC('month', d) + INTERVAL '1 month - 1 day')::DATE,
    EXTRACT(QUARTER FROM d)::SMALLINT,
    'Q' || EXTRACT(QUARTER FROM d)::TEXT,
    DATE_TRUNC('quarter', d)::DATE,
    EXTRACT(YEAR FROM d)::SMALLINT,
    DATE_TRUNC('year', d)::DATE,
    (DATE_TRUNC('year', d) + INTERVAL '1 year - 1 day')::DATE,
    -- Fiscal year: April–March (sesuaikan)
    CASE WHEN EXTRACT(MONTH FROM d) >= 4
         THEN EXTRACT(YEAR FROM d)::SMALLINT
         ELSE (EXTRACT(YEAR FROM d) - 1)::SMALLINT
    END,
    CASE WHEN EXTRACT(MONTH FROM d) IN (4,5,6)   THEN 1
         WHEN EXTRACT(MONTH FROM d) IN (7,8,9)   THEN 2
         WHEN EXTRACT(MONTH FROM d) IN (10,11,12) THEN 3
         ELSE 4
    END::SMALLINT,
    CASE WHEN EXTRACT(MONTH FROM d) >= 4
         THEN (EXTRACT(MONTH FROM d) - 3)::SMALLINT
         ELSE (EXTRACT(MONTH FROM d) + 9)::SMALLINT
    END,
    -- Fiscal week (simplified)
    EXTRACT(WEEK FROM d)::SMALLINT,
    EXTRACT(ISODOW FROM d) IN (6, 7),
    FALSE
FROM generate_series('2020-01-01'::DATE, '2030-12-31'::DATE, '1 day') d;
```

#### Time Dimension (Opsional)

```sql
-- dim_time: berguna jika butuh analisis per jam/menit
-- Hanya perlu jika grain fact table mencapai level waktu
CREATE TABLE dim_time (
    time_sk     INT PRIMARY KEY,       -- HHMM format: 0000–2359
    time_actual TIME NOT NULL,
    hour        SMALLINT NOT NULL,
    minute      SMALLINT NOT NULL,
    hour_label  VARCHAR(10),           -- "09:00", "14:30"
    period      VARCHAR(10),           -- Morning, Afternoon, Evening, Night
    is_business_hours BOOLEAN NOT NULL -- 08:00–17:00 weekdays
);

INSERT INTO dim_time (time_sk, time_actual, hour, minute, hour_label, period, is_business_hours)
SELECT
    (EXTRACT(HOUR FROM t) * 100 + EXTRACT(MINUTE FROM t))::INT,
    t::TIME,
    EXTRACT(HOUR FROM t)::SMALLINT,
    EXTRACT(MINUTE FROM t)::SMALLINT,
    TO_CHAR(t, 'HH24:MI'),
    CASE
        WHEN EXTRACT(HOUR FROM t) BETWEEN 5  AND 11 THEN 'Morning'
        WHEN EXTRACT(HOUR FROM t) BETWEEN 12 AND 16 THEN 'Afternoon'
        WHEN EXTRACT(HOUR FROM t) BETWEEN 17 AND 20 THEN 'Evening'
        ELSE 'Night'
    END,
    EXTRACT(HOUR FROM t) BETWEEN 8 AND 16
FROM generate_series('00:00'::TIME, '23:59'::TIME, '1 minute') t;

-- Penggunaan: junction antara date dan time
CREATE TABLE fact_transactions (
    tx_sk       BIGSERIAL PRIMARY KEY,
    date_sk     INT REFERENCES dim_date (date_sk),
    time_sk     INT REFERENCES dim_time (time_sk),   -- opsional
    customer_sk BIGINT,
    amount      NUMERIC(15,4)
);
```

---

## 5. Medallion Architecture

### 5.1 Overview

Medallion Architecture (Bronze-Silver-Gold) adalah pola organisasi data di dalam Data Lake / Lakehouse yang memisahkan data berdasarkan **tingkat kesiapan** (readiness) dan **kualitas** data.

```
SOURCE SYSTEMS
     │ CDC, batch export, API, files
     ▼
┌─────────────────────────────────────────────────────┐
│  BRONZE LAYER  (Raw Zone)                           │
│  • Data asli dari source, tidak diubah              │
│  • Append-only, immutable                           │
│  • Semua jenis data: structured, semi-structured    │
│  • Retention: lama (audit trail, reprocessing)      │
└──────────────────────┬──────────────────────────────┘
                       │ Cleaning, deduplication, standardization
                       ▼
┌─────────────────────────────────────────────────────┐
│  SILVER LAYER  (Cleaned Zone)                       │
│  • Data bersih, ter-validasi                        │
│  • Schema enforced, null handled                    │
│  • Deduplicated, type cast, join enrichment         │
│  • Untuk: data science, operational analytics       │
└──────────────────────┬──────────────────────────────┘
                       │ Business logic, aggregation, joins
                       ▼
┌─────────────────────────────────────────────────────┐
│  GOLD LAYER  (Business/Curated Zone)                │
│  • Business-ready: fact tables, dimension tables    │
│  • Pre-aggregated metrics, KPI tables               │
│  • Untuk: BI tools, eksekutif dashboard, API        │
│  • Performance-optimized (indexes, partitions)      │
└─────────────────────────────────────────────────────┘
                       │
                  BI Tools, ML Models, APIs
```

---

### 5.2 Bronze Layer — Raw Data

```
Prinsip Bronze Layer:
  ✅ SIMPAN SEMUA — jangan filter, jangan transform apapun
  ✅ Append-only — tidak ada UPDATE/DELETE (immutable)
  ✅ Sertakan metadata: kapan di-ingest, dari mana, versi berapa
  ✅ Simpan format asli: JSON kolom, CSV as-is, binary as base64
  ❌ Jangan konversi tipe data di sini
  ❌ Jangan validasi business rules di sini
  ❌ Jangan deduplikasi di sini
```

```sql
-- Bronze: tabel raw untuk order data dari OLTP CDC
CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE bronze.orders_raw (
    -- Metadata ingest
    ingest_id       BIGSERIAL PRIMARY KEY,
    ingest_timestamp TIMESTAMPTZ DEFAULT NOW(),
    source_system   VARCHAR(100) NOT NULL DEFAULT 'orders_oltp',
    source_table    VARCHAR(100),
    batch_id        UUID DEFAULT gen_random_uuid(),
    -- CDC metadata (dari Debezium)
    cdc_op          CHAR(1),            -- c=insert, u=update, d=delete, r=snapshot
    cdc_ts_ms       BIGINT,             -- timestamp dari source WAL
    -- Raw data: simpan sebagai JSONB (tidak parse, tidak validasi)
    raw_payload     JSONB NOT NULL,
    -- Optional: kolom-kolom utama di-extract untuk partitioning & filtering
    order_id        VARCHAR(100) GENERATED ALWAYS AS (raw_payload->>'id') STORED,
    event_date      DATE GENERATED ALWAYS AS ((raw_payload->>'created_at')::DATE) STORED
) PARTITION BY RANGE (event_date);

-- Partisi per bulan untuk query & retention management
CREATE TABLE bronze.orders_raw_2024_06
    PARTITION OF bronze.orders_raw
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01');

CREATE TABLE bronze.orders_raw_2024_07
    PARTITION OF bronze.orders_raw
    FOR VALUES FROM ('2024-07-01') TO ('2024-08-01');

-- Index minimal di bronze (hanya untuk pipeline lookup, bukan analytics)
CREATE INDEX idx_bronze_orders_order_id ON bronze.orders_raw (order_id);
CREATE INDEX idx_bronze_orders_batch    ON bronze.orders_raw (batch_id);

-- Contoh raw data di bronze
-- {"id": "98765", "customer_id": "42", "status": "paid",
--  "total": "150000.00", "created_at": "2024-06-01T09:15:32Z",
--  "items": [{"product_id": "SKU-001", "qty": 2, "price": "75000.00"}]}
```

---

### 5.3 Silver Layer — Cleaned & Validated

```
Prinsip Silver Layer:
  ✅ Schema enforcement: kolom dengan tipe data yang tepat
  ✅ Validasi: NOT NULL, range check, referential integrity
  ✅ Standardisasi: format tanggal, casing string, kode negara
  ✅ Deduplication: hapus duplikat dari at-least-once delivery
  ✅ Enrichment ringan: join ke reference data
  ❌ Jangan pre-aggregate di sini — tetap granular
  ❌ Jangan terapkan business rules kompleks di sini
```

```sql
-- Silver: tabel cleaned untuk orders
CREATE SCHEMA IF NOT EXISTS silver;

CREATE TABLE silver.orders (
    order_sk         BIGSERIAL PRIMARY KEY,
    -- Natural keys dari source
    order_id         VARCHAR(100) NOT NULL UNIQUE,   -- deduplicated!
    customer_id      VARCHAR(50) NOT NULL,
    -- Tipe data di-cast dan divalidasi
    status           VARCHAR(50) NOT NULL
                        CHECK (status IN ('pending','paid','shipped','delivered','cancelled')),
    order_date       DATE NOT NULL,
    order_datetime   TIMESTAMPTZ NOT NULL,
    total_amount     NUMERIC(15,4) NOT NULL CHECK (total_amount >= 0),
    currency         CHAR(3) NOT NULL DEFAULT 'IDR',
    -- Standardisasi
    country_code     CHAR(2) NOT NULL DEFAULT 'ID',
    -- Silver audit columns
    source_system    VARCHAR(100) NOT NULL,
    bronze_ingest_id BIGINT,                          -- FK ke bronze untuk lineage
    is_valid         BOOLEAN NOT NULL DEFAULT TRUE,
    validation_errors JSONB,                          -- simpan error jika ada
    loaded_at        TIMESTAMPTZ DEFAULT NOW(),
    updated_at       TIMESTAMPTZ DEFAULT NOW()
);

-- ETL Bronze → Silver: cleaning & validation
INSERT INTO silver.orders (
    order_id, customer_id, status, order_date, order_datetime,
    total_amount, currency, source_system, bronze_ingest_id, is_valid, validation_errors
)
SELECT
    raw_payload->>'id'                              AS order_id,
    raw_payload->>'customer_id'                     AS customer_id,
    LOWER(raw_payload->>'status')                   AS status,
    (raw_payload->>'created_at')::DATE              AS order_date,
    (raw_payload->>'created_at')::TIMESTAMPTZ       AS order_datetime,
    (raw_payload->>'total')::NUMERIC                AS total_amount,
    COALESCE(raw_payload->>'currency', 'IDR')       AS currency,
    source_system,
    ingest_id,
    -- Validasi inline
    (raw_payload->>'id') IS NOT NULL
        AND (raw_payload->>'total')::NUMERIC >= 0
        AND (raw_payload->>'status') IN ('pending','paid','shipped','delivered','cancelled')
                                                     AS is_valid,
    -- Kumpulkan semua error ke JSONB
    CASE WHEN (raw_payload->>'id') IS NULL THEN jsonb_build_object('missing_order_id', TRUE)
         ELSE '{}'::JSONB
    END || CASE WHEN (raw_payload->>'total')::NUMERIC < 0 THEN jsonb_build_object('negative_total', TRUE)
                ELSE '{}'::JSONB
           END                                       AS validation_errors
FROM bronze.orders_raw
WHERE ingest_timestamp > (SELECT MAX(bronze_ingest_id) FROM silver.orders)
  AND cdc_op != 'd'    -- skip delete events (handle di silver dengan status flag)
ON CONFLICT (order_id) DO UPDATE SET
    status     = EXCLUDED.status,
    updated_at = NOW()
WHERE silver.orders.status != EXCLUDED.status;   -- hanya update jika status berubah
```

---

### 5.4 Gold Layer — Aggregated & Business-Ready

```
Prinsip Gold Layer:
  ✅ Desain untuk KONSUMSI (BI tools, analyst, API)
  ✅ Star/Snowflake schema — optimized untuk query analitik
  ✅ Pre-aggregated: summary tables untuk query common
  ✅ Performance-tuned: proper indexes, partitions, CLUSTER
  ✅ Business logic diterapkan di sini: metrics, KPIs
  ✅ Data quality terjamin (sudah melewati silver)
  ✅ Naming yang ramah bisnis: "revenue" bukan "rev_amt_net_usd"
```

```sql
-- Gold: schema warehouse
CREATE SCHEMA IF NOT EXISTS gold;

-- Gold dimension table (dari silver + SCD2 handling)
CREATE TABLE gold.dim_customer (
    customer_sk  BIGSERIAL PRIMARY KEY,
    customer_id  VARCHAR(50) NOT NULL,
    full_name    VARCHAR(200),
    city         VARCHAR(100),
    segment      VARCHAR(50),
    valid_from   DATE NOT NULL,
    valid_to     DATE NOT NULL DEFAULT '9999-12-31',
    is_current   BOOLEAN DEFAULT TRUE
);

-- Gold fact table (dari silver data)
CREATE TABLE gold.fact_sales (
    sale_sk         BIGSERIAL PRIMARY KEY,
    date_sk         INT NOT NULL REFERENCES gold.dim_date (date_sk),
    customer_sk     BIGINT NOT NULL,
    product_sk      BIGINT NOT NULL,
    order_id        VARCHAR(100),
    quantity        INT NOT NULL,
    unit_price      NUMERIC(15,4) NOT NULL,
    revenue         NUMERIC(15,4) NOT NULL,
    cogs            NUMERIC(15,4),
    gross_profit    NUMERIC(15,4)
) PARTITION BY RANGE (date_sk);

-- Pre-aggregated summary table (Gold materialized view)
CREATE MATERIALIZED VIEW gold.mv_daily_sales_summary AS
SELECT
    d.date_actual,
    d.year,
    d.month_num,
    d.month_name,
    d.quarter,
    p.category_name,
    p.brand_name,
    st.region,
    -- Aggregated measures
    COUNT(DISTINCT fs.order_id)   AS order_count,
    SUM(fs.quantity)              AS total_units,
    SUM(fs.revenue)               AS total_revenue,
    SUM(fs.gross_profit)          AS total_gross_profit,
    COUNT(DISTINCT fs.customer_sk) AS unique_customers,
    AVG(fs.revenue)               AS avg_order_value
FROM gold.fact_sales fs
JOIN gold.dim_date    d  ON d.date_sk    = fs.date_sk
JOIN gold.dim_product p  ON p.product_sk = fs.product_sk
JOIN gold.dim_store   st ON st.store_sk  = fs.store_sk
GROUP BY d.date_actual, d.year, d.month_num, d.month_name, d.quarter,
         p.category_name, p.brand_name, st.region
WITH DATA;

CREATE UNIQUE INDEX ON gold.mv_daily_sales_summary (date_actual, category_name, brand_name, region);
CREATE INDEX ON gold.mv_daily_sales_summary (year, month_num);

-- Refresh MV setiap hari (via pg_cron atau external scheduler)
-- SELECT cron.schedule('refresh-daily-summary', '0 2 * * *',
--   'REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_daily_sales_summary');
```

---

### 5.5 Data Flow Antar Layer

```sql
-- Pipeline orchestration: Bronze → Silver → Gold
-- Bisa dijalankan via dbt, Airflow, atau script SQL

-- Step 1: Ingest ke Bronze (dari Kafka consumer, Debezium, atau file import)
INSERT INTO bronze.orders_raw (source_system, source_table, cdc_op, raw_payload)
SELECT 'orders_oltp', 'orders', 'c', row_to_json(s)::JSONB
FROM staging.orders_staging s  -- staging = temporary buffer dari source
ON CONFLICT DO NOTHING;

-- Step 2: Bronze → Silver (cleaning & validation)
WITH new_bronze AS (
    SELECT * FROM bronze.orders_raw
    WHERE ingest_timestamp > COALESCE(
        (SELECT MAX(b.ingest_timestamp) FROM silver.orders so
         JOIN bronze.orders_raw b ON b.ingest_id = so.bronze_ingest_id),
        '1970-01-01'::TIMESTAMPTZ
    )
)
INSERT INTO silver.orders (order_id, customer_id, status, order_date, total_amount, bronze_ingest_id)
SELECT
    raw_payload->>'id',
    raw_payload->>'customer_id',
    raw_payload->>'status',
    (raw_payload->>'created_at')::DATE,
    (raw_payload->>'total')::NUMERIC,
    ingest_id
FROM new_bronze
WHERE raw_payload->>'id' IS NOT NULL
ON CONFLICT (order_id) DO UPDATE SET
    status = EXCLUDED.status, updated_at = NOW();

-- Step 3: Silver → Gold (dimensional modeling + SCD2)
-- Load dim_customer dengan SCD2
CALL gold.upsert_customer_scd2(
    p_customer_id := s.customer_id,
    p_full_name   := s.full_name,
    p_city        := s.city,
    p_segment     := s.segment
) FROM silver.customers s WHERE s.updated_at > CURRENT_DATE;

-- Load fact_sales dari silver
INSERT INTO gold.fact_sales (date_sk, customer_sk, product_sk, order_id, quantity, revenue)
SELECT
    TO_CHAR(so.order_date, 'YYYYMMDD')::INT,
    c.customer_sk,
    p.product_sk,
    so.order_id,
    si.quantity,
    si.line_total
FROM silver.orders so
JOIN silver.order_items si ON si.order_id = so.order_id
JOIN gold.dim_customer   c ON c.customer_id = so.customer_id AND c.is_current
JOIN gold.dim_product    p ON p.product_id  = si.product_id  AND p.is_current
WHERE so.loaded_at > (SELECT MAX(loaded_at) FROM gold.fact_sales)
ON CONFLICT DO NOTHING;

-- Step 4: Refresh aggregated views
REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_daily_sales_summary;
```

---

## 6. Data Modeling Best Practices

### 6.1 Naming Convention

```
PRINSIP UMUM:
  snake_case untuk semua identifier (bukan camelCase atau PascalCase)
  Nama deskriptif dan self-documenting
  Konsisten di seluruh DWH
  Hindari reserved words SQL sebagai nama

SCHEMA NAMING:
  bronze    — raw layer
  silver    — cleaned layer
  gold      — business-ready layer
  staging   — temporary staging area (di-truncate setelah load)
  archive   — data yang dipindahkan dari active tables

TABLE NAMING:
  Prefix     Contoh              Keterangan
  ──────────────────────────────────────────────
  dim_       dim_customer        Dimension table
  fact_      fact_sales          Fact table (transactional)
  fct_snap_  fct_snap_inventory  Snapshot fact table
  fct_acc_   fct_acc_orders      Accumulating snapshot fact
  mv_        mv_daily_summary    Materialized view
  vw_        vw_customer_360     Regular view
  stg_       stg_orders_raw      Staging table
  hist_      hist_dim_customer   History table (Type 4 SCD)

KOLOM NAMING:
  Suffix  Contoh              Keterangan
  ──────────────────────────────────────────────
  _sk     customer_sk         Surrogate key (bigint, PK)
  _id     customer_id         Natural key dari source
  _date   order_date          DATE type
  _at     created_at          TIMESTAMPTZ type (timestamp with tz)
  _ts     event_ts            TIMESTAMP type (tanpa tz)
  _flag   is_active           Boolean flag
  _pct    margin_pct          Percentage (0–100)
  _amt    revenue_amt         Monetary amount
  _cnt    item_cnt            Count/integer
  _num    month_num           Number (sequential)
  _sk (FK) product_sk        Foreign key surrogate

CONSTRAINT NAMING:
  pk_{table}           → pk_fact_sales
  fk_{table}_{column}  → fk_fact_sales_date
  uq_{table}_{column}  → uq_dim_customer_id_current
  ck_{table}_{rule}    → ck_fact_sales_qty_positive
  idx_{table}_{column} → idx_fact_sales_date_sk
```

```sql
-- Contoh DDL mengikuti naming convention
CREATE TABLE gold.fact_sales (
    -- Surrogate key: _sk suffix
    sale_sk         BIGSERIAL,
    -- FK dengan suffix _sk, nama kolom = dimensi yang dirujuk
    date_sk         INT NOT NULL,
    customer_sk     BIGINT NOT NULL,
    product_sk      BIGINT NOT NULL,
    -- Degenerate dimension: _id suffix
    order_id        VARCHAR(100),
    order_item_id   VARCHAR(100),
    -- Measures: deskriptif, dengan unit
    quantity_sold   INT NOT NULL,                    -- 'sold' menjelaskan konteks
    unit_price_idr  NUMERIC(15,4) NOT NULL,          -- _idr = currency
    revenue_idr     NUMERIC(15,4) NOT NULL,
    cogs_idr        NUMERIC(15,4),
    gross_profit_idr NUMERIC(15,4),
    discount_pct    NUMERIC(5,2) DEFAULT 0,          -- _pct = percentage
    -- Audit
    loaded_at       TIMESTAMPTZ DEFAULT NOW(),
    source_system   VARCHAR(100),
    -- Constraints
    CONSTRAINT pk_fact_sales                PRIMARY KEY (sale_sk),
    CONSTRAINT fk_fact_sales_date           FOREIGN KEY (date_sk)     REFERENCES gold.dim_date (date_sk),
    CONSTRAINT fk_fact_sales_customer       FOREIGN KEY (customer_sk) REFERENCES gold.dim_customer (customer_sk),
    CONSTRAINT fk_fact_sales_product        FOREIGN KEY (product_sk)  REFERENCES gold.dim_product (product_sk),
    CONSTRAINT ck_fact_sales_qty_positive   CHECK (quantity_sold > 0),
    CONSTRAINT ck_fact_sales_price_positive CHECK (unit_price_idr >= 0)
);

CREATE INDEX idx_fact_sales_date_sk     ON gold.fact_sales (date_sk);
CREATE INDEX idx_fact_sales_customer_sk ON gold.fact_sales (customer_sk);
CREATE INDEX idx_fact_sales_date_prod   ON gold.fact_sales (date_sk, product_sk);
```

---

### 6.2 Surrogate Key Strategy

```
PILIHAN IMPLEMENTASI SURROGATE KEY:

1. BIGSERIAL / BIGINT GENERATED ALWAYS AS IDENTITY (Recommended)
   ✅ Paling umum, sederhana, performa tinggi
   ✅ AUTO_INCREMENT — tidak perlu manage sequence manual
   ✅ 8 byte = 9.2 quintillion values

2. UUID (uuid_generate_v4 / gen_random_uuid)
   ✅ Globally unique — cocok jika merge dari multiple DWH
   ✅ Tidak expose urutan insert
   ❌ 16 byte vs 8 byte untuk BIGINT → lebih besar
   ❌ Random → index fragmentation di B-tree
   ❌ Tidak sortable secara alami (UUID v4)
   → Pertimbangkan UUID v7 (time-ordered) jika butuh UUID

3. HASH-BASED SURROGATE KEY
   MD5 / SHA1 dari natural key
   Berguna untuk konvergensi across systems atau incremental load check
   ❌ Collision risk (kecil tapi ada)
   ❌ Tidak mutable (sulit handle SCD2)
```

```sql
-- Recommended: BIGINT IDENTITY
CREATE TABLE gold.dim_customer (
    customer_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id VARCHAR(50) NOT NULL,
    ...
);

-- Hash-based SK untuk lookup efficiency (bukan PK utama)
ALTER TABLE bronze.orders_raw
    ADD COLUMN record_hash VARCHAR(64) GENERATED ALWAYS AS (
        MD5(raw_payload::TEXT)
    ) STORED;

CREATE INDEX idx_bronze_orders_hash ON bronze.orders_raw (record_hash);

-- Gunakan hash untuk deduplication di silver
INSERT INTO silver.orders (order_id, ...)
SELECT raw_payload->>'id', ...
FROM bronze.orders_raw
WHERE record_hash NOT IN (SELECT source_hash FROM silver.orders)
  AND cdc_op != 'd';
```

---

### 6.3 Handling NULL di Warehouse

```
STRATEGI NULL DI DWH:

DIMENSI: Jangan punya NULL di kolom dimension yang dipakai untuk GROUP BY/filter
  Masalah: GROUP BY city → NULL = "no city" → beda dari Jakarta/Surabaya tapi tidak informatif
  Solusi:
    Tipe 1: default value — 'Unknown', 'N/A', 'Not Available'
    Tipe 2: row khusus di dim table — customer_sk=0 = "Unknown Customer"
    Tipe 3: COALESCE di query — COALESCE(city, 'Unknown')

FACT TABLE: Boleh NULL untuk measure optional
  Contoh: discount_amount NULL (bukan 0) jika tidak ada diskon
  NULL vs 0 memiliki makna berbeda:
    discount_amount = 0   → ada diskon tapi nilainya 0 (free item)
    discount_amount = NULL → diskon tidak applicable / tidak diisi
```

```sql
-- Strategi 1: Unknown/Default row di dimension table
-- Insert special rows yang menjadi target FK ketika nilai tidak diketahui
INSERT INTO gold.dim_customer (customer_sk, customer_id, full_name, city, segment, valid_from, valid_to, is_current)
VALUES
    (0,  'UNKNOWN',  'Unknown Customer',  'Unknown',  'Unknown',  '1900-01-01', '9999-12-31', TRUE),
    (-1, 'N/A',      'Not Applicable',    'N/A',      'N/A',      '1900-01-01', '9999-12-31', TRUE);

-- Restart sequence agar tidak pakai 0/-1 untuk real customers
SELECT setval('gold.dim_customer_customer_sk_seq', 1, FALSE);

-- ETL: gunakan COALESCE untuk resolve ke unknown SK
INSERT INTO gold.fact_sales (date_sk, customer_sk, product_sk, quantity, revenue)
SELECT
    TO_CHAR(so.order_date, 'YYYYMMDD')::INT,
    COALESCE(c.customer_sk, 0),   -- 0 = Unknown Customer jika tidak ditemukan
    COALESCE(p.product_sk, 0),    -- 0 = Unknown Product
    so.quantity,
    so.revenue
FROM silver.orders so
LEFT JOIN gold.dim_customer c ON c.customer_id = so.customer_id AND c.is_current
LEFT JOIN gold.dim_product  p ON p.product_id  = so.product_id  AND p.is_current;


-- Strategi 2: COALESCE di query untuk atribut optional
SELECT
    COALESCE(c.segment, 'Unknown')  AS customer_segment,
    COALESCE(p.brand_name, 'No Brand') AS brand,
    SUM(fs.revenue)                  AS total_revenue
FROM gold.fact_sales fs
JOIN gold.dim_customer c ON c.customer_sk = fs.customer_sk
JOIN gold.dim_product  p ON p.product_sk  = fs.product_sk
GROUP BY COALESCE(c.segment, 'Unknown'), COALESCE(p.brand_name, 'No Brand');


-- Strategi 3: NULLIF untuk konversi "empty" ke NULL
-- Berguna di ETL ketika source system kirim string kosong sebagai "null"
UPDATE silver.customers
SET city = NULLIF(TRIM(city), ''),   -- '' → NULL
    email = NULLIF(TRIM(email), '');
```

---

### 6.4 Audit Columns

```
SETIAP TABEL DWH harus punya audit columns untuk:
  - Data lineage: dari mana data ini berasal?
  - Debugging ETL: kapan data ini di-load?
  - Incremental load: mana data baru yang belum di-proses?
  - Compliance: siapa yang ubah data ini?
```

```sql
-- Standard audit columns untuk dimension table
CREATE TABLE gold.dim_customer (
    customer_sk     BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- Business columns...
    customer_id     VARCHAR(50) NOT NULL,
    full_name       VARCHAR(200),
    city            VARCHAR(100),
    -- SCD tracking
    valid_from      DATE NOT NULL,
    valid_to        DATE NOT NULL DEFAULT '9999-12-31',
    is_current      BOOLEAN DEFAULT TRUE,
    -- Audit columns (WAJIB di semua tabel DWH)
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),    -- kapan row pertama dibuat
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),    -- kapan terakhir diupdate
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),    -- kapan ETL load ini
    source_system   VARCHAR(100) NOT NULL,                 -- sistem sumber (orders_oltp, crm, etc.)
    source_table    VARCHAR(200),                          -- tabel asal di source system
    batch_id        UUID DEFAULT gen_random_uuid(),        -- ID batch ETL run
    row_hash        VARCHAR(64)                            -- MD5 hash untuk change detection
);

-- Audit columns untuk fact table
CREATE TABLE gold.fact_sales (
    sale_sk         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    -- FK columns...
    -- Measures...
    -- Audit (lebih minimal di fact — tidak ada SCD)
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source_system   VARCHAR(100) NOT NULL DEFAULT 'orders_oltp',
    source_batch_id UUID,
    etl_version     VARCHAR(20)   -- versi pipeline yang load data ini (for debugging)
);

-- Trigger untuk auto-update updated_at
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = NOW();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER trg_dim_customer_updated_at
    BEFORE UPDATE ON gold.dim_customer
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- Query: incremental ETL — ambil data yang belum di-load ke gold
SELECT *
FROM silver.orders
WHERE loaded_at > (
    SELECT COALESCE(MAX(loaded_at), '1970-01-01'::TIMESTAMPTZ)
    FROM gold.fact_sales
    WHERE source_system = 'orders_oltp'
);
```

---

### 6.5 Partitioning Strategy untuk Tabel Besar

```
KAPAN PAKAI PARTITIONING:
  Tabel > 50–100 juta baris → partitioning biasanya menguntungkan
  Query selalu filter by date → RANGE partition by date_sk
  Butuh DROP data lama dengan cepat → DROP PARTITION vs DELETE jutaan baris

JENIS PARTITIONING:

1. RANGE (paling umum untuk DWH):
   Cocok untuk: fact table dengan date_sk / loaded_at
   Partition pruning: query dengan WHERE date_sk BETWEEN X AND Y hanya scan partisi relevan

2. LIST:
   Cocok untuk: data dengan kategori tetap (region, country_code)

3. HASH:
   Cocok untuk: distribusi merata tanpa kriteria range/list

4. COMPOSITE (Range + Hash):
   Cocok untuk: tabel sangat besar yang perlu distribusi di dalam range
```

```sql
-- Partitioning fact_sales by date_sk (RANGE)
CREATE TABLE gold.fact_sales (
    sale_sk      BIGINT GENERATED ALWAYS AS IDENTITY,
    date_sk      INT NOT NULL,
    customer_sk  BIGINT NOT NULL,
    product_sk   BIGINT NOT NULL,
    order_id     VARCHAR(100),
    revenue      NUMERIC(15,4),
    loaded_at    TIMESTAMPTZ DEFAULT NOW()
) PARTITION BY RANGE (date_sk);

-- Buat partisi per bulan
CREATE TABLE gold.fact_sales_2024_01 PARTITION OF gold.fact_sales
    FOR VALUES FROM (20240101) TO (20240201);
CREATE TABLE gold.fact_sales_2024_02 PARTITION OF gold.fact_sales
    FOR VALUES FROM (20240201) TO (20240301);
-- ... dst

-- Automasi buat partisi bulan depan via procedure
CREATE OR REPLACE PROCEDURE create_monthly_partition(schema_name TEXT, table_name TEXT, year INT, month INT) AS $$
DECLARE
    partition_name TEXT;
    start_date     INT;
    end_date       INT;
    start_dt       DATE;
    end_dt         DATE;
BEGIN
    start_dt       := make_date(year, month, 1);
    end_dt         := (start_dt + INTERVAL '1 month')::DATE;
    partition_name := format('%s_%s_%s', table_name, year, LPAD(month::TEXT, 2, '0'));
    start_date     := TO_CHAR(start_dt, 'YYYYMMDD')::INT;
    end_date       := TO_CHAR(end_dt, 'YYYYMMDD')::INT;

    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I.%I PARTITION OF %I.%I FOR VALUES FROM (%s) TO (%s)',
        schema_name, partition_name, schema_name, table_name, start_date, end_date
    );
    RAISE NOTICE 'Created partition: %.% (% to %)', schema_name, partition_name, start_date, end_date;
END;
$$ LANGUAGE plpgsql;

-- Contoh penggunaan
CALL create_monthly_partition('gold', 'fact_sales', 2024, 7);
CALL create_monthly_partition('gold', 'fact_sales', 2024, 8);

-- Hapus data lama dengan DROP PARTITION (jauh lebih cepat dari DELETE)
DROP TABLE gold.fact_sales_2020_01;   -- instant! vs DELETE jutaan baris yang lambat

-- Index PER PARTISI: lebih efisien dari global index pada partitioned table
CREATE INDEX ON gold.fact_sales_2024_06 (customer_sk);
CREATE INDEX ON gold.fact_sales_2024_06 (product_sk);

-- Query partition pruning: PostgreSQL otomatis scan hanya partisi yang relevan
EXPLAIN ANALYZE
SELECT SUM(revenue)
FROM gold.fact_sales
WHERE date_sk BETWEEN 20240601 AND 20240630;
-- → Scan: gold.fact_sales_2024_06  (hanya 1 partisi dari 48!)

-- Partitioning LIST: untuk data per region
CREATE TABLE gold.fact_sales_regional (
    sale_sk    BIGINT,
    date_sk    INT,
    region     VARCHAR(50) NOT NULL,
    revenue    NUMERIC(15,4)
) PARTITION BY LIST (region);

CREATE TABLE gold.fact_sales_java     PARTITION OF gold.fact_sales_regional FOR VALUES IN ('West Java', 'East Java', 'Central Java');
CREATE TABLE gold.fact_sales_sumatra  PARTITION OF gold.fact_sales_regional FOR VALUES IN ('North Sumatra', 'South Sumatra', 'Riau');
CREATE TABLE gold.fact_sales_others   PARTITION OF gold.fact_sales_regional DEFAULT;

-- Sub-partitioning (Range + Hash) untuk tabel sangat besar
CREATE TABLE gold.fact_events (
    event_sk   BIGINT,
    event_date DATE NOT NULL,
    user_id    BIGINT NOT NULL,
    event_type VARCHAR(50),
    payload    JSONB
) PARTITION BY RANGE (event_date);

-- Per bulan, lalu sub-partition per hash (8 hash buckets)
CREATE TABLE gold.fact_events_2024_06 PARTITION OF gold.fact_events
    FOR VALUES FROM ('2024-06-01') TO ('2024-07-01')
    PARTITION BY HASH (user_id);

CREATE TABLE gold.fact_events_2024_06_h0 PARTITION OF gold.fact_events_2024_06 FOR VALUES WITH (MODULUS 8, REMAINDER 0);
CREATE TABLE gold.fact_events_2024_06_h1 PARTITION OF gold.fact_events_2024_06 FOR VALUES WITH (MODULUS 8, REMAINDER 1);
-- ... h2 sampai h7
```

---

## 7. Quick Reference

### Pilih SCD Type

```
Atribut tidak penting historis (typo, koreksi)?    → SCD Type 1
Atribut penting untuk analisis historis?            → SCD Type 2 (default)
Hanya perlu compare "sebelum vs sesudah" 1 kali?   → SCD Type 3
Dimensi berubah sangat sering?                      → SCD Type 4
Butuh semua: historical + current + original?       → SCD Type 6
```

### Checklist DDL Tabel DWH Baru

```
[ ] Surrogate key: BIGINT GENERATED ALWAYS AS IDENTITY
[ ] Natural key: WITH UNIQUE constraint
[ ] FK ke semua dimension (dengan proper REFERENCES)
[ ] CHECK constraint untuk measure (quantity > 0, amount >= 0)
[ ] Audit columns: created_at, updated_at, loaded_at, source_system
[ ] Partitioning jika > 50M rows (partition by date_sk)
[ ] Index untuk setiap FK column
[ ] Composite index untuk query patterns yang paling umum
[ ] Unknown/default row di dimension (customer_sk=0)
[ ] SCD columns jika dimension (valid_from, valid_to, is_current, row_hash)
```

### Medallion Layer Quick Reference

```
Layer   | Schema  | Schema Naming  | Transform Level     | Users
─────────────────────────────────────────────────────────────────────
Bronze  | bronze  | raw, immutable | None (as-is)        | Engineers
Silver  | silver  | clean, valid   | Clean + validate    | DS, Engineers
Gold    | gold    | business ready | Full model + agg    | Analyst, BI, API
```

### ETL Load Pattern

```sql
-- Incremental load (paling umum)
INSERT INTO gold.fact_sales (...)
SELECT ... FROM silver.orders
WHERE loaded_at > (SELECT MAX(loaded_at) FROM gold.fact_sales)
ON CONFLICT DO NOTHING;   -- idempotent!

-- Full refresh (untuk dimensi kecil)
TRUNCATE gold.dim_store;
INSERT INTO gold.dim_store (...) SELECT ... FROM silver.stores;

-- Upsert (untuk SCD1)
INSERT INTO ... ON CONFLICT (natural_key) DO UPDATE SET ...;

-- SCD2 (untuk history tracking)
-- 1. Hash check → ada perubahan?
-- 2. Close row lama (valid_to = today-1, is_current = FALSE)
-- 3. Insert row baru (valid_from = today, is_current = TRUE)
```

---

## 7. ETL ke Data Warehouse

### 7.1 Loading Strategy

#### Full Load

```
Hapus semua data lama, lalu load ulang dari awal.
Cocok untuk: dimensi kecil (<1M rows), referensi/lookup tables, tabel konfigurasi

KAPAN pakai:
  ✅ Tabel kecil (< 100K rows), dimensi statis
  ✅ Logic berubah dan butuh rebuild ulang seluruh tabel
  ✅ Data sumber tidak punya timestamp atau change tracking

KAPAN jangan pakai:
  ❌ Fact table besar (miliaran rows)
  ❌ Jika downtime tidak bisa diterima (full load = lock tabel)
```

```sql
-- Full Load pattern: TRUNCATE + INSERT
CREATE OR REPLACE PROCEDURE etl.full_load_dim_store() LANGUAGE plpgsql AS $$
BEGIN
    -- 1. Disable FK sementara (opsional untuk speed)
    SET session_replication_role = 'replica';

    -- 2. Truncate existing data
    TRUNCATE TABLE dim_store RESTART IDENTITY CASCADE;

    -- 3. Load dari staging
    INSERT INTO dim_store (store_id, store_name, city, province, region, is_active, opened_date)
    SELECT
        s.store_id,
        s.store_name,
        s.city,
        s.province,
        CASE
            WHEN s.province IN ('DKI Jakarta', 'Jawa Barat', 'Banten') THEN 'West Java'
            WHEN s.province IN ('Jawa Tengah', 'DI Yogyakarta')        THEN 'Central Java'
            WHEN s.province IN ('Jawa Timur')                          THEN 'East Java'
            ELSE 'Outer Java'
        END AS region,
        s.is_active,
        s.opened_date::DATE
    FROM staging.stores_snapshot s
    WHERE s.is_active = TRUE;

    -- 4. Re-enable FK
    SET session_replication_role = 'origin';

    RAISE NOTICE 'Full load dim_store: % rows', (SELECT COUNT(*) FROM dim_store);
END;
$$;
```

---

#### Incremental Load

```
Hanya load data BARU atau BERUBAH sejak last run.
Cocok untuk: fact tables besar, Silver layer dari Bronze

CARA DETEKSI PERUBAHAN:
  1. Watermark timestamp: WHERE updated_at > last_run_timestamp
  2. CDC (Change Data Capture): Debezium, pglogical
  3. Incremental ID: WHERE id > last_max_id
  4. Hash comparison: MD5(row) != stored MD5
```

```sql
-- ETL watermark tracking
CREATE TABLE etl.pipeline_watermark (
    table_name       VARCHAR(200) PRIMARY KEY,
    last_loaded_at   TIMESTAMPTZ NOT NULL DEFAULT '1970-01-01',
    last_max_id      BIGINT,
    last_batch_id    VARCHAR(100),
    last_run_at      TIMESTAMPTZ DEFAULT NOW(),
    rows_loaded      INT DEFAULT 0
);

-- Incremental Load pattern: berdasarkan watermark
CREATE OR REPLACE PROCEDURE etl.incremental_load_fact_sales() LANGUAGE plpgsql AS $$
DECLARE
    v_last_loaded TIMESTAMPTZ;
    v_rows        INT;
BEGIN
    -- 1. Ambil watermark
    SELECT last_loaded_at INTO v_last_loaded
    FROM etl.pipeline_watermark
    WHERE table_name = 'fact_sales';

    v_last_loaded := COALESCE(v_last_loaded, '1970-01-01');

    -- 2. Load hanya data baru/berubah
    INSERT INTO gold.fact_sales (date_sk, customer_sk, product_sk, store_sk,
                                  order_id, quantity, revenue, _loaded_at)
    SELECT
        TO_CHAR(s.order_date, 'YYYYMMDD')::INT,
        COALESCE(c.customer_sk, 0),
        COALESCE(p.product_sk, 0),
        COALESCE(st.store_sk, 0),
        s.order_id,
        s.quantity,
        s.net_amount,
        NOW()
    FROM silver.orders s
    LEFT JOIN gold.dim_customer c  ON c.customer_id = s.customer_id AND c.is_current
    LEFT JOIN gold.dim_product  p  ON p.product_id  = s.product_id  AND p.is_current
    LEFT JOIN gold.dim_store    st ON st.store_id   = s.store_id
    WHERE s._loaded_at > v_last_loaded     -- ← incremental filter
      AND s._dq_flags  IS NULL             -- hanya data bersih

    ON CONFLICT (order_id) DO UPDATE SET
        quantity    = EXCLUDED.quantity,
        revenue     = EXCLUDED.revenue,
        _loaded_at  = NOW();

    GET DIAGNOSTICS v_rows = ROW_COUNT;

    -- 3. Update watermark
    INSERT INTO etl.pipeline_watermark (table_name, last_loaded_at, rows_loaded, last_run_at)
    VALUES ('fact_sales', NOW(), v_rows, NOW())
    ON CONFLICT (table_name) DO UPDATE SET
        last_loaded_at = NOW(),
        rows_loaded    = v_rows,
        last_run_at    = NOW();

    RAISE NOTICE 'Incremental load fact_sales: % rows', v_rows;
END;
$$;
```

---

#### Upsert (Merge) Strategy

```
INSERT jika belum ada, UPDATE jika sudah ada — berdasarkan natural key.
Cocok untuk: Silver layer dari Bronze, dimension Type 1, data yang bisa berubah

POSTGRES: ON CONFLICT DO UPDATE (tidak ada MERGE statement sampai PG 15)
PG 15+: MERGE INTO syntax tersedia
```

```sql
-- Upsert dengan ON CONFLICT (PostgreSQL < 15)
INSERT INTO silver.customers (
    customer_id, full_name, email, phone, city, segment, _loaded_at
)
SELECT
    src.customer_id,
    src.full_name,
    src.email,
    src.phone,
    src.city,
    src.segment,
    NOW()
FROM staging.customers_delta src

ON CONFLICT (customer_id) DO UPDATE SET
    full_name  = EXCLUDED.full_name,
    email      = EXCLUDED.email,
    phone      = EXCLUDED.phone,
    city       = EXCLUDED.city,
    segment    = EXCLUDED.segment,
    _loaded_at = NOW()
-- Hanya update jika benar-benar ada perubahan (hindari update kosong)
WHERE silver.customers.full_name  IS DISTINCT FROM EXCLUDED.full_name
   OR silver.customers.email      IS DISTINCT FROM EXCLUDED.email
   OR silver.customers.city       IS DISTINCT FROM EXCLUDED.city
   OR silver.customers.segment    IS DISTINCT FROM EXCLUDED.segment;


-- MERGE (PostgreSQL 15+)
MERGE INTO silver.customers AS target
USING staging.customers_delta AS src
ON target.customer_id = src.customer_id
WHEN MATCHED AND (
    target.email IS DISTINCT FROM src.email OR
    target.city  IS DISTINCT FROM src.city
) THEN
    UPDATE SET email = src.email, city = src.city, _loaded_at = NOW()
WHEN NOT MATCHED THEN
    INSERT (customer_id, full_name, email, city, segment, _loaded_at)
    VALUES (src.customer_id, src.full_name, src.email, src.city, src.segment, NOW());
```

---

### 7.2 Handling Late-Arriving Data

```
MASALAH: Event terjadi kemarin, tapi baru masuk sistem hari ini.
  Contoh: transaksi offline, batch upload dari cabang, retry setelah gagal

IMPACT di DWH:
  - Fact record dengan date_sk = kemarin, baru di-insert hari ini
  - Partition kemarin sudah tidak aktif di query inkremental
  - Snapshot tabel yang sudah di-capture kemarin tidak update

SOLUSI:
  1. Look-back window: inkremental load dengan window 3–7 hari ke belakang
  2. Partisi tidak di-"close" sampai window expired
  3. Materialized view refresh setelah late data terdeteksi
  4. Audit trail untuk track late arrivals
```

```sql
-- Look-back window strategy
CREATE OR REPLACE PROCEDURE etl.load_fact_with_lookback(
    p_lookback_days INT DEFAULT 7
) LANGUAGE plpgsql AS $$
DECLARE
    v_cutoff TIMESTAMPTZ := NOW() - (p_lookback_days || ' days')::INTERVAL;
BEGIN
    -- Load/reprocess data dalam window N hari terakhir
    INSERT INTO gold.fact_sales (date_sk, customer_sk, product_sk, order_id, quantity, revenue, _loaded_at)
    SELECT
        TO_CHAR(s.order_date, 'YYYYMMDD')::INT,
        COALESCE(c.customer_sk, 0),
        COALESCE(p.product_sk, 0),
        s.order_id, s.quantity, s.net_amount, NOW()
    FROM silver.orders s
    LEFT JOIN gold.dim_customer c ON c.customer_id = s.customer_id AND c.is_current
    LEFT JOIN gold.dim_product  p ON p.product_id  = s.product_id  AND p.is_current
    WHERE s._loaded_at >= v_cutoff     -- load ulang window terakhir
      AND s._dq_flags IS NULL

    ON CONFLICT (order_id) DO UPDATE SET
        quantity   = EXCLUDED.quantity,
        revenue    = EXCLUDED.revenue,
        _loaded_at = NOW();

    RAISE NOTICE 'Processed with %d-day lookback from %', p_lookback_days, v_cutoff;
END;
$$;


-- Deteksi late arrivals untuk monitoring
CREATE VIEW etl.v_late_arrivals AS
SELECT
    order_id,
    order_date,
    _loaded_at::DATE         AS loaded_date,
    (_loaded_at::DATE - order_date) AS days_late,
    _source_system
FROM silver.orders
WHERE (_loaded_at::DATE - order_date) > 1   -- lebih dari 1 hari terlambat
ORDER BY days_late DESC;

-- Alert: late arrivals > 7 hari
SELECT COUNT(*) AS critical_late_arrivals
FROM etl.v_late_arrivals
WHERE days_late > 7;
```

---

### 7.3 Handling Duplicate Data

```
SUMBER DUPLIKAT DI DWH:
  1. Sumber data mengirim ulang record yang sama (retry)
  2. CDC double-publish (at-least-once delivery)
  3. Multiple source systems dengan data overlapping
  4. ETL job jalan dua kali (no idempotency)

DETEKSI DUPLIKAT:
  1. Exact duplicate: semua kolom identik → mudah (DISTINCT atau MD5)
  2. Key duplicate: natural key sama, value berbeda → perlu bisnis rule

STRATEGI:
  1. UPSERT dengan ON CONFLICT (paling aman untuk DWH)
  2. ROW_NUMBER dedup di staging sebelum load
  3. Idempotent ETL: load dengan same batch_id = no-op
```

```sql
-- Deduplication di staging sebelum load ke Silver
-- Strategy: ambil record TERBARU berdasarkan natural key
WITH deduped AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id              -- natural key
            ORDER BY updated_at DESC NULLS LAST,  -- prefer versi terbaru
                     _ingestion_id DESC           -- tiebreaker
        ) AS rn
    FROM bronze.orders_raw
    WHERE _batch_id = 'batch_20240601_120000'
)
INSERT INTO silver.orders (order_id, customer_id, quantity, revenue, ...)
SELECT order_id, customer_id, quantity::INT, unit_price::NUMERIC * quantity::INT, ...
FROM deduped
WHERE rn = 1;   -- hanya ambil satu record per order_id


-- Idempotent ETL: detect if batch already processed
CREATE OR REPLACE FUNCTION etl.is_batch_processed(p_batch_id VARCHAR)
RETURNS BOOLEAN AS $$
BEGIN
    RETURN EXISTS (
        SELECT 1 FROM etl.pipeline_watermark
        WHERE last_batch_id = p_batch_id AND rows_loaded > 0
    );
END;
$$ LANGUAGE plpgsql;

-- Guard clause di ETL procedure
CREATE OR REPLACE PROCEDURE etl.load_batch(p_batch_id VARCHAR) LANGUAGE plpgsql AS $$
BEGIN
    IF etl.is_batch_processed(p_batch_id) THEN
        RAISE NOTICE 'Batch % already processed — skipping (idempotent)', p_batch_id;
        RETURN;
    END IF;

    -- ... actual load logic
END;
$$;


-- Monitor duplikat di Silver layer
SELECT order_id, COUNT(*) AS dup_count
FROM silver.orders
GROUP BY order_id
HAVING COUNT(*) > 1;   -- harusnya selalu kosong di Silver!
```

---

### 7.4 Staging Area Pattern

```
STAGING AREA = Area sementara sebelum data masuk ke Silver/Gold.
Berfungsi sebagai buffer antara Bronze dan Silver.

KAPAN perlu staging terpisah (bukan langsung dari Bronze)?
  - Join dari multiple sumber sebelum load (denormalize sebelum masuk DWH)
  - Transformasi kompleks yang butuh intermediate state
  - Validasi berat yang butuh isolation
  - Ketika Bronze terlalu besar untuk di-scan langsung

STAGING LIFECYCLE:
  1. Load raw dari source ke staging (truncate + insert)
  2. Run transformasi & validasi di staging
  3. Upsert dari staging ke Silver/Gold
  4. TRUNCATE staging setelah sukses (staging bukan storage permanen!)
```

```sql
-- Staging schema: sementara, tidak permanen
CREATE SCHEMA IF NOT EXISTS staging;

-- Staging table: structure sama dengan Silver tapi lebih loose
CREATE UNLOGGED TABLE staging.orders_stg (  -- UNLOGGED: lebih cepat (tidak ada WAL)
    order_id       VARCHAR(100),
    customer_id    VARCHAR(50),
    product_id     VARCHAR(100),
    quantity       INT,
    unit_price     NUMERIC(15,4),
    discount_pct   NUMERIC(5,2),
    order_status   VARCHAR(50),
    order_date     DATE,
    net_amount     NUMERIC(15,4),
    -- Validasi flags
    is_valid       BOOLEAN DEFAULT TRUE,
    validation_errors TEXT[],
    -- Source tracking
    _source_batch  VARCHAR(100),
    _ingestion_id  BIGINT
);

CREATE INDEX idx_stg_orders_id ON staging.orders_stg (order_id);


-- ETL pipeline dengan staging area
CREATE OR REPLACE PROCEDURE etl.run_orders_pipeline(p_batch_id VARCHAR) LANGUAGE plpgsql AS $$
DECLARE v_invalid INT;
BEGIN
    -- STEP 1: Clear staging
    TRUNCATE TABLE staging.orders_stg;

    -- STEP 2: Load dari Bronze ke staging (dengan transformasi awal)
    INSERT INTO staging.orders_stg (
        order_id, customer_id, product_id, quantity, unit_price,
        discount_pct, order_status, order_date, net_amount, _source_batch, _ingestion_id
    )
    SELECT
        b.order_id,
        b.customer_id,
        b.product_id,
        CASE WHEN b.quantity ~ '^\d+$' THEN b.quantity::INT ELSE NULL END,
        CASE WHEN b.unit_price ~ '^\d+(\.\d+)?$' THEN b.unit_price::NUMERIC ELSE NULL END,
        COALESCE(NULLIF(b.discount, '')::NUMERIC, 0),
        LOWER(TRIM(b.order_status)),
        CASE WHEN b.created_at ~ '^\d{4}-\d{2}-\d{2}' THEN b.created_at::DATE ELSE NULL END,
        NULL,  -- net_amount dihitung setelah validasi
        b._batch_id,
        b._ingestion_id
    FROM bronze.orders_raw b
    WHERE b._batch_id = p_batch_id;

    -- STEP 3: Hitung derived columns
    UPDATE staging.orders_stg
    SET net_amount = unit_price * quantity * (1 - discount_pct / 100)
    WHERE quantity IS NOT NULL AND unit_price IS NOT NULL;

    -- STEP 4: Validasi di staging
    UPDATE staging.orders_stg
    SET
        is_valid = FALSE,
        validation_errors = ARRAY_REMOVE(ARRAY[
            CASE WHEN order_id   IS NULL THEN 'missing_order_id' END,
            CASE WHEN customer_id IS NULL THEN 'missing_customer_id' END,
            CASE WHEN quantity   IS NULL OR quantity <= 0 THEN 'invalid_quantity' END,
            CASE WHEN unit_price IS NULL OR unit_price < 0 THEN 'invalid_price' END,
            CASE WHEN order_date IS NULL THEN 'invalid_date' END,
            CASE WHEN order_status NOT IN ('pending','paid','shipped','delivered','cancelled')
                 THEN 'unknown_status' END
        ], NULL)
    WHERE order_id IS NULL OR quantity IS NULL OR unit_price IS NULL OR order_date IS NULL;

    -- STEP 5: Data quality gate (lihat 7.5)
    SELECT COUNT(*) INTO v_invalid FROM staging.orders_stg WHERE is_valid = FALSE;
    RAISE NOTICE 'Staging: % invalid records (%.1f%%)',
        v_invalid,
        v_invalid * 100.0 / NULLIF((SELECT COUNT(*) FROM staging.orders_stg), 0);

    -- STEP 6: Load valid records ke Silver
    INSERT INTO silver.orders (order_id, customer_id, product_id, quantity, unit_price,
                                discount_pct, order_status, order_date, net_amount,
                                _loaded_at, _source_system)
    SELECT order_id, customer_id, product_id, quantity, unit_price,
           discount_pct, order_status, order_date, net_amount, NOW(), 'staging'
    FROM staging.orders_stg
    WHERE is_valid = TRUE
    ON CONFLICT (order_id) DO UPDATE SET
        quantity   = EXCLUDED.quantity,
        net_amount = EXCLUDED.net_amount,
        _loaded_at = NOW();

    -- STEP 7: Log invalid ke quarantine
    INSERT INTO etl.quarantine_orders
    SELECT *, NOW() AS quarantined_at FROM staging.orders_stg WHERE is_valid = FALSE;
END;
$$;
```

---

### 7.5 Data Quality Gate

```
DATA QUALITY GATE = Checkpoint validasi sebelum data masuk ke Gold layer.
Prinsip: data buruk LEBIH BAIK di-reject daripada mencemari Gold layer.

LEVELS VALIDASI:
  Level 1 — Schema: tipe data, NOT NULL, kolom wajib ada
  Level 2 — Range: nilai dalam rentang yang masuk akal
  Level 3 — Referential: FK valid (customer ada di dim_customer?)
  Level 4 — Business: revenue tidak negatif, quantity > 0
  Level 5 — Statistical: outlier detection (revenue 100x rata-rata?)

THRESHOLD:
  Jika % invalid > threshold → HALT pipeline, kirim alert
  Jika % invalid ≤ threshold → lanjut, log invalid ke quarantine
```

```sql
-- Data quality framework
CREATE TABLE etl.dq_rules (
    rule_id       SERIAL PRIMARY KEY,
    table_name    VARCHAR(200),
    column_name   VARCHAR(100),
    rule_type     VARCHAR(50),  -- 'not_null', 'range', 'referential', 'regex', 'custom'
    rule_sql      TEXT,         -- SQL expression yang return TRUE jika VALID
    severity      VARCHAR(20) DEFAULT 'warning',  -- 'critical', 'warning', 'info'
    is_active     BOOLEAN DEFAULT TRUE
);

CREATE TABLE etl.dq_results (
    result_id     BIGSERIAL PRIMARY KEY,
    batch_id      VARCHAR(100),
    rule_id       INT REFERENCES etl.dq_rules (rule_id),
    table_name    VARCHAR(200),
    total_rows    BIGINT,
    failed_rows   BIGINT,
    fail_pct      NUMERIC(5,2),
    checked_at    TIMESTAMPTZ DEFAULT NOW(),
    status        VARCHAR(20)   -- 'passed', 'warning', 'failed'
);

-- Insert rules
INSERT INTO etl.dq_rules (table_name, column_name, rule_type, rule_sql, severity) VALUES
('staging.orders_stg', 'order_id',    'not_null',    'order_id IS NOT NULL',              'critical'),
('staging.orders_stg', 'quantity',    'range',        'quantity > 0 AND quantity < 10000', 'critical'),
('staging.orders_stg', 'unit_price',  'range',        'unit_price >= 0',                   'critical'),
('staging.orders_stg', 'net_amount',  'range',        'net_amount >= 0',                   'warning'),
('staging.orders_stg', 'order_status','enum',          'order_status IN (''pending'',''paid'',''shipped'',''delivered'',''cancelled'')', 'warning'),
('staging.orders_stg', 'customer_id', 'referential',  'EXISTS (SELECT 1 FROM silver.customers c WHERE c.customer_id = staging.orders_stg.customer_id)', 'warning');


-- Data quality check function
CREATE OR REPLACE FUNCTION etl.run_dq_checks(
    p_table_name VARCHAR,
    p_batch_id   VARCHAR,
    p_fail_threshold NUMERIC DEFAULT 5.0  -- tolerate up to 5% failure
) RETURNS BOOLEAN AS $$
DECLARE
    v_rule       RECORD;
    v_total      BIGINT;
    v_failed     BIGINT;
    v_fail_pct   NUMERIC;
    v_has_critical_fail BOOLEAN := FALSE;
BEGIN
    EXECUTE FORMAT('SELECT COUNT(*) FROM %s', p_table_name) INTO v_total;

    FOR v_rule IN SELECT * FROM etl.dq_rules WHERE table_name = p_table_name AND is_active LOOP
        EXECUTE FORMAT(
            'SELECT COUNT(*) FROM %s WHERE NOT (%s)',
            p_table_name, v_rule.rule_sql
        ) INTO v_failed;

        v_fail_pct := ROUND(v_failed * 100.0 / NULLIF(v_total, 0), 2);

        INSERT INTO etl.dq_results (batch_id, rule_id, table_name, total_rows, failed_rows, fail_pct, status)
        VALUES (
            p_batch_id, v_rule.rule_id, p_table_name, v_total, v_failed, v_fail_pct,
            CASE
                WHEN v_fail_pct = 0              THEN 'passed'
                WHEN v_fail_pct <= p_fail_threshold THEN 'warning'
                ELSE 'failed'
            END
        );

        IF v_fail_pct > p_fail_threshold AND v_rule.severity = 'critical' THEN
            v_has_critical_fail := TRUE;
            RAISE WARNING 'DQ CRITICAL FAIL — Rule: %, Failed: %% (threshold: %%)',
                v_rule.rule_sql, v_fail_pct, p_fail_threshold;
        END IF;
    END LOOP;

    RETURN NOT v_has_critical_fail;  -- TRUE = semua OK (boleh lanjut ke Gold)
END;
$$ LANGUAGE plpgsql;

-- Pakai di pipeline:
DO $$
BEGIN
    IF NOT etl.run_dq_checks('staging.orders_stg', 'batch_001', 5.0) THEN
        RAISE EXCEPTION 'DQ gate failed — pipeline halted. Check etl.dq_results.';
    END IF;
    -- Lanjut load ke Gold...
END;
$$;
```

---

## 8. Query Pattern di Data Warehouse

### 8.1 Aggregation Query Patterns

```sql
-- Pattern 1: Basic aggregation per dimensi
SELECT
    d.year,
    d.month_name,
    c.segment           AS customer_segment,
    p.category_name,
    COUNT(fs.sale_sk)   AS transactions,
    SUM(fs.quantity)    AS total_units,
    SUM(fs.revenue)     AS total_revenue,
    ROUND(AVG(fs.revenue), 2) AS avg_order_value
FROM gold.fact_sales fs
JOIN gold.dim_date     d ON d.date_sk     = fs.date_sk
JOIN gold.dim_customer c ON c.customer_sk = fs.customer_sk
JOIN gold.dim_product  p ON p.product_sk  = fs.product_sk
WHERE d.year = 2024
GROUP BY d.year, d.month_name, d.month_num, c.segment, p.category_name
ORDER BY d.month_num, total_revenue DESC;


-- Pattern 2: Ranking dengan WINDOW function
SELECT
    p.product_name,
    p.category_name,
    SUM(fs.revenue)     AS total_revenue,
    RANK() OVER (
        PARTITION BY p.category_name
        ORDER BY SUM(fs.revenue) DESC
    ) AS rank_in_category,
    ROUND(SUM(fs.revenue) * 100.0 /
          SUM(SUM(fs.revenue)) OVER (PARTITION BY p.category_name), 2) AS pct_of_category
FROM gold.fact_sales fs
JOIN gold.dim_product p ON p.product_sk = fs.product_sk
JOIN gold.dim_date    d ON d.date_sk    = fs.date_sk
WHERE d.year = 2024 AND d.quarter_num = 2
GROUP BY p.product_name, p.category_name
QUALIFY rank_in_category <= 5;  -- top 5 per category (PostgreSQL: pakai subquery)

-- PostgreSQL (tanpa QUALIFY):
SELECT * FROM (
    SELECT
        p.product_name,
        p.category_name,
        SUM(fs.revenue) AS total_revenue,
        RANK() OVER (PARTITION BY p.category_name ORDER BY SUM(fs.revenue) DESC) AS rnk
    FROM gold.fact_sales fs
    JOIN gold.dim_product p ON p.product_sk = fs.product_sk
    JOIN gold.dim_date    d ON d.date_sk = fs.date_sk
    WHERE d.year = 2024
    GROUP BY p.product_name, p.category_name
) ranked
WHERE rnk <= 5
ORDER BY category_name, rnk;


-- Pattern 3: Running total dan moving average
SELECT
    d.date_actual,
    SUM(fs.revenue)                                AS daily_revenue,
    SUM(SUM(fs.revenue)) OVER (
        PARTITION BY d.year, d.month_num
        ORDER BY d.date_actual
        ROWS UNBOUNDED PRECEDING
    )                                              AS mtd_revenue,     -- month-to-date
    ROUND(AVG(SUM(fs.revenue)) OVER (
        ORDER BY d.date_actual
        ROWS 6 PRECEDING
    ), 2)                                          AS ma7_revenue      -- 7-day moving avg
FROM gold.fact_sales fs
JOIN gold.dim_date d ON d.date_sk = fs.date_sk
WHERE d.year = 2024
GROUP BY d.date_actual, d.year, d.month_num
ORDER BY d.date_actual;
```

---

### 8.2 Time-Series Analysis

```sql
-- Trend harian dengan gap filling (tanggal tanpa transaksi tetap muncul)
WITH date_spine AS (
    -- Generate semua tanggal dalam rentang (tidak ada gap)
    SELECT date_actual, date_sk
    FROM gold.dim_date
    WHERE date_actual BETWEEN '2024-01-01' AND '2024-12-31'
),
daily_sales AS (
    SELECT d.date_actual, SUM(fs.revenue) AS revenue, COUNT(fs.sale_sk) AS orders
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    WHERE d.year = 2024
    GROUP BY d.date_actual
)
SELECT
    ds.date_actual,
    COALESCE(s.revenue, 0)   AS daily_revenue,
    COALESCE(s.orders, 0)    AS daily_orders,
    -- 7-day moving average (termasuk hari dengan 0 transaksi)
    ROUND(AVG(COALESCE(s.revenue, 0)) OVER (
        ORDER BY ds.date_actual ROWS 6 PRECEDING
    ), 2) AS ma7_revenue
FROM date_spine ds
LEFT JOIN daily_sales s ON s.date_actual = ds.date_actual
ORDER BY ds.date_actual;


-- Seasonality: hari dalam minggu vs revenue rata-rata
SELECT
    d.day_of_week_name,
    d.day_of_week_num,
    ROUND(AVG(daily_rev), 2)  AS avg_daily_revenue,
    ROUND(MIN(daily_rev), 2)  AS min_daily_revenue,
    ROUND(MAX(daily_rev), 2)  AS max_daily_revenue,
    COUNT(*)                  AS data_points
FROM (
    SELECT d.date_actual, d.day_of_week_name, d.day_of_week_num,
           SUM(fs.revenue) AS daily_rev
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    WHERE d.year BETWEEN 2022 AND 2024
    GROUP BY d.date_actual, d.day_of_week_name, d.day_of_week_num
) daily
GROUP BY d.day_of_week_name, d.day_of_week_num
ORDER BY d.day_of_week_num;


-- Period over period: bandingkan bulan ini vs bulan lalu
WITH monthly AS (
    SELECT
        d.year,
        d.month_num,
        SUM(fs.revenue) AS revenue
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    GROUP BY d.year, d.month_num
)
SELECT
    year,
    month_num,
    revenue                                                   AS current_revenue,
    LAG(revenue) OVER (ORDER BY year, month_num)              AS prev_month_revenue,
    ROUND((revenue - LAG(revenue) OVER (ORDER BY year, month_num)) * 100.0
          / NULLIF(LAG(revenue) OVER (ORDER BY year, month_num), 0), 2) AS mom_growth_pct
FROM monthly
ORDER BY year, month_num;
```

---

### 8.3 Cohort Analysis

```
Cohort Analysis: grup pengguna berdasarkan waktu pertama kali melakukan aksi,
lalu track behavior mereka dari waktu ke waktu.

Contoh: Customer yang pertama beli di Januari 2024, berapa yang masih beli di bulan ke-3?

Pola standar: cohort_month × months_since_first_purchase × retention_rate
```

```sql
-- Cohort Analysis: Customer Retention
WITH first_purchase AS (
    -- Tentukan cohort setiap customer (bulan pertama beli)
    SELECT
        fs.customer_sk,
        MIN(d.year * 100 + d.month_num) AS cohort_ym,  -- YYYYMM format
        TO_CHAR(MIN(d.date_actual), 'YYYY-MM') AS cohort_label
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    GROUP BY fs.customer_sk
),
customer_activity AS (
    -- Semua aktivitas pembelian per customer per bulan
    SELECT
        fs.customer_sk,
        d.year * 100 + d.month_num AS activity_ym
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    GROUP BY fs.customer_sk, d.year, d.month_num
),
cohort_data AS (
    SELECT
        fp.cohort_label,
        fp.cohort_ym,
        ca.activity_ym,
        -- Berapa bulan sejak first purchase?
        (ca.activity_ym / 100 * 12 + ca.activity_ym % 100)
        - (fp.cohort_ym / 100 * 12 + fp.cohort_ym % 100) AS months_since_first,
        COUNT(DISTINCT fp.customer_sk) AS customers_active
    FROM first_purchase fp
    JOIN customer_activity ca ON ca.customer_sk = fp.customer_sk
                              AND ca.activity_ym >= fp.cohort_ym
    GROUP BY fp.cohort_label, fp.cohort_ym, ca.activity_ym
),
cohort_size AS (
    SELECT cohort_ym, COUNT(*) AS cohort_total
    FROM first_purchase
    GROUP BY cohort_ym
)
SELECT
    cd.cohort_label,
    cd.months_since_first,
    cs.cohort_total,
    cd.customers_active,
    ROUND(cd.customers_active * 100.0 / cs.cohort_total, 1) AS retention_pct
FROM cohort_data cd
JOIN cohort_size cs ON cs.cohort_ym = cd.cohort_ym
WHERE cd.cohort_ym >= 202401   -- hanya cohort 2024+
  AND cd.months_since_first <= 12
ORDER BY cd.cohort_ym, cd.months_since_first;

-- Output contoh:
-- cohort_label | months_since | cohort_total | customers_active | retention_pct
-- 2024-01      |      0       |    1250      |       1250       |    100.0
-- 2024-01      |      1       |    1250      |        875       |     70.0
-- 2024-01      |      2       |    1250      |        613       |     49.0
-- 2024-01      |      3       |    1250      |        500       |     40.0
```

---

### 8.4 Funnel Analysis

```
Funnel Analysis: track persentase user yang melewati setiap step
dari sebuah proses (registration, checkout, onboarding).
```

```sql
-- Contoh: E-commerce checkout funnel
-- Steps: view_product → add_to_cart → start_checkout → payment → order_completed

WITH funnel_events AS (
    SELECT
        e.session_id,
        e.customer_sk,
        TO_CHAR(d.date_actual, 'YYYY-MM') AS event_month,
        -- Flag setiap step
        MAX(CASE WHEN e.event_type = 'view_product'    THEN 1 ELSE 0 END) AS did_view,
        MAX(CASE WHEN e.event_type = 'add_to_cart'     THEN 1 ELSE 0 END) AS did_cart,
        MAX(CASE WHEN e.event_type = 'start_checkout'  THEN 1 ELSE 0 END) AS did_checkout,
        MAX(CASE WHEN e.event_type = 'payment_attempt' THEN 1 ELSE 0 END) AS did_payment,
        MAX(CASE WHEN e.event_type = 'order_completed' THEN 1 ELSE 0 END) AS did_complete
    FROM gold.fact_events e
    JOIN gold.dim_date d ON d.date_sk = e.date_sk
    WHERE d.year = 2024 AND d.month_num = 6
    GROUP BY e.session_id, e.customer_sk, TO_CHAR(d.date_actual, 'YYYY-MM')
)
SELECT
    event_month,
    COUNT(*)                                   AS total_sessions,
    SUM(did_view)                              AS step1_view,
    SUM(did_cart)                              AS step2_cart,
    SUM(did_checkout)                          AS step3_checkout,
    SUM(did_payment)                           AS step4_payment,
    SUM(did_complete)                          AS step5_complete,
    -- Drop-off rates
    ROUND(SUM(did_cart)     * 100.0 / NULLIF(SUM(did_view),     0), 1) AS view_to_cart_pct,
    ROUND(SUM(did_checkout) * 100.0 / NULLIF(SUM(did_cart),     0), 1) AS cart_to_checkout_pct,
    ROUND(SUM(did_payment)  * 100.0 / NULLIF(SUM(did_checkout), 0), 1) AS checkout_to_payment_pct,
    ROUND(SUM(did_complete) * 100.0 / NULLIF(SUM(did_payment),  0), 1) AS payment_to_complete_pct,
    -- Overall conversion
    ROUND(SUM(did_complete) * 100.0 / NULLIF(COUNT(*),          0), 2) AS overall_conversion_pct
FROM funnel_events
GROUP BY event_month
ORDER BY event_month;
```

---

### 8.5 Year-over-Year Comparison

```sql
-- YoY Revenue Comparison
WITH yearly_monthly AS (
    SELECT
        d.year,
        d.month_num,
        d.month_abbr,
        SUM(fs.revenue) AS revenue
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    WHERE d.year BETWEEN 2022 AND 2024
    GROUP BY d.year, d.month_num, d.month_abbr
)
SELECT
    month_num,
    month_abbr,
    -- Pivot per tahun
    MAX(CASE WHEN year = 2022 THEN revenue END) AS rev_2022,
    MAX(CASE WHEN year = 2023 THEN revenue END) AS rev_2023,
    MAX(CASE WHEN year = 2024 THEN revenue END) AS rev_2024,
    -- YoY growth
    ROUND((MAX(CASE WHEN year = 2024 THEN revenue END) -
           MAX(CASE WHEN year = 2023 THEN revenue END)) * 100.0
           / NULLIF(MAX(CASE WHEN year = 2023 THEN revenue END), 0), 1) AS yoy_2024_pct,
    ROUND((MAX(CASE WHEN year = 2023 THEN revenue END) -
           MAX(CASE WHEN year = 2022 THEN revenue END)) * 100.0
           / NULLIF(MAX(CASE WHEN year = 2022 THEN revenue END), 0), 1) AS yoy_2023_pct
FROM yearly_monthly
GROUP BY month_num, month_abbr
ORDER BY month_num;


-- YTD (Year-to-Date) Comparison — untuk current year
WITH ytd_current AS (
    SELECT
        d.year,
        SUM(fs.revenue) AS ytd_revenue,
        COUNT(DISTINCT fs.customer_sk) AS ytd_customers
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    WHERE
        -- Hanya sampai hari ini (untuk perbandingan fair)
        d.day_of_year <= EXTRACT(DOY FROM CURRENT_DATE)
        AND d.year IN (2022, 2023, 2024)
    GROUP BY d.year
)
SELECT
    year,
    ytd_revenue,
    ytd_customers,
    LAG(ytd_revenue)   OVER (ORDER BY year) AS prev_ytd_revenue,
    ROUND((ytd_revenue - LAG(ytd_revenue) OVER (ORDER BY year)) * 100.0
          / NULLIF(LAG(ytd_revenue) OVER (ORDER BY year), 0), 1) AS yoy_growth_pct
FROM ytd_current
ORDER BY year;


-- Same-store sales (untuk retail — exclude toko baru)
WITH store_vintage AS (
    -- Toko yang sudah ada minimal 2 tahun
    SELECT store_sk
    FROM gold.dim_store
    WHERE opened_date <= CURRENT_DATE - INTERVAL '2 years'
),
comparable_sales AS (
    SELECT
        d.year,
        SUM(fs.revenue) AS comparable_revenue
    FROM gold.fact_sales fs
    JOIN gold.dim_date d ON d.date_sk = fs.date_sk
    JOIN store_vintage sv ON sv.store_sk = fs.store_sk  -- only comparable stores
    WHERE d.year IN (2023, 2024)
    GROUP BY d.year
)
SELECT
    year,
    comparable_revenue,
    LAG(comparable_revenue) OVER (ORDER BY year) AS prior_year,
    ROUND((comparable_revenue - LAG(comparable_revenue) OVER (ORDER BY year)) * 100.0
          / NULLIF(LAG(comparable_revenue) OVER (ORDER BY year), 0), 1) AS same_store_yoy_pct
FROM comparable_sales
ORDER BY year;
```

---

## 9. Performance Optimization

### 9.1 Materialized Views

```
MATERIALIZED VIEW = Hasil query yang di-cache sebagai tabel fisik.
Tidak di-compute ulang setiap kali di-query — performa jauh lebih cepat.

KAPAN pakai:
  ✅ Query agregasi berat yang sering dipakai (dashboard, BI tools)
  ✅ JOIN kompleks antar tabel besar
  ✅ Sub-query yang lambat dan hasilnya relatif stabil
  ✅ Pre-compute untuk laporan harian/mingguan

KAPAN tidak pakai:
  ❌ Data harus real-time (MV tidak update otomatis)
  ❌ Storage sangat terbatas
  ❌ Tabel sumber berubah sangat sering (refresh overhead besar)
```

```sql
-- Materialized view untuk dashboard KPI harian
CREATE MATERIALIZED VIEW gold.mv_kpi_daily AS
SELECT
    d.date_actual,
    d.date_sk,
    d.day_of_week_name,
    d.is_weekend,
    d.year,
    d.month_num,
    d.quarter_num,
    -- Revenue KPIs
    COUNT(DISTINCT fs.customer_sk)                       AS active_customers,
    COUNT(fs.sale_sk)                                    AS total_orders,
    SUM(fs.quantity)                                     AS total_units,
    ROUND(SUM(fs.revenue), 2)                            AS total_revenue,
    ROUND(SUM(fs.revenue - fs.cost_of_goods), 2)         AS gross_profit,
    ROUND(SUM(fs.revenue) / NULLIF(COUNT(fs.sale_sk), 0), 2) AS avg_order_value,
    ROUND((SUM(fs.revenue - fs.cost_of_goods)) * 100.0
          / NULLIF(SUM(fs.revenue), 0), 2)               AS gross_margin_pct,
    -- New vs returning
    COUNT(DISTINCT CASE WHEN c.is_first_order THEN fs.customer_sk END) AS new_customers
FROM gold.fact_sales fs
JOIN gold.dim_date     d ON d.date_sk     = fs.date_sk
JOIN gold.dim_customer c ON c.customer_sk = fs.customer_sk
GROUP BY d.date_actual, d.date_sk, d.day_of_week_name, d.is_weekend,
         d.year, d.month_num, d.quarter_num
WITH DATA;   -- populate immediately

CREATE UNIQUE INDEX ON gold.mv_kpi_daily (date_sk);   -- untuk CONCURRENT refresh
CREATE INDEX ON gold.mv_kpi_daily (date_actual);
CREATE INDEX ON gold.mv_kpi_daily (year, month_num);


-- REFRESH CONCURRENTLY: tidak lock tabel saat refresh (butuh unique index)
REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_kpi_daily;

-- Schedule via pg_cron (run setiap jam)
SELECT cron.schedule('refresh-mv-kpi', '0 * * * *',
    'REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_kpi_daily');


-- Cek kapan terakhir refresh
SELECT
    schemaname,
    matviewname,
    ispopulated,
    pg_size_pretty(pg_total_relation_size(schemaname||'.'||matviewname)) AS size
FROM pg_matviews
WHERE schemaname = 'gold';


-- Dependency tracking: jika MV bergantung pada MV lain
-- Refresh dalam urutan yang benar
CREATE OR REPLACE PROCEDURE gold.refresh_all_mvs() LANGUAGE plpgsql AS $$
BEGIN
    -- Base MVs dulu (tidak ada dependency)
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_kpi_daily;
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_sales_monthly;
    -- Derived MVs (bergantung pada base)
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_customer_segment_monthly;
    REFRESH MATERIALIZED VIEW CONCURRENTLY gold.mv_product_performance;
    RAISE NOTICE 'All MVs refreshed at %', NOW();
END;
$$;
```

---

### 9.2 Partitioning & Pruning

```
PARTITION PRUNING = PostgreSQL otomatis hanya scan partisi yang relevan
berdasarkan WHERE clause.

Kunci: WHERE clause HARUS menggunakan partition key column langsung.
Hindari: fungsi pada partition key yang mencegah pruning.
```

```sql
-- ✅ Partition pruning aktif — hanya scan partisi Januari 2024
EXPLAIN ANALYZE
SELECT * FROM gold.fact_sales
WHERE date_sk BETWEEN 20240101 AND 20240131;
-- Output: "Partitions selected: 1 of 24"

-- ✅ Pruning dengan kondisi tahun
EXPLAIN ANALYZE
SELECT SUM(revenue) FROM gold.fact_sales
WHERE date_sk >= 20240101 AND date_sk < 20250101;
-- Output: "Partitions selected: 12 of 24"

-- ❌ Pruning TIDAK aktif — fungsi pada partition key
-- PostgreSQL tidak bisa prune karena harus evaluasi setiap row dulu
EXPLAIN ANALYZE
SELECT * FROM gold.fact_sales
WHERE TO_DATE(date_sk::TEXT, 'YYYYMMDD') BETWEEN '2024-01-01' AND '2024-01-31';
-- Output: "Partitions selected: 24 of 24" — scan semua!

-- FIX: gunakan date_sk langsung
SELECT * FROM gold.fact_sales
WHERE date_sk BETWEEN 20240101 AND 20240131;   -- ✅


-- Enable partition pruning (default ON di PostgreSQL 12+)
SET enable_partition_pruning = ON;

-- Dynamic pruning (runtime pruning berdasarkan parameter)
PREPARE get_monthly_sales(INT) AS
    SELECT SUM(revenue) FROM gold.fact_sales WHERE date_sk / 100 = $1;
    -- $1 = 202406 → akan prune ke partisi Juni 2024

-- Automatic partition creation untuk future dates
CREATE OR REPLACE FUNCTION etl.ensure_fact_partition(p_date DATE) RETURNS void AS $$
DECLARE
    v_name  TEXT := 'fact_sales_' || TO_CHAR(p_date, 'YYYY_MM');
    v_start INT  := TO_CHAR(DATE_TRUNC('month', p_date), 'YYYYMMDD')::INT;
    v_end   INT  := TO_CHAR(DATE_TRUNC('month', p_date) + '1 month', 'YYYYMMDD')::INT;
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_tables WHERE tablename = v_name AND schemaname = 'gold'
    ) THEN
        EXECUTE FORMAT(
            'CREATE TABLE gold.%I PARTITION OF gold.fact_sales FOR VALUES FROM (%s) TO (%s)',
            v_name, v_start, v_end
        );
        RAISE NOTICE 'Created partition: %', v_name;
    END IF;
END;
$$ LANGUAGE plpgsql;
```

---

### 9.3 Columnar Storage Konsep

```
ROW STORAGE (Heap/PostgreSQL default):
  Row 1: [id=1, name='Alice', city='Jakarta', revenue=5000]
  Row 2: [id=2, name='Bob',   city='Surabaya', revenue=3000]
  Row 3: [id=3, name='Carol', city='Jakarta', revenue=8000]
  Semua data 1 row disimpan bersama → cepat untuk SELECT * (OLTP)

COLUMNAR STORAGE (Parquet, Arrow, cstore_fdw, Redshift, BigQuery):
  id column:      [1, 2, 3, ...]
  name column:    ['Alice', 'Bob', 'Carol', ...]
  city column:    ['Jakarta', 'Surabaya', 'Jakarta', ...]
  revenue column: [5000, 3000, 8000, ...]
  Semua data 1 kolom disimpan bersama → cepat untuk SELECT SUM(revenue) (OLAP)

KEUNTUNGAN COLUMNAR:
  1. Compression jauh lebih baik (nilai sejenis dalam satu blok)
  2. Baca hanya kolom yang diperlukan → I/O jauh lebih sedikit
  3. SIMD vectorized operations untuk aggregasi
  4. Cocok untuk wide tables (ratusan kolom, hanya beberapa yang di-query)

POSTGRESQL NATIVE vs COLUMNAR:
  PostgreSQL native = row store (heap)
  Untuk columnar di PostgreSQL:
    - pg_cron + cstore_fdw (Citus Data, deprecated)
    - TimescaleDB Columnstore
    - DuckDB (analytical engine, bisa baca PostgreSQL tables)
    - Export ke Parquet + query via DuckDB atau Apache Arrow

BEST PRACTICE di PostgreSQL DWH:
  - Gunakan CLUSTER command untuk physical ordering berdasarkan partition key
  - Gunakan BRIN index (Block Range Index) pada sequential columns
  - Pakai pg_compress untuk columnar-like compression (TOAST)
  - Pertimbangkan move ke Redshift/BigQuery/Snowflake untuk data > 1TB
```

```sql
-- Simulasi columnar benefit dengan CLUSTER (order physical rows by date_sk)
-- Membuat scan range lebih efisien seperti "columnar" untuk time-range queries
CLUSTER gold.fact_sales_2024_06 USING idx_fact_sales_2024_06_date;

-- BRIN index: sangat kecil, efisien untuk kolom yang nilai-nya meningkat seiring waktu
CREATE INDEX idx_fact_sales_brin_date ON gold.fact_sales USING BRIN (date_sk)
    WITH (pages_per_range = 32);
-- BRIN cocok karena date_sk increasing → rows per blok diskontinyu

-- DuckDB untuk columnar query dari PostgreSQL (alternatif jika butuh OLAP cepat)
-- Di DuckDB shell:
-- INSTALL postgres; LOAD postgres;
-- ATTACH 'dbname=warehouse user=dw_reader' AS pg (TYPE POSTGRES);
-- SELECT SUM(revenue), category_name FROM pg.gold.fact_sales
-- JOIN pg.gold.dim_product USING (product_sk) GROUP BY category_name;
-- → DuckDB columnar engine, baca dari PostgreSQL → jauh lebih cepat untuk analitik
```

---

### 9.4 Pre-aggregation Strategy

```
PRE-AGGREGATION = Hitung dan simpan hasil agregasi populer sebelumnya
agar tidak dihitung ulang saat query.

3 PENDEKATAN:
  1. Materialized View (otomatis, di-maintain oleh PG)
  2. Summary Table (manual, lebih kontrol, lebih flexible)
  3. Rollup Table (hirarki: harian → mingguan → bulanan → tahunan)

KAPAN perlu pre-aggregation?
  - Query yang sama dijalankan berulang kali (BI dashboard)
  - Aggregasi dari tabel > 100M rows
  - Response time target < 1 detik
  - User tidak butuh real-time (toleransi lag 15-60 menit)
```

```sql
-- Summary table: lebih flexible dari MV (bisa partial update)
CREATE TABLE gold.agg_sales_daily (
    agg_id          BIGSERIAL PRIMARY KEY,
    date_sk         INT NOT NULL REFERENCES gold.dim_date (date_sk),
    customer_segment VARCHAR(50) NOT NULL DEFAULT 'ALL',
    category_name   VARCHAR(200) NOT NULL DEFAULT 'ALL',
    region          VARCHAR(100) NOT NULL DEFAULT 'ALL',
    -- Pre-computed measures
    total_orders    INT NOT NULL DEFAULT 0,
    total_units     INT NOT NULL DEFAULT 0,
    total_revenue   NUMERIC(20, 4) NOT NULL DEFAULT 0,
    total_cogs      NUMERIC(20, 4) NOT NULL DEFAULT 0,
    unique_customers INT NOT NULL DEFAULT 0,
    -- Metadata
    computed_at     TIMESTAMPTZ DEFAULT NOW(),
    UNIQUE (date_sk, customer_segment, category_name, region)
);

CREATE INDEX idx_agg_daily_date ON gold.agg_sales_daily (date_sk);

-- Populate daily aggregation (run setiap hari setelah ETL)
INSERT INTO gold.agg_sales_daily (
    date_sk, customer_segment, category_name, region,
    total_orders, total_units, total_revenue, total_cogs, unique_customers
)
SELECT
    fs.date_sk,
    COALESCE(c.segment,      'Unknown') AS customer_segment,
    COALESCE(p.category_name,'Unknown') AS category_name,
    COALESCE(st.region,      'Unknown') AS region,
    COUNT(fs.sale_sk)                   AS total_orders,
    SUM(fs.quantity)                    AS total_units,
    SUM(fs.revenue)                     AS total_revenue,
    SUM(fs.cost_of_goods)               AS total_cogs,
    COUNT(DISTINCT fs.customer_sk)      AS unique_customers
FROM gold.fact_sales fs
JOIN gold.dim_date     d  ON d.date_sk     = fs.date_sk
JOIN gold.dim_customer c  ON c.customer_sk = fs.customer_sk
JOIN gold.dim_product  p  ON p.product_sk  = fs.product_sk
JOIN gold.dim_store    st ON st.store_sk   = fs.store_sk
WHERE d.date_actual = CURRENT_DATE - 1   -- hanya kemarin (incremental)
GROUP BY fs.date_sk, c.segment, p.category_name, st.region
ON CONFLICT (date_sk, customer_segment, category_name, region) DO UPDATE SET
    total_orders    = EXCLUDED.total_orders,
    total_revenue   = EXCLUDED.total_revenue,
    computed_at     = NOW();


-- Rollup table: harian → bulanan (rollup 30x lebih sedikit rows)
CREATE MATERIALIZED VIEW gold.mv_agg_sales_monthly AS
SELECT
    d.year * 100 + d.month_num AS month_sk,   -- YYYYMM
    d.year,
    d.month_num,
    customer_segment,
    category_name,
    region,
    SUM(total_orders)     AS total_orders,
    SUM(total_units)      AS total_units,
    SUM(total_revenue)    AS total_revenue,
    SUM(total_cogs)       AS total_cogs,
    -- Note: SUM unique_customers di sini tidak akurat untuk monthly unique!
    -- Harus re-compute dari fact table untuk accurate unique counts
    SUM(unique_customers) AS approx_unique_customers
FROM gold.agg_sales_daily agg
JOIN gold.dim_date d ON d.date_sk = agg.date_sk
GROUP BY d.year, d.month_num, customer_segment, category_name, region;

CREATE UNIQUE INDEX ON gold.mv_agg_sales_monthly
    (month_sk, customer_segment, category_name, region);


-- Dashboard query: gunakan pre-agg table (microseconds vs seconds)
-- ❌ Query langsung dari fact table (lambat untuk range panjang)
SELECT SUM(revenue) FROM gold.fact_sales fs
JOIN gold.dim_date d ON d.date_sk = fs.date_sk
WHERE d.year = 2024;

-- ✅ Query dari pre-agg table (jauh lebih cepat)
SELECT SUM(total_revenue) FROM gold.agg_sales_daily agg
JOIN gold.dim_date d ON d.date_sk = agg.date_sk
WHERE d.year = 2024 AND customer_segment = 'ALL' AND category_name = 'ALL' AND region = 'ALL';
```

---

### 9.5 Index Strategy di Warehouse

```
INDEX DI DWH berbeda dari OLTP:
  OLTP: banyak index kecil, sering diupdate, optimasi per-row lookup
  DWH: sedikit index strategis, batch insert, optimasi range scan & aggregasi

PANDUAN INDEX DI WAREHOUSE:
  1. Surrogate key (PK) — selalu ada, butuh untuk JOIN
  2. Natural key — untuk ETL idempotency (UPSERT)
  3. Partition key — otomatis di partitioned table
  4. Foreign key di fact table — INDEX untuk setiap FK (JOIN performance)
  5. Date SK — selalu index, paling sering di-filter
  6. Low-cardinality filter columns — partial index atau tidak sama sekali
  7. BRIN index — untuk kolom sequential besar (event_ts, date_sk)
  8. Hindari: terlalu banyak index → INSERT/COPY lambat

MONITORING: pg_stat_user_indexes untuk track usage
```

```sql
-- Index blueprint untuk typical DWH

-- FACT TABLE
CREATE TABLE gold.fact_sales (
    sale_sk     BIGSERIAL,
    date_sk     INT NOT NULL,
    customer_sk BIGINT NOT NULL,
    product_sk  BIGINT NOT NULL,
    store_sk    BIGINT NOT NULL,
    order_id    VARCHAR(100),
    quantity    INT,
    revenue     NUMERIC(15,4),
    PRIMARY KEY (sale_sk, date_sk)   -- include partition key untuk partitioned tables
) PARTITION BY RANGE (date_sk);

-- Indexes: hanya FK yang sering dipakai dalam JOIN
CREATE INDEX idx_fact_sales_date     ON gold.fact_sales (date_sk);        -- selalu
CREATE INDEX idx_fact_sales_customer ON gold.fact_sales (customer_sk);    -- sering join
CREATE INDEX idx_fact_sales_product  ON gold.fact_sales (product_sk);     -- sering join

-- Composite index untuk query dengan multiple filter (urutan: date dulu, karena selectivity lebih tinggi)
CREATE INDEX idx_fact_sales_date_product ON gold.fact_sales (date_sk, product_sk);

-- Natural key index untuk idempotent UPSERT
CREATE UNIQUE INDEX idx_fact_sales_order_id ON gold.fact_sales (order_id);

-- BRIN index: untuk date_sk yang meningkat monoton (sangat kecil, cocok untuk DWH)
CREATE INDEX idx_fact_sales_brin ON gold.fact_sales USING BRIN (date_sk)
    WITH (pages_per_range = 128);


-- DIMENSION TABLE
CREATE INDEX idx_dim_customer_nk      ON gold.dim_customer (customer_id);
CREATE INDEX idx_dim_customer_current ON gold.dim_customer (customer_id) WHERE is_current = TRUE;
CREATE INDEX idx_dim_product_nk       ON gold.dim_product (product_id) WHERE is_current = TRUE;


-- Monitor index effectiveness
SELECT
    schemaname,
    tablename,
    indexname,
    idx_scan        AS times_used,
    idx_tup_read    AS tuples_read,
    idx_tup_fetch   AS tuples_fetched,
    pg_size_pretty(pg_relation_size(indexrelid)) AS index_size
FROM pg_stat_user_indexes
WHERE schemaname = 'gold'
ORDER BY idx_scan ASC;   -- index yang jarang dipakai → kandidat untuk drop


-- Unused indexes (tidak pernah dipakai sejak last pg_stat_reset)
SELECT indexname, tablename,
       pg_size_pretty(pg_relation_size(indexrelid)) AS wasted_size
FROM pg_stat_user_indexes
WHERE schemaname = 'gold'
  AND idx_scan = 0
  AND indexrelid NOT IN (SELECT conindid FROM pg_constraint WHERE contype IN ('p', 'u'));
-- Pertimbangkan DROP untuk index dengan idx_scan = 0 setelah beberapa bulan
```

---

## 10. Anti-patterns

### 10.1 Tidak Define Grain di Fact Table

```
❌ MASALAH: Grain tidak didefinisikan dengan jelas
  → Double-counting saat aggregasi
  → JOIN menghasilkan row explosion
  → Tim analitik bingung cara query

Contoh buruk: fact_sales tanpa grain yang jelas
  Apakah 1 row = 1 order? 1 item? 1 order line?

✅ SOLUSI: Definisikan grain secara eksplisit SEBELUM buat tabel
  Dan enforce dengan UNIQUE constraint di kolom grain
```

```sql
-- ❌ Anti-pattern: grain tidak jelas, double-count
CREATE TABLE fact_sales_bad (
    customer_sk BIGINT,
    product_sk  BIGINT,
    date_sk     INT,
    revenue     NUMERIC   -- revenue ini per order? per item? total?
);
-- Query SUM(revenue) bisa double-count jika ada multiple rows per order!

-- ✅ Best practice: grain eksplisit + constraint
-- Grain: 1 row = 1 order line item (order_id + item_sequence)
CREATE TABLE fact_sales_good (
    sale_sk        BIGSERIAL PRIMARY KEY,
    -- Grain columns (kombinasi harus unik)
    order_id       VARCHAR(100) NOT NULL,
    order_item_seq INT NOT NULL,
    -- Degenerate dimensions
    order_date_sk  INT NOT NULL,
    customer_sk    BIGINT NOT NULL,
    product_sk     BIGINT NOT NULL,
    -- Measures
    quantity       INT NOT NULL,
    unit_price     NUMERIC(15,4) NOT NULL,
    revenue        NUMERIC(15,4) NOT NULL,   -- unit_price * quantity (1 item)
    -- Grain constraint (enforce tidak ada duplikat)
    UNIQUE (order_id, order_item_seq)
);
-- Dokumentasikan grain di comment tabel!
COMMENT ON TABLE fact_sales_good IS
    'GRAIN: 1 row = 1 order line item. Revenue = per-item, NOT per-order. JOIN ke fact_orders untuk order-level metrics.';
```

---

### 10.2 Terlalu Banyak NULL di Fact Table

```
❌ MASALAH: NULL di measure columns fact table
  - NULL != 0 dalam aggregasi (SUM, AVG mengabaikan NULL → hasil menyesatkan)
  - NULL di FK columns → join menghasilkan row hilang (LEFT JOIN noise)
  - Sulit debugging: "Kenapa revenue saya kurang?"

✅ SOLUSI:
  - Measure columns: NOT NULL DEFAULT 0
  - FK columns: NOT NULL DEFAULT 0 (gunakan reserved surrogate key)
  - Optional dimensions: gunakan reserved SK -1 (Not Applicable)
```

```sql
-- ❌ Anti-pattern: banyak NULL di fact table
CREATE TABLE fact_sales_bad (
    customer_sk  BIGINT,    -- bisa NULL!
    promo_sk     BIGINT,    -- NULL jika tidak ada promo
    revenue      NUMERIC,   -- bisa NULL!
    discount     NUMERIC    -- NULL jika tidak ada diskon
);
-- SUM(revenue) mengabaikan NULL → laporan revenue undercount
-- JOIN ke dim_customer tanpa customer_sk = row hilang di report

-- ✅ Best practice: NOT NULL + reserved key
CREATE TABLE fact_sales_good (
    customer_sk  BIGINT NOT NULL DEFAULT 0,      -- 0 = unknown customer
    promo_sk     BIGINT NOT NULL DEFAULT -1,     -- -1 = no promotion (not applicable)
    revenue      NUMERIC(15,4) NOT NULL DEFAULT 0,
    discount     NUMERIC(15,4) NOT NULL DEFAULT 0
);
-- SUM(revenue) selalu akurat, tidak ada NULL
-- JOIN ke dim_customer: customer_sk=0 join ke row 'Unknown Customer' → tetap muncul
```

---

### 10.3 Dimension tanpa Surrogate Key

```
❌ MASALAH: Pakai natural key sebagai PK di dimension table
  - SCD Type 2 tidak bisa diimplementasi (natural key sama untuk tiap versi)
  - Source system bisa ubah format natural key
  - Performance join lebih lambat (string vs integer)
  - Exposing internal system keys ke DWH

✅ SOLUSI: Selalu pakai BIGSERIAL surrogate key sebagai PK di setiap dim
```

```sql
-- ❌ Anti-pattern: natural key sebagai PK
CREATE TABLE dim_customer_bad (
    customer_id VARCHAR(50) PRIMARY KEY,  -- natural key!
    full_name   VARCHAR(200),
    city        VARCHAR(100)
);
-- Problem: tidak bisa SCD Type 2 (customer_id harus unik per row)
-- Problem: fact table JOIN ke string PK = lebih lambat

-- ✅ Best practice: surrogate key
CREATE TABLE dim_customer_good (
    customer_sk  BIGSERIAL PRIMARY KEY,            -- surrogate key
    customer_id  VARCHAR(50) NOT NULL,             -- natural key (tetap ada)
    full_name    VARCHAR(200),
    city         VARCHAR(100),
    valid_from   DATE NOT NULL,
    valid_to     DATE NOT NULL DEFAULT '9999-12-31',
    is_current   BOOLEAN NOT NULL DEFAULT TRUE,
    UNIQUE (customer_id, valid_from)               -- prevent duplicate versions
);
CREATE INDEX idx_dim_customer_nk ON dim_customer_good (customer_id);
```

---

### 10.4 Tidak Ada Audit Column

```
❌ MASALAH: Tabel tanpa audit columns
  - Tidak bisa incremental load (tidak tahu mana yang baru)
  - Tidak bisa debug jika data bermasalah ("kapan row ini masuk?")
  - Tidak bisa trace lineage ("dari sistem mana data ini berasal?")
  - Compliance audit tidak memungkinkan

✅ SOLUSI: Tambahkan minimal 3 audit columns di setiap tabel DWH
  _loaded_at, _source_system, _batch_id
```

```sql
-- ❌ Anti-pattern: tidak ada audit column
CREATE TABLE fact_sales_bad (
    customer_sk BIGINT, product_sk BIGINT,
    revenue NUMERIC
    -- Tidak ada timestamp, tidak ada source info!
);

-- ✅ Best practice: audit columns wajib
CREATE TABLE fact_sales_good (
    sale_sk        BIGSERIAL PRIMARY KEY,
    customer_sk    BIGINT NOT NULL DEFAULT 0,
    product_sk     BIGINT NOT NULL DEFAULT 0,
    revenue        NUMERIC(15,4) NOT NULL DEFAULT 0,
    -- Audit columns (wajib!)
    _loaded_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _source_system VARCHAR(100) NOT NULL DEFAULT 'unknown',
    _batch_id      VARCHAR(100),
    _is_correction BOOLEAN NOT NULL DEFAULT FALSE
);
```

---

### 10.5 Skip Staging Layer

```
❌ MASALAH: Load langsung dari source ke Gold (tanpa Bronze/Silver/Staging)
  - Tidak ada safety net jika transformasi salah
  - Tidak bisa re-process jika ada bug logic
  - Data asli sudah berubah di sumber → tidak bisa debug
  - Susah audit trail

✅ SOLUSI: SELALU ada minimal 2 layer (Raw + Clean) sebelum Gold
  Ikuti Medallion: Bronze → Silver → Gold
  Atau minimal: Staging → Target

ATURAN EMAS: Data asli TIDAK PERNAH dihapus dari Bronze/Raw layer.
             Gold bisa di-rebuild kapanpun dari Bronze.
```

---

### 10.6 Over-normalize Warehouse

```
❌ MASALAH: Warehouse menggunakan 3NF seperti OLTP
  - Terlalu banyak JOIN untuk query sederhana
  - Query analitik lambat (BI tools tidak optimal dengan banyak JOIN)
  - Kurang intuitif untuk analis bisnis

✅ SOLUSI: DWH seharusnya DENORMALIZED (Star Schema)
  Dimensi boleh redundan (city, province, region di dim_customer)
  untuk menghindari JOIN chain yang panjang

  Star Schema: fact JOIN 1-2 dim → langsung hasil
  3NF: fact → order → customer → address → city → region → ... → 6 JOINs!
```

```sql
-- ❌ Anti-pattern: over-normalized dimension (seperti OLTP)
SELECT f.revenue, city.city_name, region.region_name
FROM fact_sales f
JOIN dim_customer c    ON c.customer_sk = f.customer_sk
JOIN dim_address  addr ON addr.address_sk = c.current_address_sk
JOIN dim_city     city ON city.city_sk = addr.city_sk
JOIN dim_region   reg  ON reg.region_sk = city.region_sk;
-- 4 JOINs hanya untuk dapat city dan region!

-- ✅ Best practice: denormalize ke satu dim_customer
SELECT f.revenue, c.city, c.region
FROM fact_sales f
JOIN dim_customer c ON c.customer_sk = f.customer_sk;
-- 1 JOIN! Storage tradeoff sangat kecil dibanding performa gain
```

---

## 11. Best Practices Checklist

### 11.1 Checklist Desain Fact Table Baru

```
SEBELUM CREATE TABLE:

[ ] Grain didefinisikan secara eksplisit dan tertulis di komentar tabel
    → "1 row = ____"

[ ] Fact type ditentukan: transactional / periodic snapshot / accumulating snapshot

[ ] Semua FK ke dimension tabel yang akan digunakan sudah ada / direncanakan
    → Termasuk dim_date (mandatory!)

[ ] Additive vs semi-additive vs non-additive measures sudah diklasifikasi

[ ] Grain constraint (UNIQUE) sudah direncanakan

SAAT DESAIN DDL:

[ ] Semua measure columns: NUMERIC(precision, scale) NOT NULL DEFAULT 0
[ ] Semua FK columns: BIGINT NOT NULL DEFAULT 0 (reserved SK untuk unknown)
[ ] Date FK menggunakan INT (YYYYMMDD) bukan DATE
[ ] Partition key ditentukan (biasanya date_sk) dan partition strategy sudah clear
[ ] Audit columns ada: _loaded_at, _source_system, _batch_id
[ ] Grain UNIQUE constraint ditambahkan
[ ] Indexes pada FK yang paling sering di-JOIN
[ ] COMMENT ON TABLE berisi deskripsi grain dan sumber data

SETELAH CREATE TABLE:

[ ] Reserved surrogate key rows di semua dimensi sudah ada (SK = 0, SK = -1)
[ ] ETL procedure sudah di-test dengan data sampel
[ ] Data quality rules sudah didefinisikan di etl.dq_rules
[ ] Partisi future sudah dibuat (minimal 3 bulan ke depan)
[ ] ANALYZE dijalankan setelah initial load
[ ] Query plan di-review dengan EXPLAIN ANALYZE
```

---

### 11.2 Checklist Desain Dimension Table Baru

```
SEBELUM CREATE TABLE:

[ ] Tentukan SCD type yang akan dipakai (Type 1 / 2 / 3 / 6)
    → Apakah history perlu di-track? Atribut mana yang berubah?

[ ] Identifikasi natural key (kolom unik dari sumber)

[ ] Tentukan apakah dimension ini CONFORMED (dipakai multiple fact tables)?
    → Jika ya, pastikan tidak ada duplikasi definisi

[ ] Identifikasi semua role-playing scenarios (dim_date → multiple FKs di fact)

SAAT DESAIN DDL:

[ ] Surrogate key: BIGSERIAL PRIMARY KEY (bukan natural key!)
[ ] Natural key: kolom terpisah dengan INDEX
[ ] SCD columns (jika Type 2): valid_from, valid_to, is_current
[ ] UNIQUE constraint: (natural_key) WHERE is_current = TRUE (untuk Type 2)
[ ] String columns: NOT NULL DEFAULT 'Unknown' (bukan NULL)
[ ] Boolean flags: NOT NULL DEFAULT FALSE
[ ] Audit columns: dwh_created_at, dwh_updated_at, source_system
[ ] COMMENT ON TABLE: deskripsi, source system, SCD type

SETELAH CREATE TABLE:

[ ] Reserved rows diinsert: SK=0 (Unknown), SK=-1 (Not Applicable) jika relevan
[ ] Semua fact tables yang akan JOIN ke dim ini sudah update FK constraint
[ ] SCD ETL function sudah di-test (Type 2: expire + insert new, tidak update in-place)
[ ] Index pada natural key dan is_current aktif
[ ] Initial load dari sumber dijalankan dan diverifikasi row count
```

---

### 11.3 Checklist Sebelum Go-Live Warehouse

```
SCHEMA & DATA MODEL:

[ ] Semua fact tables sudah ada COMMENT ON TABLE dengan grain statement
[ ] Semua dimension tables sudah ada SCD type documentation
[ ] dim_date sudah di-populate minimal 5 tahun ke depan
[ ] Reserved surrogate keys (SK=0) sudah ada di semua dim tables
[ ] Partisi fact tables sudah dibuat untuk 6 bulan ke depan
[ ] Naming convention konsisten di seluruh schema

ETL & PIPELINE:

[ ] Pipeline watermark table (etl.pipeline_watermark) setup
[ ] Data quality rules (etl.dq_rules) didefinisikan untuk semua staging tables
[ ] Quarantine table ada untuk menampung invalid records
[ ] Idempotency test: jalankan ETL 2x dengan batch yang sama → hasil identik
[ ] Late-arriving data test: load data dengan tanggal kemarin → handled correctly
[ ] Full refresh test: truncate + reload tidak corrupt data

PERFORMANCE:

[ ] Indexes pada semua FK di fact tables
[ ] EXPLAIN ANALYZE pada 5 query dashboard paling penting
    → Semua menggunakan Index Scan / Bitmap Index Scan (bukan Seq Scan pada tabel besar)
[ ] Partition pruning dikonfirmasi aktif (EXPLAIN menunjukkan partisi terpilih)
[ ] Materialized views di-setup dan jadwal refresh dikonfigurasi
[ ] pg_stat_statements enabled untuk monitoring query lambat
[ ] ANALYZE dijalankan setelah initial data load

SECURITY & ACCESS:

[ ] Read-only role untuk BI tools & analysts (tidak bisa DROP/UPDATE/DELETE)
[ ] ETL role dengan hak terbatas: INSERT/UPDATE pada tabel tertentu saja
[ ] Admin role hanya untuk DBA (CREATE/DROP/TRUNCATE)
[ ] Row Level Security (RLS) dikonfigurasi jika ada multi-tenant data
[ ] Credentials di environment variables / secret manager (TIDAK hardcode)
[ ] pg_hba.conf dikonfigurasi: hanya koneksi SSL dari IP yang diizinkan

MONITORING & ALERTING:

[ ] Alert setup: ETL gagal → notifikasi ke Slack/email dalam 5 menit
[ ] Alert setup: Consumer lag tinggi (jika ada Kafka source)
[ ] Alert setup: Disk usage > 80% di PostgreSQL server
[ ] Dashboard monitoring: pipeline run history, rows loaded per batch
[ ] Query slow log dikonfigurasi: log_min_duration_statement = 5000 (5 detik)
[ ] pg_cron schedule untuk: refresh MV, partition maintenance, VACUUM

DOCUMENTATION & HANDOVER:

[ ] Data dictionary / catalog terupdate (nama tabel, kolom, tipe, deskripsi)
[ ] ERD (Entity Relationship Diagram) schema Gold layer tersedia
[ ] Runbook ETL: cara restart pipeline jika gagal, cara debug error umum
[ ] Query examples untuk 10 analisis bisnis yang paling sering diminta
[ ] Kontak on-call jika ada issue produksi
```

---

## Quick Reference — Data Warehouse

### Pilih Schema Design

```
Q: Data dari 1 proses bisnis?          → Star Schema
Q: Dimensi besar butuh normalisasi?   → Snowflake Schema
Q: Multiple proses bisnis terintegrasi? → Galaxy Schema
Q: Data mentah + analytics?           → Medallion (Bronze/Silver/Gold)
```

### Pilih SCD Type

```
Atribut tidak pernah berubah            → SCD Type 0
Koreksi / tidak butuh history           → SCD Type 1
History penuh (default pilihan)         → SCD Type 2
Hanya butuh current vs 1 level prev    → SCD Type 3
History di tabel terpisah              → SCD Type 4
Current + history + original sekaligus → SCD Type 6
```

### Pilih Fact Type

```
Event terjadi (penjualan, klik, log)     → Transactional Fact
Snapshot harian/mingguan (stok, saldo)   → Periodic Snapshot
Pipeline multi-stage (order lifecycle)   → Accumulating Snapshot
```

### ETL Loading Cheat Sheet

```
Tabel kecil, tidak ada history tracking → Full Load (TRUNCATE + INSERT)
Tabel besar, ada timestamp perubahan    → Incremental (watermark)
Data bisa update setelah di-insert      → Upsert (ON CONFLICT DO UPDATE)
Butuh rollback & audit trail            → Staging → Silver → Gold
```

### DWH Index Priority

```
1. Primary key (surrogate) → always
2. Natural key index       → always (for ETL upsert)
3. date_sk on fact tables  → always
4. Other FK on fact tables → for commonly JOINed dims
5. Partial index (is_current = TRUE) on SCD2 dims → always
6. BRIN on sequential timestamp/date cols → for large tables
```

---

*Knowledge base ini adalah referensi living document — update seiring perkembangan teknologi dan best practices.*
