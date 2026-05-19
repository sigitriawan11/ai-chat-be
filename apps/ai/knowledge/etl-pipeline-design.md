# ETL Pipeline Design Knowledge Base

> **Audience**: AI Data Engineer Agent — gunakan dokumen ini sebagai referensi utama untuk menjawab pertanyaan tentang ETL/ELT pipeline design, orchestration, dan data engineering best practices.

---

## 1. ETL vs ELT

### Konsep

**ETL (Extract → Transform → Load)**
Data ditransformasi di luar sistem tujuan, lalu dimuat dalam bentuk sudah bersih/terstruktur.

```
Source → [Extract] → Staging/Memory → [Transform] → [Load] → Data Warehouse
```

**ELT (Extract → Load → Transform)**
Data dimuat mentah ke sistem tujuan (Data Lake/Cloud DW), transformasi dilakukan di dalam sistem tujuan menggunakan compute engine-nya.

```
Source → [Extract] → [Load Raw] → Data Lake/DW → [Transform in-place] → Curated Layer
```

---

### Perbandingan ETL vs ELT

| Aspek | ETL | ELT |
|---|---|---|
| Lokasi transform | Middleware / ETL engine | Target system (SQL, Spark, dbt) |
| Kecepatan load | Lambat (transform dulu) | Cepat (load raw dulu) |
| Fleksibilitas re-transform | Rendah (harus re-run pipeline) | Tinggi (raw data tersimpan) |
| Cocok untuk | RDBMS, limited storage | Cloud DW, Data Lake |
| Tooling | Informatica, Talend, SSIS | dbt, Spark, BigQuery, Snowflake |
| Data history | Hanya hasil transform | Raw data selalu tersedia |
| Compute | ETL server | Target system compute |
| Kompleksitas | Pipeline kompleks | SQL-centric, lebih simple |

---

### Kapan Pakai ETL

- Target adalah **RDBMS tradisional** (PostgreSQL, MySQL, Oracle) dengan storage terbatas
- Data sensitif yang harus di-mask/encrypt **sebelum** masuk sistem tujuan
- Transform sangat kompleks dan membutuhkan custom code (Python, Java)
- Infrastruktur on-premise, tidak ada cloud compute untuk in-place transform
- Compliance: data mentah tidak boleh masuk sistem tujuan

**Contoh use case ETL:**
```
CRM (Salesforce) → Extract contacts → Clean phone numbers, mask PII
→ Standardize address format → Load ke PostgreSQL operational DB
```

---

### Kapan Pakai ELT

- Target adalah **Cloud Data Warehouse** (BigQuery, Snowflake, Redshift) dengan scalable compute
- Data volume besar, transform mahal — lebih efisien pakai warehouse compute
- Butuh **flexibility** untuk re-transform tanpa re-extract dari source
- Tim data lebih familiar dengan SQL daripada ETL tools
- Time-to-insight penting: load cepat, transform bisa menyusul

**Contoh use case ELT:**
```
App database → Extract raw events → Load ke BigQuery (Bronze layer)
→ dbt transforms: clean, model, aggregate → Gold layer untuk dashboard
```

---

## 2. Extract Phase

### 2.1 Source Types

#### Database Source
```python
# PostgreSQL extraction dengan psycopg2
import psycopg2
from contextlib import contextmanager

@contextmanager
def get_connection(config: dict):
    conn = psycopg2.connect(**config)
    try:
        yield conn
    finally:
        conn.close()

def extract_from_db(
    config: dict,
    query: str,
    batch_size: int = 10_000
) -> Generator[list[dict], None, None]:
    with get_connection(config) as conn:
        with conn.cursor(name='server_side_cursor') as cur:  # server-side cursor untuk data besar
            cur.execute(query)
            while True:
                rows = cur.fetchmany(batch_size)
                if not rows:
                    break
                columns = [desc[0] for desc in cur.description]
                yield [dict(zip(columns, row)) for row in rows]
```

#### REST API Source
```python
import httpx
import time
from typing import Generator

def extract_from_api(
    base_url: str,
    endpoint: str,
    headers: dict,
    params: dict,
    page_size: int = 100,
    max_retries: int = 3,
) -> Generator[list[dict], None, None]:
    page = 1
    while True:
        params_with_page = {**params, 'page': page, 'per_page': page_size}

        for attempt in range(max_retries):
            try:
                response = httpx.get(
                    f"{base_url}{endpoint}",
                    headers=headers,
                    params=params_with_page,
                    timeout=30.0
                )
                response.raise_for_status()
                break
            except httpx.HTTPStatusError as e:
                if e.response.status_code == 429:  # rate limit
                    retry_after = int(e.response.headers.get('Retry-After', 60))
                    time.sleep(retry_after)
                elif attempt == max_retries - 1:
                    raise
                else:
                    time.sleep(2 ** attempt)  # exponential backoff

        data = response.json()
        items = data.get('items', data if isinstance(data, list) else [])

        if not items:
            break

        yield items
        page += 1
```

#### File Source (CSV, JSON, Parquet)
```python
import pandas as pd
import pyarrow.parquet as pq
from pathlib import Path

def extract_csv(file_path: str, chunk_size: int = 50_000) -> Generator:
    for chunk in pd.read_csv(
        file_path,
        chunksize=chunk_size,
        dtype_backend='pyarrow',   # memory efficient
        on_bad_lines='warn'
    ):
        yield chunk

def extract_json(file_path: str) -> list[dict]:
    with open(file_path, 'r', encoding='utf-8') as f:
        # Handle newline-delimited JSON (NDJSON)
        if file_path.endswith('.jsonl') or file_path.endswith('.ndjson'):
            return [json.loads(line) for line in f if line.strip()]
        return json.load(f)

def extract_parquet(file_path: str, columns: list[str] | None = None) -> pd.DataFrame:
    # Parquet: columnar, supports predicate pushdown
    return pq.read_table(
        file_path,
        columns=columns  # hanya baca kolom yang dibutuhkan
    ).to_pandas()
```

---

### 2.2 Full Extract vs Incremental Extract

**Full Extract**: Ambil semua data dari source setiap kali pipeline berjalan.
- Pros: Simple, selalu consistent
- Cons: Mahal untuk tabel besar, beban tinggi ke source

**Incremental Extract**: Hanya ambil data baru/berubah sejak last extract.
- Pros: Efisien, cepat, beban rendah ke source
- Cons: Perlu tracking state, kompleksitas lebih tinggi

```sql
-- Full extract
SELECT * FROM orders;

-- Incremental extract: berdasarkan timestamp
SELECT *
FROM orders
WHERE updated_at > '2024-01-15 10:00:00'  -- watermark dari last run
  AND updated_at <= '2024-01-15 11:00:00'; -- upper bound (eksklusif waktu berjalan)

-- Incremental extract: berdasarkan sequence/auto-increment ID
SELECT *
FROM orders
WHERE order_id > 1234567  -- last_extracted_id dari state store
LIMIT 50000;
```

---

### 2.3 Change Data Capture (CDC)

CDC menangkap setiap perubahan (INSERT, UPDATE, DELETE) di source database secara real-time atau near-real-time.

**Metode CDC:**

#### 1. Log-based CDC (paling efisien)
Membaca database transaction log (WAL di PostgreSQL, binlog di MySQL).

```sql
-- PostgreSQL: aktifkan logical replication
-- postgresql.conf:
-- wal_level = logical
-- max_replication_slots = 5

-- Buat replication slot
SELECT pg_create_logical_replication_slot('etl_slot', 'pgoutput');

-- Buat publication (daftar tabel yang di-capture)
CREATE PUBLICATION etl_publication
FOR TABLE orders, customers, products;

-- Consumer (tools: Debezium, pglogical)
-- Debezium akan menghasilkan event seperti:
-- {
--   "op": "u",          -- u=update, c=create, d=delete, r=read(snapshot)
--   "before": {"order_id": 1, "status": "pending"},
--   "after":  {"order_id": 1, "status": "completed"},
--   "ts_ms": 1705312800000
-- }
```

#### 2. Trigger-based CDC
```sql
-- Buat audit/change table
CREATE TABLE orders_changes (
    change_id       BIGSERIAL PRIMARY KEY,
    operation       CHAR(1) NOT NULL,           -- I, U, D
    changed_at      TIMESTAMPTZ DEFAULT NOW(),
    order_id        INTEGER,
    old_data        JSONB,
    new_data        JSONB
);

-- Trigger
CREATE OR REPLACE FUNCTION capture_order_changes()
RETURNS TRIGGER AS $$
BEGIN
    IF TG_OP = 'DELETE' THEN
        INSERT INTO orders_changes(operation, order_id, old_data)
        VALUES ('D', OLD.order_id, row_to_json(OLD));
        RETURN OLD;
    ELSIF TG_OP = 'INSERT' THEN
        INSERT INTO orders_changes(operation, order_id, new_data)
        VALUES ('I', NEW.order_id, row_to_json(NEW));
        RETURN NEW;
    ELSE  -- UPDATE
        INSERT INTO orders_changes(operation, order_id, old_data, new_data)
        VALUES ('U', NEW.order_id, row_to_json(OLD), row_to_json(NEW));
        RETURN NEW;
    END IF;
END;
$$ LANGUAGE plpgsql;

CREATE TRIGGER orders_cdc_trigger
AFTER INSERT OR UPDATE OR DELETE ON orders
FOR EACH ROW EXECUTE FUNCTION capture_order_changes();
```

#### 3. Timestamp-based CDC (paling sederhana)
```python
# Tidak true CDC — bisa miss hard deletes
def get_cdc_query(table: str, watermark_col: str, last_watermark: str) -> str:
    return f"""
        SELECT *, NOW() AS extracted_at
        FROM {table}
        WHERE {watermark_col} > '{last_watermark}'
        ORDER BY {watermark_col}
    """
```

---

### 2.4 Handling Source Unavailability & Retry Logic

```python
import logging
from dataclasses import dataclass
from functools import wraps
import time

logger = logging.getLogger(__name__)

@dataclass
class RetryConfig:
    max_attempts: int = 3
    initial_delay: float = 1.0
    backoff_factor: float = 2.0
    max_delay: float = 60.0
    retryable_exceptions: tuple = (ConnectionError, TimeoutError)

def with_retry(config: RetryConfig):
    def decorator(func):
        @wraps(func)
        def wrapper(*args, **kwargs):
            delay = config.initial_delay
            last_exception = None

            for attempt in range(1, config.max_attempts + 1):
                try:
                    return func(*args, **kwargs)
                except config.retryable_exceptions as e:
                    last_exception = e
                    if attempt == config.max_attempts:
                        logger.error(
                            f"All {config.max_attempts} attempts failed for {func.__name__}: {e}"
                        )
                        raise

                    logger.warning(
                        f"Attempt {attempt}/{config.max_attempts} failed: {e}. "
                        f"Retrying in {delay:.1f}s..."
                    )
                    time.sleep(delay)
                    delay = min(delay * config.backoff_factor, config.max_delay)

        return wrapper
    return decorator

@with_retry(RetryConfig(max_attempts=3, initial_delay=5.0, backoff_factor=2.0))
def extract_from_source(query: str) -> list[dict]:
    # Jika source tidak available, retry otomatis
    return db.execute(query)
```

---

### 2.5 Watermark Strategy untuk Incremental Load

```python
import json
from pathlib import Path
from datetime import datetime, timezone

class WatermarkStore:
    """Simpan watermark di file, database, atau distributed store (Redis)."""

    def __init__(self, store_path: str = '/tmp/pipeline_watermarks.json'):
        self.store_path = Path(store_path)
        self._watermarks: dict = self._load()

    def _load(self) -> dict:
        if self.store_path.exists():
            return json.loads(self.store_path.read_text())
        return {}

    def get(self, pipeline_id: str, default: str = '1970-01-01T00:00:00+00:00') -> str:
        return self._watermarks.get(pipeline_id, default)

    def set(self, pipeline_id: str, watermark: str) -> None:
        self._watermarks[pipeline_id] = watermark
        self.store_path.write_text(json.dumps(self._watermarks, indent=2))

# Penggunaan dalam pipeline
watermark_store = WatermarkStore()

def run_incremental_extract(pipeline_id: str, table: str) -> list[dict]:
    last_watermark = watermark_store.get(pipeline_id)
    current_time = datetime.now(timezone.utc).isoformat()

    query = f"""
        SELECT *
        FROM {table}
        WHERE updated_at > '{last_watermark}'
          AND updated_at <= '{current_time}'
        ORDER BY updated_at
    """

    rows = extract_from_source(query)

    if rows:
        # Update watermark hanya jika extract berhasil
        watermark_store.set(pipeline_id, current_time)

    return rows
```

---

## 3. Transform Phase

### 3.1 Data Cleaning

#### Null Handling
```python
import pandas as pd
import numpy as np

def clean_nulls(df: pd.DataFrame, config: dict) -> pd.DataFrame:
    # Drop baris jika kolom kritis null
    critical_cols = config.get('not_null_cols', [])
    df = df.dropna(subset=critical_cols)

    # Fill null numerik dengan 0 atau median
    numeric_cols = df.select_dtypes(include=['number']).columns
    for col in numeric_cols:
        fill_value = config.get('numeric_fill', {}).get(col, 0)
        df[col] = df[col].fillna(fill_value)

    # Fill null string dengan 'unknown' atau ''
    string_cols = df.select_dtypes(include=['object']).columns
    for col in string_cols:
        fill_value = config.get('string_fill', {}).get(col, 'unknown')
        df[col] = df[col].fillna(fill_value)

    return df
```

```sql
-- SQL: null handling saat transform
SELECT
    order_id,
    customer_id,
    COALESCE(shipping_address, billing_address, 'No Address')  AS delivery_address,
    COALESCE(discount_amount, 0)                               AS discount_amount,
    NULLIF(phone_number, '')                                   AS phone_number,  -- '' → NULL
    CASE
        WHEN status IS NULL THEN 'unknown'
        ELSE status
    END AS order_status
FROM raw_orders;
```

#### Deduplication
```sql
-- Dedup berdasarkan business key, keep latest record
WITH ranked AS (
    SELECT *,
        ROW_NUMBER() OVER (
            PARTITION BY order_id      -- business key
            ORDER BY updated_at DESC,  -- keep latest
                     etl_loaded_at DESC
        ) AS rn
    FROM staging_orders
)
INSERT INTO clean_orders
SELECT * FROM ranked WHERE rn = 1
ON CONFLICT (order_id) DO UPDATE
    SET status = EXCLUDED.status,
        updated_at = EXCLUDED.updated_at;
```

#### Type Casting
```python
def cast_types(df: pd.DataFrame, schema: dict[str, str]) -> pd.DataFrame:
    for col, dtype in schema.items():
        if col not in df.columns:
            continue
        try:
            if dtype == 'datetime':
                df[col] = pd.to_datetime(df[col], utc=True, errors='coerce')
            elif dtype == 'numeric':
                df[col] = pd.to_numeric(df[col], errors='coerce')
            elif dtype == 'boolean':
                df[col] = df[col].map({'true': True, 'false': False, '1': True, '0': False})
            elif dtype == 'string':
                df[col] = df[col].astype(str).str.strip()
        except Exception as e:
            logger.warning(f"Failed to cast column {col} to {dtype}: {e}")
    return df

# Schema definition
ORDER_SCHEMA = {
    'order_id':     'numeric',
    'order_date':   'datetime',
    'total_amount': 'numeric',
    'is_paid':      'boolean',
    'customer_name':'string',
}
```

---

### 3.2 Data Validation & Quality Checks

```python
from dataclasses import dataclass, field
from enum import Enum

class Severity(Enum):
    WARNING = 'warning'
    ERROR = 'error'

@dataclass
class ValidationResult:
    passed: bool
    rule_name: str
    severity: Severity
    failed_rows: int = 0
    details: str = ''

class DataValidator:
    def __init__(self, df: pd.DataFrame):
        self.df = df
        self.results: list[ValidationResult] = []

    def not_null(self, column: str, severity=Severity.ERROR) -> 'DataValidator':
        failed = self.df[column].isna().sum()
        self.results.append(ValidationResult(
            passed=failed == 0,
            rule_name=f'not_null:{column}',
            severity=severity,
            failed_rows=failed,
            details=f'{failed} null values in {column}'
        ))
        return self

    def unique(self, columns: list[str], severity=Severity.ERROR) -> 'DataValidator':
        duplicates = self.df.duplicated(subset=columns).sum()
        self.results.append(ValidationResult(
            passed=duplicates == 0,
            rule_name=f'unique:{",".join(columns)}',
            severity=severity,
            failed_rows=duplicates,
        ))
        return self

    def value_range(self, column: str, min_val, max_val, severity=Severity.WARNING) -> 'DataValidator':
        out_of_range = ((self.df[column] < min_val) | (self.df[column] > max_val)).sum()
        self.results.append(ValidationResult(
            passed=out_of_range == 0,
            rule_name=f'range:{column}:[{min_val},{max_val}]',
            severity=severity,
            failed_rows=out_of_range,
        ))
        return self

    def referential_integrity(self, column: str, valid_values: set, severity=Severity.ERROR) -> 'DataValidator':
        invalid = (~self.df[column].isin(valid_values)).sum()
        self.results.append(ValidationResult(
            passed=invalid == 0,
            rule_name=f'ref_integrity:{column}',
            severity=severity,
            failed_rows=invalid,
        ))
        return self

    def validate(self, fail_on_error: bool = True) -> list[ValidationResult]:
        errors = [r for r in self.results if not r.passed and r.severity == Severity.ERROR]
        if fail_on_error and errors:
            error_msgs = [f"{r.rule_name}: {r.details}" for r in errors]
            raise ValueError(f"Data validation failed:\n" + "\n".join(error_msgs))
        return self.results

# Pemakaian
validator = DataValidator(orders_df)
results = (
    validator
    .not_null('order_id')
    .not_null('customer_id')
    .unique(['order_id'])
    .value_range('total_amount', 0, 1_000_000_000)
    .referential_integrity('status', {'pending', 'completed', 'cancelled', 'refunded'})
    .validate(fail_on_error=True)
)
```

---

### 3.3 Business Rule Transformation

```sql
-- Contoh transformasi business rules di SQL
INSERT INTO fact_orders (
    order_id,
    customer_id,
    order_date_id,
    gross_amount,
    discount_amount,
    net_amount,
    vat_amount,
    total_amount,
    order_tier,
    is_first_order,
    delivery_days
)
SELECT
    o.order_id,
    o.customer_id,
    TO_CHAR(o.order_date, 'YYYYMMDD')::INTEGER AS order_date_id,
    o.subtotal                                  AS gross_amount,
    COALESCE(o.discount_amount, 0)              AS discount_amount,
    o.subtotal - COALESCE(o.discount_amount, 0) AS net_amount,
    -- VAT 11% untuk order setelah 1 April 2022
    CASE
        WHEN o.order_date >= '2022-04-01'
        THEN (o.subtotal - COALESCE(o.discount_amount, 0)) * 0.11
        ELSE (o.subtotal - COALESCE(o.discount_amount, 0)) * 0.10
    END AS vat_amount,
    o.subtotal + CASE
        WHEN o.order_date >= '2022-04-01'
        THEN (o.subtotal - COALESCE(o.discount_amount, 0)) * 0.11
        ELSE (o.subtotal - COALESCE(o.discount_amount, 0)) * 0.10
    END AS total_amount,
    -- Business rule: tier berdasarkan nilai order
    CASE
        WHEN o.subtotal >= 10000000 THEN 'enterprise'
        WHEN o.subtotal >= 1000000  THEN 'large'
        WHEN o.subtotal >= 100000   THEN 'medium'
        ELSE 'small'
    END AS order_tier,
    -- First order flag
    CASE
        WHEN o.order_id = MIN(o.order_id) OVER (PARTITION BY o.customer_id)
        THEN TRUE ELSE FALSE
    END AS is_first_order,
    -- Delivery days
    EXTRACT(DAY FROM (o.delivered_at - o.order_date)) AS delivery_days
FROM staging_orders o
WHERE o.status IN ('completed', 'delivered');
```

---

### 3.4 Normalization vs Denormalization

**Normalization** (OLTP, 3NF): Pisahkan data ke banyak tabel, eliminasi redundansi.
**Denormalization** (OLAP/DW): Gabungkan tabel untuk performa baca, terima redundansi.

```sql
-- Normalized (OLTP) — data disimpan sekali, join saat query
CREATE TABLE customers (customer_id, customer_name, email);
CREATE TABLE orders (order_id, customer_id, order_date, total);
CREATE TABLE order_items (item_id, order_id, product_id, qty, price);
CREATE TABLE products (product_id, product_name, category_id);

-- Denormalized (OLAP) — pre-joined untuk performa analitik
CREATE TABLE fact_order_items AS
SELECT
    oi.item_id,
    o.order_id,
    o.order_date,
    c.customer_id,
    c.customer_name,       -- denormalized dari customers
    c.email,               -- denormalized dari customers
    p.product_id,
    p.product_name,        -- denormalized dari products
    cat.category_name,     -- denormalized dari categories
    oi.quantity,
    oi.unit_price,
    oi.quantity * oi.unit_price AS line_total
FROM order_items oi
JOIN orders o ON oi.order_id = o.order_id
JOIN customers c ON o.customer_id = c.customer_id
JOIN products p ON oi.product_id = p.product_id
JOIN categories cat ON p.category_id = cat.category_id;
```

---

### 3.5 Slowly Changing Dimension (SCD)

#### SCD Type 1 — Overwrite (tidak simpan history)
```sql
-- Update langsung, tidak ada history
INSERT INTO dim_customer (customer_id, customer_name, email, city)
VALUES (123, 'Budi Santoso', 'budi@email.com', 'Jakarta')
ON CONFLICT (customer_id) DO UPDATE
    SET customer_name = EXCLUDED.customer_name,
        email         = EXCLUDED.email,
        city          = EXCLUDED.city,
        updated_at    = NOW();
```

#### SCD Type 2 — Track full history dengan effective date
```sql
-- Tabel dimensi dengan history
CREATE TABLE dim_customer (
    sk_customer     BIGSERIAL PRIMARY KEY,    -- surrogate key
    customer_id     INTEGER NOT NULL,          -- natural/business key
    customer_name   TEXT NOT NULL,
    email           TEXT,
    city            TEXT,
    effective_from  DATE NOT NULL,
    effective_to    DATE,                      -- NULL = current record
    is_current      BOOLEAN DEFAULT TRUE,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- SCD Type 2 upsert logic
CREATE OR REPLACE PROCEDURE upsert_dim_customer(
    p_customer_id   INTEGER,
    p_customer_name TEXT,
    p_email         TEXT,
    p_city          TEXT
) LANGUAGE plpgsql AS $$
DECLARE
    v_changed BOOLEAN := FALSE;
BEGIN
    -- Cek apakah ada perubahan
    SELECT (customer_name <> p_customer_name
         OR email         <> p_email
         OR city          <> p_city)
    INTO v_changed
    FROM dim_customer
    WHERE customer_id = p_customer_id AND is_current = TRUE;

    IF NOT FOUND THEN
        -- Record baru
        INSERT INTO dim_customer (customer_id, customer_name, email, city, effective_from)
        VALUES (p_customer_id, p_customer_name, p_email, p_city, CURRENT_DATE);

    ELSIF v_changed THEN
        -- Tutup record lama
        UPDATE dim_customer
        SET is_current   = FALSE,
            effective_to = CURRENT_DATE - 1
        WHERE customer_id = p_customer_id AND is_current = TRUE;

        -- Buat record baru
        INSERT INTO dim_customer (customer_id, customer_name, email, city, effective_from)
        VALUES (p_customer_id, p_customer_name, p_email, p_city, CURRENT_DATE);
    END IF;
END;
$$;
```

#### SCD Type 3 — Simpan 1 versi sebelumnya
```sql
CREATE TABLE dim_customer_scd3 (
    customer_id         INTEGER PRIMARY KEY,
    current_city        TEXT,
    previous_city       TEXT,      -- hanya 1 history
    city_changed_at     DATE
);

-- Update dengan geser nilai
UPDATE dim_customer_scd3
SET previous_city   = current_city,
    current_city    = 'Surabaya',
    city_changed_at = CURRENT_DATE
WHERE customer_id = 123;
```

---

## 4. Load Phase

### 4.1 Full Load vs Incremental Load vs Upsert

```sql
-- FULL LOAD: truncate dan load ulang seluruh data
-- Cocok untuk: dimensi kecil, tabel referensi
TRUNCATE TABLE dim_product;
INSERT INTO dim_product SELECT * FROM staging_product;

-- INCREMENTAL LOAD (append only): hanya tambah data baru
-- Cocok untuk: fact table event-driven (logs, transactions)
INSERT INTO fact_events (event_id, user_id, event_type, event_time)
SELECT event_id, user_id, event_type, event_time
FROM staging_events
WHERE event_time > (SELECT MAX(event_time) FROM fact_events);

-- UPSERT: insert atau update jika sudah ada
-- Cocok untuk: dimensi yang bisa berubah (SCD Type 1)
INSERT INTO dim_customer (customer_id, customer_name, email, updated_at)
SELECT customer_id, customer_name, email, NOW()
FROM staging_customers
ON CONFLICT (customer_id) DO UPDATE
    SET customer_name = EXCLUDED.customer_name,
        email         = EXCLUDED.email,
        updated_at    = EXCLUDED.updated_at
WHERE dim_customer.customer_name <> EXCLUDED.customer_name
   OR dim_customer.email         <> EXCLUDED.email;  -- hanya update jika ada perubahan
```

---

### 4.2 Bulk Insert Best Practices

```python
import psycopg2
from psycopg2.extras import execute_values

def bulk_insert_postgres(
    conn,
    table: str,
    columns: list[str],
    rows: list[tuple],
    batch_size: int = 10_000
) -> int:
    total_inserted = 0
    query = f"""
        INSERT INTO {table} ({', '.join(columns)})
        VALUES %s
        ON CONFLICT DO NOTHING
    """

    with conn.cursor() as cur:
        for i in range(0, len(rows), batch_size):
            batch = rows[i : i + batch_size]
            execute_values(cur, query, batch, page_size=batch_size)
            total_inserted += cur.rowcount

    conn.commit()
    return total_inserted
```

```sql
-- PostgreSQL: COPY adalah cara tercepat untuk bulk load
COPY staging_orders (order_id, customer_id, total_amount, order_date)
FROM '/tmp/orders_20240115.csv'
WITH (FORMAT CSV, HEADER TRUE, DELIMITER ',', NULL 'NULL');

-- Dari STDIN (untuk dynamic load dari aplikasi)
COPY staging_orders FROM STDIN WITH (FORMAT BINARY);
```

**Tips bulk insert:**
- Nonaktifkan index sementara untuk load awal masif:
```sql
-- Sebelum bulk load tabel baru
ALTER TABLE fact_orders DISABLE TRIGGER ALL;
-- ... bulk insert ...
ALTER TABLE fact_orders ENABLE TRIGGER ALL;
ANALYZE fact_orders;

-- Untuk index: drop dan recreate lebih cepat daripada maintain saat insert
DROP INDEX idx_fact_orders_customer_id;
-- ... bulk insert ...
CREATE INDEX CONCURRENTLY idx_fact_orders_customer_id ON fact_orders(customer_id);
```

---

### 4.3 Idempotency

Pipeline **idempoten** = aman dijalankan ulang kapan saja tanpa menghasilkan data duplikat atau corrupt.

```sql
-- ❌ Tidak idempoten: setiap run menambah baris duplikat
INSERT INTO fact_orders SELECT * FROM staging_orders;

-- ✅ Idempoten dengan ON CONFLICT
INSERT INTO fact_orders (order_id, customer_id, total_amount, order_date)
SELECT order_id, customer_id, total_amount, order_date
FROM staging_orders
ON CONFLICT (order_id) DO UPDATE
    SET total_amount = EXCLUDED.total_amount,
        updated_at   = NOW();

-- ✅ Idempoten dengan DELETE + INSERT (partition replacement)
-- Untuk fact table yang dipartisi per hari
BEGIN;
DELETE FROM fact_orders
WHERE order_date >= '2024-01-15' AND order_date < '2024-01-16';  -- date partition

INSERT INTO fact_orders
SELECT * FROM staging_orders
WHERE order_date >= '2024-01-15' AND order_date < '2024-01-16';

COMMIT;
```

```python
# Pipeline-level idempotency: tracking run status
def run_pipeline(pipeline_id: str, execution_date: str) -> None:
    # Cek apakah sudah berhasil dijalankan
    existing = db.execute(
        "SELECT status FROM pipeline_runs WHERE pipeline_id = %s AND execution_date = %s",
        (pipeline_id, execution_date)
    ).fetchone()

    if existing and existing['status'] == 'success':
        logger.info(f"Pipeline {pipeline_id} for {execution_date} already completed. Skipping.")
        return

    # Catat sebagai running
    db.execute(
        """INSERT INTO pipeline_runs (pipeline_id, execution_date, status, started_at)
           VALUES (%s, %s, 'running', NOW())
           ON CONFLICT (pipeline_id, execution_date)
           DO UPDATE SET status = 'running', started_at = NOW()""",
        (pipeline_id, execution_date)
    )

    try:
        # Jalankan pipeline
        extract_transform_load(execution_date)

        # Mark success
        db.execute(
            "UPDATE pipeline_runs SET status = 'success', finished_at = NOW() WHERE pipeline_id = %s AND execution_date = %s",
            (pipeline_id, execution_date)
        )
    except Exception as e:
        db.execute(
            "UPDATE pipeline_runs SET status = 'failed', error_message = %s WHERE pipeline_id = %s AND execution_date = %s",
            (str(e), pipeline_id, execution_date)
        )
        raise
```

---

### 4.4 Staging Table Pattern

```sql
-- Alur: source → staging → target
-- Staging adalah buffer sementara untuk validasi dan transformasi

-- 1. Buat staging table (mirror dari target, tambah metadata)
CREATE TABLE staging_orders (
    LIKE orders INCLUDING DEFAULTS,   -- copy struktur orders
    etl_batch_id    UUID,
    etl_loaded_at   TIMESTAMPTZ DEFAULT NOW(),
    etl_source      TEXT,
    etl_is_valid    BOOLEAN DEFAULT TRUE,
    etl_error_msg   TEXT
);

-- 2. Load raw data ke staging
COPY staging_orders (order_id, customer_id, ..., etl_batch_id, etl_source)
FROM '/tmp/orders.csv'
WITH (FORMAT CSV, HEADER TRUE);

-- 3. Validasi di staging
UPDATE staging_orders
SET etl_is_valid = FALSE,
    etl_error_msg = 'customer_id not found in dim_customer'
WHERE customer_id NOT IN (SELECT customer_id FROM dim_customer)
  AND etl_batch_id = '550e8400-e29b-41d4-a716-446655440000';

-- 4. Pindahkan yang valid ke target
INSERT INTO orders
SELECT order_id, customer_id, total_amount, order_date
FROM staging_orders
WHERE etl_is_valid = TRUE
  AND etl_batch_id = '550e8400-e29b-41d4-a716-446655440000'
ON CONFLICT (order_id) DO UPDATE SET ...;

-- 5. Log invalid rows ke dead letter table
INSERT INTO orders_dead_letter
SELECT *, 'validation_failed' AS rejection_reason
FROM staging_orders
WHERE etl_is_valid = FALSE
  AND etl_batch_id = '550e8400-e29b-41d4-a716-446655440000';

-- 6. Cleanup staging
DELETE FROM staging_orders WHERE etl_loaded_at < NOW() - INTERVAL '7 days';
```

---

## 5. Pipeline Orchestration

### 5.1 Konsep DAG (Directed Acyclic Graph)

DAG adalah representasi dependency antar task dalam pipeline:
- **Node** = task (extract, transform, load, validate)
- **Edge** = dependency (task B baru bisa jalan setelah task A selesai)
- **Acyclic** = tidak ada circular dependency

```
extract_orders ──────────────┐
                              ▼
extract_customers ──────► transform_join ──► validate ──► load_fact_orders
                              ▲
extract_products ─────────────┘
```

```python
# Contoh DAG sederhana (tanpa Airflow — pure Python)
from dataclasses import dataclass, field
from concurrent.futures import ThreadPoolExecutor, as_completed
from typing import Callable

@dataclass
class Task:
    name: str
    func: Callable
    dependencies: list[str] = field(default_factory=list)
    args: dict = field(default_factory=dict)

class DAGExecutor:
    def __init__(self, tasks: list[Task]):
        self.tasks = {t.name: t for t in tasks}
        self.results: dict = {}
        self.failed: set = set()

    def _can_run(self, task: Task) -> bool:
        return all(dep in self.results for dep in task.dependencies)

    def execute(self, max_workers: int = 4) -> dict:
        pending = set(self.tasks.keys())
        running = set()

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            futures = {}

            while pending or running:
                # Submit tasks yang siap dijalankan
                ready = [
                    name for name in pending
                    if self._can_run(self.tasks[name])
                    and name not in running
                ]

                for name in ready:
                    task = self.tasks[name]
                    future = executor.submit(task.func, **task.args)
                    futures[future] = name
                    running.add(name)
                    pending.remove(name)

                # Tunggu salah satu task selesai
                for future in as_completed(futures):
                    name = futures.pop(future)
                    running.discard(name)
                    try:
                        self.results[name] = future.result()
                    except Exception as e:
                        self.failed.add(name)
                        raise RuntimeError(f"Task '{name}' failed: {e}") from e

        return self.results
```

---

### 5.2 Scheduling: Cron vs Event-driven

**Cron-based scheduling** (waktu tetap):
```python
# Airflow DAG dengan cron schedule
from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'data-engineering',
    'retries': 3,
    'retry_delay': timedelta(minutes=5),
    'email_on_failure': True,
    'email': ['data-team@company.com'],
}

with DAG(
    dag_id='orders_etl_daily',
    default_args=default_args,
    schedule='0 2 * * *',         # Setiap hari jam 02:00
    start_date=datetime(2024, 1, 1),
    catchup=False,                  # Jangan backfill otomatis
    max_active_runs=1,              # Hanya 1 run sekaligus
    tags=['etl', 'orders'],
) as dag:

    extract = PythonOperator(task_id='extract', python_callable=extract_orders)
    transform = PythonOperator(task_id='transform', python_callable=transform_orders)
    load = PythonOperator(task_id='load', python_callable=load_orders)
    validate = PythonOperator(task_id='validate', python_callable=validate_orders)

    extract >> transform >> load >> validate
```

**Event-driven trigger** (lebih responsif):
```python
# Trigger pipeline saat file baru tiba di S3/GCS
# Atau saat ada message di Kafka/Pub-Sub

import boto3
from aws_lambda_powertools import Logger

logger = Logger()

def lambda_handler(event, context):
    """Trigger ETL saat file baru di S3."""
    for record in event['Records']:
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']

        if key.startswith('raw/orders/') and key.endswith('.parquet'):
            logger.info(f"New file detected: s3://{bucket}/{key}")

            # Trigger Airflow DAG via REST API
            trigger_dag(
                dag_id='orders_etl_incremental',
                conf={'s3_bucket': bucket, 's3_key': key}
            )
```

---

### 5.3 Retry & Failure Handling

```python
# Airflow: retry dengan exponential backoff
from airflow.utils.trigger_rule import TriggerRule

with DAG(...) as dag:
    risky_task = PythonOperator(
        task_id='call_external_api',
        python_callable=call_api,
        retries=3,
        retry_delay=timedelta(minutes=2),
        retry_exponential_backoff=True,  # 2min, 4min, 8min
        max_retry_delay=timedelta(minutes=30),
    )

    # Task yang jalan meski upstream gagal (cleanup)
    cleanup = PythonOperator(
        task_id='cleanup',
        python_callable=cleanup_staging,
        trigger_rule=TriggerRule.ALL_DONE,  # jalan apapun yang terjadi
    )

    # Notifikasi jika DAG gagal
    notify_failure = PythonOperator(
        task_id='notify_failure',
        python_callable=send_slack_alert,
        trigger_rule=TriggerRule.ONE_FAILED,
    )
```

---

### 5.4 Alerting & Monitoring

```python
# Monitoring pipeline dengan metrics
import time
from dataclasses import dataclass
from datetime import datetime

@dataclass
class PipelineMetrics:
    pipeline_id: str
    execution_date: str
    rows_extracted: int = 0
    rows_transformed: int = 0
    rows_loaded: int = 0
    rows_rejected: int = 0
    duration_seconds: float = 0.0
    status: str = 'running'
    error_message: str | None = None

    @property
    def rejection_rate(self) -> float:
        if self.rows_extracted == 0:
            return 0.0
        return self.rows_rejected / self.rows_extracted

def send_slack_alert(metrics: PipelineMetrics, webhook_url: str) -> None:
    import httpx
    color = 'good' if metrics.status == 'success' else 'danger'
    message = {
        'attachments': [{
            'color': color,
            'title': f"Pipeline {metrics.pipeline_id} — {metrics.status.upper()}",
            'fields': [
                {'title': 'Execution Date', 'value': metrics.execution_date, 'short': True},
                {'title': 'Duration', 'value': f"{metrics.duration_seconds:.1f}s", 'short': True},
                {'title': 'Rows Extracted', 'value': str(metrics.rows_extracted), 'short': True},
                {'title': 'Rows Loaded', 'value': str(metrics.rows_loaded), 'short': True},
                {'title': 'Rejection Rate', 'value': f"{metrics.rejection_rate:.2%}", 'short': True},
                {'title': 'Error', 'value': metrics.error_message or '-', 'short': False},
            ]
        }]
    }
    httpx.post(webhook_url, json=message)

# Alerting rules
def check_anomalies(metrics: PipelineMetrics) -> list[str]:
    alerts = []
    if metrics.rejection_rate > 0.05:  # > 5% rejection
        alerts.append(f"HIGH REJECTION RATE: {metrics.rejection_rate:.2%}")
    if metrics.rows_extracted == 0:
        alerts.append("NO DATA EXTRACTED — source may be down")
    if metrics.duration_seconds > 3600:  # > 1 jam
        alerts.append(f"SLOW PIPELINE: {metrics.duration_seconds/60:.0f} minutes")
    return alerts
```

---

## 6. Pipeline Design Patterns

### 6.1 Lambda Architecture

Gabungan **batch** (akurasi tinggi, latency tinggi) dan **stream** (latency rendah, eventual accuracy):

```
                    ┌─── Batch Layer ──────────────────────────────┐
                    │   (Spark/Hive, historical, high accuracy)     │
Raw Data ──────────►│                                              ├──► Serving Layer ──► Query
                    └─── Speed Layer ──────────────────────────────┘
                        (Kafka/Flink, real-time, low latency)
```

```python
# Batch layer: historical accurate computation
def batch_layer_job(date: str):
    df = spark.read.parquet(f"s3://datalake/raw/events/date={date}")
    result = df.groupBy("user_id").agg(
        F.sum("amount").alias("total_spend"),
        F.count("event_id").alias("event_count")
    )
    result.write.mode("overwrite").parquet(f"s3://datalake/batch-views/user-stats/date={date}")

# Speed layer: real-time incremental
def speed_layer_consumer(kafka_consumer):
    for message in kafka_consumer:
        event = json.loads(message.value)
        # Update real-time view in Redis
        redis.hincrby(f"user:{event['user_id']}", "total_spend", event['amount'])
        redis.hincrby(f"user:{event['user_id']}", "event_count", 1)
```

**Kelemahan Lambda**: Dua codebase berbeda untuk logika yang sama → maintenance berat.

---

### 6.2 Kappa Architecture

Hanya **stream processing** — batch adalah special case dari stream:

```
Raw Data ──► Kafka (persistent log) ──► Stream Processor ──► Serving Layer
                      │                    (Flink/Spark Streaming)
                      └──► Replay dari awal untuk historical recompute
```

```python
# Kappa: satu codebase untuk batch dan stream
# Bedanya: untuk batch, baca dari awal log; untuk stream, baca tail

from flink.datastream import StreamExecutionEnvironment

def kappa_pipeline(mode: str = 'streaming'):
    env = StreamExecutionEnvironment.get_execution_environment()

    if mode == 'batch':
        # Replay: baca dari awal
        source = KafkaSource.builder().set_starting_offsets(OffsetsInitializer.earliest())
    else:
        # Streaming: baca dari latest
        source = KafkaSource.builder().set_starting_offsets(OffsetsInitializer.latest())

    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "orders")
    # Sama persis untuk batch dan stream
    result = stream.key_by("customer_id").process(OrderAggregator())
```

---

### 6.3 Medallion Architecture (Bronze → Silver → Gold)

```
Raw Sources ──► Bronze ──► Silver ──► Gold
               (Raw)    (Cleaned)  (Business-ready)
```

**Bronze Layer** — Raw data, tidak ada transformasi:
```sql
-- Bronze: simpan apa adanya dari source
CREATE TABLE bronze.orders_raw (
    raw_id          BIGSERIAL PRIMARY KEY,
    source_system   TEXT NOT NULL,         -- 'pos_system', 'ecommerce', 'mobile_app'
    raw_payload     JSONB NOT NULL,        -- data mentah
    ingested_at     TIMESTAMPTZ DEFAULT NOW(),
    batch_id        UUID,
    file_name       TEXT
);

INSERT INTO bronze.orders_raw (source_system, raw_payload, batch_id)
VALUES ('ecommerce', '{"order_id": 1, "amt": "Rp 50.000", "date": "15/01/2024"}', gen_random_uuid());
```

**Silver Layer** — Cleaned, validated, standardized:
```sql
-- Silver: clean & standardized
CREATE TABLE silver.orders (
    order_id        INTEGER PRIMARY KEY,
    customer_id     INTEGER NOT NULL,
    order_amount    NUMERIC(15, 2) NOT NULL,
    order_date      DATE NOT NULL,
    source_system   TEXT,
    silver_loaded_at TIMESTAMPTZ DEFAULT NOW()
);

INSERT INTO silver.orders (order_id, customer_id, order_amount, order_date, source_system)
SELECT
    (raw_payload->>'order_id')::INTEGER,
    (raw_payload->>'customer_id')::INTEGER,
    -- Clean: "Rp 50.000" → 50000
    REPLACE(REPLACE(raw_payload->>'amt', 'Rp ', ''), '.', '')::NUMERIC,
    TO_DATE(raw_payload->>'date', 'DD/MM/YYYY'),
    source_system
FROM bronze.orders_raw
WHERE ingested_at >= NOW() - INTERVAL '1 hour'
  AND (raw_payload->>'order_id') IS NOT NULL;
```

**Gold Layer** — Business-ready aggregations:
```sql
-- Gold: business metrics, ready untuk dashboard/ML
CREATE TABLE gold.daily_revenue AS
SELECT
    order_date,
    source_system,
    COUNT(order_id)         AS total_orders,
    SUM(order_amount)       AS total_revenue,
    AVG(order_amount)       AS avg_order_value,
    COUNT(DISTINCT customer_id) AS unique_customers
FROM silver.orders
GROUP BY order_date, source_system;
```

---

### 6.4 Fan-out Pattern

Satu source, multiple destinations/consumers:

```python
from concurrent.futures import ThreadPoolExecutor

def fan_out_pipeline(data: list[dict]) -> dict:
    """Kirim data ke multiple destinations secara parallel."""

    def load_to_warehouse(data): ...
    def update_search_index(data): ...
    def push_to_cache(data): ...
    def trigger_ml_feature_update(data): ...

    destinations = [
        load_to_warehouse,
        update_search_index,
        push_to_cache,
        trigger_ml_feature_update,
    ]

    results = {}
    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = {
            executor.submit(fn, data): fn.__name__
            for fn in destinations
        }
        for future in as_completed(futures):
            name = futures[future]
            try:
                results[name] = future.result()
            except Exception as e:
                logger.error(f"Fan-out to {name} failed: {e}")
                results[name] = f"FAILED: {e}"

    return results
```

---

### 6.5 Checkpointing Pattern

Simpan progress pipeline agar bisa resume dari titik terakhir jika gagal:

```python
import pickle
from pathlib import Path

class Checkpoint:
    def __init__(self, checkpoint_dir: str, pipeline_id: str):
        self.path = Path(checkpoint_dir) / f"{pipeline_id}.checkpoint"

    def save(self, state: dict) -> None:
        self.path.write_bytes(pickle.dumps(state))
        logger.info(f"Checkpoint saved: {state}")

    def load(self) -> dict | None:
        if not self.path.exists():
            return None
        return pickle.loads(self.path.read_bytes())

    def clear(self) -> None:
        self.path.unlink(missing_ok=True)

def resumable_pipeline(files: list[str], checkpoint_dir: str) -> None:
    ckpt = Checkpoint(checkpoint_dir, 'orders_etl')
    state = ckpt.load() or {'processed_files': [], 'last_processed': None}

    remaining_files = [f for f in files if f not in state['processed_files']]
    logger.info(f"Resuming from {len(state['processed_files'])} processed files")

    for file_path in remaining_files:
        try:
            process_file(file_path)
            state['processed_files'].append(file_path)
            state['last_processed'] = file_path
            ckpt.save(state)   # checkpoint setelah setiap file
        except Exception as e:
            logger.error(f"Failed at {file_path}: {e}")
            raise  # pipeline bisa resume dari file ini saat dijalankan ulang

    ckpt.clear()  # bersihkan checkpoint setelah semua selesai
```

---

## 7. Error Handling & Logging

### 7.1 Dead Letter Queue (DLQ)

Record yang gagal diproses disimpan di DLQ untuk investigasi dan re-processing:

```sql
-- DLQ table
CREATE TABLE etl_dead_letter (
    dlq_id          BIGSERIAL PRIMARY KEY,
    pipeline_id     TEXT NOT NULL,
    batch_id        UUID,
    rejection_at    TIMESTAMPTZ DEFAULT NOW(),
    rejection_reason TEXT NOT NULL,
    raw_payload     JSONB NOT NULL,
    source_table    TEXT,
    retry_count     INTEGER DEFAULT 0,
    last_retry_at   TIMESTAMPTZ,
    resolved        BOOLEAN DEFAULT FALSE,
    resolved_at     TIMESTAMPTZ
);

-- Insert ke DLQ saat validation gagal
INSERT INTO etl_dead_letter (pipeline_id, batch_id, rejection_reason, raw_payload, source_table)
SELECT
    'orders_etl',
    '550e8400-e29b-41d4-a716-446655440000',
    etl_error_msg,
    row_to_json(s)::jsonb,
    'staging_orders'
FROM staging_orders s
WHERE etl_is_valid = FALSE;
```

```python
# DLQ dengan Kafka
from kafka import KafkaProducer

dlq_producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: json.dumps(v).encode()
)

def safe_process(record: dict, topic: str) -> bool:
    try:
        process(record)
        return True
    except ValidationError as e:
        dlq_producer.send(
            topic=f"{topic}.dlq",
            value={
                'original_record': record,
                'error': str(e),
                'error_type': type(e).__name__,
                'failed_at': datetime.utcnow().isoformat(),
                'pipeline_version': '1.0.0',
            }
        )
        return False
```

---

### 7.2 Partial Failure Handling

```python
def process_batch_with_partial_failure(
    records: list[dict],
    processor: Callable,
    batch_id: str
) -> tuple[list[dict], list[dict]]:
    """
    Returns: (successful_records, failed_records)
    Pipeline tetap berjalan meski sebagian record gagal.
    """
    successful = []
    failed = []

    for record in records:
        try:
            result = processor(record)
            successful.append(result)
        except (ValueError, KeyError) as e:
            # Expected errors: catat dan lanjutkan
            failed.append({
                'record': record,
                'error': str(e),
                'error_type': 'validation_error',
                'batch_id': batch_id,
            })
            logger.warning(f"Record failed validation: {record.get('id')} — {e}")
        except Exception as e:
            # Unexpected errors: hentikan pipeline
            logger.error(f"Unexpected error processing record {record.get('id')}: {e}")
            raise

    failure_rate = len(failed) / len(records) if records else 0
    if failure_rate > 0.1:  # > 10% gagal → alert
        send_alert(f"High failure rate in batch {batch_id}: {failure_rate:.2%}")

    return successful, failed
```

---

### 7.3 Logging Best Practices

```python
import logging
import structlog  # structured logging
from uuid import uuid4

# Setup structured logging
structlog.configure(
    processors=[
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.JSONRenderer(),  # output sebagai JSON
    ]
)
logger = structlog.get_logger()

class PipelineLogger:
    def __init__(self, pipeline_id: str, execution_date: str):
        self.logger = logger.bind(
            pipeline_id=pipeline_id,
            execution_date=execution_date,
            run_id=str(uuid4()),
        )

    def extraction_started(self, source: str, query_hash: str):
        self.logger.info("extraction_started",
            phase="extract",
            source=source,
            query_hash=query_hash
        )

    def extraction_completed(self, source: str, rows: int, duration_ms: float):
        self.logger.info("extraction_completed",
            phase="extract",
            source=source,
            rows_extracted=rows,
            duration_ms=duration_ms,
        )

    def load_completed(self, target: str, rows_inserted: int, rows_updated: int, rows_rejected: int):
        self.logger.info("load_completed",
            phase="load",
            target=target,
            rows_inserted=rows_inserted,
            rows_updated=rows_updated,
            rows_rejected=rows_rejected,
            rejection_rate=rows_rejected / max(rows_inserted + rows_rejected, 1)
        )

    def pipeline_failed(self, phase: str, error: Exception):
        self.logger.error("pipeline_failed",
            phase=phase,
            error_type=type(error).__name__,
            error_message=str(error),
            exc_info=True
        )
```

---

### 7.4 Data Lineage Tracking

```sql
-- Track asal-usul setiap data
CREATE TABLE data_lineage (
    lineage_id      BIGSERIAL PRIMARY KEY,
    entity_type     TEXT NOT NULL,           -- 'table', 'column', 'report'
    entity_name     TEXT NOT NULL,
    source_entity   TEXT NOT NULL,
    transformation  TEXT,                    -- deskripsi transformasi
    pipeline_id     TEXT NOT NULL,
    execution_date  DATE,
    created_at      TIMESTAMPTZ DEFAULT NOW()
);

-- Contoh lineage entry
INSERT INTO data_lineage (entity_type, entity_name, source_entity, transformation, pipeline_id)
VALUES
    ('table', 'gold.daily_revenue',  'silver.orders',      'GROUP BY order_date, SUM(amount)', 'daily_revenue_etl'),
    ('table', 'silver.orders',       'bronze.orders_raw',   'Parse JSON, clean amount format',  'orders_cleansing_etl'),
    ('table', 'bronze.orders_raw',   'ecommerce_db.orders', 'Full extract via JDBC',            'orders_extract_etl');

-- Query: siapa yang mengonsumsi silver.orders?
SELECT entity_name, transformation, pipeline_id
FROM data_lineage
WHERE source_entity = 'silver.orders';

-- Query: data di gold.daily_revenue berasal dari mana?
WITH RECURSIVE lineage_tree AS (
    SELECT entity_name, source_entity, transformation, 0 AS depth
    FROM data_lineage
    WHERE entity_name = 'gold.daily_revenue'

    UNION ALL

    SELECT dl.entity_name, dl.source_entity, dl.transformation, lt.depth + 1
    FROM data_lineage dl
    JOIN lineage_tree lt ON dl.entity_name = lt.source_entity
    WHERE lt.depth < 10
)
SELECT depth, entity_name, source_entity, transformation
FROM lineage_tree
ORDER BY depth;
```

---

## 8. Performance Optimization

### 8.1 Parallelism & Partitioning

```python
from multiprocessing import Pool
from functools import partial

def parallel_extract(
    date_ranges: list[tuple],
    extract_fn: Callable,
    n_workers: int = 4
) -> list[pd.DataFrame]:
    """Extract data secara parallel per date range partition."""
    with Pool(processes=n_workers) as pool:
        results = pool.starmap(extract_fn, date_ranges)
    return results

# Bagi pekerjaan ke partisi
date_ranges = [
    ('2024-01-01', '2024-03-31'),
    ('2024-04-01', '2024-06-30'),
    ('2024-07-01', '2024-09-30'),
    ('2024-10-01', '2024-12-31'),
]

dfs = parallel_extract(date_ranges, extract_orders_by_date, n_workers=4)
combined = pd.concat(dfs, ignore_index=True)
```

```sql
-- PostgreSQL: partition table untuk load parallel
CREATE TABLE fact_orders_2024 PARTITION OF fact_orders
FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');

-- Load ke partisi yang tepat secara langsung
INSERT INTO fact_orders_2024 SELECT * FROM staging_orders
WHERE order_date >= '2024-01-01' AND order_date < '2025-01-01';

-- PostgreSQL: parallel query (set max_parallel_workers_per_gather)
SET max_parallel_workers_per_gather = 4;
```

---

### 8.2 Batch Size Tuning

```python
import psutil

def calculate_optimal_batch_size(
    avg_row_size_bytes: int,
    available_memory_fraction: float = 0.3,
    min_batch: int = 1_000,
    max_batch: int = 100_000
) -> int:
    """
    Hitung batch size optimal berdasarkan available RAM.
    Target: gunakan 30% available memory per batch.
    """
    available_memory = psutil.virtual_memory().available
    target_memory = available_memory * available_memory_fraction
    optimal = int(target_memory / avg_row_size_bytes)
    return max(min_batch, min(optimal, max_batch))

# Contoh: row rata-rata 500 bytes, RAM available 8GB
batch_size = calculate_optimal_batch_size(avg_row_size_bytes=500)
# Result: ~4.8 juta baris, di-cap ke 100.000

# Benchmark batch sizes
def benchmark_batch_sizes(
    extract_fn: Callable,
    load_fn: Callable,
    test_sizes: list[int] = [1000, 5000, 10000, 50000]
) -> dict[int, float]:
    results = {}
    for size in test_sizes:
        start = time.time()
        data = extract_fn(limit=size)
        load_fn(data)
        results[size] = time.time() - start
        logger.info(f"Batch size {size}: {results[size]:.2f}s ({size/results[size]:.0f} rows/s)")
    return results
```

---

### 8.3 Memory Management

```python
# ✅ Generator-based processing: tidak load semua ke memory
def stream_transform_load(source_query: str, target_table: str) -> int:
    total_rows = 0
    for batch in extract_in_batches(source_query, batch_size=10_000):
        transformed = transform_batch(batch)
        load_batch(transformed, target_table)
        total_rows += len(transformed)

        # Explicit cleanup
        del batch, transformed
        gc.collect()  # force garbage collection jika perlu

    return total_rows

# ✅ Pandas: gunakan dtype yang efisien
def optimize_dtypes(df: pd.DataFrame) -> pd.DataFrame:
    # Downcast integers
    for col in df.select_dtypes(include=['int64']).columns:
        df[col] = pd.to_numeric(df[col], downcast='integer')

    # Downcast floats
    for col in df.select_dtypes(include=['float64']).columns:
        df[col] = pd.to_numeric(df[col], downcast='float')

    # Category untuk low-cardinality strings
    for col in df.select_dtypes(include=['object']).columns:
        if df[col].nunique() / len(df) < 0.1:  # < 10% unique values
            df[col] = df[col].astype('category')

    return df
```

---

### 8.4 Bottleneck Identifikasi

```python
import cProfile
import pstats
from io import StringIO
import time

class PipelineProfiler:
    def __init__(self):
        self.timings: dict[str, float] = {}
        self._start_times: dict[str, float] = {}

    def start(self, phase: str) -> None:
        self._start_times[phase] = time.perf_counter()

    def stop(self, phase: str) -> float:
        elapsed = time.perf_counter() - self._start_times[phase]
        self.timings[phase] = elapsed
        return elapsed

    def report(self) -> str:
        total = sum(self.timings.values())
        lines = ["Pipeline Performance Report:", "-" * 40]
        for phase, duration in sorted(self.timings.items(), key=lambda x: x[1], reverse=True):
            pct = duration / total * 100
            bar = "█" * int(pct / 2)
            lines.append(f"{phase:25s} {duration:7.2f}s {pct:5.1f}% {bar}")
        lines.append(f"{'TOTAL':25s} {total:7.2f}s")
        return "\n".join(lines)

# Pemakaian
profiler = PipelineProfiler()

profiler.start('extract')
rows = extract_data()
profiler.stop('extract')

profiler.start('transform')
transformed = transform_data(rows)
profiler.stop('transform')

profiler.start('validate')
validated = validate_data(transformed)
profiler.stop('validate')

profiler.start('load')
load_data(validated)
profiler.stop('load')

logger.info(profiler.report())
# Output:
# Pipeline Performance Report:
# ----------------------------------------
# extract                   45.32s  72.1% ████████████████████████████████████
# load                       9.12s  14.5% ███████
# transform                  6.78s  10.8% █████
# validate                   1.56s   2.5% █
# TOTAL                     62.78s
```

---

## 9. Anti-patterns

### 9.1 ❌ Hardcoded Credentials di Pipeline

```python
# ❌ JANGAN PERNAH ini
conn = psycopg2.connect(
    host='prod-db.company.com',
    user='etl_user',
    password='Sup3rS3cr3t!',    # ← hardcoded credential
    database='analytics'
)

# ✅ Gunakan environment variables atau secret manager
import os
from aws_secretsmanager import get_secret  # atau HashiCorp Vault

def get_db_config() -> dict:
    if os.getenv('ENVIRONMENT') == 'production':
        # Ambil dari Secret Manager di production
        secret = get_secret('prod/etl/database')
        return json.loads(secret['SecretString'])
    else:
        # Local: dari .env file (tidak di-commit ke git)
        return {
            'host': os.environ['DB_HOST'],
            'user': os.environ['DB_USER'],
            'password': os.environ['DB_PASSWORD'],
            'database': os.environ['DB_NAME'],
        }
```

---

### 9.2 ❌ Pipeline Tanpa Idempotency

```python
# ❌ Tidak idempoten: setiap retry menghasilkan duplikat
def load_daily_stats(date: str):
    stats = calculate_stats(date)
    db.execute("INSERT INTO daily_stats VALUES (%s, %s)", (date, stats))
    # Jika gagal setelah insert dan di-retry → duplikat!

# ✅ Idempoten dengan upsert
def load_daily_stats_idempotent(date: str):
    stats = calculate_stats(date)
    db.execute("""
        INSERT INTO daily_stats (stat_date, value)
        VALUES (%s, %s)
        ON CONFLICT (stat_date) DO UPDATE SET value = EXCLUDED.value
    """, (date, stats))
```

---

### 9.3 ❌ Tidak Ada Data Validation

```python
# ❌ Langsung load tanpa validasi
def bad_pipeline(date: str):
    raw_data = extract(date)
    load_to_warehouse(raw_data)  # bisa load null, duplikat, type mismatch

# ✅ Validasi sebelum load
def good_pipeline(date: str):
    raw_data = extract(date)
    validation_results = DataValidator(raw_data).not_null('id').unique(['id']).validate()
    clean_data = filter_valid(raw_data, validation_results)
    load_to_warehouse(clean_data)
    archive_rejected(raw_data, validation_results)
```

---

### 9.4 ❌ Monolithic Pipeline (Sulit Debug)

```python
# ❌ Satu fungsi 500 baris yang melakukan segalanya
def run_everything():
    # connect ke 5 sumber, transform, validate, load ke 3 tujuan, kirim email...

# ✅ Modular: setiap task kecil, single responsibility, testable
class ExtractTask:
    def run(self, config: ExtractConfig) -> RawData: ...

class TransformTask:
    def run(self, raw: RawData, rules: TransformRules) -> CleanData: ...

class ValidateTask:
    def run(self, data: CleanData) -> ValidationReport: ...

class LoadTask:
    def run(self, data: CleanData, target: LoadTarget) -> LoadResult: ...

# Pipeline sebagai komposisi task
def run_pipeline(config: PipelineConfig) -> PipelineResult:
    raw = ExtractTask().run(config.extract)
    clean = TransformTask().run(raw, config.transform)
    report = ValidateTask().run(clean)
    if report.has_errors: raise PipelineValidationError(report)
    return LoadTask().run(clean, config.load)
```

---

### 9.5 ❌ Tidak Ada Alerting

```python
# ❌ Pipeline gagal diam-diam
def silent_pipeline():
    try:
        run_etl()
    except Exception:
        pass  # swallow semua error → tidak ada yang tahu gagal

# ✅ Fail loud dengan alerting
def alert_on_failure(pipeline_fn: Callable, alert_config: dict) -> Callable:
    @wraps(pipeline_fn)
    def wrapper(*args, **kwargs):
        try:
            return pipeline_fn(*args, **kwargs)
        except Exception as e:
            send_pagerduty_alert(
                title=f"CRITICAL: Pipeline {pipeline_fn.__name__} failed",
                body=str(e),
                **alert_config
            )
            raise  # tetap re-raise agar orchestrator tahu gagal
    return wrapper

@alert_on_failure(alert_config={'severity': 'critical', 'team': 'data-engineering'})
def critical_pipeline():
    run_etl()
```

---

## 10. Best Practices

### 10.1 Pipeline as Code

```
project/
├── pipelines/
│   ├── orders/
│   │   ├── extract.py          # extract logic
│   │   ├── transform.py        # transform logic
│   │   ├── load.py             # load logic
│   │   ├── validate.py         # validation rules
│   │   ├── dag.py              # Airflow DAG definition
│   │   └── config.yaml         # pipeline configuration
│   └── customers/
│       └── ...
├── shared/
│   ├── db.py                   # shared DB connections
│   ├── alerts.py               # shared alerting
│   └── utils.py                # shared utilities
├── tests/
│   ├── unit/
│   └── integration/
├── .env.example                # template (tidak di-commit)
├── requirements.txt
└── README.md
```

```yaml
# config.yaml — konfigurasi pipeline sebagai data, bukan code
pipeline_id: orders_daily_etl
schedule: "0 2 * * *"
source:
  type: postgresql
  table: orders
  incremental_column: updated_at
  batch_size: 10000
target:
  type: bigquery
  dataset: analytics
  table: fact_orders
  write_mode: upsert
  conflict_columns: [order_id]
validation:
  not_null: [order_id, customer_id, total_amount]
  unique: [order_id]
  value_range:
    total_amount: [0, 1000000000]
alerting:
  slack_webhook: ${SLACK_WEBHOOK_URL}
  pagerduty_key: ${PAGERDUTY_KEY}
  alert_on_failure: true
  rejection_rate_threshold: 0.05
```

---

### 10.2 Environment Separation

```python
# config/settings.py
from pydantic_settings import BaseSettings, SettingsConfigDict
from enum import Enum

class Environment(str, Enum):
    DEV = 'development'
    STAGING = 'staging'
    PROD = 'production'

class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file='.env', env_file_encoding='utf-8')

    environment: Environment = Environment.DEV

    # Database
    db_host: str = 'localhost'
    db_port: int = 5432
    db_name: str = 'analytics_dev'
    db_user: str = 'etl_user'
    db_password: str

    # Pipeline settings per environment
    @property
    def batch_size(self) -> int:
        return {
            Environment.DEV:     1_000,
            Environment.STAGING: 10_000,
            Environment.PROD:    100_000,
        }[self.environment]

    @property
    def parallel_workers(self) -> int:
        return {Environment.DEV: 1, Environment.STAGING: 2, Environment.PROD: 8}[self.environment]

    @property
    def dry_run(self) -> bool:
        return self.environment == Environment.DEV  # dev tidak benar-benar load

settings = Settings()
```

---

### 10.3 Testing Pipeline

```python
# tests/unit/test_transform.py
import pytest
import pandas as pd
from pipelines.orders.transform import clean_order_amounts, apply_discount_rules

class TestOrderTransform:
    def test_clean_amount_removes_currency_symbol(self):
        df = pd.DataFrame({'amount': ['Rp 50.000', 'Rp 1.000.000', 'USD 100']})
        result = clean_order_amounts(df)
        assert result['amount'].tolist() == [50000.0, 1000000.0, 100.0]

    def test_clean_amount_handles_null(self):
        df = pd.DataFrame({'amount': ['Rp 50.000', None, '']})
        result = clean_order_amounts(df)
        assert result['amount'].isna().sum() == 2  # null dan empty → NaN

    def test_discount_rule_enterprise_threshold(self):
        df = pd.DataFrame({'total': [9_999_999, 10_000_000, 50_000_000]})
        result = apply_discount_rules(df)
        assert result['tier'].tolist() == ['large', 'enterprise', 'enterprise']

# tests/integration/test_pipeline_e2e.py
import pytest
from unittest.mock import patch, MagicMock
from pipelines.orders.dag import run_orders_pipeline

class TestOrdersPipelineE2E:
    @pytest.fixture
    def mock_source_db(self):
        with patch('pipelines.orders.extract.get_connection') as mock:
            mock.return_value.__enter__.return_value.execute.return_value = [
                {'order_id': 1, 'customer_id': 100, 'amount': 'Rp 50.000', 'date': '15/01/2024'},
                {'order_id': 2, 'customer_id': 101, 'amount': 'Rp 200.000', 'date': '15/01/2024'},
            ]
            yield mock

    @pytest.fixture
    def mock_target_db(self):
        with patch('pipelines.orders.load.get_connection') as mock:
            yield mock

    def test_pipeline_runs_successfully(self, mock_source_db, mock_target_db):
        result = run_orders_pipeline(execution_date='2024-01-15', dry_run=True)
        assert result.status == 'success'
        assert result.rows_extracted == 2
        assert result.rows_loaded == 2
        assert result.rows_rejected == 0

    def test_pipeline_handles_invalid_data(self, mock_source_db, mock_target_db):
        # Inject invalid data
        mock_source_db.return_value.__enter__.return_value.execute.return_value = [
            {'order_id': None, 'customer_id': 100, 'amount': 'invalid'},  # invalid
        ]
        result = run_orders_pipeline(execution_date='2024-01-15', dry_run=True)
        assert result.rows_rejected == 1
        assert result.rows_loaded == 0
```

---

### 10.4 Documentation Pipeline

```python
# Setiap pipeline harus memiliki docstring komprehensif
class OrdersDailyETL:
    """
    Pipeline: Orders Daily ETL
    ===========================
    Deskripsi:
        Extract data orders dari PostgreSQL operasional, transformasi,
        dan load ke Data Warehouse untuk analitik harian.

    Schedule:
        Setiap hari jam 02:00 WIB (setelah midnight close)

    Source:
        - Tabel: operational_db.orders (updated_at incremental)
        - Koneksi: PostgreSQL prod (secret: prod/etl/operational_db)

    Target:
        - Tabel: analytics_dw.fact_orders (upsert on order_id)
        - Koneksi: BigQuery (service account: etl-sa@project.iam)

    Transformations:
        1. Clean amount format (hapus currency symbol)
        2. Standardize status (lowercase, normalize variants)
        3. Calculate derived fields (net_amount, vat_amount, order_tier)
        4. Apply SCD Type 2 untuk dim_customer jika ada perubahan

    Validations:
        - order_id NOT NULL dan UNIQUE
        - customer_id ada di dim_customer
        - total_amount >= 0
        - status salah satu dari: pending, completed, cancelled, refunded
        - Rejection rate threshold: < 5%

    Dependencies (upstream):
        - dim_customer harus sudah di-load sebelum pipeline ini
        - dim_product harus sudah di-load sebelum pipeline ini

    SLA:
        - Harus selesai sebelum jam 05:00 WIB (laporan pagi)

    Owner:
        - Tim: Data Engineering
        - Contact: data-engineering@company.com
        - Slack: #data-engineering-alerts

    Change Log:
        - 2024-01-15: Tambah VAT 11% rule untuk order post April 2022
        - 2024-03-01: Migrasi target dari Redshift ke BigQuery
        - 2024-06-01: Tambah incremental extract (sebelumnya full load)
    """
```

---

## Quick Reference

### ETL Phase Summary

| Phase | Input | Output | Key Concern |
|---|---|---|---|
| Extract | Source system | Raw data | Tidak ganggu source, idempoten, retry |
| Transform | Raw data | Clean data | Kualitas data, business rules, SCD |
| Load | Clean data | Target system | Idempoten, performa, upsert strategy |

### Checklist Pipeline Production-Ready

- [ ] Incremental extract (bukan full load setiap hari)
- [ ] Idempotent load (aman di-retry)
- [ ] Data validation sebelum load
- [ ] Dead letter queue untuk data invalid
- [ ] Structured logging dengan konteks (pipeline_id, batch_id, run_id)
- [ ] Alerting jika gagal atau anomali
- [ ] Checkpointing untuk resume
- [ ] Watermark tracking untuk incremental
- [ ] Unit test untuk transform logic
- [ ] Integration test end-to-end
- [ ] Config dari environment variables (tidak hardcoded)
- [ ] Dokumentasi pipeline (source, target, schedule, owner)
- [ ] Monitoring metrics (rows/sec, rejection rate, duration)

### Medallion Layer Responsibility

| Layer | Format | Transform | Retention | Access |
|---|---|---|---|---|
| Bronze | JSON/CSV/Parquet | None (raw) | 1–3 years | Data Engineers |
| Silver | Parquet | Clean, typed, validated | 1–2 years | Data Engineers, Analysts |
| Gold | Parquet/Table | Aggregated, business-ready | Indefinite | Analysts, BI Tools, ML |
