/**
 * Routing keywords for DataEngineerAgent.
 * Covers English and Indonesian variations across all agent domains.
 */
export const DATA_ENGINEER_KEYWORDS: readonly string[] = [
  // SQL — English
  'sql',
  'query',
  'sql query',
  'join table',
  'subquery',
  'cte',
  'window function',
  'aggregate function',
  'group by',
  'database index',
  'pg index',
  'indexing strategy',
  'explain analyze',
  'query plan',
  'slow query',

  // SQL — Indonesian
  'kueri',
  'optimasi query',
  'optimasi sql',
  'bikin query',
  'buat query',
  'buatkan query',
  'tulis sql',

  // PostgreSQL — English
  'postgresql',
  'postgres',
  'postgres optimization',
  'vacuum',
  'partitioning',
  'table partition',
  'pg_stat',
  'replication',

  // PostgreSQL — Indonesian
  'optimasi database',
  'optimasi tabel',
  'indeks database',

  // ETL — English
  'etl',
  'elt',
  'data pipeline',
  'ingestion',
  'data ingestion',
  'extract transform load',
  'batch processing',
  'incremental load',
  'full load',

  // ETL — Indonesian
  'alur data',
  'pipeline data',
  'proses data',
  'desain etl',
  'arsitektur data',

  // Kafka — English
  'kafka',
  'kafka topic',
  'kafka consumer',
  'kafka producer',
  'consumer group',
  'stream processing',
  'event streaming',
  'message queue',
  'kafka broker',
  'kafka offset',

  // Kafka — Indonesian
  'streaming data',
  'antrian pesan',
  'arsitektur kafka',

  // Data Warehouse — English
  'data warehouse',
  'dwh',
  'star schema',
  'snowflake schema',
  'data vault',
  'fact table',
  'dimension table',
  'scd',
  'slowly changing dimension',
  'data mart',
  'olap',
  'data lake',
  'data lakehouse',

  // Data Warehouse — Indonesian
  'gudang data',
  'skema bintang',
  'tabel fakta',
  'tabel dimensi',
  'desain warehouse',
  'desain skema',
] as const;
