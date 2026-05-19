# Message Broker & Streaming Architecture Knowledge Base

> **Untuk**: AI Data Engineer Agent  
> **Tujuan**: Panduan komprehensif Message Broker & Streaming Architecture — dari konsep dasar hingga implementasi production  
> **Coverage**: Apache Kafka, RabbitMQ, Redis Streams, patterns, dan best practices

---

## 1. Konsep Dasar

### 1.1 Apa itu Message Broker?

Message Broker adalah perantara (middleware) yang menerima pesan dari **producer**, menyimpannya sementara, dan mengirimkannya ke **consumer**. Ia memisahkan (decouple) komponen sistem sehingga mereka tidak perlu tahu satu sama lain secara langsung.

```
Tanpa Message Broker (Tight Coupling):
───────────────────────────────────────
Service A ──────────────────→ Service B
           (langsung HTTP call)

Masalah:
- Jika B down → A gagal
- Jika B lambat → A ikut lambat
- Sulit scale B secara independen
- A harus tahu alamat/keberadaan B

Dengan Message Broker (Loose Coupling):
────────────────────────────────────────
Service A → [Message Broker] → Service B
                  ↕
              Service C (bisa subscribe juga)
              Service D (bisa subscribe juga)

Keuntungan:
- B down → pesan tetap tersimpan di broker, diproses saat B hidup lagi
- B lambat → tidak pengaruh A (async)
- Bisa tambah consumer baru tanpa ubah producer
- A tidak perlu tahu keberadaan B/C/D
```

**Kapan butuh Message Broker:**
- Komunikasi antar service yang tidak perlu respons langsung
- Beban kerja tidak merata (spike traffic): buffer antara producer cepat dan consumer lambat
- Broadcast event ke banyak service sekaligus
- Audit trail / event sourcing
- Integrasi sistem yang berbeda teknologi atau bahasa

---

### 1.2 Producer, Consumer, Queue, Topic

#### Terminologi Dasar

```
QUEUE MODEL (Point-to-Point):
──────────────────────────────
Producer → [Queue] → Consumer A  (hanya SALAH SATU yang proses tiap pesan)
                   ↘ Consumer B

Analogi: Antrian kasir supermarket
- Setiap item diproses TEPAT SATU KALI oleh satu kasir
- Competing consumers = natural load balancing
Contoh: RabbitMQ queue, AWS SQS

TOPIC MODEL (Publish-Subscribe):
──────────────────────────────────
Producer → [Topic] → Consumer A  (dapat semua pesan)
                   → Consumer B  (dapat semua pesan)
                   → Consumer C  (dapat semua pesan)

Analogi: Radio broadcast
- Semua subscriber dapat pesan yang sama
- Menambah subscriber tidak pengaruhi producer
Contoh: Apache Kafka topic, Redis Pub/Sub
```

#### Perbedaan Queue vs Topic

| Aspek | Queue | Topic |
|---|---|---|
| Delivery | Satu consumer per pesan | Semua subscriber dapat pesan |
| Persistensi | Hapus setelah di-consume | Tergantung retention policy |
| Use case | Task distribution, work queue | Event broadcast, fan-out |
| Load balancing | Otomatis (competing consumers) | Manual (partition) |
| Contoh teknologi | RabbitMQ queue, AWS SQS | Kafka topic, Redis Pub/Sub |

```json
// Contoh struktur pesan standar
{
  "messageId": "msg-uuid-1234",
  "timestamp": "2024-06-01T09:00:00Z",
  "source": "order-service",
  "type": "order.created",
  "version": "1.0",
  "data": {
    "orderId": 98765,
    "customerId": 42,
    "items": [{"productId": 1, "qty": 2}],
    "totalAmount": 150000
  }
}
```

---

### 1.3 Push vs Pull Model

#### Push Model

Broker secara aktif mengirim pesan ke consumer segera setelah pesan tersedia.

```
Push: Broker → [mengirim langsung] → Consumer

✅ Latency rendah — pesan langsung dikirim tanpa delay
✅ Broker kontrol aliran → consumer tidak perlu polling
✅ Cocok untuk real-time notification
❌ Consumer bisa overwhelmed jika pesan lebih cepat dari kemampuan proses
❌ Butuh backpressure mechanism
❌ Consumer harus selalu online dan siap

Contoh: RabbitMQ (push ke consumer yang subscribe), WebSocket, Server-Sent Events
```

#### Pull Model

Consumer secara aktif meminta (poll) pesan dari broker ketika siap memproses.

```
Pull: Consumer → [minta pesan] → Broker
      Consumer ← [kirim pesan] ← Broker

✅ Consumer kontrol kecepatan konsumsinya sendiri (natural backpressure)
✅ Batch processing lebih efisien
✅ Consumer bisa offline, pesan tidak hilang
✅ Lebih mudah scale consumer secara independen
❌ Latency lebih tinggi (ada delay polling interval)
❌ Banyak empty poll jika traffic rendah (solved dengan long polling)
❌ Butuh mekanisme offset/checkpoint

Contoh: Apache Kafka (consumer pull), AWS SQS, RabbitMQ dengan manual pull
```

| Aspek | Push | Pull |
|---|---|---|
| Kontrol kecepatan | Broker | Consumer |
| Latency | Lebih rendah | Lebih tinggi |
| Backpressure | Perlu implementasi khusus | Natural (consumer tentukan kapasitas) |
| Consumer offline | Pesan mungkin hilang | Pesan tersimpan di broker |
| Efisiensi | Per pesan | Per batch |
| Cocok untuk | Real-time, low latency | High throughput, batch |

---

### 1.4 Delivery Semantics: At-most-once, At-least-once, Exactly-once

Delivery semantics menentukan **garansi pengiriman** pesan dari producer ke consumer.

#### At-Most-Once (Maksimum 1x — Bisa 0x)

```
Garansi: Pesan dikirim MAKSIMUM 1x. Mungkin tidak sampai sama sekali.

Cara kerja:
1. Producer kirim pesan, tidak tunggu ACK (fire and forget)
2. Broker kirim ke consumer, langsung hapus dari queue
3. Jika consumer crash sebelum proses → pesan HILANG

Kapan pakai:
- Log metrics non-kritis (monitoring, analytics)
- Data redundan (sensor kirim setiap detik — kehilangan 1 data tidak masalah)
- Performa adalah prioritas utama, akurasi tidak kritis
```

```python
# At-Most-Once: fire and forget
producer.produce(topic='metrics', value=data, callback=None)
producer.flush()

# Consumer: auto commit offset SEBELUM proses
consumer.poll()
consumer.commit()   # commit dulu
process(message)    # jika crash di sini → pesan skip (tidak diproses ulang)
```

#### At-Least-Once (Minimum 1x — Bisa Lebih)

```
Garansi: Pesan PASTI sampai, tapi mungkin DUPLIKAT.

Cara kerja:
1. Producer kirim, tunggu ACK. Jika timeout → retry (kirim lagi)
2. Consumer proses pesan, lalu ACK ke broker
3. Jika consumer crash sebelum ACK → broker kirim ulang

Kemungkinan duplikasi:
- Network timeout: broker terima pesan, tapi ACK tidak sampai ke producer
- Producer retry → broker mungkin terima pesan 2x

Konsekuensi: Consumer HARUS idempoten
Kapan pakai: Default di kebanyakan sistem, dengan idempotency check
```

```python
# Idempoten consumer — aman untuk at-least-once
def process_order_created(event):
    order_id = event['data']['orderId']

    # Idempotency check sebelum proses
    if redis.exists(f"processed:order:{order_id}"):
        logger.info(f"Duplicate: order {order_id} skipped")
        return

    db.create_order(event['data'])
    redis.setex(f"processed:order:{order_id}", 86400, "1")  # idempotency key
```

#### Exactly-Once (Tepat 1x)

```
Garansi: Setiap pesan diproses TEPAT SATU KALI.
Ini adalah garansi terkuat dan tersulit diimplementasi.

Cara kerja (Kafka transactional):
1. Producer: idempotent producer + transactional.id
2. Broker: deduplicate berdasarkan producer ID + sequence number
3. Consumer: isolation.level = read_committed

Biaya:
- Throughput lebih rendah (~30-50% vs at-least-once)
- Latency lebih tinggi (koordinasi antar broker)
- Hanya efektif dalam ekosistem yang sama (Kafka ke Kafka)

Kapan pakai: Transaksi keuangan, billing, inventory deduction, counter kritis
```

```python
# Kafka Exactly-Once Producer
producer = Producer({
    'bootstrap.servers': 'localhost:9092',
    'enable.idempotence': True,
    'transactional.id': 'payment-producer-1',
    'acks': 'all',
    'max.in.flight.requests.per.connection': 5,
})

producer.init_transactions()

try:
    producer.begin_transaction()
    producer.produce('payments', value='{"amount": 50000, "from": "A", "to": "B"}')
    producer.commit_transaction()    # atomic: semua atau tidak sama sekali
except Exception as e:
    producer.abort_transaction()     # rollback semua pesan dalam transaksi
    raise
```

| Semantik | Garansi | Duplikasi | Kehilangan | Performa | Use Case |
|---|---|---|---|---|---|
| At-Most-Once | Mungkin tidak sampai | Tidak | Mungkin | Terbaik | Metrics, logs |
| At-Least-Once | Pasti sampai | Mungkin | Tidak | Baik | Default, dengan idempoten |
| Exactly-Once | Pasti sampai 1x | Tidak | Tidak | Termahal | Keuangan, billing |

---

### 1.5 Sync vs Async Communication

#### Synchronous Communication

```
Sync (Request-Response):
  Client ──→ [HTTP/gRPC] ──→ Service B
  Client ←── [Response]  ←── Service B
    │
    │ Client TUNGGU sampai dapat response
    ↓ Lanjut eksekusi setelah response diterima

✅ Response langsung digunakan di alur kode
✅ Error langsung terdeteksi
✅ Cocok untuk: login, read data, konfirmasi sebelum lanjut
❌ B down → A gagal. B lambat → A ikut lambat.
❌ Tidak toleran terhadap failure di downstream
```

```typescript
// Sync: tunggu response langsung
async function createOrder(orderData: OrderInput) {
    // Validasi payment harus sync — butuh konfirmasi sebelum buat order
    const paymentResult = await paymentService.validate(orderData.paymentId);
    if (!paymentResult.valid) throw new Error('Payment invalid');

    const order = await db.createOrder(orderData);
    return order;  // response langsung dikembalikan ke client
}
```

#### Asynchronous Communication

```
Async (Event-Driven):
  Client ──→ [Message Broker] ──→ (queue/topic)
  Client ←── [ACK: diterima]           ↓
    │                           Service B (proses nanti)
    ↓ Lanjut (tidak tunggu B selesai)

✅ Client tidak terblokir
✅ Decoupling kuat antar service
✅ Fault tolerant: B down → pesan queue, diproses saat up lagi
✅ Cocok untuk: send email, generate report, fan-out, workload bisa di-buffer
❌ Tidak ada response langsung
❌ Debugging lebih sulit (distributed, eventual consistency)
```

```typescript
// Async: kirim event, tidak tunggu proses selesai
async function createOrder(orderData: OrderInput) {
    const order = await db.createOrder(orderData);

    // Tidak tunggu email/notification/inventory selesai
    await messageBroker.publish('order.created', {
        orderId:     order.id,
        customerId:  order.customerId,
        totalAmount: order.totalAmount,
    });

    return order;  // langsung return ke client
}

// Consumer di service lain (berjalan terpisah, asinkron)
messageBroker.subscribe('order.created', async (event) => {
    await emailService.sendOrderConfirmation(event.customerId, event.orderId);
    await inventoryService.reserveItems(event.orderId);
    await analyticsService.trackOrder(event);
});
```

| Aspek | Synchronous | Asynchronous |
|---|---|---|
| Client menunggu | Ya | Tidak |
| Response langsung | Ya | Tidak (callback/polling) |
| Coupling | Tinggi | Rendah |
| Fault tolerance | Rendah (B down → A gagal) | Tinggi (pesan queue saat B down) |
| Konsistensi | Immediate consistency | Eventual consistency |
| Throughput | Lebih rendah | Lebih tinggi |
| Debugging | Mudah (linear) | Sulit (distributed) |

---

## 2. Apache Kafka

### 2.1 Arsitektur: Broker, Topic, Partition, Offset

Apache Kafka adalah distributed event streaming platform yang dirancang untuk throughput sangat tinggi, fault tolerance, dan persistensi data jangka panjang.

#### Arsitektur Overview

```
  PRODUCERS                   KAFKA CLUSTER                    CONSUMERS
                    ┌─────────────────────────────────┐
  App A ─────────→  │  Broker 1                       │  →  Consumer Group A
  App B ─────────→  │  ┌───────────────────────────┐  │      ├─ Consumer A1
  App C ─────────→  │  │  Topic: orders            │  │      └─ Consumer A2
                    │  │    Partition 0  [0][1][2]  │  │
                    │  │    Partition 1  [0][1][2]  │  │  →  Consumer Group B
                    │  │    Partition 2  [0][1][2]  │  │      └─ Consumer B1
                    │  └───────────────────────────┘  │
                    │  Broker 2 (replica partitions)  │
                    │  Broker 3 (replica partitions)  │
                    └─────────────────────────────────┘
                                    │
                            ZooKeeper / KRaft
                        (cluster coordination)
```

#### Broker

Setiap node dalam cluster Kafka adalah sebuah broker. Broker menerima pesan dari producer, menyimpan ke disk (WAL), melayani request consumer, dan mereplikasi partition ke broker lain.

```properties
# server.properties — Kafka Broker

broker.id=1
listeners=PLAINTEXT://0.0.0.0:9092
advertised.listeners=PLAINTEXT://broker1:9092
log.dirs=/var/kafka/logs

# ZooKeeper (Kafka < 3.0)
zookeeper.connect=zoo1:2181,zoo2:2181,zoo3:2181

# KRaft mode (Kafka 3.3+ — tanpa ZooKeeper)
# process.roles=broker,controller
# node.id=1
# controller.quorum.voters=1@controller1:9093,2@controller2:9093,3@controller3:9093

# Default topic settings
num.partitions=3
default.replication.factor=3
min.insync.replicas=2

# Retention
log.retention.hours=168          # 7 hari
log.retention.bytes=1073741824   # 1GB per partition
log.segment.bytes=1073741824     # ukuran segment file 1GB
```

#### Topic

```
TOPIC = Kategori/Channel untuk pesan
Analogi: Tabel di database, tapi append-only dan time-ordered

Naming convention yang direkomendasikan:
  domain.subdomain.event-type
  Contoh:
  - orders.payments.completed
  - users.profiles.updated
  - inventory.warehouse.stock-changed
  - analytics.events.page-viewed
```

```bash
# Buat topic
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic orders.payments.completed \
  --partitions 6 \
  --replication-factor 3 \
  --config retention.ms=604800000 \
  --config cleanup.policy=delete

# Describe topic (partisi, replika, ISR)
kafka-topics.sh --describe \
  --bootstrap-server localhost:9092 \
  --topic orders.payments.completed

# Contoh output:
# Partition: 0  Leader: 1  Replicas: 1,2,3  Isr: 1,2,3
# Partition: 1  Leader: 2  Replicas: 2,3,1  Isr: 2,3,1
# Partition: 2  Leader: 3  Replicas: 3,1,2  Isr: 3,1,2

# Hapus topic
kafka-topics.sh --delete --bootstrap-server localhost:9092 \
  --topic orders.payments.completed
```

#### Partition

```
PARTITION = Unit parallelisme dan skalabilitas dalam Kafka

- Setiap topic dibagi menjadi satu atau lebih partition
- Partition adalah urutan pesan yang IMMUTABLE dan ORDERED
- Pesan dalam satu partition: urutan TERJAMIN
- Pesan ANTAR partition: urutan TIDAK terjamin

Visualisasi satu partition (append-only log):

Partition 0:
┌────┬────┬────┬────┬────┬────┬────┐
│ 0  │ 1  │ 2  │ 3  │ 4  │ 5  │ 6  │  ← Offset (auto increment)
└────┴────┴────┴────┴────┴────┴────┘
(lama)                          (baru)
                                   ↑ pesan baru selalu di-append di sini

Partitioning strategy:
1. Key-based: hash(key) % num_partitions
   → key yang SAMA selalu ke partisi yang SAMA → order terjamin per key
   → Contoh: key=customer_id → semua event customer 42 ke partisi yang sama

2. Round-robin: jika tidak ada key
   → Distribusi merata ke semua partisi
   → Throughput tinggi, tapi order tidak terjamin antar pesan

3. Custom partitioner: logika bisnis sendiri
```

```python
# Producer dengan partition key
from confluent_kafka import Producer
import json

producer = Producer({'bootstrap.servers': 'localhost:9092'})

# Key menentukan partisi — semua event customer yang sama ke partisi yang sama
producer.produce(
    topic='orders.created',
    key=str(customer_id).encode(),   # hash(key) % num_partitions
    value=json.dumps(order_data).encode()
)

# ❌ Jangan kirim semua pesan ke partisi yang sama (hotspot!)
producer.produce(topic='orders.created', partition=0, value=...)

# ✅ Biarkan Kafka distribusikan via key hashing
```

#### Offset

```
OFFSET = Posisi unik setiap pesan dalam partition (integer, dimulai dari 0)

Consumer melacak "sudah sampai mana" dengan meng-commit offset.
Offset bersifat per-partition, per-consumer-group (independen).

Topic: orders (3 partitions)

Partition 0:  [0][1][2][3][4][5][6][7]
                                  ↑
                  Consumer Group A: committed=4, akan baca mulai offset 5

Partition 1:  [0][1][2][3][4][5]
                          ↑
                  Consumer Group A: committed=3

Partition 2:  [0][1][2][3][4][5][6]
                                ↑
                  Consumer Group A: committed=5

Offset disimpan di:
- Internal topic: __consumer_offsets (default, Kafka 0.9+)
- External: Redis, PostgreSQL (untuk kontrol manual penuh)
```

```python
# Consumer dengan manual offset commit
from confluent_kafka import Consumer, TopicPartition

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-processor-v1',
    'auto.offset.reset': 'earliest',   # mulai dari awal jika tidak ada offset tersimpan
    'enable.auto.commit': False,        # MATIKAN auto commit untuk kontrol manual
})

consumer.subscribe(['orders.created'])

while True:
    msg = consumer.poll(timeout=1.0)
    if msg is None or msg.error():
        continue

    try:
        process_order(json.loads(msg.value()))
        consumer.commit(message=msg)    # commit offset SETELAH berhasil proses

    except Exception as e:
        # Tidak commit → offset tidak maju → pesan dibaca ulang (at-least-once)
        logger.error(f"Processing failed, will retry: {e}")

# Seek ke offset tertentu untuk replay
tp = TopicPartition('orders.created', partition=0, offset=100)
consumer.assign([tp])
consumer.seek(tp)  # mulai baca dari offset 100
```

---

### 2.2 Consumer Group

Consumer Group memungkinkan horizontal scaling: banyak consumer bekerja paralel untuk memproses pesan dari satu topic.

```
Topic: orders (6 partitions)

Consumer Group "order-processor":
  Consumer 1 ←── Partition 0, 1
  Consumer 2 ←── Partition 2, 3
  Consumer 3 ←── Partition 4, 5

Aturan penting:
1. Satu partition → hanya SATU consumer dalam satu group
2. Satu consumer → bisa baca dari BANYAK partition
3. Consumer > partition → consumer idle (tanpa partisi)
4. Consumer < partition → consumer handle lebih banyak partisi

Rebalancing otomatis (Kafka handle sendiri):
  Consumer 3 crash:
    Consumer 1 ←── P0, P1, P4  ← Kafka auto-rebalance
    Consumer 2 ←── P2, P3, P5

  Consumer 4 bergabung:
    Consumer 1 ←── P0, P1
    Consumer 2 ←── P2, P3
    Consumer 3 ←── P4
    Consumer 4 ←── P5

  Consumer 5 bergabung (lebih dari jumlah partisi):
    Consumer 5 ←── (idle — tidak dapat partisi)
    → Jumlah consumer efektif = min(consumers, partitions)
```

#### Multiple Consumer Groups = Independent Consumption

```
Topic: orders.created (3 partitions)
         │
         ├──→ Consumer Group "order-processor"     → proses order
         ├──→ Consumer Group "email-service"        → kirim email konfirmasi
         └──→ Consumer Group "analytics-pipeline"  → update dashboard real-time

Setiap group punya offset INDEPENDEN.
Menambah consumer group baru tidak pengaruhi group lain.
Inilah kekuatan pub/sub Kafka dibanding queue biasa.
```

```python
# Consumer group configuration
from confluent_kafka import Consumer

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'order-processor-v1',
    'auto.offset.reset': 'earliest',     # 'earliest'=dari awal, 'latest'=dari sekarang
    'enable.auto.commit': True,
    'auto.commit.interval.ms': 5000,     # commit setiap 5 detik
    'session.timeout.ms': 30000,         # dianggap dead jika tidak heartbeat 30s
    'heartbeat.interval.ms': 3000,       # kirim heartbeat setiap 3s
    'max.poll.interval.ms': 300000,      # max waktu antara poll = 5 menit
    'max.poll.records': 500,             # max records per poll call
})
```

```bash
# Monitor consumer group lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group order-processor-v1

# Output:
# GROUP               TOPIC           PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# order-processor-v1  orders.created  0          1234            1240            6
# order-processor-v1  orders.created  1          987             990             3
# order-processor-v1  orders.created  2          2100            2100            0
#
# LAG = pesan yang belum diproses
# LAG tinggi → consumer tidak bisa catch up → perlu scale consumer!

# Reset offset — replay pesan dari awal
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processor-v1 --topic orders.created \
  --reset-offsets --to-earliest --execute

# Reset ke timestamp tertentu
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group order-processor-v1 --topic orders.created \
  --reset-offsets --to-datetime 2024-06-01T00:00:00.000 --execute
```

---

### 2.3 Retention Policy

Retention policy menentukan berapa lama Kafka menyimpan pesan sebelum dihapus.

#### Time-Based Retention (Default)

```properties
log.retention.hours=168          # hapus pesan setelah 7 hari (default)
log.retention.ms=604800000       # sama dalam ms — lebih presisi

# Timeline:
# Day 1:  [msg1][msg2][msg3]
# Day 2:  [msg1][msg2][msg3][msg4][msg5]
# Day 8:  [msg4][msg5]   ← msg1,2,3 sudah dihapus (> 7 hari)
```

#### Size-Based Retention

```properties
log.retention.bytes=1073741824   # hapus pesan lama jika ukuran partition > 1GB
# Berguna untuk membatasi penggunaan disk
```

#### Log Compaction

Simpan hanya VALUE TERBARU untuk setiap KEY — berguna untuk state terkini per entity.

```
Before compaction:
  key=user:1  {"name":"Alice","age":25}   offset=0
  key=user:2  {"name":"Bob","age":30}     offset=1
  key=user:1  {"name":"Alice","age":26}   offset=2  ← update
  key=user:2  null                         offset=3  ← tombstone (hapus user:2)
  key=user:1  {"name":"Alice","age":27}   offset=4  ← update lagi

After compaction:
  key=user:1  {"name":"Alice","age":27}   offset=4  (terbaru)
  (user:2 tidak ada — tombstone dihapus setelah delete.retention.ms)

Use case log compaction:
- CDC database changelog: latest state setiap row
- User profile store: latest profile per user_id
- Config store: latest config per key (service registry)
```

```bash
# Buat topic dengan compaction
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic user-profiles \
  --partitions 3 \
  --replication-factor 3 \
  --config cleanup.policy=compact \
  --config min.cleanable.dirty.ratio=0.1 \
  --config delete.retention.ms=86400000   # tombstone disimpan 1 hari

# Kombinasi compaction + time-based deletion
kafka-topics.sh --create \
  --bootstrap-server localhost:9092 \
  --topic orders-state \
  --config cleanup.policy=compact,delete \
  --config retention.ms=604800000
```

---

### 2.4 Replication & Fault Tolerance

Kafka menjamin durabilitas data dengan mereplikasi setiap partition ke beberapa broker.

```
Topic "orders" — replication-factor=3, partitions=3:

        Broker 1          Broker 2          Broker 3
P0:   [ LEADER  ]       [ FOLLOWER ]       [ FOLLOWER ]
      [0][1][2]  ──────→ [0][1][2]  ──────→ [0][1][2]

P1:   [ FOLLOWER ]      [ LEADER  ]        [ FOLLOWER ]
      [0][1][2]  ←────── [0][1][2]  ──────→ [0][1][2]

P2:   [ FOLLOWER ]      [ FOLLOWER ]       [ LEADER  ]
      [0][1][2]  ←────── [0][1][2]  ←────── [0][1][2]

LEADER: satu-satunya yang terima WRITE dari producer & layani READ consumer
FOLLOWER: mereplikasi data dari leader secara pasif
ISR (In-Sync Replicas): follower yang masih up-to-date dengan leader
```

#### Skenario Failure & Recovery

```
BROKER 1 DOWN (P0 Leader crash):
1. Controller detect Broker 1 offline (ZooKeeper/KRaft heartbeat timeout)
2. Leader election dari ISR: Broker 2 terpilih sebagai leader baru
3. P0 Leader baru: Broker 2 | ISR sekarang: {2, 3}
4. Producer & consumer redirect ke Broker 2 otomatis
5. Downtime: < 30 detik

TIDAK ADA DATA LOSS — semua ISR sudah ter-replikasi penuh sebelum ACK diberikan ke producer

BROKER 1 RECOVER:
1. Broker 1 start, catch up data dari leader baru (Broker 2)
2. Masuk kembali ke ISR: {1, 2, 3}
3. Bisa jadi leader lagi (via preferred leader election)
```

```properties
# Konfigurasi fault tolerance production

# Broker
default.replication.factor=3
min.insync.replicas=2                       # minimal 2 ISR untuk terima write
unclean.leader.election.enable=false        # JANGAN izinkan replica ketinggalan jadi leader

# Producer (high durability)
acks=all                                    # tunggu SEMUA ISR acknowledge
retries=2147483647                          # retry terus sampai berhasil
enable.idempotence=true                    # deduplicate retry
max.in.flight.requests.per.connection=5

# Consumer (untuk exactly-once semantic)
isolation.level=read_committed              # hanya baca committed messages
```

```python
# Producer dengan high durability
from confluent_kafka import Producer

producer = Producer({
    'bootstrap.servers': 'broker1:9092,broker2:9092,broker3:9092',
    'acks': 'all',
    'retries': 10,
    'retry.backoff.ms': 100,
    'enable.idempotence': True,
    'compression.type': 'snappy',     # kurangi network + disk usage
    'batch.size': 65536,              # batch 64KB sebelum kirim
    'linger.ms': 5,                   # tunggu 5ms untuk batching lebih banyak pesan
})

def on_delivery(err, msg):
    if err:
        print(f'Delivery failed: {err}')
    else:
        print(f'Delivered → {msg.topic()} [{msg.partition()}] offset={msg.offset()}')

producer.produce(
    topic='orders.created',
    key=str(order_id).encode(),
    value=json.dumps(order).encode(),
    callback=on_delivery
)
producer.flush()  # tunggu semua pending pesan dikirim
```

---

### 2.5 Kapan Pakai Kafka

#### Pakai Kafka Ketika:

```
1. HIGH THROUGHPUT — jutaan pesan per detik
   Dioptimalkan untuk throughput: batch I/O, sequential disk writes, zero-copy transfer
   Benchmark: 1M+ messages/sec per broker

2. DATA REPLAY & REPROCESSING
   Pesan bisa dibaca ulang dari offset manapun kapanpun
   Berguna: bug fix, schema evolution, join stream baru ke data historis

3. MULTIPLE CONSUMERS (Fan-out)
   Satu stream dibaca banyak consumer group independen tanpa overhead tambahan
   Consumer group baru tidak mengganggu consumer group yang ada

4. EVENT SOURCING & AUDIT TRAIL
   Kafka sebagai "source of truth" dari seluruh event history
   Bisa reconstruct state dari awal kapanpun

5. REAL-TIME STREAM PROCESSING
   Native integration: Kafka Streams, Apache Flink, Spark Structured Streaming

6. LONG RETENTION — simpan data weeks/months
   Lebih cost-effective dari database untuk raw event storage

7. ORDERED PROCESSING PER ENTITY
   Partition key → semua event entity yang sama ke partisi yang sama
   Order terjamin per key (misalnya semua event user_id=42 berurutan)
```

#### Jangan Pakai Kafka Ketika:

```
1. TASK QUEUE DENGAN ROUTING KOMPLEKS
   Kafka tidak punya flexible routing (exchange) seperti RabbitMQ
   Tidak support dead letter queue atau priority queue secara native
   Gunakan: RabbitMQ

2. LATENCY < 1ms DIPERLUKAN
   Kafka batch-oriented, latency minimum ~1-10ms
   Gunakan: Redis Pub/Sub untuk sub-millisecond latency

3. APLIKASI KECIL / SIMPLE
   Kafka butuh operational overhead: ZooKeeper/KRaft, monitoring, min 3 broker
   Gunakan: Redis Streams atau RabbitMQ

4. REQUEST-RESPONSE PATTERN (sync RPC)
   Kafka bukan untuk synchronous request-response
   Gunakan: gRPC atau REST API

5. INDIVIDUAL MESSAGE DELETE / TTL PER PESAN
   Kafka tidak support hapus pesan individual dari tengah log
   Retention berlaku untuk seluruh topic/partition, bukan per pesan
   Gunakan: RabbitMQ atau Redis
```

---

### 2.6 Kelebihan & Kekurangan

| Aspek | Kelebihan | Kekurangan |
|---|---|---|
| **Throughput** | Jutaan msg/sec, sequential I/O, zero-copy | — |
| **Scalability** | Tambah broker/partisi secara horizontal | Rebalancing saat consumer bergabung/keluar |
| **Fault tolerance** | Replikasi otomatis, no data loss | Butuh minimal 3 broker untuk HA |
| **Durabilitas** | Persist ke disk, replay kapanpun | Butuh disk space besar untuk long retention |
| **Ordering** | Terjamin per partition/per key | Tidak terjamin lintas partisi |
| **Ekosistem** | Kafka Streams, Connect, ksqlDB, Schema Registry | Learning curve tinggi |
| **Multi-consumer** | Consumer group independen tanpa overhead | — |
| **Routing** | — | Tidak fleksibel (tidak ada exchange/routing key) |
| **Latency** | — | ~1-10ms (tidak cocok untuk sub-ms) |
| **Operasional** | — | Kompleks: ZooKeeper/KRaft, tuning, monitoring |
| **Hapus pesan** | — | Tidak bisa hapus pesan individual |

---

### 2.7 Contoh Use Case

#### Use Case 1: Real-time ETL Pipeline

```
SKENARIO: Update data warehouse dalam 5 menit setelah transaksi e-commerce

FLOW:
1. User checkout → Order Service INSERT ke DB → publish event "order.created"
2. Kafka Streams baca orders.created, enrich dengan data customer & produk
3. Publish ke orders.enriched
4. Kafka Connect JDBC Sink tulis ke PostgreSQL data warehouse
5. dbt transform jalan setiap 5 menit (atau via pg_notify trigger)
6. Dashboard Metabase/Grafana update otomatis

ARSITEKTUR:
  [Order Service]
      │ emit: order.created
      ▼
  Kafka: orders.created
      │
      ├──→ [Kafka Streams: Order Enrichment]
      │        join customer & product data
      │        → Kafka: orders.enriched
      │
      └──→ [Kafka Connect: JDBC Sink]
               → PostgreSQL staging
               → dbt transform every 5min
               → Dashboard
```

```python
# Kafka Streams-like enrichment dengan Faust (Python)
import faust, json
from datetime import datetime

app = faust.App('order-enricher', broker='kafka://localhost:9092')
orders_topic   = app.topic('orders.created',  value_type=bytes)
enriched_topic = app.topic('orders.enriched', value_type=bytes)
products_cache = app.Table('products-cache', default=dict)

@app.agent(orders_topic)
async def enrich_order(orders):
    async for order_bytes in orders:
        order = json.loads(order_bytes)

        enriched_items = []
        for item in order['items']:
            product = products_cache[item['product_id']]
            enriched_items.append({
                **item,
                'product_name': product.get('name'),
                'category':     product.get('category'),
                'unit_cost':    product.get('cost'),
            })

        enriched = {
            **order,
            'items':       enriched_items,
            'enriched_at': datetime.utcnow().isoformat(),
        }

        await enriched_topic.send(
            key=str(order['orderId']).encode(),
            value=json.dumps(enriched).encode()
        )
```

#### Use Case 2: Event Streaming — Microservices

```
SKENARIO: Order flow dengan loosely coupled microservices

EVENT FLOW:
  [Client App] POST /orders
      ↓
  [Order Service]  emit: order.created
      ↓
  Kafka ────────────────────────────────────
      │                │                   │
  [Payment Service]  [Inventory Service]  [Email Service]
   emit: payment.processed  reserved      email.sent
      │
  Kafka
      │
  [Order Service] update status → emit: order.confirmed
      ↓
  [Notification Service]

KEUNTUNGAN:
- Service tidak tahu satu sama lain — hanya tahu events
- Tambah service baru = subscribe ke topic, tanpa ubah yang lain
- Payment Service down → event queue, diproses saat up lagi
- Setiap service bisa scale secara independen
```

```typescript
// Event-driven Order Service (TypeScript/KafkaJS)
import { Kafka } from 'kafkajs';

const kafka    = new Kafka({ clientId: 'order-service', brokers: ['kafka1:9092'] });
const producer = kafka.producer({ idempotent: true });
const consumer = kafka.consumer({ groupId: 'payment-service' });

// Publisher: buat order + kirim event
async function createOrder(orderData: CreateOrderDTO) {
    const order = await db.createOrder(orderData);

    await producer.send({
        topic: 'orders.created',
        messages: [{
            key:   String(order.id),
            value: JSON.stringify({
                eventType: 'order.created',
                eventId:   crypto.randomUUID(),
                timestamp: new Date().toISOString(),
                data:      order,
            }),
        }],
    });

    return order;
}

// Consumer: Payment Service
await consumer.subscribe({ topic: 'orders.created', fromBeginning: false });
await consumer.run({
    partitionsConsumedConcurrently: 3,
    eachMessage: async ({ message }) => {
        const event = JSON.parse(message.value!.toString());
        try {
            await processPayment(event.data);
            await producer.send({
                topic: 'payments.processed',
                messages: [{ key: message.key, value: JSON.stringify({
                    orderId: event.data.id, status: 'success',
                }) }],
            });
        } catch (error) {
            await producer.send({
                topic: 'payments.failed',
                messages: [{ key: message.key, value: JSON.stringify({
                    orderId: event.data.id, reason: error.message,
                }) }],
            });
        }
    },
});
```

#### Use Case 3: Change Data Capture (CDC) dengan Debezium

```
SKENARIO: Sinkronisasi perubahan PostgreSQL ke Elasticsearch secara real-time

ARSITEKTUR:
  [PostgreSQL]
      │ WAL (Write-Ahead Log)
      ▼
  [Debezium Connector]          ← Kafka Connect Source
      │ capture every INSERT/UPDATE/DELETE
      ▼
  Kafka Topics:
      dbserver1.public.products   ← event per baris
      dbserver1.public.orders
      │
      ├──→ [Kafka Connect Sink: Elasticsearch]  → index update real-time
      ├──→ [Kafka Connect Sink: Redis Cache]    → invalidate cache
      └──→ [Analytics Consumer]                 → update data warehouse
```

```json
// Contoh pesan CDC dari Debezium (op = update)
{
  "payload": {
    "before": { "id": 1, "name": "Laptop", "price": 14000000, "stock": 50 },
    "after":  { "id": 1, "name": "Laptop", "price": 13500000, "stock": 50 },
    "source": {
      "db": "myapp", "table": "products",
      "lsn": 12345678, "ts_ms": 1717200000000
    },
    "op": "u",
    "ts_ms": 1717200000100
  }
}
```

```json
// Debezium PostgreSQL Connector config (POST ke Kafka Connect REST API)
{
  "name": "postgres-products-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "plugin.name": "pgoutput",
    "database.hostname": "postgres-host",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "dbz_password",
    "database.dbname": "myapp",
    "database.server.name": "dbserver1",
    "table.include.list": "public.products,public.orders,public.customers",
    "slot.name": "debezium_slot",
    "publication.name": "debezium_pub",
    "topic.prefix": "dbserver1",
    "key.converter": "org.apache.kafka.connect.json.JsonConverter",
    "value.converter": "org.apache.kafka.connect.json.JsonConverter"
  }
}
```

```python
# Consumer CDC: real-time sync ke Elasticsearch
from confluent_kafka import Consumer
from elasticsearch import Elasticsearch
import json

consumer = Consumer({
    'bootstrap.servers': 'localhost:9092',
    'group.id': 'elasticsearch-sync',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
})
es = Elasticsearch(['http://elasticsearch:9200'])
consumer.subscribe(['dbserver1.public.products'])

while True:
    msg = consumer.poll(1.0)
    if msg is None or msg.error():
        continue

    payload = json.loads(msg.value())['payload']
    op     = payload['op']          # c=insert, u=update, d=delete, r=snapshot
    after  = payload.get('after')
    doc_id = (after or payload.get('before', {})).get('id')

    if op in ('c', 'u', 'r'):
        es.index(index='products', id=doc_id, document=after)
    elif op == 'd':
        es.delete(index='products', id=doc_id, ignore=[404])

    consumer.commit(message=msg)
```

---

### 2.8 Kafka Performance Tuning

#### Producer Tuning

```properties
# High throughput (prioritas throughput, toleran latency lebih tinggi)
acks=1
compression.type=snappy             # balance speed vs ratio; lz4=cepat; gzip=ratio tinggi
batch.size=65536                    # 64KB (default 16KB) → naikkan untuk throughput lebih tinggi
linger.ms=10                        # tunggu 10ms untuk fill batch lebih penuh
max.in.flight.requests.per.connection=5
buffer.memory=67108864              # 64MB producer buffer

# Low latency (prioritas latency rendah)
acks=1
compression.type=none
batch.size=1                        # kirim segera tanpa batching
linger.ms=0                         # tidak ada delay tambahan

# High durability (prioritas tidak ada data loss)
acks=all
enable.idempotence=true
retries=2147483647
max.in.flight.requests.per.connection=5
```

#### Consumer Tuning

```properties
# High throughput consumer
fetch.min.bytes=1048576              # minimal 1MB sebelum return (kurangi jumlah fetch)
fetch.max.wait.ms=500                # max tunggu 500ms jika data < fetch.min.bytes
max.partition.fetch.bytes=10485760   # max 10MB per partisi per fetch
max.poll.records=1000                # max records per poll
```

#### Panduan Jumlah Partition

```
Formula dasar:
  num_partitions = max(target_MB_per_sec / consumer_MB_per_sec_per_instance,
                       target_MB_per_sec / producer_MB_per_sec_per_partition)

Contoh:
  Target throughput:             100 MB/s
  Consumer: 50 MB/s per instance → butuh 2 consumer instance
  Producer per partition: 10 MB/s → butuh 10 partisi

  num_partitions = max(100/50, 100/10) = max(2, 10) = 10

Aturan praktis:
- Mulai dengan 6-12 partisi, scale up jika diperlukan
- Jangan set terlalu kecil — sulit scale up untuk existing topic
- Max praktis: ~4000-6000 partisi per broker (RAM + file descriptor overhead)
- Setiap partisi butuh ~1MB RAM di broker

Contoh sizing real:
- orders: 10K orders/min × 1KB = 0.17 MB/s → 6 partisi lebih dari cukup
- clickstream: 1M events/min × 200B = 3.3 MB/s → 12-24 partisi dengan headroom
```

---

### 2.9 Outbox Pattern — Menghindari Dual Write Problem

Masalah klasik: bagaimana memastikan DB write dan Kafka publish terjadi secara atomic?

```
MASALAH DUAL WRITE (tidak aman):
  await db.createOrder(order);           // sukses
  await kafka.publish('order.created');  // GAGAL! → DB ada order, event tidak ada

  Kebalikannya juga bermasalah:
  await kafka.publish('order.created');  // sukses
  await db.createOrder(order);           // GAGAL! → Event ada, order tidak di DB!

SOLUSI: OUTBOX PATTERN
──────────────────────
1. Simpan event ke tabel outbox DALAM SATU TRANSAKSI bersama data utama
2. Background process baca dari outbox table, publish ke Kafka
3. Mark outbox record sebagai published
```

```sql
-- Tabel outbox
CREATE TABLE outbox_events (
    id             UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,   -- 'Order', 'Payment'
    aggregate_id   BIGINT NOT NULL,
    event_type     VARCHAR(100) NOT NULL,   -- 'order.created'
    payload        JSONB NOT NULL,
    published      BOOLEAN DEFAULT FALSE,
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    published_at   TIMESTAMPTZ
);

CREATE INDEX idx_outbox_pending ON outbox_events (created_at)
    WHERE published = FALSE;
```

```typescript
// Atomic: DB write + outbox dalam SATU transaksi
async function createOrder(orderData: CreateOrderDTO) {
    return db.transaction(async (trx) => {
        // 1. Buat order di tabel utama
        const [order] = await trx('orders').insert(orderData).returning('*');

        // 2. Simpan event ke outbox — DALAM TRANSAKSI YANG SAMA
        await trx('outbox_events').insert({
            aggregate_type: 'Order',
            aggregate_id:   order.id,
            event_type:     'order.created',
            payload:        JSON.stringify({
                orderId:     order.id,
                customerId:  order.customer_id,
                totalAmount: order.total_amount,
            }),
        });

        return order;
        // Jika transaksi rollback → outbox juga rollback → ATOMIC!
    });
}

// Background worker: poll outbox → publish ke Kafka
async function publishOutboxEvents() {
    while (true) {
        const events = await db('outbox_events')
            .where('published', false)
            .orderBy('created_at', 'asc')
            .limit(100)
            .forUpdate()
            .skipLocked();    // SKIP LOCKED: aman untuk multiple parallel workers

        for (const event of events) {
            await kafkaProducer.send({
                topic:    event.event_type,
                messages: [{ key: String(event.aggregate_id), value: event.payload }],
            });

            await db('outbox_events')
                .where('id', event.id)
                .update({ published: true, published_at: new Date() });
        }

        await sleep(100);  // polling setiap 100ms
    }
}
// Alternatif lebih baik: gunakan Debezium CDC untuk
// auto-capture perubahan tabel outbox tanpa polling
```

---

### 2.10 Schema Management dengan Schema Registry

```
MASALAH TANPA SCHEMA:
  Producer V1: {"orderId": 123, "amount": 50000}
  Producer V2: {"order_id": 123, "total": 50000}   ← field name berubah!
  Consumer: CRASH karena field 'orderId' tidak ada

SOLUSI: Confluent Schema Registry
─────────────────────────────────
  Producer → [daftarkan schema] → Schema Registry
          → [kirim pesan + Schema ID] → Kafka
  Consumer → [fetch schema by ID]   → Schema Registry
          → [deserialize pesan]     → Sukses

Keuntungan:
✅ Schema versioning (backward/forward compatible evolution)
✅ Validasi otomatis saat produce (reject jika schema tidak cocok)
✅ Contract antar producer & consumer
✅ Support Avro, Protobuf, JSON Schema
```

```python
# Avro Producer dengan Schema Registry
from confluent_kafka.avro import AvroProducer
from confluent_kafka import avro

order_schema_str = """
{
  "type": "record",
  "name": "Order",
  "namespace": "com.myapp.orders",
  "fields": [
    {"name": "order_id",    "type": "long"},
    {"name": "customer_id", "type": "long"},
    {"name": "amount",      "type": "double"},
    {"name": "status",      "type": "string"},
    {"name": "created_at",  "type": "string"}
  ]
}
"""

producer = AvroProducer({
    'bootstrap.servers': 'localhost:9092',
    'schema.registry.url': 'http://schema-registry:8081',
    'acks': 'all',
}, default_value_schema=avro.loads(order_schema_str))

producer.produce(
    topic='orders.created',
    key=str(order_id),
    value={
        'order_id': 98765, 'customer_id': 42,
        'amount': 150000.00, 'status': 'pending',
        'created_at': '2024-06-01T09:00:00Z',
    }
)
producer.flush()
```

---

### 2.11 Kafka Monitoring & Key Metrics

```bash
# Tools monitoring Kafka:
# - AKHQ (open source web UI): https://akhq.io
# - kafka-exporter + Prometheus + Grafana
# - Confluent Control Center (enterprise)
# - Burrow (LinkedIn — khusus consumer lag monitoring)

# Key metrics yang WAJIB dipantau:

# 1. CONSUMER LAG (paling penting!)
kafka_consumergroup_lag{consumergroup, topic, partition}
Alert: lag > 10.000 = consumer tidak bisa catch up → scale consumer

# 2. BROKER HEALTH
kafka_server_brokertopicmetrics_messagesin_total   # throughput masuk
kafka_server_brokertopicmetrics_bytesin_total      # bytes masuk
kafka_controller_activecontrollercount              # harus selalu = 1
kafka_log_logsize                                   # ukuran log per partition

# 3. PRODUCER
record_send_rate       # pesan per detik
record_error_rate      # error rate → alert jika > 0
request_latency_avg    # latency rata-rata

# 4. CONSUMER
records_consumed_rate  # pesan per detik yang dikonsumsi
commit_rate            # frekuensi commit offset
```

```bash
# Monitor lag via CLI (jalankan setiap 5 detik)
watch -n 5 'kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group order-processor-v1'

# Prometheus AlertManager rule:
# - alert: KafkaConsumerHighLag
#   expr: kafka_consumergroup_lag > 10000
#   for: 5m
#   labels:
#     severity: warning
#   annotations:
#     summary: "Consumer {{ $labels.consumergroup }} lag {{ $value }} messages behind"
```

---

## 3. RabbitMQ

### 3.1 Arsitektur: Exchange, Queue, Binding, Routing Key

RabbitMQ adalah message broker berbasis protocol **AMQP (Advanced Message Queuing Protocol)**. Berbeda dengan Kafka yang topic-centric, RabbitMQ berpusat pada **routing** yang fleksibel antara producer dan queue.

```
ARSITEKTUR RABBITMQ:

  Producer                  RabbitMQ Broker                      Consumers
  ─────────                 ───────────────                       ─────────
  publish(                  ┌─────────────┐
    exchange="orders",      │  Exchange   │ ──binding──→ [ Queue A ] → Consumer 1
    routing_key="created",  │  (Router)   │ ──binding──→ [ Queue B ] → Consumer 2
    message=...             └─────────────┘ ──binding──→ [ Queue C ] → Consumer 3
  )

Komponen Utama:
1. EXCHANGE  — Penerima pesan dari producer, router ke queue berdasarkan rules
2. QUEUE     — Buffer penyimpan pesan menunggu dikonsumsi (FIFO)
3. BINDING   — Aturan yang menghubungkan exchange ke queue
4. ROUTING KEY — "alamat" pesan yang digunakan exchange untuk routing

Flow lengkap:
  Producer → [Exchange] → [Binding rules + routing key] → [Queue] → Consumer
```

```
PERBANDINGAN DENGAN KAFKA:

| Konsep RabbitMQ | Konsep Kafka    |
|-----------------|-----------------|
| Exchange        | (tidak ada)      |
| Queue           | Partition        |
| Binding         | Topic subscription|
| Routing Key     | (tidak ada)      |
| Consumer        | Consumer Group   |

RabbitMQ = SMART BROKER, dumb consumer (broker yang melakukan routing)
Kafka    = DUMB BROKER, smart consumer (consumer yang melakukan logika baca)
```

```python
# Setup RabbitMQ connection (pika library)
import pika, json

credentials = pika.PlainCredentials('user', 'password')
connection  = pika.BlockingConnection(
    pika.ConnectionParameters('localhost', 5672, '/', credentials)
)
channel = connection.channel()

# Declare durable queue (survive broker restart)
channel.queue_declare(queue='order-processing', durable=True)
```

---

### 3.2 Exchange Types: Direct, Fanout, Topic, Headers

#### Direct Exchange

```
Routing: Exact match antara routing_key pesan dan binding_key queue.
Analogi: Surat dengan alamat penerima yang tepat.

  Exchange "orders-direct"
       │
       ├──[binding: "created"]──→ Queue: order-created-queue
       ├──[binding: "paid"]────→ Queue: payment-queue
       └──[binding: "shipped"]─→ Queue: shipping-queue

  produce(routing_key="created") → hanya Queue order-created-queue
  produce(routing_key="paid")    → hanya Queue payment-queue
```

```python
# Direct Exchange
channel.exchange_declare(exchange='orders-direct', exchange_type='direct', durable=True)

# Bind queue ke exchange dengan routing key
channel.queue_declare(queue='order-created-queue', durable=True)
channel.queue_bind(
    exchange='orders-direct',
    queue='order-created-queue',
    routing_key='created'
)

# Publish ke direct exchange
channel.basic_publish(
    exchange='orders-direct',
    routing_key='created',    # exact match
    body=json.dumps({'orderId': 123}),
    properties=pika.BasicProperties(delivery_mode=2)  # persistent
)
```

#### Fanout Exchange

```
Routing: Kirim ke SEMUA queue yang ter-bind, abaikan routing_key.
Analogi: Broadcast radio.

  Exchange "events-fanout"
       │
       ├──→ Queue: email-service-queue    (semua dapat)
       ├──→ Queue: analytics-queue        (semua dapat)
       └──→ Queue: audit-log-queue        (semua dapat)

  produce(routing_key="apapun") → SEMUA queue
  Use case: notifikasi yang perlu diterima banyak service sekaligus
```

```python
# Fanout Exchange
channel.exchange_declare(exchange='events-fanout', exchange_type='fanout', durable=True)

# Tiap consumer service buat queue sendiri dan bind ke fanout exchange
queue_result = channel.queue_declare(queue='', exclusive=True)  # auto-named
channel.queue_bind(
    exchange='events-fanout',
    queue=queue_result.method.queue
    # routing_key tidak relevan untuk fanout
)

# Publish — routing_key diabaikan
channel.basic_publish(exchange='events-fanout', routing_key='', body=json.dumps(event))
```

#### Topic Exchange

```
Routing: Pattern matching dengan wildcard pada routing_key.
Analogi: Filter berita berdasarkan kategori/subkategori.

  Routing key format: word1.word2.word3 (dipisah titik)
  *  = tepat satu word
  #  = nol atau lebih words

  Exchange "app-topic"
       │
       ├──[binding: "orders.*"]──────→ Queue: all-order-events
       ├──[binding: "orders.created"]─→ Queue: new-order-queue
       ├──[binding: "*.payment.*"]───→ Queue: payment-events
       └──[binding: "#.error"]───────→ Queue: error-log-queue

  produce(routing_key="orders.created"):
    → Queue: all-order-events    ✅ match "orders.*"
    → Queue: new-order-queue     ✅ exact match
    → Queue: payment-events      ❌ tidak match
    → Queue: error-log-queue     ❌ tidak match

  produce(routing_key="payments.refund.error"):
    → Queue: error-log-queue     ✅ match "#.error"
    → Queue: payment-events      ✅ match "*.payment.*" → ❌ "payments" != "payment"
                                    sebenarnya tidak match di contoh ini
```

```python
# Topic Exchange
channel.exchange_declare(exchange='app-topic', exchange_type='topic', durable=True)

# Subscribe untuk semua order events
channel.queue_declare(queue='all-order-events', durable=True)
channel.queue_bind(
    exchange='app-topic',
    queue='all-order-events',
    routing_key='orders.*'    # wildcard * = satu word
)

# Subscribe untuk semua errors dari sistem manapun
channel.queue_declare(queue='error-log-queue', durable=True)
channel.queue_bind(
    exchange='app-topic',
    queue='error-log-queue',
    routing_key='#.error'    # wildcard # = semua level prefix
)

# Publish dengan routing key hierarkis
channel.basic_publish(
    exchange='app-topic',
    routing_key='orders.created',
    body=json.dumps({'orderId': 123})
)
```

#### Headers Exchange

```
Routing: Berdasarkan HEADERS pesan (bukan routing key).
Lebih fleksibel dari topic, tapi jarang dipakai.

  Exchange "headers-exchange"
       │
       ├──[x-match=all, env=prod, type=alert]──→ Queue: prod-alerts
       └──[x-match=any, env=prod OR type=error]─→ Queue: monitoring

  x-match=all: semua header harus cocok
  x-match=any: minimal satu header cocok
```

```python
# Headers Exchange
channel.exchange_declare(exchange='headers-exchange', exchange_type='headers', durable=True)

# Bind dengan header matching rule
channel.queue_bind(
    exchange='headers-exchange',
    queue='prod-alerts',
    routing_key='',
    arguments={'x-match': 'all', 'env': 'prod', 'type': 'alert'}
)

# Publish dengan headers
channel.basic_publish(
    exchange='headers-exchange',
    routing_key='',  # diabaikan
    body=json.dumps(alert_data),
    properties=pika.BasicProperties(
        headers={'env': 'prod', 'type': 'alert', 'severity': 'critical'}
    )
)
```

| Exchange Type | Routing Berdasarkan | Wildcard | Use Case |
|---|---|---|---|
| **Direct** | Exact key match | Tidak | Task distribution per tipe |
| **Fanout** | Tidak (semua) | — | Broadcast ke semua service |
| **Topic** | Pattern key match | `*` dan `#` | Routing hierarkis fleksibel |
| **Headers** | Message headers | Tidak | Routing multi-criteria |

---

### 3.3 Acknowledgement & Dead Letter Queue

#### Acknowledgement (ACK)

```
RabbitMQ tunggu konfirmasi (ACK) dari consumer sebelum hapus pesan dari queue.
Jika consumer crash tanpa ACK → pesan di-requeue otomatis.

MANUAL ACK (recommended untuk production):
  Consumer ambil pesan → proses → kirim ACK → RabbitMQ hapus dari queue
  Consumer ambil pesan → crash tanpa ACK → RabbitMQ requeue ke consumer lain

AUTO ACK (ack segera setelah kirim, sebelum proses):
  Berisiko: consumer crash saat proses → pesan hilang (at-most-once)
  Hanya untuk use case non-kritis dengan throughput tinggi
```

```python
# Manual ACK consumer
def process_message(ch, method, properties, body):
    try:
        order = json.loads(body)
        handle_order(order)                     # proses bisnis
        ch.basic_ack(delivery_tag=method.delivery_tag)  # ACK sukses

    except ProcessingError as e:
        # NACK + requeue=True → kirim ulang ke queue (akan dicoba lagi)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=True)

    except PermanentError as e:
        # NACK + requeue=False → pesan ke Dead Letter Queue (tidak retry)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

# Consumer setup
channel.basic_qos(prefetch_count=10)   # ambil max 10 pesan sekaligus (backpressure)
channel.basic_consume(
    queue='order-processing',
    on_message_callback=process_message,
    auto_ack=False                       # MATIKAN auto-ack
)
channel.start_consuming()
```

#### Dead Letter Queue (DLQ)

```
DLQ = Tempat penampungan pesan yang GAGAL diproses (tidak bisa ACK).

Pesan masuk ke DLQ jika:
1. Consumer NACK dengan requeue=False
2. Pesan melebihi x-max-retries
3. Pesan expired (message TTL terlewat)
4. Queue sudah penuh (x-max-length terlewat)

ARSITEKTUR DLQ:
  [Main Queue: order-processing]  ──NACK/expired──→ [DLX Exchange] → [DLQ: order-processing.dlq]
                                                                              │
                                                                    Manual review / retry
```

```python
# Setup DLQ untuk main queue
channel.exchange_declare(exchange='dlx-orders', exchange_type='direct', durable=True)
channel.queue_declare(queue='order-processing.dlq', durable=True)
channel.queue_bind(exchange='dlx-orders', queue='order-processing.dlq', routing_key='order-processing')

# Main queue dengan DLQ config
channel.queue_declare(
    queue='order-processing',
    durable=True,
    arguments={
        'x-dead-letter-exchange':    'dlx-orders',
        'x-dead-letter-routing-key': 'order-processing',
        'x-message-ttl':              30000,    # pesan expire setelah 30 detik
        'x-max-length':               10000,    # max 10K pesan di queue
    }
)
```

```python
# Retry with exponential backoff menggunakan DLQ
def process_with_retry(ch, method, properties, body):
    headers      = properties.headers or {}
    retry_count  = headers.get('x-retry-count', 0)
    max_retries  = 3

    try:
        process_order(json.loads(body))
        ch.basic_ack(delivery_tag=method.delivery_tag)

    except RetryableError as e:
        if retry_count < max_retries:
            delay_ms = (2 ** retry_count) * 1000    # 1s, 2s, 4s

            # Kirim ke delay queue → kembali ke main queue setelah delay
            channel.basic_publish(
                exchange='',
                routing_key='order-processing.delay',
                body=body,
                properties=pika.BasicProperties(
                    headers={'x-retry-count': retry_count + 1},
                    expiration=str(delay_ms)    # TTL = delay sebelum masuk ke DLQ→main
                )
            )
            ch.basic_ack(delivery_tag=method.delivery_tag)    # hapus dari current queue
        else:
            # Max retries exceeded → ke DLQ final
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
```

---

### 3.4 Kapan Pakai RabbitMQ

#### Pakai RabbitMQ Ketika:

```
1. ROUTING KOMPLEKS
   Butuh routing pesan berdasarkan tipe, header, atau wildcard pattern
   Direct/Fanout/Topic/Headers exchange memberikan fleksibilitas tinggi
   Kafka tidak punya mekanisme ini secara native

2. TASK QUEUE (Work Queue)
   Distribusi task ke banyak worker (competing consumers)
   Built-in load balancing: prefetch_count mengontrol berapa task per worker
   Priority queue: pesan dengan priority tinggi diproses duluan

3. DEAD LETTER QUEUE & RETRY BUILT-IN
   DLQ, message TTL, retry dengan delay — semua built-in tanpa kode tambahan
   Sangat cocok untuk job processing yang bisa gagal

4. LOW LATENCY (sub-millisecond)
   Lebih rendah latency dari Kafka untuk delivery pesan tunggal
   Cocok untuk real-time command execution

5. REQUEST-REPLY PATTERN (RPC over messaging)
   correlation_id + reply_to header → pseudo-synchronous messaging
   Consumer membalas ke temporary queue yang dibuat producer

6. PESAN TIDAK PERLU REPLAY
   Pesan diproses sekali, setelah ACK → hapus (tidak perlu baca ulang history)
   Storage lebih efisien dari Kafka untuk use case ini

7. APLIKASI YANG LEBIH SEDERHANA
   Lebih mudah di-setup dan di-operate dibanding Kafka
   Single node RabbitMQ cukup untuk banyak use case
```

#### Jangan Pakai RabbitMQ Ketika:

```
1. HIGH THROUGHPUT (> 100K msg/sec)
   RabbitMQ tidak seefisien Kafka untuk throughput sangat tinggi
   Gunakan: Apache Kafka

2. DATA REPLAY / REPROCESSING
   Pesan sudah di-ACK → hilang dari queue, tidak bisa dibaca ulang
   Gunakan: Apache Kafka (persistent log)

3. LONG-TERM EVENT STORAGE
   Bukan dirancang sebagai event store jangka panjang
   Gunakan: Apache Kafka dengan long retention

4. MULTIPLE INDEPENDENT CONSUMERS membaca data YANG SAMA
   Setiap consumer dapat copy pesan di fanout, tapi tidak bisa "replay from beginning"
   Gunakan: Apache Kafka (consumer group offset tracking)

5. STREAM PROCESSING (stateful aggregation)
   Tidak punya native stream processing API
   Gunakan: Kafka + Kafka Streams / Flink
```

---

### 3.5 Kelebihan & Kekurangan

| Aspek | Kelebihan | Kekurangan |
|---|---|---|
| **Routing** | Sangat fleksibel (4 exchange types) | — |
| **Latency** | Sub-millisecond per pesan | — |
| **DLQ & Retry** | Built-in (tanpa kode tambahan) | — |
| **Priority queue** | Native priority per pesan | — |
| **Kemudahan operasional** | UI Admin bagus, relatif mudah setup | — |
| **Protocol** | Multi-protocol: AMQP, MQTT, STOMP | — |
| **Throughput** | — | Lebih rendah dari Kafka untuk throughput tinggi |
| **Persistensi** | — | Pesan hilang setelah di-ACK (tidak bisa replay) |
| **Ordering** | — | Tidak terjamin di fanout; kompleks di multi-consumer |
| **Scalability** | — | Cluster lebih sulit dari Kafka untuk scale horizontal |
| **Stream processing** | — | Tidak ada native stream processing |

---

### 3.6 Contoh Use Case

#### Use Case 1: Task Queue — Background Job Processing

```
SKENARIO: Generate laporan PDF besar (bisa 30-60 detik) tanpa memblokir request user

FLOW:
  [User API Request]
      ↓ "generate report" → instant 200 OK (jobId: abc123)
  [RabbitMQ Queue: report-jobs]
      ↓
  [Worker Pool: 5 workers] ← competing consumers
      ├── Worker 1: proses report A
      ├── Worker 2: proses report B
      └── Worker 3: idle (ambil job C)
      ↓ selesai → update database status=done
  [Client: polling GET /reports/abc123/status]
```

```python
# Producer: kirim job ke queue
def request_report_generation(report_config: dict) -> str:
    job_id = str(uuid.uuid4())

    db.insert_report_job(job_id, status='pending')

    channel.basic_publish(
        exchange='',
        routing_key='report-jobs',
        body=json.dumps({'jobId': job_id, 'config': report_config}),
        properties=pika.BasicProperties(
            delivery_mode=2,              # persistent (survive restart)
            priority=report_config.get('priority', 5),  # 0-10
            message_id=job_id,
            timestamp=int(time.time()),
        )
    )
    return job_id


# Worker: proses dari queue (jalankan multiple instance untuk scale)
def run_worker():
    channel.basic_qos(prefetch_count=1)  # ambil 1 job, habiskan dulu sebelum ambil lagi

    def handle_job(ch, method, props, body):
        job    = json.loads(body)
        job_id = job['jobId']
        try:
            db.update_report_status(job_id, 'processing')
            pdf_path = generate_pdf_report(job['config'])           # bisa lama
            db.update_report_status(job_id, 'done', file=pdf_path)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception as e:
            db.update_report_status(job_id, 'failed', error=str(e))
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)  # ke DLQ

    channel.basic_consume(queue='report-jobs', on_message_callback=handle_job, auto_ack=False)
    channel.start_consuming()
```

#### Use Case 2: Microservice Messaging — Order Saga Pattern

```
SKENARIO: Distributed transaction via Saga — Order checkout yang melibatkan
3 service (payment, inventory, shipping) dengan rollback jika salah satu gagal

SAGA CHOREOGRAPHY via RabbitMQ:

  [Order Service] → order.created
       │
  [Payment Service] subscribe order.created
       ├── success → payment.processed
       └── fail    → payment.failed

  [Inventory Service] subscribe payment.processed
       ├── success → inventory.reserved
       └── fail    → inventory.failed → trigger compensation

  [Shipping Service] subscribe inventory.reserved
       └── success → shipping.scheduled

  KOMPENSASI (rollback):
  [Order Service] subscribe *.(failed|cancelled) → compensate & update order status

EXCHANGE SETUP:
  Exchange "saga-topic" (type: topic)
      ├── "order.*"      → Queue: order-service-inbox
      ├── "payment.*"    → Queue: payment-service-inbox
      ├── "inventory.*"  → Queue: inventory-service-inbox
      └── "shipping.*"   → Queue: shipping-service-inbox
```

```typescript
// RabbitMQ Saga choreography (TypeScript dengan amqplib)
import amqp from 'amqplib';

const conn    = await amqp.connect('amqp://user:pass@rabbitmq:5672');
const channel = await conn.createChannel();
await channel.assertExchange('saga-topic', 'topic', { durable: true });

// Payment Service: subscribe + publish
async function startPaymentService() {
    const q = await channel.assertQueue('payment-service-inbox', { durable: true });
    await channel.bindQueue(q.queue, 'saga-topic', 'order.created');
    channel.prefetch(5);

    channel.consume(q.queue, async (msg) => {
        if (!msg) return;
        const event = JSON.parse(msg.content.toString());

        try {
            await chargePayment(event.data.orderId, event.data.totalAmount);

            channel.publish('saga-topic', 'payment.processed', Buffer.from(JSON.stringify({
                orderId: event.data.orderId, paymentId: `pay-${Date.now()}`,
            })));
            channel.ack(msg);

        } catch (err) {
            channel.publish('saga-topic', 'payment.failed', Buffer.from(JSON.stringify({
                orderId: event.data.orderId, reason: err.message,
            })));
            channel.ack(msg);    // ACK tetap (sudah ditangani, bukan crash)
        }
    });
}
```

---

## 4. Redis Streams

### 4.1 Arsitektur: Stream, Consumer Group, Entry ID

Redis Streams (diperkenalkan di Redis 5.0) adalah struktur data log append-only yang terintegrasi langsung di Redis. Cocok untuk use case streaming yang butuh **latency sangat rendah** dan **ekosistem Redis yang sudah ada**.

```
ARSITEKTUR REDIS STREAMS:

Stream "orders:events":
  ┌─────────────────────────────────────────────────────────────────┐
  │ 1717200000000-0  │  event=order.created  orderId=123  ...       │
  │ 1717200001000-0  │  event=order.paid     orderId=123  amount=50 │
  │ 1717200002000-0  │  event=order.created  orderId=124  ...       │
  │ 1717200003000-0  │  event=item.shipped   orderId=123  ...       │
  └─────────────────────────────────────────────────────────────────┘
         ↑
      Entry ID (format: <millisecondsTimestamp>-<sequenceNumber>)
      Contoh: 1717200000000-0 = timestamp 1717200000000ms, sequence 0

Entry ID:
  Auto-generate: XADD stream * field value  → ID otomatis dari Redis
  Manual:        XADD stream 1717200000000-0 field value

Consumer Group "order-processors":
  Consumer A ←── entries 1717200000000-0, 1717200002000-0
  Consumer B ←── entries 1717200001000-0, 1717200003000-0
  (Redis distribusikan entries secara round-robin antar consumer)
```

```
KOMPONEN UTAMA:

STREAM  = Append-only log per key (seperti Kafka topic 1 partisi)
          Stored dalam memory (+ AOF/RDB persistence optional)
          Trimming: MAXLEN untuk batasi ukuran

ENTRY   = Satu record dalam stream
          Format: {id, field1: value1, field2: value2, ...}

CONSUMER GROUP = Kumpulan consumer yang bekerja kolaboratif
          Setiap entry diproses SATU consumer dalam group
          Pending Entry List (PEL): entries yang sudah di-deliver tapi belum ACK

CONSUMER = Instance dalam group; punya PEL sendiri

XACK    = Konfirmasi entry sudah diproses (hapus dari PEL)
```

```bash
# Basic Redis Streams commands
# ─────────────────────────────

# Tambah entry ke stream
XADD orders:events * event "order.created" orderId "123" customerId "42" amount "50000"
# → "1717200000000-0"  (generated ID)

# Baca 10 entry terbaru
XRANGE orders:events - + COUNT 10
# → [(id, {event, orderId, ...}), ...]

# Baca entry baru sejak entry tertentu (non-blocking)
XREAD COUNT 10 STREAMS orders:events 1717200000000-0

# Baca blocking (tunggu entry baru, cocok untuk consumer loop)
XREAD COUNT 10 BLOCK 0 STREAMS orders:events $   # $ = hanya entry baru
XREAD COUNT 10 BLOCK 5000 STREAMS orders:events 0  # timeout 5000ms

# Consumer Group
# ──────────────

# Buat consumer group
XGROUP CREATE orders:events order-processors $ MKSTREAM
#                                             ^ $ = mulai dari entry baru
#                                             ^ 0 = mulai dari awal stream

# Consumer ambil entries (pending delivery)
XREADGROUP GROUP order-processors consumer-1 COUNT 5 STREAMS orders:events >
#                                                                            ^ > = belum di-deliver ke group

# ACK entries yang sudah diproses
XACK orders:events order-processors 1717200000000-0 1717200001000-0

# Cek Pending Entry List (entries belum di-ACK)
XPENDING orders:events order-processors - + 10
# → [(id, consumer, elapsed_ms, delivery_count), ...]

# Klaim entry yang terlalu lama di consumer lain (recovery dari consumer crash)
XAUTOCLAIM orders:events order-processors consumer-2 60000 0-0 COUNT 10
#                                                     ^ min-idle-time: 60 detik

# Trim stream — simpan max 1000 entries terbaru
XADD orders:events MAXLEN ~ 1000 * event "order.created" ...
#                          ^ ~ = approximate trimming (lebih efisien)
XTRIM orders:events MAXLEN 1000
```

---

### 4.2 Perbedaan Redis Streams vs Redis Pub/Sub

```
REDIS PUB/SUB (Subscribe/Publish):
───────────────────────────────────
  Publisher → [Channel] → Subscriber A
                        → Subscriber B

✅ Latency sangat rendah (sub-millisecond)
✅ Sederhana — PUBLISH/SUBSCRIBE/PSUBSCRIBE
❌ FIRE AND FORGET: pesan TIDAK DISIMPAN
❌ Subscriber offline → pesan HILANG selamanya
❌ Tidak ada replay, tidak ada history
❌ Tidak ada consumer group / load balancing
❌ Tidak ada acknowledgement
Cocok untuk: real-time broadcast (chat, live score), cache invalidation notif

REDIS STREAMS (XADD/XREAD):
─────────────────────────────
  Producer → [Stream] → Consumer Group A → Consumer 1
                                         → Consumer 2

✅ Pesan PERSISTEN (tersimpan sampai XTRIM/MAXLEN)
✅ Consumer group + load balancing otomatis
✅ Replay: baca ulang dari ID tertentu
✅ Acknowledgement (XACK) + Pending Entry List
✅ Recovery dari consumer crash (XAUTOCLAIM)
✅ Multiple consumer groups independent (seperti Kafka)
❌ Sedikit latency lebih tinggi dari Pub/Sub
❌ Tidak se-powerful Kafka untuk enterprise use case
Cocok untuk: event sourcing ringan, activity feed, metrics aggregation
```

| Fitur | Redis Pub/Sub | Redis Streams | Apache Kafka |
|---|---|---|---|
| Persistensi | Tidak | Ya (sampai MAXLEN) | Ya (long-term) |
| Replay history | Tidak | Ya | Ya |
| Consumer group | Tidak | Ya | Ya |
| Acknowledgement | Tidak | Ya (XACK) | Ya (commit offset) |
| Throughput | Sangat tinggi | Tinggi | Sangat tinggi |
| Latency | Sub-ms | < 1ms | 1–10ms |
| Ordering | Per channel | Per stream (single) | Per partition |
| Retention | — | RAM-bound (MAXLEN) | Disk (configurable) |
| Setup complexity | Minimal | Minimal | Kompleks |

---

### 4.3 Kapan Pakai Redis Streams

#### Pakai Redis Streams Ketika:

```
1. SUDAH PAKAI REDIS — tidak mau tambah infrastruktur baru
   Zero ops overhead tambahan: Redis sudah ada, tinggal pakai Streams

2. LATENCY SUB-MILLISECOND DIPERLUKAN
   In-memory storage → latency jauh lebih rendah dari Kafka
   Cocok: gaming leaderboard, real-time analytics, live notifications

3. LIGHTWEIGHT STREAMING (skala kecil-menengah)
   100K–1M events/hari, data retention < 7 hari
   Redis Streams lebih efisien secara resource dan kompleksitas

4. BACKPRESSURE SEDERHANA
   MAXLEN otomatis trim entries lama — tidak perlu khawatir storage meledak

5. ACTIVITY FEED / SOCIAL FEATURES
   "Notifikasi 50 event terakhir user" → XRANGE stream - + COUNT 50
   Ideal untuk: last N events per user, recent activity log

6. EVENT DEDUPLICATION RINGAN
   Entry ID berbasis timestamp unik secara natural

7. MICROSERVICE INTERNAL COMMUNICATION (intra-cluster)
   Komunikasi antar service dalam cluster yang sama dengan Redis
```

#### Jangan Pakai Redis Streams Ketika:

```
1. DATA TIDAK BOLEH HILANG — Redis adalah in-memory first
   Meski ada persistence (AOF), bukan sesolid Kafka untuk event sourcing kritis
   Gunakan: Apache Kafka dengan replication factor ≥ 3

2. HIGH THROUGHPUT + LONG RETENTION (millions msg, weeks/months)
   Redis punya batasan RAM. Long retention membutuhkan storage Kafka/S3
   Gunakan: Apache Kafka + Tiered Storage

3. COMPLEX STREAM PROCESSING (join, aggregation, windowing)
   Redis tidak punya API seperti Kafka Streams / Flink
   Gunakan: Kafka + Kafka Streams, Apache Flink

4. ENTERPRISE-SCALE DENGAN TEAM BESAR
   Kafka punya ekosistem lebih matang: Schema Registry, Connector, KSQL
   Gunakan: Apache Kafka
```

---

### 4.4 Kelebihan & Kekurangan

| Aspek | Kelebihan | Kekurangan |
|---|---|---|
| **Latency** | Sub-millisecond (in-memory) | — |
| **Setup** | Tidak ada infrastruktur baru jika sudah pakai Redis | — |
| **Consumer group** | Built-in, mirip Kafka (XREADGROUP, XACK) | — |
| **Persistensi** | Ada (AOF/RDB), bisa replay sampai MAXLEN | Tidak se-reliable Kafka untuk critical data |
| **API** | Simple Redis commands | Tidak ada ekosistem connector/streams processing |
| **Throughput** | Tinggi untuk single-node | Tidak horizontal scale seperti Kafka |
| **Memory** | — | Terbatas RAM; MAXLEN untuk trim wajib diset |
| **Ordering** | Per stream (1 partition = 1 stream) | Tidak ada multi-partition → tidak bisa scale write |
| **Ekosistem** | — | Tidak ada Schema Registry, Kafka Connect equivalent |

---

### 4.5 Contoh Use Case

#### Use Case 1: Lightweight Event Streaming — Activity Feed

```
SKENARIO: Feed aktivitas user (seperti notifikasi Instagram/Twitter)
"Alice liked your post", "Bob started following you"

DESAIN:
  Stream per user: notifications:{userId}
  Event format: {type, actorId, targetId, metadata}
  Retention: MAXLEN 500 per user (simpan 500 notifikasi terbaru)
```

```python
import redis, json
from datetime import datetime

r = redis.Redis(host='localhost', port=6379, decode_responses=True)

# Producer: tambah notifikasi ke stream user
def add_notification(user_id: str, notif_type: str, actor_id: str, metadata: dict):
    stream_key = f"notifications:{user_id}"

    entry_id = r.xadd(
        stream_key,
        {
            'type':      notif_type,       # 'like', 'follow', 'comment'
            'actorId':   actor_id,
            'metadata':  json.dumps(metadata),
            'createdAt': datetime.utcnow().isoformat(),
        },
        maxlen=500,           # trim otomatis, simpan 500 terbaru
        approximate=True,     # ~ approximate trimming = lebih efisien
    )
    return entry_id

# Consumer: ambil notifikasi user (API endpoint)
def get_user_notifications(user_id: str, since_id: str = '-', limit: int = 20):
    stream_key = f"notifications:{user_id}"
    entries    = r.xrange(stream_key, min=since_id, count=limit)

    return [{
        'id':      eid,
        'type':    data['type'],
        'actorId': data['actorId'],
        'meta':    json.loads(data['metadata']),
        'time':    data['createdAt'],
    } for eid, data in entries]

# Background worker menggunakan consumer group
r.xgroup_create('notifications:global', 'notif-workers', '$', mkstream=True)

def notification_worker(worker_id: str):
    while True:
        entries = r.xreadgroup(
            groupname='notif-workers',
            consumername=worker_id,
            streams={'notifications:global': '>'},
            count=10,
            block=5000
        )
        if not entries:
            continue

        for stream, messages in entries:
            for msg_id, data in messages:
                try:
                    send_push_notification(data)
                    r.xack('notifications:global', 'notif-workers', msg_id)
                except Exception as e:
                    print(f"Failed: {e}")   # stay in PEL, akan di-claim ulang
```

#### Use Case 2: Real-time Leaderboard & Metrics Aggregation

```
SKENARIO: Game leaderboard — update skor real-time, agregasi per menit

FLOW:
  [Game Server] → XADD score:events * userId A score 150
  [Leaderboard Worker] → subscribe, aggregate per window
  [API] → GET /leaderboard → baca sorted set ter-update
```

```python
import redis, json, time

r = redis.Redis(host='localhost', decode_responses=True)

# Producer: kirim score event (dari game server)
def record_score_event(user_id: str, score: int, game_id: str):
    r.xadd(
        'score:events',
        {'userId': user_id, 'score': str(score), 'gameId': game_id},
        maxlen=10000  # simpan 10K events terbaru
    )

# Consumer: aggregate score ke sorted set (leaderboard real-time)
def leaderboard_aggregator():
    r.xgroup_create('score:events', 'leaderboard-workers', '$', mkstream=True)

    while True:
        entries = r.xreadgroup(
            groupname='leaderboard-workers',
            consumername='worker-1',
            streams={'score:events': '>'},
            count=100,
            block=1000
        )
        if not entries:
            continue

        pipeline = r.pipeline()
        ack_ids  = []

        for _, messages in entries:
            for msg_id, data in messages:
                pipeline.zincrby('leaderboard:global',  int(data['score']), data['userId'])
                pipeline.zincrby(f"leaderboard:{time.strftime('%Y%m%d%H%M')}",
                                  int(data['score']), data['userId'])
                ack_ids.append(msg_id)

        pipeline.execute()
        r.xack('score:events', 'leaderboard-workers', *ack_ids)

# API: baca top 10 leaderboard
def get_top_leaderboard(n: int = 10):
    entries = r.zrevrange('leaderboard:global', 0, n - 1, withscores=True)
    return [{'userId': uid, 'totalScore': int(score)} for uid, score in entries]

# API: skor user tertentu dan ranknya
def get_user_rank(user_id: str):
    rank  = r.zrevrank('leaderboard:global', user_id)  # 0-based
    score = r.zscore('leaderboard:global', user_id)
    return {'rank': rank + 1, 'score': int(score or 0)}
```

#### Use Case 3: Redis Streams sebagai Simple Message Queue

```python
# Producer: kirim job ke stream (pengganti RabbitMQ untuk use case sederhana)
def enqueue_email_job(to: str, template: str, data: dict):
    r.xadd(
        'email:jobs',
        {'to': to, 'template': template, 'data': json.dumps(data)},
        maxlen=50000
    )

# Worker: proses email jobs dengan consumer group + recovery
r.xgroup_create('email:jobs', 'email-workers', '0', mkstream=True)  # '0' = proses dari awal

def email_worker(worker_id: str):
    # Pertama: cek apakah ada pending entries dari crash sebelumnya
    pending = r.xreadgroup(
        groupname='email-workers',
        consumername=worker_id,
        streams={'email:jobs': '0'},  # '0' = pending entries milik worker ini
        count=100
    )

    while True:
        entries = r.xreadgroup(
            groupname='email-workers',
            consumername=worker_id,
            streams={'email:jobs': '>'},   # '>' = entries baru belum di-deliver
            count=10,
            block=2000
        )
        if not entries:
            # Auto-claim pending entries dari worker mati (idle > 30 detik)
            claimed, _, _ = r.xautoclaim(
                'email:jobs', 'email-workers', worker_id,
                min_idle_time=30000, start_id='0-0', count=10
            )
            entries = [('email:jobs', claimed)] if claimed else []

        for _, messages in entries:
            for msg_id, data in messages:
                try:
                    send_email(data['to'], data['template'], json.loads(data['data']))
                    r.xack('email:jobs', 'email-workers', msg_id)
                except Exception:
                    pass    # tetap di PEL, akan di-claim ulang
```

---

## 5. Perbandingan Langsung

### 5.1 Tabel Perbandingan Komprehensif

| Fitur | Apache Kafka | RabbitMQ | Redis Streams |
|---|---|---|---|
| **Model** | Distributed log (pull) | Smart broker (push) | In-memory log (pull) |
| **Throughput** | Sangat tinggi (1M+ msg/s) | Tinggi (50–100K msg/s) | Tinggi (500K+ msg/s) |
| **Latency** | 1–10ms | Sub-millisecond | Sub-millisecond |
| **Persistensi** | Disk (long-term, weeks/months) | Disk (sampai di-ACK) | RAM + optional AOF |
| **Replay history** | ✅ Ya (offset-based) | ❌ Tidak | ✅ Ya (sampai MAXLEN) |
| **Ordering** | Per partition/key | Per queue | Per stream (1 partition) |
| **Consumer group** | ✅ Ya (offset per group) | ✅ Ya (competing consumers) | ✅ Ya (XREADGROUP) |
| **Acknowledgement** | Commit offset | ACK/NACK per message | XACK per entry |
| **Routing fleksibel** | ❌ Tidak | ✅ Ya (4 exchange types) | ❌ Tidak |
| **Dead letter queue** | Manual (topic terpisah) | ✅ Built-in | Manual (stream terpisah) |
| **Priority queue** | ❌ Tidak | ✅ Ya (per message) | ❌ Tidak |
| **Stream processing** | ✅ Kafka Streams, Flink | ❌ Tidak ada | ❌ Tidak ada |
| **Schema registry** | ✅ Confluent Schema Registry | ❌ Tidak ada | ❌ Tidak ada |
| **Multi-protocol** | Kafka protocol | AMQP, MQTT, STOMP | Redis protocol (RESP) |
| **Horizontal scale** | ✅ Ya (partisi + broker) | Terbatas (federation) | ❌ Tidak (single shard) |
| **Setup complexity** | Tinggi (ZooKeeper/KRaft) | Sedang | Rendah (sudah ada Redis) |
| **Ops overhead** | Tinggi | Sedang | Rendah |
| **Ekosistem** | Sangat kaya | Baik | Terbatas |
| **Cocok untuk** | Event sourcing, ETL, CDC | Task queue, microservices | Real-time, lightweight |

---

### 5.2 Perbandingan Dimensi Kritis

#### Throughput

```
High-end benchmark (single commodity server, 8-core, SSD):

Apache Kafka:
  Write: 800K – 1.2M msg/sec (100 byte messages, batch, acks=1)
  Write: 200K – 500K msg/sec (acks=all, replication 3x)
  Read:  1M+ msg/sec (zero-copy consumer)

RabbitMQ:
  Write: 30K – 100K msg/sec (persistent, quorum queue)
  Write: 200K+ msg/sec (non-persistent, classic queue)
  Read:  50K – 150K msg/sec

Redis Streams:
  Write: 500K – 1M+ msg/sec (in-memory, single node)
  Read:  1M+ msg/sec
  Catatan: Dibatasi RAM; perlu MAXLEN jika volume tinggi

KESIMPULAN:
  Kafka    >> Redis Streams > RabbitMQ  (throughput mentah)
  Redis    ~ Kafka dengan latency jauh lebih rendah, tapi dibatasi RAM
  RabbitMQ  cukup untuk kebanyakan use case bisnis (< 100K msg/s)
```

#### Latency (End-to-End, Produce → Consumer)

```
Redis Streams:   0.1 – 0.5ms   ████ (in-memory, lokal)
RabbitMQ:        0.5 – 2ms     ████████
Apache Kafka:    1 – 10ms      ████████████████ (batch-oriented)

Kafka dengan linger.ms=0: bisa < 5ms, tapi throughput turun drastis

Untuk < 1ms end-to-end: Redis Streams atau Redis Pub/Sub
Untuk < 5ms: RabbitMQ
Untuk < 10ms (fine): Kafka
```

#### Durability (Data tidak hilang)

```
Kafka (acks=all, min.insync.replicas=2, replication=3):
  ★★★★★ — Terkuat. Data di-replika ke 3 broker sebelum ACK.
  Survive: broker crash, disk failure (selama ≥ 2 ISR hidup)
  Data retention: minggu / bulan di disk

RabbitMQ (durable queue, persistent messages, quorum queue):
  ★★★★☆ — Kuat. Data ke disk sebelum ACK.
  Survive: broker restart
  Catatan: Pesan dihapus setelah di-ACK → tidak bisa replay

Redis Streams (AOF enabled, maxmemory-policy noeviction):
  ★★★☆☆ — Sedang. In-memory first, AOF fsync tiap detik.
  Survive: restart (lewat AOF replay), tapi lebih lambat dari Kafka/RabbitMQ
  Risk: RAM penuh → OOM → data hilang jika MAXLEN tidak diset

UNTUK DATA KRITIS (keuangan, billing):
  Gunakan Kafka dengan acks=all + replication ≥ 3
```

#### Operational Complexity

```
Redis Streams:  ⚙️      — Sudah ada Redis? Zero overhead. Tidak perlu infra baru.
RabbitMQ:       ⚙️⚙️    — Setup sederhana, cluster straightforward, UI admin bagus.
Apache Kafka:   ⚙️⚙️⚙️⚙️ — ZooKeeper/KRaft, monitoring lag, tuning banyak parameter,
                           min 3 broker untuk production HA.

Tim kecil / startup: Mulai dengan RabbitMQ atau Redis Streams
Tim besar / data-intensive: Kafka worth the investment
```

---

### 5.3 Decision Matrix: Kapan Pakai Mana

```
PERTANYAAN PEMANDU:

1. Apakah data harus bisa di-REPLAY dari history?
   Ya  → Apache Kafka (atau Redis Streams jika skala kecil)
   Tidak → RabbitMQ atau Redis Streams

2. Berapa throughput yang dibutuhkan?
   > 500K msg/s   → Apache Kafka
   100–500K msg/s → Redis Streams (jika RAM cukup) atau Kafka
   < 100K msg/s   → RabbitMQ, Redis Streams, atau Kafka

3. Apakah butuh ROUTING KOMPLEKS (per tipe event, header-based)?
   Ya  → RabbitMQ (exchange types)
   Tidak → Kafka atau Redis Streams

4. Apakah butuh DEAD LETTER QUEUE + RETRY built-in?
   Ya  → RabbitMQ (paling mudah)
   Tidak → Kafka atau Redis Streams (implementasi manual)

5. Apakah ini stream PROCESSING (join, aggregation, windowing)?
   Ya  → Apache Kafka + Kafka Streams / Apache Flink
   Tidak → RabbitMQ atau Redis Streams

6. Berapa lama data perlu disimpan?
   Minggu/bulan  → Apache Kafka
   Hari/MAXLEN   → Redis Streams
   Tidak perlu   → RabbitMQ (hapus setelah di-ACK)

7. Sudah pakai Redis? Skala kecil-menengah?
   Ya  → Redis Streams (zero overhead infra)

8. Multiple independent consumer groups baca data yang sama?
   Ya + perlu replay → Apache Kafka
   Ya tanpa replay   → RabbitMQ (fanout exchange) atau Redis Streams

FLOWCHART KEPUTUSAN CEPAT:
───────────────────────────
Butuh replay/event sourcing?  →  Ya  → KAFKA
                              ↓ Tidak
Routing kompleks / DLQ easy?  →  Ya  → RABBITMQ
                              ↓ Tidak
Sudah ada Redis / latency < 1ms? → Ya → REDIS STREAMS
                              ↓ Tidak
Throughput tinggi + long retention? → KAFKA
```

| Skenario | Rekomendasi | Alasan |
|---|---|---|
| Real-time ETL pipeline | **Kafka** | Replay, long retention, Kafka Connect |
| CDC database sync | **Kafka + Debezium** | Log-based CDC, reliable |
| Background job queue | **RabbitMQ** | DLQ built-in, routing per tipe job |
| Email/SMS notification | **RabbitMQ** | Task queue, retry, DLQ |
| Microservice events (fan-out) | **Kafka** | Multiple consumer group, replay |
| Gaming leaderboard | **Redis Streams** | Sub-ms, sudah pakai Redis |
| Activity feed / notifikasi user | **Redis Streams** | Per-user stream, MAXLEN |
| Keuangan / billing | **Kafka** (acks=all) | Durability tertinggi, replay |
| Simple pub/sub real-time | **Redis Pub/Sub** | Paling sederhana, sub-ms |
| Audit log jangka panjang | **Kafka** | Long retention, immutable log |
| Inter-service RPC async | **RabbitMQ** | Request-reply pattern, correlation ID |

---

### 5.4 Kombinasi yang Umum Dipakai Bersamaan

#### Kombinasi 1: Kafka + Redis (Most Common)

```
USE CASE: E-commerce platform skala menengah-besar

  [Services] → publish events → KAFKA (primary event bus)
                                    │
                    ┌───────────────┼───────────────┐
                    ▼               ▼               ▼
            [Order Processor] [Analytics]  [Email Worker]
                    │
                    ▼
               REDIS
              ├─ Cache (hasil query frequent)
              ├─ Session store
              ├─ Real-time leaderboard (Redis Sorted Set)
              └─ Redis Streams (real-time notification feed)

Kafka: event backbone (durability, replay, fan-out)
Redis: cache layer + real-time features (latency-sensitive)
```

#### Kombinasi 2: RabbitMQ + Redis Cache

```
USE CASE: Job processing platform (report generation, data export)

  [API Server] → enqueue job → RABBITMQ
                                   │
                            [Worker Pool] ←→ REDIS (idempotency keys, job status)
                                   │
                            [PostgreSQL] (hasil final)

RabbitMQ: task distribution, retry, DLQ
Redis: job status tracking, deduplication, progress cache
```

#### Kombinasi 3: Kafka + RabbitMQ (Enterprise)

```
USE CASE: Sistem dengan kebutuhan berbeda per domain

  [Domain Events] → KAFKA (high throughput, long retention)
      │
      ├──→ [Analytics Pipeline] (Spark/Flink)
      ├──→ [Data Warehouse] (via Kafka Connect)
      └──→ [Event Bridge] → RABBITMQ → [Task Workers]
                                           ├─ email worker
                                           ├─ sms worker
                                           └─ notification worker

Kafka: event bus utama, stream processing
RabbitMQ: task distribution dengan routing kompleks ke worker pool
```

#### Kombinasi 4: Kafka + Redis Streams + PostgreSQL (Full Stack)

```
USE CASE: Real-time analytics platform

  [App Events] → KAFKA → [Stream Processor (Flink)]
                               │
                    ┌──────────┼──────────┐
                    ▼          ▼          ▼
              REDIS STREAMS  REDIS     POSTGRESQL
              (live feed,    (counters, (historical
               hot data)      rankings)  warehouse)

Kafka: ingest semua event
Redis Streams: hot path real-time (last 1 hour)
Redis: aggregated metrics (counters, sorted sets)
PostgreSQL: cold storage, historical analytics
```

---

## 6. Integration dengan Data Pipeline

### 6.1 Kafka sebagai Source ETL Pipeline

```
POLA LENGKAP: Kafka sebagai universal data bus untuk ETL

  SOURCE SYSTEMS                KAFKA                 DESTINATIONS
  ──────────────                ─────                 ────────────
  PostgreSQL CDC ──→  orders.events  ──→ Kafka Streams (transform)
  MySQL CDC      ──→  users.events   ──→ Kafka Connect JDBC Sink → Data Warehouse
  App Events     ──→  clicks.raw     ──→ Kafka Connect S3 Sink   → S3 Data Lake
  IoT Sensors    ──→  iot.telemetry  ──→ Kafka Connect ES Sink   → Elasticsearch
                                     ──→ Apache Flink (complex)  → Redis / PG
```

```yaml
# docker-compose.yml — Stack lengkap: Kafka + Connect + Schema Registry
version: '3.8'
services:
  zookeeper:
    image: confluentinc/cp-zookeeper:7.5.0
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:7.5.0
    depends_on: [zookeeper]
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "false"

  schema-registry:
    image: confluentinc/cp-schema-registry:7.5.0
    depends_on: [kafka]
    environment:
      SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka:9092
      SCHEMA_REGISTRY_HOST_NAME: schema-registry
    ports:
      - "8081:8081"

  kafka-connect:
    image: confluentinc/cp-kafka-connect:7.5.0
    depends_on: [kafka, schema-registry]
    environment:
      CONNECT_BOOTSTRAP_SERVERS: kafka:9092
      CONNECT_GROUP_ID: connect-cluster
      CONNECT_CONFIG_STORAGE_TOPIC: _connect-configs
      CONNECT_OFFSET_STORAGE_TOPIC: _connect-offsets
      CONNECT_STATUS_STORAGE_TOPIC: _connect-status
      CONNECT_KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_VALUE_CONVERTER: io.confluent.connect.avro.AvroConverter
      CONNECT_VALUE_CONVERTER_SCHEMA_REGISTRY_URL: http://schema-registry:8081
    ports:
      - "8083:8083"
```

```python
# Kafka → PostgreSQL DWH via Kafka Connect JDBC Sink
# POST ke http://kafka-connect:8083/connectors

jdbc_sink_config = {
    "name": "orders-dwh-sink",
    "config": {
        "connector.class": "io.confluent.connect.jdbc.JdbcSinkConnector",
        "tasks.max": "3",
        "topics": "orders.enriched",
        "connection.url": "jdbc:postgresql://dwh-postgres:5432/analytics",
        "connection.user": "dwh_writer",
        "connection.password": "secret",
        "auto.create": "true",
        "auto.evolve": "true",                   # auto-add column jika schema evolve
        "insert.mode": "upsert",
        "pk.mode": "record_key",
        "pk.fields": "order_id",
        "table.name.format": "fact_${topic}",    # → fact_orders_enriched
        "transforms": "unwrap",
        "transforms.unwrap.type": "io.debezium.transforms.ExtractNewRecordState",
    }
}
```

```python
# Kafka → S3 Data Lake (via Kafka Connect S3 Sink)
s3_sink_config = {
    "name": "clickstream-s3-sink",
    "config": {
        "connector.class": "io.confluent.connect.s3.S3SinkConnector",
        "tasks.max": "4",
        "topics": "clicks.raw",
        "s3.region": "ap-southeast-1",
        "s3.bucket.name": "my-data-lake",
        "s3.part.size": "67108864",                  # 64MB per file
        "flush.size": "100000",                       # flush setiap 100K records
        "storage.class": "io.confluent.connect.s3.storage.S3Storage",
        "format.class": "io.confluent.connect.s3.format.parquet.ParquetFormat",
        "schema.compatibility": "FULL",
        "locale": "en_US",
        "timezone": "Asia/Jakarta",
        "timestamp.extractor": "RecordField",
        "timestamp.field": "event_time",
        "partitioner.class": "io.confluent.connect.storage.partitioner.TimeBasedPartitioner",
        "path.format": "'year'=YYYY/'month'=MM/'day'=dd/'hour'=HH",
        "partition.duration.ms": "3600000",
    }
}
# → S3 path: clicks.raw/year=2024/month=06/day=01/hour=09/part-000.parquet
```

```python
# Kafka Streams: Transform & Enrich sebelum ke DWH
from confluent_kafka.streams import KafkaStreams, StreamsBuilder
from confluent_kafka.streams.kv import KeyValueStore

def build_enrichment_pipeline():
    builder = StreamsBuilder()

    # Input stream: raw orders dari CDC
    orders = builder.stream('orders.raw')

    # Join dengan customer data dari KTable (maintained dari topic)
    customers = builder.table('customers.snapshot')  # compacted topic = KTable

    enriched_orders = (
        orders
        .filter(lambda key, val: val['status'] != 'cancelled')
        .join(customers,
              key_selector=lambda val: str(val['customer_id']),
              value_joiner=lambda order, customer: {
                  **order,
                  'customer_name':    customer['name'],
                  'customer_segment': customer['segment'],
                  'enriched_at':      datetime.utcnow().isoformat(),
              })
        .map_values(lambda val: {
            **val,
            'revenue_band': 'high' if val['total_amount'] > 1000000 else 'low',
        })
    )

    enriched_orders.to('orders.enriched')
    return KafkaStreams(builder.build(), {'bootstrap.servers': 'kafka:9092',
                                          'application.id': 'order-enricher'})
```

---

### 6.2 RabbitMQ sebagai Task Queue di ETL

```
USE CASE: Distributed ETL dengan worker pool yang bisa di-scale independen

ARSITEKTUR:
  [Scheduler / Orchestrator]
      │ publish job
      ▼
  [RabbitMQ: etl-jobs exchange (direct)]
      │
      ├──[routing: csv-import]────→ [Queue: csv-jobs]  → [CSV Workers x3]
      ├──[routing: api-fetch]─────→ [Queue: api-jobs]  → [API Workers x2]
      └──[routing: db-transform]──→ [Queue: db-jobs]   → [DB Workers x5]
                                          │
                                    [DLQ: *.dlq]  → Error monitoring
```

```python
# ETL Job Dispatcher
import pika, json
from enum import Enum

class ETLJobType(Enum):
    CSV_IMPORT    = 'csv-import'
    API_FETCH     = 'api-fetch'
    DB_TRANSFORM  = 'db-transform'

def dispatch_etl_job(job_type: ETLJobType, config: dict, priority: int = 5):
    channel.basic_publish(
        exchange='etl-jobs',
        routing_key=job_type.value,
        body=json.dumps({
            'jobId':     str(uuid.uuid4()),
            'type':      job_type.value,
            'config':    config,
            'dispatchedAt': datetime.utcnow().isoformat(),
        }),
        properties=pika.BasicProperties(
            delivery_mode=2,
            priority=priority,           # 0–10, worker ambil prioritas tinggi dulu
            content_type='application/json',
            message_id=str(uuid.uuid4()),
        )
    )


# ETL Worker — CSV Import
def csv_import_worker():
    channel.basic_qos(prefetch_count=1)   # satu job per worker (proses bisa lama)

    def handle_csv_job(ch, method, props, body):
        job    = json.loads(body)
        job_id = job['jobId']

        try:
            config  = job['config']
            df      = pd.read_csv(config['source_url'])

            # Transform
            df = (df
                  .rename(columns=config.get('column_mapping', {}))
                  .dropna(subset=config.get('required_columns', []))
                  .assign(imported_at=datetime.utcnow()))

            # Load ke PostgreSQL
            df.to_sql(config['target_table'], engine, if_exists='append', index=False)

            logger.info(f"Job {job_id}: imported {len(df)} rows")
            ch.basic_ack(delivery_tag=method.delivery_tag)

        except pd.errors.ParserError as e:
            # Data error → tidak bisa di-retry → ke DLQ
            logger.error(f"Job {job_id}: CSV parse error → DLQ: {e}")
            ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

        except Exception as e:
            # Transient error → retry
            retry_count = props.headers.get('x-retry-count', 0) if props.headers else 0
            if retry_count < 3:
                enqueue_with_delay(job, retry_count + 1, delay_ms=2000 * (2 ** retry_count))
                ch.basic_ack(delivery_tag=method.delivery_tag)
            else:
                ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    channel.basic_consume(queue='csv-jobs', on_message_callback=handle_csv_job, auto_ack=False)
    channel.start_consuming()
```

---

### 6.3 Redis Streams untuk Real-time Aggregation

```
USE CASE: Real-time dashboard — update metrics setiap detik

PIPELINE:
  [App Events] → XADD → Redis Stream: events:raw
                                │
                     [Aggregator Worker] (proses setiap 1 detik)
                                │
                     ┌──────────┼──────────┐
                     ▼          ▼          ▼
               REDIS ZSet    REDIS Hash   REDIS String
               (ranking)    (breakdown)  (total counter)
                     │
              [Dashboard API] ← polling 1s atau WebSocket push
```

```python
import redis, json, time
from collections import defaultdict

r = redis.Redis(host='localhost', decode_responses=True)

# Producer: kirim event dari app (high frequency, low latency)
def track_event(event_type: str, user_id: str, metadata: dict):
    r.xadd('events:raw', {
        'type':      event_type,
        'userId':    user_id,
        'meta':      json.dumps(metadata),
        'ts':        str(int(time.time() * 1000)),
    }, maxlen=100000, approximate=True)


# Aggregator: proses stream → update Redis metrics
r.xgroup_create('events:raw', 'aggregators', '$', mkstream=True)

def run_aggregator(worker_id: str):
    while True:
        entries = r.xreadgroup(
            groupname='aggregators', consumername=worker_id,
            streams={'events:raw': '>'},
            count=500, block=1000
        )
        if not entries:
            continue

        pipe    = r.pipeline()
        ack_ids = []
        window  = time.strftime('%Y%m%d%H%M')   # window per menit

        for _, messages in entries:
            for msg_id, data in messages:
                evt     = data['type']
                user_id = data['userId']

                # Total counter
                pipe.incr(f"metrics:total:{evt}")

                # Per-minute counter (auto-expire setelah 1 jam)
                pipe.incr(f"metrics:{window}:{evt}")
                pipe.expire(f"metrics:{window}:{evt}", 3600)

                # Unique users per event (HyperLogLog — memory efficient)
                pipe.pfadd(f"metrics:unique:{evt}:{window}", user_id)

                # Trending topics (sorted set — score = count)
                pipe.zincrby('metrics:trending', 1, evt)

                ack_ids.append(msg_id)

        pipe.execute()
        r.xack('events:raw', 'aggregators', *ack_ids)


# API: baca real-time metrics
def get_dashboard_metrics():
    window = time.strftime('%Y%m%d%H%M')
    pipe   = r.pipeline()
    pipe.get('metrics:total:page_view')
    pipe.get(f"metrics:{window}:page_view")
    pipe.pfcount(f"metrics:unique:page_view:{window}")
    pipe.zrevrange('metrics:trending', 0, 9, withscores=True)
    results = pipe.execute()

    return {
        'total_views':    int(results[0] or 0),
        'views_this_min': int(results[1] or 0),
        'unique_users':   results[2],
        'trending':       [{'event': e, 'count': int(s)} for e, s in results[3]],
    }
```

---

### 6.4 Pola: Message Broker + PostgreSQL

#### Pola 1: Transactional Outbox

```
MASALAH: Bagaimana DB write dan message publish bisa atomic?

SOLUSI: Outbox Pattern
  1. Semua event disimpan ke tabel outbox DALAM transaksi yang sama
  2. Outbox publisher baca outbox → publish ke broker
  3. Mark sebagai published

  [Business Transaction]
    ├── INSERT orders → orders table
    └── INSERT event  → outbox_events table  (satu transaksi)
                                │
                    [Outbox Publisher Worker]
                                │
                        ┌───────┴───────┐
                        ▼               ▼
                    KAFKA/RabbitMQ   UPDATE outbox
                    (publish event)  SET published=true
```

```sql
-- Outbox table schema
CREATE TABLE outbox_events (
    id             UUID DEFAULT gen_random_uuid() PRIMARY KEY,
    aggregate_type VARCHAR(100) NOT NULL,
    aggregate_id   TEXT NOT NULL,
    event_type     VARCHAR(200) NOT NULL,
    payload        JSONB NOT NULL,
    published      BOOLEAN DEFAULT FALSE,
    retry_count    INT DEFAULT 0,
    error_message  TEXT,
    created_at     TIMESTAMPTZ DEFAULT NOW(),
    published_at   TIMESTAMPTZ
);

CREATE INDEX idx_outbox_unpublished ON outbox_events (created_at ASC)
    WHERE published = FALSE AND retry_count < 5;
```

```typescript
// Outbox publisher: poll + publish + update (Node.js)
import { Knex } from 'knex';
import { Producer } from 'kafkajs';

async function publishOutboxEvents(db: Knex, producer: Producer) {
    while (true) {
        const events = await db('outbox_events')
            .where({ published: false })
            .where('retry_count', '<', 5)
            .orderBy('created_at', 'asc')
            .limit(100)
            .forUpdate()
            .skipLocked();    // safe untuk multiple parallel publishers

        if (events.length === 0) {
            await sleep(200);
            continue;
        }

        for (const event of events) {
            try {
                await producer.send({
                    topic: event.event_type,
                    messages: [{
                        key:   event.aggregate_id,
                        value: JSON.stringify(event.payload),
                        headers: {
                            'aggregate-type': event.aggregate_type,
                            'event-id':       event.id,
                        },
                    }],
                });

                await db('outbox_events').where({ id: event.id })
                    .update({ published: true, published_at: new Date() });

            } catch (err) {
                await db('outbox_events').where({ id: event.id }).update({
                    retry_count:   event.retry_count + 1,
                    error_message: err.message,
                });
            }
        }
    }
}
```

#### Pola 2: Event-Driven PostgreSQL Update (Consumer → DB)

```
ARSITEKTUR: Kafka consumer update state di PostgreSQL

  Kafka Topic: payments.processed
      │
  [Payment Consumer Service]
      │ UPSERT state
      ▼
  PostgreSQL: orders table (status = 'paid')
      │
  NOTIFY pg_channel → (optional real-time push ke WebSocket)
```

```typescript
// Kafka consumer yang update PostgreSQL
async function processPaymentEvents() {
    await consumer.run({
        eachBatch: async ({ batch, resolveOffset, heartbeat }) => {
            // Proses dalam satu transaksi per batch → lebih efisien
            await db.transaction(async (trx) => {
                for (const message of batch.messages) {
                    const payment = JSON.parse(message.value!.toString());
                    const idempKey = `payment:${payment.paymentId}`;

                    // Idempotency check (PostgreSQL ON CONFLICT)
                    await trx.raw(`
                        INSERT INTO processed_events (event_id, processed_at)
                        VALUES (?, NOW())
                        ON CONFLICT (event_id) DO NOTHING
                        RETURNING event_id
                    `, [idempKey]);

                    await trx('orders')
                        .where({ id: payment.orderId })
                        .update({
                            status:     'paid',
                            paid_at:    new Date(payment.timestamp),
                            payment_id: payment.paymentId,
                        });

                    resolveOffset(message.offset);
                    await heartbeat();  // cegah rebalance karena timeout
                }
            });
        },
    });
}
```

---

### 6.5 Pola: Message Broker + Data Warehouse

```
FULL PIPELINE: Operational DB → Broker → Data Warehouse

  [PostgreSQL (OLTP)]
      │ WAL / CDC via Debezium
      ▼
  [Apache Kafka]
      │
      ├──→ [Kafka Streams: Transform + Enrich]
      │         ├─ join dimensi (customer, product)
      │         ├─ filter event tidak relevan
      │         └─ standarisasi schema
      │              │
      ├──────────────┤
      ▼              ▼
  [Kafka Connect   [Apache Flink]
   JDBC Sink]       (complex aggregation,
      │              windowed joins)
      ▼              │
  [PostgreSQL DWH]  [Redis Streams]
  (fact tables,     (real-time metrics,
   dimension tables) hot path)
      │
  [dbt models]
      │
  [BI Tool: Metabase/Superset]
```

```python
# Kafka → Data Warehouse via Python consumer (Pandas + SQLAlchemy)
import pandas as pd
from confluent_kafka import Consumer
from sqlalchemy import create_engine
import json

consumer = Consumer({
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'dwh-loader',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False,
    'max.poll.records': 1000,
})
consumer.subscribe(['orders.enriched'])
engine = create_engine('postgresql://dwh_user:pass@postgres-dwh:5432/analytics')

BATCH_SIZE = 5000

def run_dwh_loader():
    buffer   = []
    offsets  = []

    while True:
        msg = consumer.poll(1.0)
        if msg and not msg.error():
            buffer.append(json.loads(msg.value()))
            offsets.append(msg)

        # Flush batch setiap BATCH_SIZE atau setiap 10 detik
        if len(buffer) >= BATCH_SIZE:
            flush_to_dwh(buffer, offsets)
            buffer, offsets = [], []

def flush_to_dwh(events: list, offsets: list):
    df = pd.DataFrame(events)
    df = transform_for_dwh(df)     # rename kolom, type casting, dll

    # Upsert ke fact table
    df.to_sql('fact_orders', engine, if_exists='append',
               index=False, method='multi', chunksize=1000)

    consumer.commit(offsets[-1])   # commit offset batch terakhir
    print(f"Loaded {len(df)} rows to DWH")

def transform_for_dwh(df: pd.DataFrame) -> pd.DataFrame:
    return (df
            .rename(columns={'orderId': 'order_id', 'customerId': 'customer_id'})
            .assign(
                order_date=pd.to_datetime(df['created_at']).dt.date,
                load_timestamp=pd.Timestamp.utcnow(),
            )
            .drop_duplicates(subset=['order_id'])  # idempotency
           )
```

---

## 7. Error Handling & Reliability

### 7.1 Dead Letter Queue Pattern

```
DLQ = Tempat penyimpanan pesan yang GAGAL diproses setelah semua retry habis.
Tujuan: Pesan gagal tidak hilang, bisa di-inspect dan di-replay manual.

FLOW:
  [Main Queue/Topic]
      │ pesan gagal diproses (max retries habis)
      ▼
  [DLQ: main-topic.dlq]
      │
      ├─→ [Monitoring Alert] (Slack/PagerDuty)
      ├─→ [Dashboard] (lihat payload, error reason)
      └─→ [Manual replay] (setelah root cause di-fix)

DLQ adalah SAFETY NET — bukan tempat normal.
Jika DLQ terus bertambah → ada bug atau data issue yang perlu di-fix!
```

#### DLQ di Kafka (Manual)

```python
# Kafka DLQ: kirim ke topic .dlq setelah max retries
MAX_RETRIES = 3

async def process_with_dlq(message):
    headers_dict = {h[0]: h[1].decode() for h in (message.headers or [])}
    retry_count  = int(headers_dict.get('retry-count', '0'))

    try:
        await handle_business_logic(message)

    except RetryableError as e:
        if retry_count < MAX_RETRIES:
            # Re-publish dengan incremented retry count
            await producer.send(
                topic=message.topic,    # kirim ke topic yang sama
                key=message.key,
                value=message.value,
                headers=[
                    ('retry-count',    str(retry_count + 1).encode()),
                    ('original-topic', message.topic.encode()),
                    ('error-reason',   str(e).encode()),
                    ('retry-at',       str(int(time.time())).encode()),
                ]
            )
        else:
            # Max retries habis → kirim ke DLQ
            await producer.send(
                topic=f"{message.topic}.dlq",
                key=message.key,
                value=message.value,
                headers=[
                    ('original-topic',  message.topic.encode()),
                    ('error-reason',    str(e).encode()),
                    ('failed-at',       datetime.utcnow().isoformat().encode()),
                    ('total-retries',   str(retry_count).encode()),
                    ('original-offset', str(message.offset).encode()),
                ]
            )
            # Alert ke monitoring
            await alert_ops(message, e, retry_count)

    except PermanentError as e:
        # Permanent error → langsung ke DLQ tanpa retry
        await producer.send(topic=f"{message.topic}.dlq", ...)
```

#### DLQ di RabbitMQ (Built-in)

```python
# Setup main queue dengan DLQ — lihat Section 3.3 untuk detail
# Ringkasan:
# 1. Deklarasi DLX exchange + DLQ queue
# 2. Bind DLX ke DLQ
# 3. Attach DLX ke main queue via x-dead-letter-exchange argument
# Pesan otomatis masuk DLQ saat: NACK(requeue=False), TTL expire, queue full

# DLQ consumer: monitor & replay
def dlq_monitor_consumer():
    def handle_dlq_message(ch, method, props, body):
        headers = props.headers or {}

        logger.error({
            'dlq_event':      True,
            'original_queue': headers.get('x-original-queue'),
            'death_reason':   headers.get('x-first-death-reason'),
            'death_count':    headers.get('x-death', [{}])[0].get('count', 0),
            'payload':        body.decode()[:500],    # truncate untuk log
        })

        # Kirim alert ke Slack/PagerDuty
        if should_alert(headers):
            send_ops_alert(headers, body)

        ch.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue='order-processing.dlq',
                          on_message_callback=handle_dlq_message, auto_ack=False)
    channel.start_consuming()
```

---

### 7.2 Retry Strategy

```
Pilih strategi retry yang tepat berdasarkan karakteristik error:

JENIS ERROR:
  Transient (sementara):    network timeout, DB connection, service down sementara
  Permanent (permanen):     invalid data format, business rule violation, schema mismatch
  Unknown:                  unexpected exception

STRATEGI:
  Transient  → RETRY dengan backoff
  Permanent  → LANGSUNG ke DLQ (jangan retry)
  Unknown    → Retry terbatas, lalu ke DLQ
```

#### Strategi 1: Exponential Backoff + Jitter

```python
import asyncio, random

async def retry_with_backoff(
    func,
    max_retries: int = 5,
    base_delay_ms: int = 100,
    max_delay_ms: int = 30000,
    jitter: bool = True,
):
    """
    Delay progression (base=100ms):
    Attempt 0: 100ms
    Attempt 1: 200ms + jitter
    Attempt 2: 400ms + jitter
    Attempt 3: 800ms + jitter
    Attempt 4: 1600ms + jitter
    """
    for attempt in range(max_retries + 1):
        try:
            return await func()
        except RetryableError as e:
            if attempt == max_retries:
                raise MaxRetriesExceeded(f"Failed after {max_retries} retries") from e

            delay = min(base_delay_ms * (2 ** attempt), max_delay_ms)
            if jitter:
                delay = random.uniform(delay * 0.5, delay)  # ±50% jitter

            logger.warning(f"Attempt {attempt+1}/{max_retries} failed, retry in {delay:.0f}ms")
            await asyncio.sleep(delay / 1000)

        except PermanentError:
            raise  # jangan retry, bubble up langsung


# Penggunaan
async def process_message(payload: dict):
    await retry_with_backoff(
        lambda: call_external_service(payload),
        max_retries=3,
        base_delay_ms=500,
    )
```

#### Strategi 2: Kafka Delay Queue (via Topic per Retry Level)

```
ARSITEKTUR "Multi-level retry":
  [orders.created]
      │ FAIL attempt 1
      ▼
  [orders.retry-1]  (delay 1s via consumer sleep)
      │ FAIL attempt 2
      ▼
  [orders.retry-2]  (delay 10s)
      │ FAIL attempt 3
      ▼
  [orders.retry-3]  (delay 60s)
      │ FAIL final
      ▼
  [orders.dlq]      (manual intervention)
```

```python
RETRY_TOPICS = {
    0: ('orders.created',   0),       # original, no delay
    1: ('orders.retry-1',   1000),    # 1s delay
    2: ('orders.retry-2',   10000),   # 10s delay
    3: ('orders.retry-3',   60000),   # 60s delay
}

async def process_with_multi_level_retry(message):
    headers_dict = {h[0]: h[1].decode() for h in (message.headers or [])}
    retry_level  = int(headers_dict.get('retry-level', '0'))

    # Honor delay dari level sebelumnya
    delay_ms = RETRY_TOPICS.get(retry_level, (None, 0))[1]
    if delay_ms > 0:
        scheduled_at = int(headers_dict.get('scheduled-at', '0'))
        wait_time    = (scheduled_at + delay_ms - int(time.time() * 1000)) / 1000
        if wait_time > 0:
            await asyncio.sleep(wait_time)

    try:
        await handle_order(message)

    except RetryableError as e:
        next_level = retry_level + 1
        if next_level in RETRY_TOPICS:
            next_topic, next_delay = RETRY_TOPICS[next_level]
            await producer.send(
                topic=next_topic,
                key=message.key,
                value=message.value,
                headers=[
                    ('retry-level',  str(next_level).encode()),
                    ('scheduled-at', str(int(time.time() * 1000) + next_delay).encode()),
                    ('error',        str(e).encode()),
                ]
            )
        else:
            await send_to_dlq(message, e)
```

---

### 7.3 Idempotent Consumer

```
PRINSIP: Consumer harus AMAN untuk menerima pesan yang SAMA lebih dari satu kali.
Ini wajib untuk at-least-once delivery semantic.

CARA IMPLEMENTASI IDEMPOTENCY:
1. Database unique constraint (paling sederhana)
2. Idempotency key di Redis (in-memory cache)
3. Processed events table (audit + idempotency)
4. Business logic yang naturally idempoten (misal: SET instead of INCREMENT)
```

```python
# Pendekatan 1: Unique constraint di PostgreSQL
async def process_order_payment_idempotent(payment_event: dict):
    payment_id = payment_event['paymentId']
    order_id   = payment_event['orderId']

    try:
        await db.execute("""
            INSERT INTO order_payments (payment_id, order_id, amount, processed_at)
            VALUES ($1, $2, $3, NOW())
            ON CONFLICT (payment_id) DO NOTHING   -- idempotency via unique constraint
            RETURNING payment_id
        """, payment_id, order_id, payment_event['amount'])

    except UniqueViolation:
        logger.info(f"Duplicate payment {payment_id} — skipped safely")


# Pendekatan 2: Redis idempotency key (TTL-based)
import redis

redis_client = redis.Redis(host='localhost', decode_responses=True)

async def process_with_redis_idempotency(event: dict):
    event_id = event.get('eventId') or f"{event['type']}:{event['orderId']}"
    key      = f"processed:{event_id}"

    # SET NX (set if not exist) = atomic check + set
    was_set = redis_client.set(key, '1', ex=86400, nx=True)   # TTL 24 jam
    if not was_set:
        logger.info(f"Duplicate event {event_id} — skipped")
        return

    await handle_event(event)


# Pendekatan 3: Processed events table (full audit trail)
async def process_with_audit_idempotency(event: dict):
    event_id = event['eventId']

    async with db.transaction():
        # Cek + insert dalam satu transaksi (atomic)
        result = await db.fetchrow("""
            INSERT INTO processed_events (event_id, event_type, processed_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
        """, event_id, event['type'])

        if result is None:
            return    # sudah diproses sebelumnya

        # Proses bisnis dalam transaksi yang sama
        await process_business_logic(event)
```

---

### 7.4 Poison Message Handling

```
POISON MESSAGE = Pesan yang selalu menyebabkan error saat diproses.
Bisa karena: format tidak valid, data corrupt, logika bug, dependency down.

Tanpa penanganan:
  Consumer terus gagal proses → infinite retry loop → consumer STUCK
  Pesan berikutnya TIDAK BISA diproses → lag terus naik

STRATEGI PENANGANAN:
1. Max retry limit → kirim ke DLQ (paling umum)
2. Parse validation sebelum proses → langsung skip/DLQ jika invalid
3. Circuit breaker → stop konsumsi sementara jika error rate tinggi
4. Quarantine topic → isolasi untuk investigasi manual
```

```python
# Poison message detection + quarantine
import json
from pydantic import BaseModel, ValidationError

class OrderEvent(BaseModel):
    orderId:    int
    customerId: int
    totalAmount: float
    status:     str
    createdAt:  str

async def process_order_event_safe(message):
    # Step 1: Validasi schema sebelum proses bisnis
    try:
        raw = json.loads(message.value)
    except json.JSONDecodeError as e:
        # Corrupt JSON → langsung quarantine, tidak perlu retry
        await quarantine_message(message, reason=f"Invalid JSON: {e}")
        return

    try:
        event = OrderEvent(**raw)
    except ValidationError as e:
        # Schema tidak cocok → permanent error, quarantine
        await quarantine_message(message, reason=f"Schema error: {e}")
        return

    # Step 2: Proses bisnis (sekarang data sudah valid)
    try:
        await handle_order(event)

    except Exception as e:
        headers = {h[0]: h[1].decode() for h in (message.headers or [])}
        retry   = int(headers.get('retry-count', 0))

        if retry >= 3:
            await quarantine_message(message, reason=f"Max retries: {e}")
        else:
            await retry_message(message, retry + 1, delay_ms=1000 * (2 ** retry))


async def quarantine_message(message, reason: str):
    """Kirim ke quarantine topic untuk investigasi manual."""
    await producer.send(
        topic=f"quarantine.{message.topic}",
        key=message.key,
        value=message.value,
        headers=[
            ('quarantine-reason', reason.encode()),
            ('original-topic',    message.topic.encode()),
            ('original-offset',   str(message.offset).encode()),
            ('quarantined-at',    datetime.utcnow().isoformat().encode()),
        ]
    )
    logger.error(f"QUARANTINED message from {message.topic}: {reason}")
    await send_alert(f"Quarantine: {reason}", topic=message.topic)
```

```python
# Circuit Breaker untuk consumer
from enum import Enum
import time

class CircuitState(Enum):
    CLOSED   = 'closed'     # normal, processing
    OPEN     = 'open'       # stop processing, waiting
    HALF_OPEN = 'half_open' # test if recovered

class ConsumerCircuitBreaker:
    def __init__(self, failure_threshold=5, recovery_timeout=60):
        self.state              = CircuitState.CLOSED
        self.failure_count      = 0
        self.failure_threshold  = failure_threshold
        self.last_failure_time  = 0
        self.recovery_timeout   = recovery_timeout

    def record_success(self):
        self.failure_count = 0
        self.state         = CircuitState.CLOSED

    def record_failure(self):
        self.failure_count    += 1
        self.last_failure_time = time.time()
        if self.failure_count >= self.failure_threshold:
            self.state = CircuitState.OPEN
            logger.warning("Circuit OPEN — pausing consumer")

    def can_process(self) -> bool:
        if self.state == CircuitState.CLOSED:
            return True
        if self.state == CircuitState.OPEN:
            if time.time() - self.last_failure_time > self.recovery_timeout:
                self.state = CircuitState.HALF_OPEN
                return True    # test satu request
            return False       # masih OPEN, jangan proses
        return True   # HALF_OPEN: coba satu request

circuit = ConsumerCircuitBreaker(failure_threshold=5, recovery_timeout=60)

async def consume_with_circuit_breaker():
    while True:
        if not circuit.can_process():
            await asyncio.sleep(5)
            continue

        msg = consumer.poll(1.0)
        if not msg:
            continue
        try:
            await process_message(msg)
            circuit.record_success()
        except Exception as e:
            circuit.record_failure()
```

---

### 7.5 Monitoring & Alerting

#### Metric Checklist Per Broker

```
KAFKA:
□ consumer_lag per group per partition     → alert jika > threshold
□ broker_count (active controllers = 1)   → alert jika != 1
□ under_replicated_partitions              → alert jika > 0
□ producer_error_rate                      → alert jika > 0
□ consumer_error_rate                      → alert jika > 0
□ disk_usage per broker                    → alert jika > 80%
□ DLQ topic size (.dlq topics)             → alert jika bertambah

RABBITMQ:
□ queue_depth per queue                    → alert jika > threshold
□ consumer_count per queue                 → alert jika = 0 (no consumer!)
□ message_rates (publish/deliver/ack/nack)
□ connection_count                         → alert jika mendekati limit
□ memory_usage & disk_free_limit           → alert sebelum threshold
□ DLQ queue depth                          → alert jika bertambah

REDIS STREAMS:
□ stream_length per key                    → alert jika mendekati MAXLEN
□ PEL (pending entry list) size            → alert jika entries stuck (tidak di-ACK)
□ consumer_lag (last-delivered-id vs last-entry-id)
□ redis memory usage                       → alert jika > 80% maxmemory
□ xautoclaim frequency                     → tinggi = consumer crash terlalu sering
```

```python
# Health check endpoint untuk message consumer
from flask import Flask, jsonify
import time

app          = Flask(__name__)
last_success = {'time': time.time()}
stats        = {'processed': 0, 'errors': 0, 'dlq': 0}

@app.route('/health')
def health_check():
    now              = time.time()
    seconds_since    = now - last_success['time']
    consumer_healthy = seconds_since < 120    # tidak proses > 2 menit → unhealthy

    lag    = get_consumer_lag()   # via Kafka AdminClient atau Redis XPENDING
    status = 'healthy' if consumer_healthy and lag < 10000 else 'degraded'

    return jsonify({
        'status':           status,
        'consumer_lag':     lag,
        'last_success_ago': f"{seconds_since:.0f}s",
        'stats':            stats,
        'timestamp':        datetime.utcnow().isoformat(),
    }), 200 if status == 'healthy' else 503


# Prometheus metrics (dengan prometheus_client)
from prometheus_client import Counter, Gauge, Histogram, start_http_server

messages_processed = Counter('messages_processed_total', 'Total messages processed', ['topic', 'status'])
consumer_lag_gauge = Gauge('consumer_lag_messages',      'Consumer lag in messages',  ['topic', 'group'])
processing_time    = Histogram('message_processing_seconds', 'Time to process message', ['topic'])

def track_processing(topic: str, start: float, success: bool):
    messages_processed.labels(topic=topic, status='success' if success else 'error').inc()
    processing_time.labels(topic=topic).observe(time.time() - start)
```

```yaml
# Prometheus AlertManager rules — Kafka
groups:
  - name: kafka-consumer-alerts
    rules:
      - alert: KafkaConsumerHighLag
        expr: kafka_consumergroup_lag > 50000
        for: 5m
        labels:
          severity: warning
        annotations:
          summary: "Consumer {{ $labels.consumergroup }} lag {{ $value }} messages"
          runbook: "https://wiki.company.com/kafka-high-lag-runbook"

      - alert: KafkaDLQGrowing
        expr: increase(kafka_topic_messages_in_total{topic=~".*\\.dlq"}[5m]) > 0
        labels:
          severity: critical
        annotations:
          summary: "DLQ {{ $labels.topic }} is growing — messages failing!"

      - alert: KafkaUnderReplicatedPartitions
        expr: kafka_server_replicamanager_underreplicatedpartitions > 0
        for: 1m
        labels:
          severity: critical
        annotations:
          summary: "{{ $value }} under-replicated partitions — broker issue!"

  - name: rabbitmq-alerts
    rules:
      - alert: RabbitMQQueueDepthHigh
        expr: rabbitmq_queue_messages > 100000
        for: 10m
        labels:
          severity: warning
        annotations:
          summary: "Queue {{ $labels.queue }} has {{ $value }} messages"

      - alert: RabbitMQNoConsumer
        expr: rabbitmq_queue_consumers == 0 and rabbitmq_queue_messages > 0
        labels:
          severity: critical
        annotations:
          summary: "Queue {{ $labels.queue }} has messages but NO consumers!"
```

---

## 8. Quick Reference Cheat Sheet

### Pilih Broker: 1-Minute Decision

```
Butuh replay dari history?
  → YES: Kafka

Butuh routing kompleks (per event type, wildcard)?
  → YES: RabbitMQ

Latency < 1ms? Sudah ada Redis?
  → YES: Redis Streams

Throughput > 500K/s + long retention?
  → YES: Kafka

Simple, team kecil, tidak mau tambah infra?
  → RabbitMQ atau Redis Streams

Semua: Kafka + RabbitMQ/Redis sesuai kebutuhan
```

### Command Quick Reference

```bash
# ── KAFKA ──────────────────────────────────────────────
kafka-topics.sh --create --bootstrap-server localhost:9092 \
  --topic my-topic --partitions 6 --replication-factor 3

kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-group                              # lihat lag

kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group my-group --topic my-topic \
  --reset-offsets --to-earliest --execute                  # replay dari awal

kafka-console-consumer.sh --bootstrap-server localhost:9092 \
  --topic my-topic --from-beginning                        # debug: baca topic

# ── RABBITMQ ───────────────────────────────────────────
rabbitmqctl list_queues name messages consumers            # lihat antrian
rabbitmqctl list_connections                               # lihat koneksi aktif
rabbitmqctl purge_queue my-queue                           # kosongkan antrian
rabbitmq-plugins enable rabbitmq_management               # aktifkan web UI :15672

# ── REDIS STREAMS ──────────────────────────────────────
XLEN my-stream                                            # jumlah entries
XRANGE my-stream - + COUNT 10                             # baca 10 entries pertama
XINFO GROUPS my-stream                                    # info consumer groups
XPENDING my-stream my-group - + 100                       # entries belum di-ACK
XAUTOCLAIM my-stream my-group consumer1 60000 0-0 COUNT 10 # klaim pending entries
```

---

## 8. Performance & Scaling

### 8.1 Partitioning Strategy (Kafka)

Partisi adalah unit skalabilitas di Kafka. Strategi yang tepat menentukan throughput, ordering guarantee, dan kemudahan scaling.

#### Menentukan Jumlah Partisi

```
FORMULA:
  num_partitions = max(
    ceil(target_throughput_MBs / producer_throughput_per_partition_MBs),
    ceil(target_throughput_MBs / consumer_throughput_per_instance_MBs),
    num_consumer_instances   ← agar tidak ada consumer idle
  )

CONTOH NYATA:
  Topic: orders.created
  Target throughput:           20 MB/s
  Producer per partition:      10 MB/s (rule of thumb)
  Consumer per instance:       50 MB/s (cepat, hanya DB write)
  Consumer instances planned:  4

  Partisi untuk throughput:    ceil(20/10) = 2
  Partisi untuk consumer:      ceil(20/50) = 1
  Partisi untuk parallelisme:  4 (sama dengan consumer instance)

  → num_partitions = max(2, 1, 4) = 4

  Tambah buffer 2x untuk pertumbuhan: 8 partisi

PANDUAN PRAKTIS:
  Mulai dengan: throughput_MBs × 2  (minim 6, kelipatan 2)
  Aktif streaming (clickstream, IoT): 12–24 partisi
  Low-volume service events:          3–6 partisi
  High-priority keuangan:             6–12 partisi + replication 3x
```

#### Partition Key Strategy

```python
# ── STRATEGI 1: Key berbasis entity ID (paling umum) ──────────
# Semua event entity yang sama → partisi yang sama → ORDER TERJAMIN per entity
producer.produce(
    topic='orders.events',
    key=str(order_id).encode(),        # hash(order_id) % num_partitions
    value=json.dumps(event).encode()
)

# ── STRATEGI 2: Composite key untuk fine-grained ordering ──────
# Terjamin order per (customer_id, product_id)
composite_key = f"{customer_id}:{product_id}"
producer.produce(topic='inventory.events', key=composite_key.encode(), ...)

# ── STRATEGI 3: Round-robin (tanpa key) ─────────────────────────
# Distribusi merata, throughput maksimal, NO ordering guarantee
producer.produce(topic='metrics.raw', key=None, value=data)  # round-robin

# ── STRATEGI 4: Custom Partitioner ──────────────────────────────
# Routing ke partisi tertentu berdasarkan logika bisnis
class RegionPartitioner:
    def __call__(self, topic, key, value, num_partitions):
        region = json.loads(value).get('region', 'ID')
        region_map = {'ID': 0, 'SG': 1, 'MY': 2, 'PH': 3}
        return region_map.get(region, hash(key) % num_partitions)

producer = Producer({
    'bootstrap.servers': 'kafka:9092',
    'partitioner': RegionPartitioner(),  # confluent-kafka custom partitioner
})
```

#### Menghindari Partition Hotspot

```
MASALAH HOT PARTITION:
  Jika key tidak terdistribusi merata → satu partisi jauh lebih sibuk dari yang lain
  Contoh buruk: key = user_tier (hanya 3 nilai: gold/silver/bronze)
  → "gold" mungkin 70% traffic → partisi 0 overloaded

DETEKSI:
  kafka-log-dirs.sh --bootstrap-server kafka:9092 --topic orders --describe
  → Bandingkan size antar partisi; gap besar = hotspot

SOLUSI:
  1. Tambah suffix random ke key: f"{tier}:{random.randint(0,9)}"
     → 30 effective keys dari 3 nilai → distribusi lebih merata
     Tradeoff: ordering tidak terjamin dalam tier yang sama

  2. Salt-based sharding:
     effective_key = f"{original_key}:{hash(original_key) % num_shards}"

  3. Ganti key strategy ke entity ID yang kardinalitas tinggi (user_id, order_id)
```

```bash
# Monitor partition distribution
kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group my-group

# Lihat bytes per partition (deteksi imbalance)
kafka-log-dirs.sh --bootstrap-server localhost:9092 \
  --topic orders.events --describe | grep -E "partition|size"
```

---

### 8.2 Queue Sharding (RabbitMQ)

RabbitMQ tidak punya native partitioning seperti Kafka, tapi ada beberapa teknik untuk scale horizontal.

#### Teknik 1: Multiple Queues + Consistent Hash Exchange

```
ARSITEKTUR:
  Exchange "orders-hash" (type: x-consistent-hash)
      │ routing_key = "10" (weight)
      ├──→ Queue: orders-shard-0   → Consumer Group A (3 workers)
      ├──→ Queue: orders-shard-1   → Consumer Group B (3 workers)
      └──→ Queue: orders-shard-2   → Consumer Group C (3 workers)

  Consistent hash memastikan pesan dengan key yang sama
  selalu ke shard yang sama → order terjamin per key
```

```python
# Setup Consistent Hash Exchange (butuh plugin rabbitmq_consistent_hash_exchange)
import pika

channel.exchange_declare(
    exchange='orders-hash',
    exchange_type='x-consistent-hash',
    durable=True
)

# Bind queue dengan weight (angka di routing_key = bobot distribusi)
for shard in range(3):
    channel.queue_declare(queue=f'orders-shard-{shard}', durable=True)
    channel.queue_bind(
        exchange='orders-hash',
        queue=f'orders-shard-{shard}',
        routing_key='10'    # weight 10 untuk semua shard = distribusi merata
    )

# Publish: hash berdasarkan order_id
channel.basic_publish(
    exchange='orders-hash',
    routing_key=str(order_id),    # hash(order_id) menentukan shard
    body=json.dumps(order).encode()
)
```

#### Teknik 2: Quorum Queues untuk High Availability

```
RabbitMQ 3.8+ Quorum Queues = pengganti mirrored queues
  - Data direplikasi ke mayoritas node (quorum: N/2 + 1)
  - Lebih reliable dari classic mirrored queues
  - Lebih lambat dari classic non-durable (karena Raft consensus)
```

```python
# Quorum Queue declaration
channel.queue_declare(
    queue='orders-critical',
    durable=True,
    arguments={
        'x-queue-type': 'quorum',         # Quorum Queue
        'x-quorum-initial-group-size': 3, # replikasi ke 3 node
        'x-delivery-limit': 5,            # max 5x delivery sebelum ke DLQ
    }
)

# Classic Queue untuk throughput tinggi (non-critical, in-memory)
channel.queue_declare(
    queue='metrics-events',
    durable=False,                         # non-durable = lebih cepat
    arguments={
        'x-queue-type': 'classic',
        'x-max-length': 1000000,           # max 1M messages
        'x-overflow':   'drop-head',       # hapus terlama jika penuh
    }
)
```

---

### 8.3 Horizontal Scaling Pattern

#### Scale Kafka Consumers

```
PRINSIP: consumer instances = partitions (maksimum effective)
Extra consumer instances di atas jumlah partisi = IDLE (sia-sia)

SCALING UP:
  Topic: orders (6 partitions)
  Current: 2 consumers → masing-masing handle 3 partitions
  Target:  6 consumers → masing-masing handle 1 partition (throughput 3x)

  → Cukup tambah consumer instance (rebalance otomatis)
  → TIDAK perlu ubah topic atau config

SCALING BEYOND PARTITIONS:
  Butuh throughput lebih dari 6x? → Tambah partisi dulu
  kafka-topics.sh --alter --bootstrap-server kafka:9092 \
    --topic orders --partitions 12
  → Lalu tambah consumer instance hingga 12

KUBERNETES HORIZONTAL POD AUTOSCALER (HPA) + KEDA:
  Scale berdasarkan Kafka consumer lag
```

```yaml
# KEDA ScaledObject: auto-scale consumer berdasarkan Kafka lag
apiVersion: keda.sh/v1alpha1
kind: ScaledObject
metadata:
  name: order-consumer-scaler
spec:
  scaleTargetRef:
    name: order-consumer-deployment
  minReplicaCount: 2
  maxReplicaCount: 20       # tidak melebihi jumlah partisi (12)
  triggers:
    - type: kafka
      metadata:
        bootstrapServers: kafka:9092
        consumerGroup: order-processor
        topic: orders.created
        lagThreshold: "1000"        # scale up jika lag > 1000 per partition
        offsetResetPolicy: earliest
```

#### Scale RabbitMQ Workers

```
RabbitMQ natural load balancing: semua worker competing pada queue yang sama
Tambah worker = throughput langsung naik (sampai batas queue/network)
```

```python
# RabbitMQ: prefetch_count adalah kunci backpressure + scaling

# Worker lambat (heavy processing): prefetch=1
# → Setiap worker ambil 1 job, habiskan dulu sebelum ambil berikutnya
# → Natural rate limiting per worker, tidak ada OOM
channel.basic_qos(prefetch_count=1)

# Worker cepat (lightweight processing): prefetch=50
# → Setiap worker buffer 50 jobs → kurangi round-trip overhead
# → Throughput lebih tinggi per worker
channel.basic_qos(prefetch_count=50)

# Scale via subprocess / container:
# Cukup jalankan lebih banyak instance worker yang sama
# RabbitMQ distribusikan job merata secara otomatis
```

```yaml
# Docker Compose scale workers
services:
  order-worker:
    image: myapp/order-worker:latest
    environment:
      RABBITMQ_URL: amqp://user:pass@rabbitmq:5672
      PREFETCH_COUNT: "5"
    deploy:
      replicas: 5      # 5 worker instances
      resources:
        limits:
          memory: 256M
```

#### Scale Redis Streams

```
Redis Streams single-shard = throughput dibatasi satu Redis instance
Untuk throughput sangat tinggi: sharding manual

POLA SHARDING MANUAL:
  Daripada satu stream "events:raw",
  gunakan N stream: "events:raw:0", "events:raw:1", ..., "events:raw:N-1"

Producer hash ke shard:
  shard = hash(entity_id) % NUM_SHARDS
  r.xadd(f"events:raw:{shard}", ...)

Consumer: satu consumer group per shard
  Consumer A → events:raw:0
  Consumer B → events:raw:1
  Consumer C → events:raw:2
```

```python
NUM_SHARDS = 4

def sharded_xadd(entity_id: str, data: dict):
    shard = hash(entity_id) % NUM_SHARDS
    r.xadd(f"events:raw:{shard}", data, maxlen=50000, approximate=True)

def start_shard_consumer(shard_id: int, worker_id: str):
    stream = f"events:raw:{shard_id}"
    try:
        r.xgroup_create(stream, 'processors', '$', mkstream=True)
    except redis.exceptions.ResponseError:
        pass  # group already exists

    while True:
        entries = r.xreadgroup('processors', worker_id, {stream: '>'}, count=100, block=2000)
        if not entries:
            continue
        for _, messages in entries:
            ack_ids = []
            for msg_id, data in messages:
                process_event(data)
                ack_ids.append(msg_id)
            r.xack(stream, 'processors', *ack_ids)
```

---

### 8.4 Backpressure Handling

```
BACKPRESSURE = Mekanisme untuk consumer memberitahu producer "pelan dulu, saya kewalahan"
Tanpa backpressure:
  Producer cepat → buffer consumer penuh → OOM / message loss / cascade failure
```

#### Backpressure di Kafka

```
Kafka: backpressure NATURAL karena pull-based
  Consumer kontrol kecepatan sendiri via poll interval + max.poll.records
  Producer tidak tahu seberapa cepat consumer — hanya queue ke broker

  Tanda consumer overwhelmed: consumer LAG terus naik
  Solusi:
    1. Tambah consumer instance (horizontal scale)
    2. Kurangi processing per message (optimize logic)
    3. Batch processing: proses beberapa message sekaligus
    4. Increase max.poll.interval.ms jika processing memang lama
```

```python
# Kafka consumer: batch processing untuk throughput lebih tinggi
from confluent_kafka import Consumer
import json

consumer = Consumer({
    'bootstrap.servers': 'kafka:9092',
    'group.id': 'batch-processor',
    'enable.auto.commit': False,
    'max.poll.records': 500,           # ambil 500 records per poll
    'fetch.min.bytes': 1048576,        # tunggu minimal 1MB sebelum return
    'fetch.max.wait.ms': 500,          # max tunggu 500ms
})

consumer.subscribe(['orders.created'])

BATCH_SIZE = 200
batch      = []

while True:
    msg = consumer.poll(0.1)  # non-blocking poll

    if msg and not msg.error():
        batch.append(json.loads(msg.value()))

    if len(batch) >= BATCH_SIZE:
        # Proses batch sekaligus (bulk insert, bulk API call)
        bulk_process_orders(batch)           # jauh lebih efisien dari satu per satu
        consumer.commit()
        batch = []
```

#### Backpressure di RabbitMQ

```python
# RabbitMQ: prefetch_count sebagai backpressure utama
# basic_qos MEMBATASI jumlah unacknowledged messages per consumer

# Tanpa basic_qos: RabbitMQ push semua pesan ke consumer sekaligus
# → Consumer buffer 100K messages → RAM habis → crash

# Dengan basic_qos(prefetch_count=10):
# → Consumer hanya terima max 10 pesan yang belum di-ACK
# → Jika 10 pesan sedang diproses → RabbitMQ STOP kirim ke consumer ini
# → Otomatis backpressure!

channel.basic_qos(prefetch_count=10)   # max 10 unacked messages per consumer

# Sesuaikan berdasarkan:
# - Berapa lama processing tiap message?
# - Berapa RAM yang tersedia?
# - Apakah proses bisa di-parallelkan?

# Untuk I/O bound (network call, DB write): prefetch=20–100
# Untuk CPU bound (image processing, ML inference): prefetch=1–5
```

#### Backpressure di Redis Streams

```python
# Redis Streams: backpressure via MAXLEN + consumer pace control

# 1. Producer-side: MAXLEN membatasi ukuran stream
#    Jika stream penuh (MAXLEN tercapai) → entries lama otomatis dihapus
#    Consumer lambat → kehilangan data lama (trade-off: freshness vs durability)
r.xadd('events:raw', data, maxlen=10000, approximate=True)

# 2. Consumer-side: rate limiting eksplisit
import time

MAX_RATE_PER_SEC = 1000    # max 1000 events/s diproses
last_check       = time.time()
processed_count  = 0

while True:
    entries = r.xreadgroup('workers', 'w1', {'events:raw': '>'}, count=100, block=1000)
    if not entries:
        continue

    for _, messages in entries:
        for msg_id, data in messages:
            process_event(data)
            processed_count += 1

            # Rate limiter: jika terlalu cepat, sleep
            elapsed = time.time() - last_check
            if elapsed < 1.0 and processed_count >= MAX_RATE_PER_SEC:
                time.sleep(1.0 - elapsed)
                last_check      = time.time()
                processed_count = 0

        r.xack('events:raw', 'workers', *[m[0] for m in messages])

# 3. Monitoring: PEL size sebagai sinyal overwhelmed
pending_info = r.xpending('events:raw', 'workers')
if pending_info['pending'] > 5000:
    alert("Redis Stream consumer overwhelmed! PEL too large")
```

---

## 9. Anti-patterns

### 9.1 ❌ Kafka untuk Simple Task Queue

```
MASALAH:
  Team butuh background job processing (send email, generate report).
  Mereka pakai Kafka karena "keren" atau sudah ada infrastrukturnya.

KENAPA SALAH:
  - Kafka tidak punya built-in DLQ (harus implementasi manual)
  - Tidak ada retry otomatis (harus kode sendiri dengan topic per retry level)
  - Tidak ada routing per tipe job (semua konsumer baca semua event)
  - Tidak ada priority queue native
  - Overhead operasional tidak sepadan untuk use case sederhana

  Contoh overkill:
  "Kirim email welcome ketika user register"
  → Kafka cluster 3 broker + ZooKeeper + manual retry logic
  → RabbitMQ single node sudah lebih dari cukup!
```

```python
# ❌ ANTI-PATTERN: Kafka untuk simple email job
producer.send('email-jobs', json.dumps({
    'to': 'user@example.com', 'template': 'welcome'
}))
# → Consumer harus implementasi retry, DLQ, routing, prioritas sendiri

# ✅ BETTER: RabbitMQ untuk task queue
channel.basic_publish(
    exchange='email-jobs',
    routing_key='welcome',    # routing langsung ke queue yang tepat
    body=json.dumps({'to': 'user@example.com'}),
    properties=pika.BasicProperties(delivery_mode=2, priority=5)
    # DLQ, retry, priority: semua built-in!
)

# PAKAI KAFKA jika:
# - Email event perlu di-replay untuk analitik
# - Multiple independent consumer (email + analytics + audit log)
# - Volume > 100K emails/hari
```

---

### 9.2 ❌ RabbitMQ untuk High-Throughput Streaming

```
MASALAH:
  Team butuh ingest 1 juta event per menit dari clickstream/IoT.
  Mereka pakai RabbitMQ karena sudah familiar.

KENAPA SALAH:
  - RabbitMQ throughput optimal: ~50–100K msg/s (persistent queue)
  - 1M events/menit = ~16.7K/s → masih oke
  - TAPI jika butuh long-term retention, replay, stream processing → RabbitMQ tidak cocok
  - Memory pressure: RabbitMQ simpan pesan di RAM + disk
    → Volume tinggi + consumer lambat → RAM exhaustion
  - Tidak ada horizontal partitioning native

  Tanda salah memilih: queue depth terus naik, memory alarm RabbitMQ aktif
```

```python
# ❌ ANTI-PATTERN: RabbitMQ untuk clickstream analysis
# 10M clicks/hari → queue menumpuk → memory alarm → broker down

channel.queue_declare(queue='clickstream', durable=True)  # akan kewalahan
channel.basic_publish(exchange='', routing_key='clickstream', body=click_data)

# ✅ BETTER: Kafka untuk high-throughput streaming
producer.produce(
    topic='clickstream.raw',
    key=session_id.encode(),
    value=click_data
)
# Kafka: disk-based, 1M+ msg/s, long retention, Flink/Spark dapat proses

# Atau jika skala lebih kecil: Redis Streams dengan MAXLEN
r.xadd('clicks:raw', click_dict, maxlen=1000000, approximate=True)
```

---

### 9.3 ❌ Tidak Ada Dead Letter Queue

```
MASALAH:
  Consumer gagal proses pesan (bug, data invalid, service down).
  Tidak ada DLQ → pesan di-retry terus atau di-drop.

KONSEKUENSI:
  Tanpa DLQ + max retry:
    → Consumer stuck infinite loop pada poison message
    → Semua pesan BERIKUTNYA tidak bisa diproses
    → Consumer lag terus naik
    → Tidak ada visibilitas "berapa banyak pesan yang gagal"

  Tanpa DLQ (drop setelah retry):
    → Data loss yang tidak terdeteksi
    → Bug di production tidak diketahui

WAJIB ADA:
  Setiap consumer yang handle business-critical events HARUS punya DLQ
```

```python
# ❌ ANTI-PATTERN: Consumer tanpa DLQ
while True:
    msg = consumer.poll(1.0)
    try:
        process(msg)
        consumer.commit()
    except Exception as e:
        logger.error(f"Error: {e}")
        consumer.commit()  # abaikan error, lanjut
        # ← Data loss tidak terdeteksi!

# Atau lebih buruk:
    except Exception:
        pass  # silent fail — zero visibility

# ✅ CORRECT: Consumer dengan DLQ
async def process_with_dlq(message):
    headers  = {h[0]: h[1].decode() for h in (message.headers or [])}
    retries  = int(headers.get('retry-count', 0))
    MAX_RETRIES = 3

    try:
        await process(message)

    except PermanentError as e:
        await send_to_dlq(message, reason=str(e))     # langsung DLQ

    except Exception as e:
        if retries < MAX_RETRIES:
            await retry_message(message, retries + 1)  # retry dengan backoff
        else:
            await send_to_dlq(message, reason=str(e))  # max retry → DLQ
            await alert_team(message, e)               # alert ops!
```

---

### 9.4 ❌ Consumer Tanpa Idempotency

```
MASALAH:
  Dengan at-least-once delivery, pesan BISA diterima lebih dari satu kali:
  - Network timeout → producer retry → duplikat di broker
  - Consumer proses sukses tapi crash sebelum commit offset → proses ulang
  - Consumer group rebalance → pesan yang sudah diproses bisa di-deliver ulang

KONSEKUENSI TANPA IDEMPOTENCY:
  - Email dikirim 2x ke user
  - Tagihan dicharge 2x (bencana keuangan!)
  - Counter di-increment 2x
  - Row duplikat di database
```

```python
# ❌ ANTI-PATTERN: Non-idempotent consumer
def process_payment(event):
    # Tidak ada idempotency check
    db.execute("INSERT INTO payments VALUES ($1, $2)", event['id'], event['amount'])
    # → Jika pesan diterima 2x → duplicate payment entry!

    db.execute("UPDATE accounts SET balance = balance - $1 WHERE id = $2",
               event['amount'], event['account_id'])
    # → Jika diproses 2x → deduct balance 2x → overdraft!

# ✅ CORRECT: Idempotent consumer
def process_payment_idempotent(event):
    payment_id = event['paymentId']

    # ON CONFLICT DO NOTHING = safe to call multiple times
    result = db.execute("""
        INSERT INTO payments (payment_id, amount, processed_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (payment_id) DO NOTHING
        RETURNING payment_id
    """, payment_id, event['amount'])

    if result.rowcount == 0:
        logger.info(f"Duplicate payment {payment_id} — skipped")
        return  # sudah diproses, exit safely

    # Hanya jalan jika payment_id baru
    db.execute("""
        UPDATE accounts SET balance = balance - $1
        WHERE id = $2 AND balance >= $1
    """, event['amount'], event['accountId'])
```

---

### 9.5 ❌ Tidak Monitor Consumer Lag

```
MASALAH:
  Tim tidak set up monitoring consumer lag.
  Consumer diam-diam tertinggal ribuan pesan.

KONSEKUENSI:
  - Order dibuat tapi email konfirmasi dikirim 30 menit kemudian
  - Inventory diupdate terlambat → overselling
  - Dashboard analytics stale → keputusan bisnis berdasarkan data lama
  - Consumer akhirnya crash karena memory / connection timeout
  - Tidak ada visibilitas hingga user komplain

TANDA CONSUMER LAG TIDAK DIMONITOR:
  - Tidak ada alert rule untuk kafka_consumergroup_lag
  - Tidak ada dashboard Grafana untuk consumer lag
  - Tim baru tahu masalah saat user komplain
```

```bash
# ❌ ANTI-PATTERN: Deploy consumer tanpa monitoring
kubectl apply -f consumer-deployment.yaml
# → Consumer berjalan, tidak ada visibilitas

# ✅ CORRECT: Monitoring lag dari hari pertama

# 1. Alert di Prometheus/Grafana (lihat Section 7.5 untuk rules lengkap)
# alert jika lag > 1000 selama 5 menit → consumer bermasalah

# 2. Script monitoring sederhana (jika belum ada Prometheus)
import subprocess, json

def check_consumer_lag(bootstrap_server: str, group: str) -> dict:
    result = subprocess.run([
        'kafka-consumer-groups.sh',
        '--bootstrap-server', bootstrap_server,
        '--describe', '--group', group,
        '--output', 'json'
    ], capture_output=True, text=True)

    data       = json.loads(result.stdout)
    total_lag  = sum(p['lag'] for p in data if isinstance(p.get('lag'), int))
    max_lag    = max((p['lag'] for p in data if isinstance(p.get('lag'), int)), default=0)

    return {'group': group, 'total_lag': total_lag, 'max_partition_lag': max_lag}

# 3. Health check endpoint yang expose lag (lihat Section 7.5)
# GET /health → {"consumer_lag": 42, "status": "healthy"}
```

---

### 9.6 ❌ Satu Consumer Instance untuk Topic Banyak Partisi

```
MASALAH:
  Topic punya 12 partisi untuk scalability.
  Tapi hanya 1 consumer instance yang di-deploy.

KONSEKUENSI:
  - 1 consumer handle 12 partisi → throughput bottleneck
  - Consumer lambat → lag naik terus
  - Tidak ada fault tolerance: consumer crash → semua partisi berhenti

# ❌ ANTI-PATTERN:
  Topic: orders.created (12 partitions)
  Deploy: 1 consumer pod

# ✅ CORRECT: Deploy consumer instances ≥ partitions untuk throughput optimal
  Minimal: num_instances = num_partitions / avg_partitions_per_consumer
  Untuk fault tolerance: num_instances > 1 (jika satu crash, yang lain cover)
  Praktis: mulai dengan num_partitions/2 instance, scale up jika lag naik
```

---

### 9.7 ❌ Hardcode Topic/Queue Names

```python
# ❌ ANTI-PATTERN: Hardcode di mana-mana
producer.send('orders-created', ...)        # di order service
consumer.subscribe(['orders-created'])       # di payment service
consumer.subscribe(['orders-created'])       # di email service

# Masalah: rename topic → ubah di 10+ tempat, mudah missed

# ✅ CORRECT: Centralized constants / config
# topics.py atau topics.ts — satu sumber kebenaran
class Topics:
    ORDERS_CREATED      = 'orders.v2.created'     # versioned!
    ORDERS_PAID         = 'orders.v2.paid'
    PAYMENTS_PROCESSED  = 'payments.v1.processed'
    NOTIFICATIONS_EMAIL = 'notifications.v1.email'

# Gunakan di mana-mana
producer.send(Topics.ORDERS_CREATED, ...)
consumer.subscribe([Topics.ORDERS_CREATED])
```

---

## 10. Best Practices & Checklist

### 10.1 Checklist Memilih Message Broker

```
Jawab setiap pertanyaan, pilih broker yang memenuhi SEMUA kebutuhan kritis:

KEBUTUHAN FUNDAMENTAL
[ ] Apakah pesan perlu di-replay / dibaca ulang dari history?
    → Ya: Kafka atau Redis Streams (dengan MAXLEN cukup)
    → Tidak: RabbitMQ oke

[ ] Berapa lama data perlu disimpan?
    → Minggu/bulan: Kafka (disk-based, long retention)
    → Hari/hours:   Redis Streams (RAM + MAXLEN)
    → Tidak perlu:  RabbitMQ (hapus setelah ACK)

[ ] Berapa throughput yang dibutuhkan?
    → > 500K msg/s: Kafka
    → 50–500K msg/s: Semua bisa, Kafka paling optimal
    → < 50K msg/s:  RabbitMQ atau Redis Streams

[ ] Apakah butuh routing kompleks (per event type, header-based, priority)?
    → Ya: RabbitMQ (exchange types)
    → Tidak: Kafka atau Redis Streams

[ ] Apakah ada multiple consumer group yang baca data SAMA secara independen?
    → Ya + perlu replay: Kafka
    → Ya tanpa replay:   RabbitMQ (fanout) atau Redis Streams

[ ] Apakah butuh stream processing (join, windowing, aggregation)?
    → Ya: Kafka + Kafka Streams / Apache Flink
    → Tidak: Semua bisa

OPERASIONAL
[ ] Berapa besar tim ops?
    → Kecil (< 5): RabbitMQ atau Redis Streams (simpler ops)
    → Besar / dedicated data team: Kafka worth it

[ ] Sudah pakai Redis di stack?
    → Ya: Pertimbangkan Redis Streams untuk use case lightweight

[ ] Apakah sudah ada Kafka di organisasi?
    → Ya: Manfaatkan (tidak perlu tambah broker lain jika tidak perlu)

[ ] Berapa budget untuk infrastruktur?
    → Terbatas: Redis Streams (zero overhead) atau RabbitMQ (single node)
    → Tidak terbatas: Kafka dengan HA cluster
```

---

### 10.2 Checklist Setup Production-Ready

#### Kafka Production Checklist

```
CLUSTER SETUP
[ ] Minimal 3 broker (untuk HA dan replication factor 3)
[ ] ZooKeeper cluster (3 node) atau KRaft mode (Kafka 3.3+)
[ ] Dedicated disk untuk Kafka logs (bukan OS partition)
[ ] SSD atau fast HDD untuk log directory
[ ] Network: minimal 1Gbps, idealnya 10Gbps antar broker

TOPIC CONFIGURATION
[ ] replication-factor >= 3 untuk semua critical topics
[ ] min.insync.replicas = 2 (broker + topic level)
[ ] unclean.leader.election.enable = false
[ ] Retention policy disesuaikan: retention.ms atau retention.bytes
[ ] Partisi disesuaikan dengan throughput target (lihat Section 8.1)
[ ] Compaction untuk state/changelog topics

PRODUCER CONFIGURATION
[ ] acks = all untuk critical data
[ ] enable.idempotence = true
[ ] retries = 2147483647 (retry terus)
[ ] max.in.flight.requests.per.connection = 5
[ ] compression.type = snappy atau lz4
[ ] Delivery callback untuk detect failures

CONSUMER CONFIGURATION
[ ] enable.auto.commit = false (manual commit)
[ ] Commit SETELAH proses sukses (at-least-once)
[ ] max.poll.interval.ms sesuai processing time
[ ] session.timeout.ms = 30000
[ ] isolation.level = read_committed jika butuh exactly-once
[ ] Consumer group ID versioned: my-app-v2 (mudah reset)

SECURITY
[ ] TLS/SSL untuk semua koneksi (broker ↔ broker, client ↔ broker)
[ ] SASL authentication (SCRAM-SHA-256 atau OAUTHBEARER)
[ ] ACL: setiap service hanya punya akses ke topic yang dibutuhkan
[ ] Schema Registry untuk schema validation
[ ] Audit logging aktif

MONITORING (wajib sebelum production)
[ ] Prometheus exporter aktif
[ ] Grafana dashboard: throughput, lag, broker health
[ ] Alert untuk: consumer lag, under-replicated partitions, DLQ growth
[ ] Log aggregation (ELK/Loki)
[ ] Runbook untuk setiap alert
```

#### RabbitMQ Production Checklist

```
CLUSTER SETUP
[ ] Minimal 3 node cluster (HA)
[ ] Quorum Queues untuk semua critical queues (bukan classic mirrored)
[ ] Disk persistence: durable queues + persistent messages
[ ] Memory: set vm_memory_high_watermark = 0.4 (40% total RAM)
[ ] Disk free limit: disk_free_limit = {mem, 2.0} (2x RAM minimum)

QUEUE CONFIGURATION
[ ] x-queue-type: quorum untuk critical queues
[ ] DLQ untuk setiap main queue (x-dead-letter-exchange)
[ ] x-message-ttl sesuai SLA (jangan biarkan pesan basi)
[ ] x-max-length sesuai ekspektasi throughput
[ ] Consumer prefetch_count disesuaikan (backpressure)

NETWORK & SECURITY
[ ] TLS enabled untuk semua koneksi
[ ] Virtual hosts per environment (prod/staging/dev)
[ ] Users dengan permissions minimal (tidak pakai admin untuk app)
[ ] Firewall: hanya consumer/producer yang diizinkan

MONITORING
[ ] rabbitmq_management plugin aktif
[ ] Prometheus exporter: rabbitmq-prometheus plugin
[ ] Alert: queue depth, no consumer, memory high watermark
[ ] Health endpoint: /api/healthchecks/node

OPERATIONS
[ ] Backup: export definitions (topology) secara berkala
[ ] Policy untuk HA dan TTL di-set via policy (tidak hardcode di app)
[ ] Consumer reconnect logic dengan exponential backoff
[ ] Connection pooling (jangan buat koneksi baru per request)
```

#### Redis Streams Production Checklist

```
REDIS CONFIGURATION
[ ] maxmemory disesuaikan (jangan biarkan Redis unlimited)
[ ] maxmemory-policy: noeviction atau allkeys-lru (pilih sesuai kebutuhan)
[ ] AOF enabled: appendonly yes, appendfsync everysec
[ ] Jika data kritis: appendfsync always (tapi lebih lambat)
[ ] RDB sebagai backup tambahan (save 900 1, save 300 10, save 60 10000)

STREAM CONFIGURATION
[ ] MAXLEN di setiap XADD (jangan biarkan stream tumbuh tak terbatas)
[ ] Consumer group dibuat sebelum consumer start
[ ] Setiap consumer punya nama unik (bukan random di setiap restart)

CONSUMER GROUP
[ ] XAUTOCLAIM logic untuk recovery consumer crash
[ ] XPENDING monitoring untuk detect stuck entries
[ ] Min-idle-time untuk XAUTOCLAIM sesuai expected processing time
[ ] Consumer menangani pending entries saat startup (start dari '0', bukan '$')

MONITORING
[ ] Stream length monitoring per stream key
[ ] PEL size monitoring: XPENDING stream group - + 1
[ ] Redis memory usage alert (> 80% maxmemory)
[ ] Replication lag jika pakai Redis Replica
```

---

### 10.3 Checklist Monitoring

```
UNIVERSAL (berlaku untuk semua broker)
─────────────────────────────────────
[ ] Consumer lag / queue depth dipantau secara real-time
[ ] Alert terkonfigurasi dan tested (bukan hanya dibuat)
[ ] Runbook untuk setiap alert (apa yang harus dilakukan)
[ ] Dashboard tersedia dan mudah diakses (tidak butuh SSH)
[ ] Log level appropriate: INFO untuk normal, ERROR untuk actionable
[ ] Health endpoint tersedia (GET /health → {"status": "healthy", "lag": N})
[ ] DLQ/quarantine topic dipantau dan ada yang bertanggung jawab review
[ ] On-call rotation untuk alert critical

KAFKA-SPECIFIC
──────────────
[ ] Consumer lag per group per partition (kafka_consumergroup_lag)
[ ] Under-replicated partitions = 0 (alert jika > 0)
[ ] Active controller count = 1 (alert jika != 1)
[ ] ISR shrink rate (should be near 0 in normal operation)
[ ] Producer request latency avg (baseline & alert threshold)
[ ] Broker disk usage (alert > 70%)
[ ] Log retention cleanup running (log_cleaner_recopy_percent)
[ ] DLQ topics (*.dlq) message count (alert jika growing)

RABBITMQ-SPECIFIC
─────────────────
[ ] Queue depth per queue (alert threshold per queue)
[ ] Consumer count per queue (alert jika = 0 dan depth > 0)
[ ] Message rates: publish / deliver / ack / nack
[ ] Nack rate (tinggi = ada masalah di consumer)
[ ] Connection & channel count
[ ] Memory usage vs watermark (alert > 80%)
[ ] Disk free (alert < 2GB atau < disk_free_limit)
[ ] Node health: all nodes up

REDIS STREAMS-SPECIFIC
──────────────────────
[ ] Stream length per key (alert jika mendekati MAXLEN)
[ ] PEL size per group (alert jika entries stuck > N menit)
[ ] Consumer lag (last-delivered-id vs last-entry-id)
[ ] Redis memory usage (alert > 80% maxmemory)
[ ] Keyspace hits/misses ratio
[ ] Connected clients count
[ ] Replication offset lag (jika pakai replica)
[ ] XAUTOCLAIM frequency (tinggi = consumer crash terlalu sering)
```

---

## Quick Reference Final

### Pilih Broker: 30-Second Decision

```
┌─────────────────────────────────────────────────────────────┐
│ BUTUH REPLAY HISTORY?                                       │
│   Ya ──────────────────────────────→ APACHE KAFKA          │
│   Tidak ↓                                                   │
│                                                             │
│ ROUTING KOMPLEKS / DLQ BUILT-IN?                           │
│   Ya ──────────────────────────────→ RABBITMQ              │
│   Tidak ↓                                                   │
│                                                             │
│ SUDAH ADA REDIS? LATENCY < 1ms?                            │
│   Ya ──────────────────────────────→ REDIS STREAMS         │
│   Tidak ↓                                                   │
│                                                             │
│ THROUGHPUT TINGGI + LONG RETENTION?                        │
│   Ya ──────────────────────────────→ APACHE KAFKA          │
│   Tidak ─────────────────────────→ RABBITMQ               │
└─────────────────────────────────────────────────────────────┘
```

### Topic / Queue Naming Convention

```
Kafka:    {domain}.{subdomain}.{event-type}  →  orders.payments.completed
RabbitMQ: {service}.{event-type}             →  order-service.order.created
Redis:    {domain}:{entity}:{purpose}        →  orders:events:raw
DLQ:      {original}.dlq                     →  orders.payments.completed.dlq
Retry:    {original}.retry-{level}           →  orders.payments.completed.retry-1
```

### Key Metrics per Broker

```
KAFKA           RABBITMQ              REDIS STREAMS
──────────────  ────────────────────  ──────────────────
consumer_lag    queue_depth           stream_length
under_replicated consumer_count       PEL_size
broker_count    nack_rate             memory_usage
disk_usage      memory_watermark      consumer_lag
producer_errors connection_count      xautoclaim_count
```

---

*Knowledge base ini adalah referensi living document — update seiring perkembangan teknologi dan best practices.*
