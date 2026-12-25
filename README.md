# Project Module 3 – P3: Giám sát giao dịch thanh toán theo thời gian thực (PaySim)

Hệ thống xử lý dữ liệu streaming end-to-end cho bài toán giám sát giao dịch thanh toán mô phỏng (**PaySim**), triển khai kiến trúc **Hot Path** (gần thời gian thực) song song với **Historical Path** (lưu trữ sự kiện thô và phân tích lịch sử), kèm theo giám sát vận hành và kiểm thử khả năng chịu lỗi.

## 1. Kiến trúc tổng thể

```text
PaySim CSV (10k/100k)
   │
   ▼
Event Replay Simulator (src/simulator/simulator.py)
   │  (JSON Schema + SHA-1 event_id + partition key: nameOrig)
   ▼
Apache Kafka 3.9.0 (KRaft)
   ├── transaction-events (3 partitions)
   ├── risk-alerts (1 partition)
   └── dead-letter-events (1 partition)
   │
   ├──► [Hot Path] Consumer (src/consumer/consumer.py + src/analyst/analytics.py)
   │       ├── Manual commit & Schema validation (lỗi -> dead-letter-events)
   │       ├── Window aggregation 1m / 5m & 3 Rule cảnh báo (HIGH_AMOUNT, HIGH_VELOCITY, BALANCE_MISMATCH)
   │       └── SQLite (WAL mode, INSERT OR IGNORE) ──► Streamlit Dashboard (:8501)
   │
   └──► [Historical Path] Archiver (src/archiver/archiver.py)
           └── SeaweedFS S3 (:8333 / Filer :8888)
                   └── load_clickhouse.py ──► ClickHouse (:8123) ──► 5 câu SQL phân tích & đối chiếu

[Observability] kafka-exporter (:9308) + Python metrics (:8001) ──► Prometheus (:9090) ──► Grafana (:3000)
```

## 2. Thiết kế kỹ thuật chính

- **Kafka Topics & Partition Key**:
  - `transaction-events` (3 partitions, key = `nameOrig`): giữ nguyên thứ tự giao dịch theo tài khoản nguồn khi tính các rule liên tiếp (`HIGH_VELOCITY`) và kiểm tra số dư (`BALANCE_MISMATCH`).
  - `risk-alerts` (1 partition): lưu cảnh báo vi phạm từ Rule Engine (không đưa nhãn `isFraud` vào đầu vào rule).
  - `dead-letter-events` (1 partition): lưu nguyên trạng tin nhắn lỗi JSON/schema để điều tra mà không làm dừng consumer.
- **Quản lý Offset & Idempotency**:
  - Cả Hot Path Consumer và Archiver đều tắt auto commit (`enable.auto.commit=False`) và chỉ commit sau khi ghi SQLite/S3 (hoặc đẩy DLQ) thành công (*at-least-once*).
  - SQLite dùng `event_id` làm `PRIMARY KEY` với `INSERT OR IGNORE`; ClickHouse dùng engine `ReplacingMergeTree()` và truy vấn với `FINAL` để khử trùng lặp.
- **S3-compatible Storage**: Dùng **SeaweedFS** thay thế MinIO để chạy ổn định với Docker Compose, phân vùng dữ liệu thô theo `date=YYYY-MM-DD/event_type=.../*.jsonl`.

## 3. Cấu trúc thư mục

```text
Project3/
├── data/
│   ├── sample/                 # Dataset mẫu (paysim_10k.csv, paysim_100k.csv) - không commit
│   └── hotpath/                # SQLite DB sinh ra khi chạy
├── schemas/
│   ├── transaction_event.schema.json
│   ├── risk_alert.schema.json
│   └── dead_letter.schema.json
├── src/
│   ├── simulator/simulator.py  # Event Replay Simulator
│   ├── consumer/
│   │   ├── consumer.py         # Hot Path Consumer + DLQ + Prometheus metrics
│   │   └── db.py               # Quản lý 4 bảng SQLite (WAL mode)
│   ├── analyst/analytics.py    # WindowAggregator (1m/5m) & RiskRuleEngine (3 rules)
│   ├── dashboard/app.py        # Streamlit Dashboard
│   └── archiver/
│       ├── archiver.py         # Consumer gom batch ghi JSONL lên SeaweedFS S3
│       └── load_clickhouse.py  # Nạp dữ liệu từ S3 + nhãn paysim_labels vào ClickHouse
├── sql/
│   ├── 01_init_clickhouse.sql
│   └── 02_analytics_queries.sql
├── monitoring/
│   └── prometheus.yml
├── docs/evidence/              # Ảnh chụp Grafana, SeaweedFS, ClickHouse, log test
├── docker-compose.yml
├── .env.example
└── requirements.txt
```

## 4. Yêu cầu môi trường & Cài đặt

- Docker Desktop (hỗ trợ Docker Compose)
- Python 3.10+
- Bộ dữ liệu [PaySim trên Kaggle](https://www.google.com/search?q=https%3A%2F%2Fwww.kaggle.com%2Fdatasets%2Fealaxi%2Fpaysim1) (tách tập mẫu liên tiếp `paysim_10k.csv` theo thứ tự `step` và đặt vào `data/sample/`).

### Bước 1: Chuẩn bị biến môi trường và Python venv

```powershell
Copy-Item .env.example .env
# Chỉnh sửa mật khẩu trong .env (MINIO_ROOT_PASSWORD tối thiểu 8 ký tự)

python -m venv venv
venv\Scripts\Activate
pip install -r requirements.txt
```

### Bước 2: Khởi động hạ tầng Docker

```powershell
docker compose up -d
docker compose ps
```

Đảm bảo các service `kafka`, `seaweedfs`, `clickhouse` đều ở trạng thái **`healthy`**.

### Bước 3: Tạo 3 Kafka Topics

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic transaction-events --partitions 3 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic risk-alerts --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --create --if-not-exists --topic dead-letter-events --partitions 1 --replication-factor 1
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list
```

## 5. Hướng dẫn chạy toàn bộ pipeline

Mở các cửa sổ PowerShell riêng (đều đã chạy `venv\Scripts\Activate`):

1. **Hot Path Consumer** (mở Prometheus metrics tại `http://localhost:8001/metrics`):
   ```powershell
   python -m src.consumer.consumer --bootstrap localhost:9092 --db data/hotpath/realtime_metrics.db
   ```
2. **Archiver Consumer** (lưu dữ liệu thô vào SeaweedFS S3):
   ```powershell
   python src/archiver/archiver.py --bootstrap localhost:9092 --s3-endpoint http://localhost:8333
   ```
3. **Streamlit Dashboard** (mở tại `http://localhost:8501`):
   ```powershell
   streamlit run src/dashboard/app.py
   ```
4. **Event Replay Simulator** (có thể đổi `--rate` thành `1`, `10`, `50` và `--bad-rate` để tiêm lỗi):
   ```powershell
   python src/simulator/simulator.py --limit 10000 --rate 50 --bad-rate 0.02 --seed 42 --bootstrap localhost:9092
   ```
5. **Nạp dữ liệu lịch sử vào ClickHouse**:
   ```powershell
   python src/archiver/load_clickhouse.py --s3-endpoint http://localhost:8333 --ch-host localhost --labels-csv data/sample/paysim_10k.csv
   ```

## 6. Giao diện giám sát & Cổng truy cập

| Dịch vụ | Địa chỉ | Ghi chú |
| :--- | :--- | :--- |
| **Streamlit Dashboard** | `http://localhost:8501` | KPI nghiệp vụ, cửa sổ `1m`/`5m`, Top tài khoản, Alerts |
| **SeaweedFS Filer UI** | `http://localhost:8888` | Kiểm tra file raw `.jsonl` theo phân vùng |
| **ClickHouse HTTP** | `http://localhost:8123` | Native port map ra `localhost:9002` |
| **Prometheus** | `http://localhost:9090` | Xem `/targets` kiểm tra `kafka-exporter` & `hot-path-consumer` |
| **Grafana** | `http://localhost:3000` | Data source: `http://prometheus:9090` |

### Các câu PromQL sử dụng trên Grafana
- **Consumer Lag**: `sum by (consumergroup, topic) (kafka_consumergroup_lag)`
- **Throughput (event/s)**: `sum by (status) (rate(p3_events_processed_total[30s]))`
- **Processing Latency p95 (s)**: `histogram_quantile(0.95, sum by (le) (rate(p3_processing_latency_seconds_bucket[1m])))`
- **Data Freshness (s)**: `time() - p3_last_processed_timestamp_seconds`

## 7. Kết quả Reliability Test & Đối chiếu (tập 10.000 dòng)

| Hạng mục đối chiếu | Giá trị ghi nhận | Ghi chú |
| :--- | :--- | :--- |
| **Producer đã gửi** | `10,000` (`50.0 event/s`, `200.0s`) | `0` thất bại, cố ý tiêm **`180`** lỗi (`--bad-rate 0.02 --seed 42`) |
| **SQLite (`transactions`)** | **`9,820`** dòng (`1,016,933,856.28`) | Khớp chính xác `10,000 - 180 = 9,820` giao dịch hợp lệ |
| **ClickHouse (`transactions FINAL`)** | **`9,823`** dòng (`1,017,158,957.00`) | Chênh `+3` dòng (`225,100.72`) từ các lần test nhỏ trước đó còn trong bucket SeaweedFS |
| **ClickHouse (`paysim_labels`)** | `10,000` dòng | Chỉ dùng để JOIN đánh giá `isFraud` sau cảnh báo |
| **Latency p95 / Freshness** | `~4.9 ms` / `~4.0 s` | Đo trực tiếp trên Grafana |

## 8. Truy vấn kiểm tra & đối chiếu nhanh

```powershell
# ClickHouse
docker compose exec clickhouse clickhouse-client --user default --password "<CLICKHOUSE_PASSWORD>" --query "SELECT count(), round(sum(amount), 2) FROM paysim_analytics.transactions FINAL"

# SQLite
python -c "import sqlite3; c=sqlite3.connect('data/hotpath/realtime_metrics.db'); print(c.execute('SELECT COUNT(*), ROUND(SUM(amount), 2) FROM transactions').fetchone())"

# Kiểm tra topic DLQ
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:29092 --topic dead-letter-events --from-beginning --max-messages 5
```

## 9. Kịch bản kiểm thử lỗi (Failure Recovery)

1. Đang chạy Simulator, bấm `Ctrl + C` dừng `consumer.py` trong 30–60 giây để quan sát **Consumer Lag** tăng tuyến tính trên Grafana.
2. Khởi động lại `consumer.py` với cùng `--group-id`: consumer tiếp tục đọc từ offset đã commit cuối cùng, lag giảm về `0`, không crash khi gặp tin lỗi và không ghi trùng vào SQLite.
#   p a y s i m - r e a l t i m e - f r a u d - m o n i t o r i n g  
 