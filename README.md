# Project Module 3 – P3: Giám sát giao dịch thanh toán (PaySim)

Hệ thống xử lý dữ liệu streaming & historical cho bài toán giám sát giao dịch thanh toán dựa trên bộ dữ liệu **PaySim**.

## Cấu trúc thư mục

```text
├── data/
│   ├── raw/              # Dữ liệu gốc PaySim (gitignored)
│   └── sample/           # Tập dữ liệu mẫu (10k / 100k dòng) phục vụ phát triển và kiểm thử
├── src/
│   ├── simulator/        # Event replay producer đọc CSV và phát JSON event vào Kafka
│   ├── consumer/         # Realtime consumer: validate, dedup, rule engine, SQLite hot path
│   ├── archiver/         # Historical consumer: batching & ghi raw events lên S3
│   └── common/           # Cấu hình dùng chung, logging, schema validation, metrics
├── schemas/              # JSON Schema định nghĩa cấu trúc event
├── scripts/              # Script tiện ích (khởi tạo topic, nạp ClickHouse, đối chiếu KPI...)
├── .env.example          # Mẫu biến môi trường (không chứa secret thật)
├── .gitignore
└── README.md
```

## Kiến trúc dự kiến

- **Replay Simulator** (`src/simulator`): Đọc dữ liệu PaySim CSV, sinh `event_id` ổn định, ánh xạ `step` thành `event_time` và phát vào Kafka topic `transaction-events` (loại bỏ nhãn `isFraud` khỏi payload).
- **Kafka**: Trung tâm truyền nhận sự kiện với 3 topic: `transaction-events`, `risk-alerts`, `dead-letter-events`.
- **Hot Path** (`src/consumer`): Đọc `transaction-events`, kiểm tra schema (đẩy event lỗi vào `dead-letter-events`), chống trùng theo `event_id`, tính KPI theo cửa sổ thời gian + chạy rule engine cảnh báo (`risk-alerts`), lưu vào **SQLite** (WAL mode) và hiển thị qua **Streamlit**.
- **Historical Path** (`src/archiver`): Consumer group riêng lưu nguyên bản event theo partition thư mục vào **S3-compatible storage** (MinIO/SeaweedFS) và nạp vào **ClickHouse** để phân tích lịch sử.
- **Observability**: **Prometheus** & **Grafana** theo dõi consumer lag, throughput, processing latency và data freshness.

## Chuẩn bị dữ liệu & môi trường

1. Tạo file `.env` từ mẫu:
   ```bash
   cp .env.example .env
   ```
2. Đặt file dữ liệu gốc PaySim vào `data/raw/` và file mẫu vào `data/sample/` (ví dụ `paysim_10k.csv`, `paysim_100k.csv`).
3. Xem định nghĩa event chuẩn tại [`schemas/transaction_event.schema.json`](schemas/transaction_event.schema.json).
