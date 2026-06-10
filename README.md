# Python Azure Functions — Image Resize, Analytics & CSV Reporting

> **Azure Functions v4 (Python)** — blob triggers, timer triggers, Service Bus queue triggers

Three production-grade Azure Functions demonstrating cloud-native background processing patterns used in multi-vertical marketplace platforms serving **1M+ monthly users**.

---

## Functions

### 1. `image_resize_function` — Blob Storage Trigger
Triggered when a new image lands in the `uploads` container. Automatically resizes to 4 standard variants and uploads to `processed` container.

```
uploads/{listing_id}/hero.jpg
         │
         ▼  (BlobTrigger)
   image_resize_function
         │
         ├── processed/{listing_id}/hero_thumbnail.jpg  (200×200, q75)
         ├── processed/{listing_id}/hero_small.jpg      (480×480, q80)
         ├── processed/{listing_id}/hero_medium.jpg     (800×800, q85)
         └── processed/{listing_id}/hero_large.jpg     (1600×1600, q90)
```

**Key patterns:**
- EXIF rotation correction via `ImageOps.exif_transpose`
- Aspect-ratio-preserving resize with `LANCZOS` resampling
- RGBA → RGB conversion for JPEG output
- Partial success — continues processing remaining sizes if one fails

---

### 2. `analytics_aggregator_function` — Timer Trigger (daily 01:00 UTC)
Runs every night to aggregate yesterday's order events from MongoDB and roll up into a PostgreSQL daily summary table.

```
MongoDB (order_events collection)
         │
         ▼  (TimerTrigger — 0 0 1 * * *)
analytics_aggregator_function
         │  MongoDB aggregation pipeline:
         │  - Filter by date window
         │  - Group by vertical + event_type + currency
         │  - Sum revenue, count orders, unique users
         ▼
PostgreSQL (daily_analytics table)
   ON CONFLICT DO UPDATE  ← idempotent, safe to re-run
```

**Key patterns:**
- Module-level DB connection singletons (reused across warm invocations)
- `ON CONFLICT DO UPDATE` for idempotency
- `past_due` guard for late timer executions

---

### 3. `csv_report_function` — Service Bus Queue Trigger
Triggered by a message on the `reports-queue`. Generates a monthly CSV report from PostgreSQL, uploads to Blob Storage, and logs metadata to MongoDB.

```
Service Bus Queue (reports-queue)
   { "vertical": "vehicles", "year": 2024, "month": 12 }
         │
         ▼  (ServiceBusTrigger)
csv_report_function
         │
         ├── Query PostgreSQL (monthly aggregation)
         ├── Generate CSV with metadata header + data + totals
         ├── Upload → Blob Storage: reports/2024/12/vehicles_report_2024_12.csv
         └── Log metadata → MongoDB (report_logs collection)
```

**Key patterns:**
- Dead-letter on invalid JSON (malformed messages don't retry forever)
- Hierarchical blob naming (`reports/YYYY/MM/vertical_report.csv`)
- Audit trail via MongoDB `report_logs` collection
- Totals summary row appended to every CSV

---

## Tech Stack

| Library | Version | Purpose |
|---|---|---|
| `azure-functions` | 1.19.0 | Azure Functions Python worker |
| `azure-storage-blob` | 12.19.1 | Blob Storage upload/download |
| `azure-servicebus` | 7.11.4 | Service Bus consumer |
| `Pillow` | 10.2.0 | Image processing & resizing |
| `pymongo` | 4.6.2 | MongoDB aggregation pipelines |
| `psycopg2-binary` | 2.9.9 | PostgreSQL queries & upserts |

---

## Project Structure

```
python-azure-functions/
├── host.json                              # Functions host config
├── local.settings.json.example           # Env vars template
├── requirements.txt
├── shared/
│   ├── blob_helper.py                    # Upload/download/list blobs
│   └── db.py                             # MongoDB + PostgreSQL singletons
├── image_resize_function/
│   ├── __init__.py                       # Blob trigger — resize pipeline
│   └── function.json                     # Binding: blobTrigger on uploads/*
├── analytics_aggregator_function/
│   ├── __init__.py                       # Timer trigger — MongoDB → PostgreSQL
│   └── function.json                     # Binding: timerTrigger 01:00 UTC daily
└── csv_report_function/
    ├── __init__.py                       # Service Bus trigger — CSV generation
    └── function.json                     # Binding: serviceBusTrigger on reports-queue
```

---

## Getting Started

```bash
# 1. Install Azure Functions Core Tools
npm install -g azure-functions-core-tools@4

# 2. Create virtual environment
python -m venv .venv && source .venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Copy env file and fill in your credentials
cp local.settings.json.example local.settings.json

# 5. Run locally
func start
```

---

## Environment Variables

| Variable | Description |
|---|---|
| `AZURE_STORAGE_CONNECTION_STRING` | Blob Storage connection string |
| `SOURCE_CONTAINER` | Input container for images (default: `uploads`) |
| `PROCESSED_CONTAINER` | Output container for resized images (default: `processed`) |
| `REPORTS_CONTAINER` | Container for CSV reports (default: `reports`) |
| `MONGODB_URI` | MongoDB Atlas connection string |
| `MONGODB_DB` | Database name (default: `analytics`) |
| `POSTGRES_DSN` | PostgreSQL connection DSN |
| `AZURE_SERVICE_BUS_CONNECTION_STRING` | Service Bus connection string |
| `SERVICE_BUS_REPORTS_QUEUE` | Queue name for report requests (default: `reports-queue`) |
