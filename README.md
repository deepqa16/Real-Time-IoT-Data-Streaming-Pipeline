# Real-Time-IoT-Data-Streaming-Pipeline
KAFKASPARKSTREAM_USING_DUCKDB/
├── README.md
├── checkpoint/
├── data/
├── database/
├── kafka_utils/
├── notebooks/
└── utils/

# Real-Time IoT Data Streaming Pipeline

## Project Overview

This project implements a real-time data engineering pipeline using Apache Kafka, PySpark Structured Streaming, Parquet, and DuckDB.

The project follows the Medallion Architecture (Bronze, Silver, and Gold) to process IoT device events from raw streaming data into business-ready data for analytics.

## Technologies Used

| Technology | Purpose |
|---|---|
| Apache Kafka | Real-time message streaming |
| PySpark | Distributed data processing |
| Spark Structured Streaming | Continuous data ingestion |
| DuckDB | SQL analytics and data storage |
| Parquet | Columnar data storage |
| Docker | Kafka container management |
| Python | Pipeline development |
| VS Code | Development environment |

## Project Architecture

```text
         IoT Device Events
                 |
                 v
          Kafka Producer
                 |
                 v
           Apache Kafka
                 |
                 v
     PySpark Structured Streaming
                 |
                 v
          StreamLandings
          (Raw Parquet)
                 |
                 v
           Bronze Layer
                 |
                 v
           Silver Layer
                 |
                 v
            Gold Layer
                 |
                 v
          DuckDB Database
                 |
                 v
            SQL Analytics
```

## Project Structure

```text
KAFKASPARKSTREAM_USING_DUCKDB/
│
├── checkpoint/
│   └── kafka_stream_datewise/
│       ├── commits/
│       ├── offsets/
│       └── sources/
│
├── data/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── StreamLandings/
│       ├── processing_date=2026-12-22/
│       └── _spark_metadata/
│
├── database/
│
├── kafka_utils/
│
├── notebooks/
│   └── config/
│
├── utils/
│
└── README.md
```

## Pipeline Layers

### 1. Kafka Producer

Publishes IoT device events to Kafka topics.

Example event information:

- Customer ID
- Event ID
- Event timestamp
- Device ID
- Temperature
- Device status

### 2. StreamLandings

PySpark Structured Streaming consumes messages from Kafka and stores raw data in Parquet format.

Data is partitioned by processing date.

Example:

```text
data/StreamLandings/processing_date=2026-12-22/
```

### 3. Bronze Layer

Stores raw device event data in Parquet format.

Responsibilities:

- Read landing data.
- Preserve source information.
- Organize raw data for further processing.

### 4. Silver Layer

Cleans and transforms the Bronze layer data.

Responsibilities:

- Handle null values.
- Validate data.
- Apply appropriate data types.
- Flatten nested device information.
- Remove unwanted duplicate records where appropriate.

### 5. Gold Layer

Stores business-ready data for analytics and reporting.

Responsibilities:

- Prepare device-level information.
- Analyze temperature readings.
- Identify device errors.
- Generate business-level aggregations.

### 6. DuckDB Layer

Stores the final processed data in DuckDB for SQL-based analytics.

DuckDB allows us to query device events using standard SQL.

## Final Output Schema

| Column | Data Type |
|---|---|
| customerId | VARCHAR |
| eventId | VARCHAR |
| eventOffset | BIGINT |
| eventPublisher | VARCHAR |
| eventTime | VARCHAR |
| deviceId | VARCHAR |
| measure | VARCHAR |
| status | VARCHAR |
| temperature | BIGINT |

## Sample Final Output

| customerId | eventOffset | deviceId | measure | status | temperature |
|---|---:|---|---|---|---:|
| CI00117 | 10001 | D005 | C | ERROR | 12 |
| CI00117 | 10001 | D003 | C | SUCCESS | 2 |

Both records belong to the same event but represent different devices.

## Checkpointing

Spark Structured Streaming uses checkpointing to track streaming progress.

```text
checkpoint/kafka_stream_datewise/
```

- `offsets/` – Tracks Kafka offsets.
- `commits/` – Tracks completed micro-batches.
- `sources/` – Stores source-specific information.

Checkpointing helps the streaming application recover its progress after a restart.

## How to Run the Project

1. Start Docker Desktop.
2. Start the Kafka broker.
3. Publish device events using the Kafka producer.
4. Open the project in VS Code.
5. Start the PySpark Structured Streaming consumer.
6. Verify the Parquet files in StreamLandings.
7. Run the Bronze layer.
8. Run the Silver layer.
9. Run the Gold layer.
10. Load the final data into DuckDB.

## Example SQL Queries

### Display all device events

```sql
SELECT *
FROM device_events;
```

### Find devices with errors

```sql
SELECT *
FROM device_events
WHERE status = 'ERROR';
```

### Calculate average temperature by device

```sql
SELECT
    deviceId,
    AVG(temperature) AS avg_temperature
FROM device_events
GROUP BY deviceId;
```

### Count events by status

```sql
SELECT
    status,
    COUNT(*) AS total_records
FROM device_events
GROUP BY status;
```

Note: Replace `device_events` with the actual DuckDB table name.

## Key Features

- Real-time Kafka data ingestion.
- PySpark Structured Streaming.
- Date-based Parquet partitioning.
- Medallion Architecture.
- Spark checkpointing.
- Data transformation and validation.
- DuckDB SQL analytics.
- Modular project structure.

## Business Use Cases

- IoT device monitoring.
- Temperature monitoring.
- Device failure detection.
- Customer-level event analysis.
- Real-time operational analytics.

## Project Learning Outcomes

- Kafka producer and consumer integration.
- Spark Structured Streaming.
- Parquet file management.
- Medallion Architecture implementation.
- DuckDB integration.
- Data engineering pipeline development.
