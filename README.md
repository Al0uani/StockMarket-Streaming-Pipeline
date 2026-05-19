# 📈 stock-market-streaming-pipeline

A real-time Big Data pipeline that ingests live stock market data, processes it with Apache Spark Structured Streaming, stores it in HDFS, and visualizes it through a Power BI dashboard.

---

## 🏗️ Architecture

```
yfinance API
     │
     ▼
Kafka Producer (producer.py)
     │
     ├──► Topic: stocks_kpi  ──►┐
     └──► Topic: stocks_ohlc ──►┤
                                 ▼
                     Spark Structured Streaming
                       (spark_streaming.py)
                                 │
                         ┌───────┴────────┐
                         ▼                ▼
                  Parquet (KPI)     Parquet (OHLC)
                         │                │
                         └───────┬────────┘
                                 ▼
                               HDFS
                                 │
                                 ▼
                     converter.py / coverter_uploader.py
                                 │
                                 ▼
                          CSV files for Power BI
                                 │
                                 ▼
                        Dashboard.pbix (Power BI)
```

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| **Data Source** | `yfinance` (Yahoo Finance API) |
| **Message Broker** | Apache Kafka + Zookeeper |
| **Stream Processing** | Apache Spark 3.5 (Structured Streaming) |
| **Storage** | HDFS (Hadoop 3.2) + Parquet + CSV |
| **Visualization** | Microsoft Power BI |
| **Orchestration** | Docker Compose |

---

## 📦 Project Structure

```
stock-market-streaming-pipeline/
│
├── docker-compose.yml          # Spins up Kafka, Zookeeper, HDFS, and Spark
│
├── producer.py                 # Fetches stock data via yfinance and publishes to Kafka
├── spark_streaming.py          # Spark Structured Streaming consumer — writes Parquet to HDFS
│
├── converter.py                # Converts Parquet output to CSV for Power BI
├── coverter_uploader.py        # Converts Parquet to CSV AND uploads to HDFS
│
├── requirements.txt            # Python dependencies
│
├── powerbi_data/
│   ├── kpi_parquet/            # Parquet files — daily returns & KPIs
│   ├── ohlc_parquet/           # Parquet files — OHLC candlestick data
│   ├── stocks_kpi.csv          # Exported CSV for Power BI
│   └── stocks_ohlc.csv         # Exported CSV for Power BI
│
└── Dashboard.pbix              # Power BI dashboard file
```

---

## 📊 Data Streams

**`stocks_kpi` topic** — financial KPIs per ticker per day:
- `ticker`, `date`, `close`, `daily_return`, `cumulative_return`, `volume`, `timestamp`

**`stocks_ohlc` topic** — candlestick data per ticker per day:
- `ticker`, `date`, `open`, `high`, `low`, `close`, `volume`, `timestamp`

Tracked tickers: **AAPL · MSFT · GOOGL · AMZN · TSLA** (6-month rolling window, 1-day interval)

---

## 🚀 Getting Started

### Prerequisites

- Docker & Docker Compose
- Python 3.8+
- Power BI Desktop (for the dashboard)

### 1. Clone the repository

```bash
git clone https://github.com/<your-username>/stock-market-streaming-pipeline.git
cd stock-market-streaming-pipeline
```

### 2. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3. Start the infrastructure

```bash
docker-compose up -d
```

This brings up:
- **Zookeeper** on port `2181`
- **Kafka** on port `9092`
- **HDFS NameNode** (Web UI: `http://localhost:9870`)
- **Spark Master** (Web UI: `http://localhost:8080`) on port `7077`
- **Spark Worker**

### 4. Start Spark Streaming

Inside the `spark-master` container:

```bash
docker exec -it spark-master spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 \
  spark_streaming.py
```

### 5. Run the Kafka producer

```bash
python producer.py
```

The producer fetches data every **5 minutes** and publishes KPI and OHLC records to their respective Kafka topics.

### 6. Export data for Power BI

To convert Parquet output to CSV (local only):

```bash
python converter.py
```

To convert and also upload to HDFS:

```bash
python coverter_uploader.py
```

### 7. Open the dashboard

Open `Dashboard.pbix` in Power BI Desktop and point the data sources to `powerbi_data/stocks_kpi.csv` and `powerbi_data/stocks_ohlc.csv`.

---

## 🌐 Service URLs

| Service | URL |
|---|---|
| HDFS Web UI | http://localhost:9870 |
| Spark Web UI | http://localhost:8080 |
| Kafka Broker | localhost:9092 |

---

## ⚙️ Configuration

| Parameter | Default | Location |
|---|---|---|
| Kafka broker | `localhost:9092` | `producer.py`, `spark_streaming.py` |
| Producer interval | 300 seconds (5 min) | `producer.py` |
| Spark trigger interval | 30 seconds | `spark_streaming.py` |
| KPI output path | `/tmp/data/stocks_kpi` | `spark_streaming.py` |
| OHLC output path | `/tmp/data/stocks_ohlc` | `spark_streaming.py` |

---

## 📋 Requirements

```
pyspark
kafka-python
yfinance
pandas
pyarrow
hdfs
```

---
