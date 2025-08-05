# 📊 Bitcoin Streaming Data Pipeline on Databricks

This project demonstrates a **Bitcoin streaming data pipeline** built on Databricks. The pipeline ingests, processes, and stores bitcoin price data from a producer into a multi-layer Delta Lake architecture.

---

## 📂 Catalog Overview
```
bitcoin_monitor
├── Tables
│ ├── gold_table
│ └── silver_table
└── Volumes
    └── data
        ├── bronze_layer
        └── raw_data
```
---

## 📌 Project Steps and Features

### 1️⃣ Data Producer

- A Python-based data producer continuously fetches bitcoin price data from the **`CoinGecko API`**.
- It writes JSON files to the **raw_data** directory in Databricks Volumes every 5 minutes.
- The JSON files contain:
  - `price`
  - `timestamp`

### 2️⃣ Bronze Layer Ingestion

- A streaming job reads data from **raw_data**.
- It loads data into the **bronze_layer** (Delta table) inside Databricks Volumes.
- The bronze table preserves the raw structure of the data, applying minimal schema casting and dropping unwanted fields (like `_rescued_data`).
  
### 3️⃣ Data Transformation using Delta Live Tables (DLT)

- A DLT pipeline is created with:
  - a streaming view called `bronze_view` as the source
  - a streaming DLT table `silver_table` as the target
- Transformations include:
  - casting `price` to DoubleType
  - casting `timestamp` to TimestampType
  - deduplication using DLT CDC (Change Data Capture) with keys on `timestamp`
- Ensures the data in silver is clean, typed, and ready for aggregation.

### 4️⃣ Aggregations for Gold Layer

- Another DLT table `gold_table` is created from `silver_table`.
- Window functions are applied to calculate:
  - **average price per 1-minute window**
  - **minimum and maximum price per 1-minute window**
- These results are stored as the gold layer.

---

## 🛠️ Technologies Used

- Apache Spark Structured Streaming ⚡
- Delta Lake 🦾
- Delta Live Tables (DLT) 🚀
- Databricks Auto Loader ⚙️
- Change Data Capture (CDC) 🔁
- Medallion Architecture 💎

---



## 📂 Folder Structure

- `raw_data` : stores JSON files directly from the producer
- `bronze_layer` : stores minimally processed data in Delta format
- `silver_table` : curated cleaned data
- `gold_table` : aggregated metrics for reporting

---


## 📌 Running the Pipeline

1. Deploy your producer to push JSON data every 5 minutes into the raw_data volume path.

2. Run the bronze notebook to ingest and land the raw data.

3. Start the DLT pipeline for silver and gold transformations.

4. Monitor pipeline progress on the Databricks DLT interface for data quality and lineage.

---

## 📌 Future Enhancements
- Dashboard visualization is intentionally excluded for now, but could be added in Power BI or Databricks SQL in the future.
- Combining the entire workflow into a single Databricks Job is also possible.

---

## 📬 Connect With Me

- 🔗 GitHub: [PJ9172](https://github.com/PJ9172)
- 💼 LinkedIn: [Prajwal-Jagtap](www.linkedin.com/in/prajwal-jagtap)