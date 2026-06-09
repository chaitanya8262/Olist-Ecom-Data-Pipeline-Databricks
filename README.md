# Olist E-Commerce End-to-End Data Pipeline using Databricks DLT

An end-to-end production-grade data engineering pipeline designed using the **Medallion Architecture** (Bronze -> Silver -> Gold). The project ingests raw Brazilian e-commerce data, applies robust data quality checks, resolves schema challenges, and exposes business-ready aggregated metrics for downstream analysis.

## 🛠️ Tech Stack & Tools
* **Platform:** Databricks Cloud Environment
* **Core Language:** PySpark (Python + Apache Spark)
* **Pipeline Framework:** Delta Live Tables (DLT)
* **Storage & Format:** AWS S3, Delta Lake Format
* **Architecture:** Medallion Architecture (Bronze, Silver, Gold)

---

## 📐 Architecture & Data Flow (DAG Lineage)

The pipeline is managed entirely through Databricks Delta Live Tables, creating a clear Directed Acyclic Graph (DAG) for lineage tracking and dependency management:

[AWS S3 Raw CSVs]
│
▼
[Bronze Layer: Raw Ingestion] (order_payments, order_reviews, orders, geolocation, etc.)
│
▼
[Silver Layer: master_orders] (Complex 8+ Table Left Joins - Full Recompute)
│
▼
[Silver Layer: master_orders_clean] (Data Quality Filtering & Null Imputation) -> [Incremental]
│
▼
[Gold Layer: daily_sales_performance] (Business-Ready Aggregated View)



## 🚀 Pipeline Layer Details

### 1. Bronze Layer (Raw Data Ingestion)
* Ingested raw e-commerce CSV datasets from **AWS S3** directly into Delta Lake.
* Preserved the raw schema without any modifications to serve as the immutable single source of truth.
* Enforced structural integrity using Delta constraints.

### 2. Silver Layer (Data Enrichment & Quality)
* **`master_orders`**: Developed a centralized master dataframe by performing optimized multi-table **Left Joins** across 8+ foundational tables (orders, payments, products, customers, translations, geolocation, etc.).
* **`master_orders_clean`**: 
  * Handled missing and null values using PySpark conditional logic (`when` / `otherwise`).
  * Rectified language localization challenges by mapping Brazilian Portuguese product category names to English translations using `category_translation`.
  * Cleansed transactional rows to ensure downstream analytical accuracy.

### 3. Gold Layer (Business Intelligence Read-Readiness)
* **`daily_sales_performance`**: Built an aggregated materialized view computing daily transactional statistics.
* Extracts critical business KPIs including **Total Revenue Generated** and **Total Orders Placed** per day, optimizing read-heavy BI reporting schedules.

---

## ⚡ Performance Optimizations

* **Incremental Processing**: As established in the DLT pipeline graph, while the initial ingest and heavy staging layer undergo a **Full Recompute** to guarantee source sync, the crucial validation stage (`master_orders_clean`) utilizes strict **Incremental Updates**.
* **Cost Efficiency**: By processing only the newly appended delta changes instead of executing full-table scans over the entire 119K record dataset, cluster computation runtimes and operational costs were significantly reduced.

---

## 📈 Key Learnings
* Setting up multi-stage data pipelines using Databricks Delta Live Tables (DLT).
* Managing structured data lineage, incremental processing, and full refreshes.
* Handling production data challenges like missing
