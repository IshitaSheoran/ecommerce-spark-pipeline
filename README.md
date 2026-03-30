# E-Commerce Analytics Pipeline
### Apache Spark (Scala) | Batch Processing | Parquet Output

A production-style data engineering pipeline built with Apache Spark and Scala that processes 1M+ e-commerce transactions and generates business intelligence insights across customer behavior, product performance, and revenue trends.

---

## Architecture

```
Raw CSV (1,067,371 rows)
        │
        ▼
┌───────────────┐
│  DataLoader   │  → Reads CSV, infers schema, validates structure
└───────┬───────┘
        │
        ▼
┌───────────────┐
│  DataCleaner  │  → Removes nulls, cancellations, duplicates, invalid rows
└───────┬───────┘     Adds Revenue, Year, Month, Day columns
        │
        ├──────────────────────┬──────────────────────┐
        ▼                      ▼                      ▼
┌──────────────────┐  ┌─────────────────┐  ┌──────────────────┐
│CustomerAnalytics │  │ProductAnalytics │  │RevenueAnalytics  │
│                  │  │                 │  │                  │
│ - CLV Segments   │  │ - Top by Qty    │  │ - Daily Revenue  │
│ - Top Customers  │  │ - Top by Revenue│  │ - Monthly Trends │
│ - Repeat vs      │  │ - Slow Movers   │  │ - MoM Growth     │
│   One-time       │  │ - Rev Segments  │  │ - By Country     │
└──────────┬───────┘  └────────┬────────┘  └────────┬─────────┘
           │                   │                     │
           ▼                   ▼                     ▼
┌──────────────────────────────────────────────────────────────┐
│                     Parquet Output                           │
│  data/output/                                                │
│  ├── cleaned_data/     (partitioned by Year, Month)          │
│  ├── customer_metrics/ (partitioned by Country)              │
│  ├── product_metrics/                                        │
│  └── revenue_metrics/  (partitioned by Year, Month)          │
└──────────────────────────────────────────────────────────────┘
```

---

## Dataset

**Source:** [Online Retail II UCI — Kaggle](https://www.kaggle.com/datasets/mashlyn/online-retail-ii-uci)

| Attribute    | Details                                              |
|--------------|------------------------------------------------------|
| Rows         | 1,067,371 transactions                               |
| Date Range   | December 2009 — December 2011                        |
| Geography    | 40+ countries (92% United Kingdom)                  |
| Columns      | Invoice, StockCode, Description, Quantity, InvoiceDate, Price, Customer ID, Country |

---

## Data Cleaning

| Issue                        | Count    | % of Total | Action Taken              |
|------------------------------|----------|------------|---------------------------|
| Null Customer IDs            | 243,007  | 22.77%     | Removed (guest checkouts) |
| Negative/zero quantity rows  | 22,950   | 2.15%      | Removed                   |
| Duplicate records            | 34,335   | 3.22%      | Removed via dropDuplicates|
| Negative/zero price rows     | 5        | 0.00%      | Removed                   |
| **Records after cleaning**   | **779,425** | **73.02%** | —                      |

---

## Key Business Insights

### Customer Analytics
- **Top Customer** (ID: 18102) generated **£580,987** across 145 orders over 2 years
- **4,260 repeat customers** vs 1,631 one-time customers — strong retention ratio
- **CLV Segmentation:**

| Segment  | Customers | Revenue Threshold |
|----------|-----------|-------------------|
| Platinum | 15        | ≥ £10,000         |
| Gold     | 19        | ≥ £5,000          |
| Silver   | 226       | ≥ £1,000          |
| Bronze   | 5,631     | < £1,000          |

### Product Analytics
- **Top product by quantity:** WORLD WAR 2 GLIDERS (105,185 units sold)
- **Top product by revenue:** REGENCY CAKESTAND 3 TIER (£277,656)
- **199 slow-moving products** ordered only once
- **Product Revenue Segments:** 8 High Value, 11 Mid Value, 5,296 Low Value products

### Revenue Analytics
- **Best month:** November 2010 — **£1,166,460** (pre-Christmas peak)
- **Top 5 countries by revenue:**

| Country        | Revenue      |
|----------------|--------------|
| United Kingdom | £14,389,234  |
| EIRE           | £616,570     |
| Netherlands    | £554,038     |
| Germany        | £425,019     |
| France         | £348,768     |

- Clear **seasonal pattern** — revenue spikes every Q4 (Oct–Dec)
- January/February consistently show negative MoM growth (post-holiday dip)

---

## Project Structure

```
ecommerce-pipeline/
│
├── build.sbt                          # Spark dependencies, JVM flags
├── project/
│   └── build.properties               # SBT version
│
├── src/main/scala/pipeline/
│   ├── Main.scala                     # Entry point — orchestrates pipeline
│   ├── DataLoader.scala               # CSV ingestion, schema inference
│   ├── DataCleaner.scala              # Data quality + feature engineering
│   ├── CustomerAnalytics.scala        # CLV, segmentation, repeat analysis
│   ├── ProductAnalytics.scala         # Sales ranking, revenue segments
│   └── RevenueAnalytics.scala         # Daily/monthly trends, MoM growth
│
├── data/
│   ├── raw/                           # Source CSV (never modified)
│   └── output/                        # Parquet results (partitioned)
│       ├── cleaned_data/
│       ├── customer_metrics/
│       ├── product_metrics/
│       └── revenue_metrics/
│
└── README.md
```

---

## Tech Stack

| Tool              | Version  | Purpose                        |
|-------------------|----------|--------------------------------|
| Apache Spark      | 3.5.4    | Distributed data processing    |
| Scala             | 2.13.18  | Pipeline implementation        |
| SBT               | 1.12.6   | Build tool                     |
| Java              | 17.0.18  | JVM runtime                    |
| Parquet           | —        | Columnar output format         |
| Hadoop (winutils) | 3.3.5    | Local filesystem support       |

---

## Spark Concepts Demonstrated

| Concept              | Where Used                                              |
|----------------------|---------------------------------------------------------|
| DataFrame API        | All transformations across every module                 |
| Window Functions     | `rank()` for customer/product ranking                   |
| Window Functions     | `lag()` for month-over-month revenue growth             |
| Aggregations         | `groupBy`, `agg`, `sum`, `countDistinct`, `avg`         |
| Caching              | `cleanDF.cache()` to avoid recomputing across 3 modules |
| Partition Pruning    | Output partitioned by Year/Month for efficient reads    |
| Parquet Write        | Columnar storage with `overwrite` mode                  |
| Schema Inference     | Automatic type detection on CSV load                    |
| Null Handling        | `.isNull`, `.na.fill`, `.filter` for data quality       |

---

## How to Run

### Prerequisites
- Java 17 (Temurin recommended)
- Scala 2.13.18
- SBT 1.12.6
- Apache Spark 3.5.4
- Hadoop winutils 3.3.5 (Windows only)

### Setup Environment (Windows)
```powershell
$env:JAVA_HOME   = "C:\Program Files\Eclipse Adoptium\jdk-17.0.18.8-hotspot"
$env:PATH        = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;" + $env:PATH
```

### Run the Pipeline
```bash
sbt run
```

### Expected Output
```
-----------------------------LOADING DATA-----------------------------
Loading data from: data/raw/online_retail_II.csv
DataFrame Schema:
root
 |-- Invoice: string (nullable = true)
 |-- StockCode: string (nullable = true)
 |-- Description: string (nullable = true)
 |-- Quantity: integer (nullable = true)
 |-- InvoiceDate: timestamp (nullable = true)
 |-- Price: double (nullable = true)
 |-- Customer ID: double (nullable = true)
 |-- Country: string (nullable = true)
Number of records: 1,067,371
Sample data: ...

------------------------------CLEANING DATA---------------------------
Number of records before cleaning: 1,067,371
Number of records after cleaning:    779,425
Number of records removed:           287,946

------------------------------DATA QUALITY SUMMARY--------------------
Rows with null InvoiceNo: 0 (0.00%)
Rows with null CustomerID: 243007 (22.77%)
Cancelled orders: 0 (0.00%)
Rows with negative quantity: 22950 (2.15%)
Rows with negative price: 5 (0.00%)
Duplicate records: 34335 (3.22%)
Top 5 countries by revenue: ...
Sample of cleaned data: ...

------------------------------COMPUTING CUSTOMER METRICS--------------
Top 10 customers by revenue: ...
Number of repeated customers (2+ orders): 4260
Number of one-time customers (1 order): 1631
Customer segments distribution: ...

------------------------------COMPUTING PRODUCT METRICS---------------
Top 10 products by quantity: ...
Top 10 products by revenue: ...
Number of products ordered only once: 199
Product segments distribution: ...

------------------------------COMPUTING REVENUE METRICS---------------
Daily revenue metrics (first 5 days): ...
Monthly revenue metrics (first 5 months): ...
Monthly revenue growth: ...
Best performing month: ...

------------------------------WRITING RESULTS-------------------------
Pipeline execution completed successfully!
Results written to: data/output/
```

---

## Output Schema

### cleaned_data (partitioned by Year, Month)
```
Invoice, StockCode, Description, Quantity, InvoiceDate,
Price, CustomerID, Country, Revenue, Year, Month, Day
```

### customer_metrics (partitioned by Country)
```
CustomerID, Country, TotalOrders, TotalRevenue,
AvgOrderValue, FirstPurchaseDate, LastPurchaseDate,
Rank, CLVSegment
```

### product_metrics
```
StockCode, Description, TotalOrders, TotalRevenue,
TotalQuantity, AvgPrice, Rank, RevenueSegment
```

### revenue_metrics (partitioned by Year, Month)
```
Year, Month, Day, DailyRevenue, DailyOrders, DailyUniqueCustomers
```

---

## Author
Built as a portfolio project to demonstrate production-grade Spark/Scala data engineering skills including batch processing, data quality, analytical aggregations, window functions, and optimized Parquet output.