# airflow-XPe: Data Engineering Pipeline (Stock Analysis & Financial Analytics)

[![Python](https://img.shields.io/badge/Python-3.10%2B-blue?logo=python&logoColor=white)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.x-017CEE?logo=apacheairflow&logoColor=white)](https://airflow.apache.org/)
[![Apache Spark](https://img.shields.io/badge/PySpark-3.x-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Pandas](https://img.shields.io/badge/Pandas-Financial%20ETL-150458?logo=pandas&logoColor=white)](https://pandas.pydata.org/)
[![Papermill](https://img.shields.io/badge/Orchestration-Papermill-F37626)](https://papermill.readthedocs.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)

Automated Data Engineering pipeline for ingesting, transforming, computing quantitative metrics, and running distributed financial time-series analytics (B3 & Global Equities: `PETR4.SA`, `VALE3.SA`, `ITUB4.SA`, `AAPL`, `MSFT`).

Implements the **Medallion Architecture (Bronze, Silver, Gold)** orchestrated via **Apache Airflow** (`stock_analysis_pipeline`) with the **Papermill Operator**, delivering structured datasets for executive dashboards and **AI Agents**.

---

## 🏗️ Pipeline Architecture (Medallion Architecture)

```mermaid
flowchart LR
    subgraph Sources["1. Market Sources"]
        Market["Financial Market APIs<br/>Daily Quotes (OHLCV)"]
    end

    subgraph Airflow["2. Orchestration (Apache Airflow - stock_analysis_pipeline)"]
        direction TB
        Task1["PapermillOperator<br/><b>ingest_bronze_stocks</b><br/>(capture.ipynb)"]
        Task2["PapermillOperator<br/><b>transform_silver_stocks</b><br/>(silver.ipynb)"]
        Task3["PapermillOperator<br/><b>aggregate_gold_spark</b><br/>(gold.ipynb)"]
        Task1 --> Task2 --> Task3
    end

    subgraph Layers["3. Storage & Modeling"]
        Bronze[("🥉 Bronze Layer<br/>Raw OHLCV Historical Data")]
        Silver[("🥈 Silver Layer<br/>Returns, Volatility, SMA 7 & 21")]
        Gold[("🥇 Gold Layer<br/>PySpark Aggregations & Financial KPIs")]
    end

    subgraph Consumption["4. Consumption Layer"]
        BI["Dashboards & KPIs"]
        Agents["AI Agents & LLMs"]
    end

    Market --> Task1
    Task1 --> Bronze
    Bronze --> Task2
    Task2 --> Silver
    Silver --> Task3
    Task3 --> Gold
    Gold --> BI
    Gold --> Agents
```

### Layer Breakdown
1. **Bronze (`capture.ipynb`):** Raw OHLCV market time-series ingestion, stored in partitioned format with full historical fidelity.
2. **Silver (`silver.ipynb`):** Null cleanup, chronological ordering, and quantitative feature engineering (`daily_return_pct`, `SMA 7`, `SMA 21`, `volatility_7d`).
3. **Gold (`gold.ipynb`):** Local **PySpark / SparkSession** aggregations, technical indicators, cumulative volumes, and price bands for decision support and AI agents.

---

## 📁 Repository Structure

```text
airflow-XPe/
├── dags/
│   └── stock_analysis_workflow.py    # DAG definition and PapermillOperators
├── notebooks/
│   ├── capture.ipynb                 # Financial quotes ingestion (Bronze)
│   ├── silver.ipynb                  # Enrichment & volatility/SMA features (Silver)
│   └── gold.ipynb                    # Distributed Spark aggregations (Gold)
├── data/
│   └── stocks/                       # Structured storage (Bronze, Silver, Gold)
├── airflow.cfg                       # Apache Airflow configuration
├── webserver_config.py               # UI and authentication settings
├── LICENSE                           # MIT License
└── README.md                         # Technical documentation
```

---

## 🚀 Running Locally

```bash
git clone https://github.com/marcos-data-engineer/airflow-XPe.git
cd airflow-XPe

python3 -m venv venv
source venv/bin/activate
pip install apache-airflow apache-airflow-providers-papermill pyspark pandas numpy requests jupyter

export AIRFLOW_HOME=$(pwd)
airflow standalone
```

Open `http://localhost:8080`, enable the **`stock_analysis_pipeline`** DAG, and trigger a run.

---

## 👤 Author

**Marcos Vasconcellos de Andrade** — *Data Engineer & Applied AI Architect*
- **Portfolio:** [marcos-data-engineer.github.io](https://marcos-data-engineer.github.io/dataengineer.github.io/)
- **LinkedIn:** [linkedin.com/in/marcos-data-engineer](https://www.linkedin.com/in/marcos-data-engineer)
