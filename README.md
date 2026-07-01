# End-to-End Incremental Data Pipeline for Sales Analytics

A production-style Azure Data Engineering project demonstrating an end-to-end incremental ETL pipeline using **Azure Data Factory, Azure Databricks, PySpark, Delta Lake, ADLS Gen2, Azure Synapse Analytics, and Power BI**.

The pipeline ingests high-volume sales data using **watermark-based Change Data Capture (CDC)**, processes it through a **Bronze → Silver → Gold Medallion Architecture**, and delivers analytics-ready datasets for business intelligence and reporting.

---

## Architecture

```
SQL Server
     │
     ▼
Azure Data Factory (ADF)
     │
     ▼
Azure Databricks (PySpark)
     │
     ▼
ADLS Gen2 (Delta Lake)
Bronze → Silver → Gold
     │
     ▼
Azure Synapse Analytics
     │
     ▼
Power BI
```

---

## Key Features

- Built a watermark-based incremental CDC pipeline using PySpark and Delta Lake.
- Implemented Medallion Architecture (Bronze → Silver → Gold) for scalable data processing.
- Orchestrated end-to-end workflows using Azure Data Factory.
- Secured pipeline credentials using Azure Key Vault.
- Optimized Spark jobs using broadcast joins, partition pruning, and skew handling.
- Published curated Gold datasets to Azure Synapse Analytics for Power BI reporting.
- Designed the project using production-style ETL and data engineering best practices.

---

## Tech Stack

| Category | Technologies |
|----------|--------------|
| Language | Python, SQL |
| Processing | PySpark |
| Compute | Azure Databricks |
| Storage | ADLS Gen2, Delta Lake |
| Orchestration | Azure Data Factory |
| Security | Azure Key Vault |
| Warehouse | Azure Synapse Analytics |
| Visualization | Power BI |
| Version Control | Git & GitHub |

---

## Project Structure

```
├── src/
│   ├── bronze/
│   ├── silver/
│   ├── gold/
│   └── utils/
├── adf/
├── sql/
├── config/
├── tests/
├── docs/
├── requirements.txt
└── README.md
```

---

## Resume Highlights

- Implemented a watermark-based CDC pipeline using PySpark on Azure Databricks, ingesting high-volume sales data into a Medallion Architecture (Bronze → Silver → Gold) stored as Delta tables on ADLS Gen2.
- Built an automated orchestration workflow using Azure Data Factory with Azure Key Vault for secure credential management and Delta-based watermark tracking.
- Optimized distributed Spark workloads using broadcast joins, partition pruning, and skew handling before publishing curated Gold datasets to Azure Synapse Analytics for Power BI dashboards.

---

## Future Enhancements

- CI/CD deployment using GitHub Actions
- Data quality validation framework
- Pipeline monitoring and alerting
- Unit and integration testing
- Infrastructure as Code using Terraform

---

## License

MIT License