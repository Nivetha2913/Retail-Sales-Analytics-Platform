# End-to-End Retail Sales Data Pipeline using Microsoft Fabric

## Project Overview

This project implements an end-to-end data engineering and analytics solution using Microsoft Fabric. The solution ingests multiple CSV files from a SharePoint folder into a Fabric Lakehouse using a metadata-driven Data Pipeline.

The pipeline dynamically processes files using Lookup, Filter, ForEach, Get Metadata, and Copy activities. Raw data is stored in the Bronze layer, transformed and cleansed in the Silver layer, and business-ready datasets are created in the Gold layer using PySpark notebooks following the Medallion Architecture.

The Gold layer serves multiple consumption channels:
- Power BI reports for business analytics and visualization.
- FastAPI services for application-based data access.
- GenAI capabilities that allow users to ask questions using natural language and retrieve insights from curated business data.

The solution is designed to be scalable, maintainable, and production-ready with dynamic ingestion, reusable transformations, and multiple data consumption options.

## Architecture
![Architecture](Architecture.png)

## Technologies Used

- Microsoft Fabric
- OneLake Lakehouse
- Data Pipeline
- SharePoint Online
- PySpark
- Delta Lake
- FastAPI
- Python
- GenAI
- PowerBI

## Pipeline Workflow

1. Read FileConfig.csv from SharePoint
2. Lookup configuration
3. Filter active files
4. ForEach file
5. Validate using Get Metadata
6. Copy to Bronze
7. Execute Silver notebook
8. Execute Gold notebook
9. Expose Gold tables through FastAPI
10. Query data using GenAI
11. Create PowerBI Report

## Data Consumption
The Gold layer provides curated datasets for downstream consumers.

### Power BI Reporting
Power BI connects to the Gold layer to create interactive dashboards and reports. Business users can analyze key metrics, trends, and KPIs using the transformed and aggregated data.

### API Consumption
FastAPI exposes Gold layer data through REST endpoints for application integration.

### GenAI Assistant
The GenAI layer enables users to ask business questions in natural language and retrieves insights from the Gold layer.

## Future Improvements
- Implement Power BI deployment pipelines for CI/CD.
- Add row-level security (RLS) for Power BI reports.
- Implement semantic models with reusable business measures.
- Incremental loading using watermarks
- Data quality framework
- Monitoring and alerts
- Schema drift handling

## Project Structure

```text
Retail-Sales-Pipeline/
│
├── README.md
├── Architecture.png
│
├── config/
│   └── FileConfig.csv
│
├── pipeline/
│   ├── Pipeline_Screenshot.png
│   ├── Lookup_Activity.png
│   ├── Filter_Activity.png
│   ├── ForEach_Activity.png
│   ├── Copy_Activity.png
│   └── Pipeline_Run.png
│
├── notebooks/
│   ├── Bronze_Load.py
│   ├── Silver_Transformation.py
│   ├── Gold_Transformation.py
│   └── Notebook_Screenshots/
│       ├── Silver_Execution.png
│       ├── Gold_Execution.png
│       ├── Silver_Data.png
│       ├── Gold_Data.png
│       ├── Audit_Log.png
│       └── Watermark.png
│
├── api/
│   ├── main.py
│   ├── requirements.txt
│   ├── API_Response.png
│   └── README.md
│
├── genai/
│   ├── prompt.py
│   ├── chatbot.py
│   └── GenAI_Response.png
│
├── powerbi/
│   ├── RetailSalesDashboard.pbix
│   ├── Dashboard.png
│   └── KPI_Report.png
│
├── sample_data/
│   ├── FileConfig.csv
│   ├── Customers.csv
│   ├── Products.csv
│   ├── Orders.csv
│   ├── OrderItems.csv
│   └── ExchangeRates.csv
│
├── output/
│   ├── Bronze/
│   ├── Silver/
│   └── Gold/
│
└── screenshots/
    ├── Bronze_Layer.png
    ├── Silver_Layer.png
    ├── Gold_Layer.png
    ├── Lakehouse.png
    ├── Pipeline_Monitoring.png
    └── End_to_End_Flow.png
```

## Screenshots

### 1. Fabric Pipeline Screenshot

![Pipeline](image.png)

![Lookup setting](image-1.png)

![Filter setting](image-2.png)

![Copy data Source setting](image-3.png)

![Copy data Target setting](image-4.png)

### 2. Lakehouse Screenshot

![Bronze Layer Tables](image-5.png)

![Silver & Gold Layer tables](image-6.png)

### 3.Audit & Watermark Table

![Audit Table](image-7.png)
![alt text](image-9.png)

![WaterMark Table](image-8.png)

### 4.Fabric Features

![Load to tables](image-10.png)
![LAkehouse Schemas](image-11.png)
![Lakehouse](image-12.png)
![Delta Versioning](image-15.png)
![Upsert Option in writing](image-17.png)

### 5.Silver Transformation

![Duplicates](image-13.png)
![Date Formats](image-14.png)
![Null Handling](image-16.png)

## Silver Layer Execution

The Silver layer notebook performs the following transformations:

- Incremental loading using watermark values.
- Data cleansing and standardization.
- Duplicate removal using Window functions.
- Date format standardization.
- Data type conversion.
- Null value handling.
- Delta MERGE (UPSERT).
- Watermark update.
- Audit logging.

## Silver Layer Transformation Notebook
[Silver](SilverLayerNotebook.py)

## Gold Layer Notebook
[Gold Layer](GoldLayerNotebook.py)

## PowerBI Report

![Report](image-18.png)
![Semantic Model](image-19.png)

## API

![API GET](image-20.png)
![Revenue](image-21.png)
![Revenue1](image-22.png)
![Question](image-23.png)
![Answer](image-24.png)

## API Notebooks
[main.py](main.py)         
[test_main.py](test_main.py)
[requirements.txt](requirements.txt)