# real-estate-internal-control
## Mortgage Credit Risk & Internal Control Analytics Platform

- 實價登錄買賣資料:外部爬蟲
- 五大銀行購屋貸款利率及金額:外部爬蟲
- 聯徵中心房貸授信統計:外部爬蟲
- CPI、失業率及家庭所得:外部爬蟲
- 房貸申請及核貸資料:Python 合成
- 授信法規與內控測試規則:官方法規蒐集+自行設計

### Data Pipeline & ETL Workflow

This project implements a reusable Python-based ETL pipeline to collect, clean, validate, and process mortgage statistics from the Joint Credit Information Center (JCIC) Open Data platform.

The pipeline retrieves three mortgage-related datasets:

- **Dataset 1-25:** Mortgage Credit by Collateral Location
- **Dataset 1-26:** Mortgage Credit by Financial Institution
- **Dataset 1-30:** New Mortgage Credit by Financial Institution

### ETL Process

The pipeline consists of four major stages: Extraction, Transformation, Validation, and Loading.

| Stage | Process | Function |
|---|---|---|
| Extract | Download official CSV files from JCIC | `download_csv()` |
| Extract | Detect CSV encoding and load source data | `read_csv_with_encoding()` |
| Transform | Clean and standardize column names | `clean_column_names()` |
| Transform | Standardize reporting year and month | `standardize_date_columns()` |
| Transform | Convert numeric fields and handle missing values | `clean_numeric_columns()` |
| Validate | Perform data quality checks, including empty datasets, duplicate columns, and duplicate records | `validate_data()` |
| Load | Export cleaned datasets into processed CSV files | `clean_csv()` |

### ETL Workflow

```text
JCIC Open Data Platform
          |
          v
     [EXTRACT]
          |
          v
 Download Official CSV Files
          |
          v
 Detect Encoding & Read CSV
          |
          v
    [TRANSFORM]
          |
          v
 Clean Column Names
          |
          v
 Standardize Reporting Period
          |
          v
 Convert Numeric Fields
          |
          v
     [VALIDATE]
          |
          v
 Perform Data Quality Checks
          |
          v
       [LOAD]
          |
          v
 Export Processed CSV Files
```

### Data Storage Structure

The pipeline separates source data from processed data to maintain data traceability and support reproducible ETL execution.

```text
data/
├── raw/
│   ├── jcic_mortgage_by_region_raw.csv
│   ├── jcic_mortgage_raw.csv
│   └── jcic_new_mortgage_by_institution_raw.csv
│
└── processed/
    ├── jcic_mortgage_by_region.csv
    ├── jcic_mortgage_by_institution.csv
    └── jcic_new_mortgage_by_institution.csv
│
└── src/
    ├── config.py
    ├── upload_data_to_mysql.py
    ├── tasks_WebCrawler_real_estate.py
    └── tasks.py

```

- **Raw Layer:** Stores original CSV files downloaded from the official JCIC data source without modifying the source content.
- **Processed Layer:** Stores cleaned and standardized datasets for downstream SQL analysis, data modeling, and dashboard development.

### Data Quality Checks

The pipeline performs basic data quality checks to improve data consistency and reliability:

- Validates that processed datasets are not empty.
- Checks for duplicate column names.
- Identifies fully empty rows.
- Reports duplicate records.
- Summarizes reporting periods when year and month fields are available.

### Technologies

- Python
- Pandas
- Requests
- Logging
- CSV Data Processing
- ETL Pipeline Design