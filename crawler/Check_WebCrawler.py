import requests

url = ("https://plvr.land.moi.gov.tw/DownloadSeason""?season=105S1&type=zip&fileName=lvr_landcsv.zip")

response = requests.get(url, timeout=30)

print("HTTP Status:", response.status_code)
print("Content-Type:", response.headers.get("Content-Type"))
print("Content-Length:", len(response.content))
print("前 100 bytes:", response.content[:100])

import io
import zipfile

content = response.content

with zipfile.ZipFile(io.BytesIO(content)) as zf:
    print("ZIP integrity:", zf.testzip())
    print("Files:", zf.namelist())


""""""
    # -----------------------------------------
    # 14. Quarterly six-municipality aggregation 季度 x 六都
    # -----------------------------------------

    quarterly_six_city = (six_city_analysis
                          .groupby(["period", "municipality", "transaction_type"],as_index=False)
                          .agg(avg_unit_price=("單價元平方公尺","mean"),
                               transaction_count=("編號","count"))
                               .sort_values(["period", "municipality", "transaction_type"]))

    print("\n" + "=" * 70)
    print("Quarterly Six-Municipality Analysis")
    print("=" * 70)

    print(quarterly_six_city.head(20).to_string(index=False))
"""


housing_price_index.parquet
          │
          ▼
    Validate HPI
          │
          ├── Calculate 5-year CAGR
          │
          └── Calculate 10-year CAGR
                    │
                    ▼
              Build Scenarios
              ├── Conservative
              ├── Neutral
              └── Optimistic

residential_transactions_quarterly.parquet
          │
          ▼
    Validate Transactions
          │
          ▼
    Filter data_status = available
          │
          ▼
    Latest Quarter by Municipality
          and Transaction Type
          │
          ▼
    Calculate Current House Price
          │
          └──────────────┐
                         ▼
                Calculate Future
                   House Price
                         │
                         ▼
                Down Payment Target
                         │
                         ▼
                  Validate 36 Rows
                         │
                         ▼
                 Parquet + CSV


real-estate-hpi-cpi-pipeline/
│
├── crawler/
│   ├── WebCrawler_real_estate.py
│   ├── WebCrawler_hpi.py
│   └── WebCrawler_cpi.py
│
├── etf/
│   ├── crawler/
│   │   └── WebCrawler_etf.py
│   │
│   ├── analysis/
│   │   ├── etf_return.py
│   │   └── investment_model.py
│   │
│   └── processed/
│       └── etf_future_value.csv
│
├── processed/
│   ├── housing_price_index.parquet
│   ├── cpi.parquet
│   ├── residential_transactions_quarterly.parquet
│   └── down_pmt_target.csv
│
├── integration/
│   └── Calculate_Funding_Gap.py
│
├── config/
│   └── investment_config.py
│
├── main.py
└── upload_data_to_mysql.py