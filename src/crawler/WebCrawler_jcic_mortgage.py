"""
JCIC Mortgage Statistics ETL Pipeline

This pipeline downloads three official JCIC CSV datasets
and transforms them into cleaned and processed datasets.

Datasets:
1-25: Mortgage Credit by Collateral Location
(1-25 房貸擔保品所在地區別下的授信金額及利率統計表)jcic_mtg_region
1-26: Mortgage Credit by Financial Institution
(1-26 房貸往來金融機構類別下的授信金額及利率統計表)jcic_mtg_inst
1-30: New Mortgage Credit by Financial Institution
(1-30 房貸往來金融機構類別下的新增授信金額及利率統計表)jcic_new_mtg_inst

Expected Outputs:

Raw Data:
- jcic_mortgage_by_region_raw.csv
- jcic_mortgage_by_institution_raw.csv
- jcic_new_mortgage_by_institution_raw.csv

Processed Data:
- jcic_mortgage_by_region.csv
- jcic_mortgage_by_institution.csv
- jcic_new_mortgage_by_institution.csv
"""

import requests
import pandas as pd
import logging
import re

from pathlib import Path
from datetime import datetime


# ==================================================
# 1. Logging configuration
# ==================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s")


# ==================================================
# 2. Project paths
# ==================================================
# real-estate-internal-control/src/crawler/WebCrawler_jcic_mortgage.py
# real-estate-internal-control/data/raw
# real-estate-internal-control/data/processed
BASE_DIR = Path(__file__).resolve().parents[2]

RAW_DIR = BASE_DIR / "data" / "raw"
PROCESSED_DIR = BASE_DIR / "data" / "processed"

RAW_DIR.mkdir(parents=True, exist_ok=True)
PROCESSED_DIR.mkdir(parents=True, exist_ok=True)


# ==================================================
# 3. HTTP headers
# ==================================================

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 "
        "(Windows NT 10.0; Win64; x64) "
        "AppleWebKit/537.36 "
        "(KHTML, like Gecko) "
        "Chrome/120.0.0.0 Safari/537.36"
    )
}


# ==================================================
# 4. Dataset configurations
# ==================================================

DATASETS = {

    # 1-25: Mortgage Credit by Collateral Location
    "mortgage_by_region": {

        "url": (
            "https://www.jcic.org.tw/main_ch/"
            "fileRename/fileRename.aspx"
            "?fid=723&kid=4&uid=213"
        ),

        "raw_filename": "jcic_mortgage_by_region_raw.csv",

        "processed_filename": "jcic_mortgage_by_region.csv",

        "description": "1-25 Mortgage Credit by Collateral Location"
    },


    # 1-26: Mortgage Credit by Financial Institution
    "mortgage_by_institution": {

        "url": (
            "https://www.jcic.org.tw/main_ch/"
            "fileRename/fileRename.aspx"
            "?fid=725&kid=4&uid=213"
        ),

        "raw_filename": "jcic_mortgage_by_institution_raw.csv",

        "processed_filename": "jcic_mortgage_by_institution.csv",

        "description": "1-26 Mortgage Credit by Financial Institution"
    },


    # 1-30: New Mortgage Credit by Financial Institution
    "new_mortgage_by_institution": {

        "url": (
            "https://www.jcic.org.tw/main_ch/"
            "fileRename/fileRename.aspx"
            "?fid=733&kid=4&uid=213"
        ),

        "raw_filename": "jcic_new_mortgage_by_institution_raw.csv",

        "processed_filename": "jcic_new_mortgage_by_institution.csv",

        "description": "1-30 New Mortgage Credit by Financial Institution"
    }
}


# ==================================================
# 5. Download official CSV
# ==================================================

def download_csv(url, output_path):

    logging.info("Downloading: %s", url)

    response = requests.get(
        url,
        headers=HEADERS,
        timeout=60
    )

    response.raise_for_status()

    content = response.content

    if not content:
        raise ValueError("Downloaded file is empty.")

    # Check whether the server returned HTML
    if content.lstrip().lower().startswith(
        (b"<!doctype html", b"<html")
    ):
        raise ValueError("The server returned HTML instead of a CSV file.")

    output_path.write_bytes(content)

    logging.info("Raw data saved: %s", output_path)

    logging.info("Downloaded file size: %d bytes", len(content))

    return content


# ==================================================
# 6. Read CSV with encoding detection
# ==================================================

def read_csv_with_encoding(file_path):

    encodings = [
        "utf-8-sig",
        "utf-8",
        "cp950",
        "big5"
    ]

    last_error = None

    for encoding in encodings:

        try:

            df = pd.read_csv(
                file_path,
                encoding=encoding,
                sep=None,
                engine="python"
            )

            logging.info("Successfully decoded using: %s", encoding)

            return df

        except (
            UnicodeDecodeError,
            pd.errors.ParserError) as error:

            last_error = error

    raise ValueError(f"Unable to read CSV: {last_error}")


# ==================================================
# 7. Clean column names
# ==================================================

def clean_column_names(df):

    df.columns = (
        df.columns
        .astype(str)
        .str.strip()
        .str.replace("\ufeff", "", regex=False)
    )

    return df


# ==================================================
# 8. Standardize date columns
# ==================================================

def standardize_date_columns(df):

    column_mapping = {}

    for column in df.columns:

        normalized = re.sub(
            r"\s+",
            "",
            str(column)
        )

        if normalized in ["年", "年度", "統計年"]:

            column_mapping[column] = "year"

        elif normalized in ["月", "月份", "統計月"]:

            column_mapping[column] = "month"

    df = df.rename(columns=column_mapping)

    if "year" in df.columns and "month" in df.columns:

        year = pd.to_numeric(
            df["year"].astype(str).str.strip(),
            errors="coerce"
        )

        month = pd.to_numeric(
            df["month"].astype(str).str.strip(),
            errors="coerce"
        )

        # Convert ROC year to Gregorian year
        year = year.apply(
            lambda x: x + 1911
            if pd.notna(x) and 1 <= x < 1911
            else x
        )

        valid_date = (
            year.notna()
            & month.notna()
            & month.between(1, 12)
        )

        df["report_month"] = pd.NA

        df.loc[valid_date, "report_month"] = (
            year[valid_date].astype(int).astype(str)
            + "-"
            + month[valid_date].astype(int).astype(str).str.zfill(2)
        )

    return df


# ==================================================
# 9. Clean numeric columns
# ==================================================

def clean_numeric_columns(df):

    for column in df.columns:

        if column in [
            "year",
            "month",
            "report_month"
        ]:
            continue

        series = df[column].astype("string").str.strip()

        cleaned = (
            series
            .str.replace(",", "", regex=False)
            .str.replace("%", "", regex=False)
            .str.replace("－", "-", regex=False)
            .str.replace("—", "", regex=False)
        )

        # Treat standalone dashes as missing values
        cleaned = cleaned.replace(
            ["-", "", "nan", "None"],
            pd.NA)

        numeric = pd.to_numeric(
            cleaned,
            errors="coerce")

        non_empty = series.notna() & series.ne("")

        if non_empty.any():

            numeric_ratio = (
                numeric.notna() & non_empty).sum() / non_empty.sum()

            # Convert only when most non-empty values are numeric
            if numeric_ratio >= 0.8:

                df[column] = numeric

    return df


# ==================================================
# 10. Data quality checks
# ==================================================

def validate_data(df, dataset_name):

    if df.empty:

        raise ValueError(
            f"{dataset_name}: Processed dataset is empty.")

    if df.columns.duplicated().any():

        raise ValueError(
            f"{dataset_name}: Duplicate column names detected.")

    empty_rows = df.isnull().all(axis=1).sum()

    if empty_rows > 0:

        logging.warning("Fully empty rows detected: %d", empty_rows)

    duplicate_rows = df.duplicated().sum()

    logging.info("Data quality summary")
    logging.info("---------------------")

    logging.info("Dataset: %s", dataset_name)

    logging.info("Rows: %d", len(df))

    logging.info("Columns: %d", len(df.columns))

    logging.info("Duplicate rows: %d", duplicate_rows)

    if "report_month" in df.columns:

        logging.info(
            "Reporting period: %s to %s",
            df['report_month'].min(),
            df['report_month'].max())


# ==================================================
# 11. Data transformation pipeline
# ==================================================

def clean_csv(raw_path, processed_path, dataset_name):

    logging.info("Cleaning dataset: %s", dataset_name)

    df = read_csv_with_encoding(raw_path)

    df = clean_column_names(df)

    df = standardize_date_columns(df)

    df = clean_numeric_columns(df)

    # Add ETL metadata
    df["etl_loaded_at"] = datetime.now().isoformat(
        timespec="seconds")

    validate_data(df, dataset_name)

    df.to_csv(
        processed_path,
        index=False,
        encoding="utf-8-sig")

    logging.info("Processed data saved: %s", processed_path)

    return df


# ==================================================
# 12. Run one dataset
# ==================================================

def run_crawler(dataset_key):

    config = DATASETS[dataset_key]

    raw_path = RAW_DIR / config["raw_filename"]

    processed_path = (PROCESSED_DIR / config["processed_filename"])

    logging.info("=" * 60)

    logging.info("Starting: %s", config["description"])

    logging.info("=" * 60)

    # Step 1: Extract
    download_csv(config["url"], raw_path)

    # Step 2: Transform and Load to processed CSV
    df = clean_csv(
        raw_path,
        processed_path,
        dataset_key)

    logging.info("Completed successfully: %s", dataset_key)

    return df


# ==================================================
# 13. Main execution
# ==================================================

def main():

    successful_datasets = []

    failed_datasets = []

    for dataset_key in DATASETS:

        try:

            run_crawler(dataset_key)

            successful_datasets.append(dataset_key)

        except Exception:  # pylint: disable=broad-exception-caught

            logging.exception("Crawler failed: %s", dataset_key)

            failed_datasets.append(dataset_key)

    # Final execution summary
    logging.info("=" * 60)

    logging.info("JCIC ETL PIPELINE SUMMARY")

    logging.info("=" * 60)
    
    # 記錄成功與失敗的資料集
    logging.info("Successful datasets: %d", len(successful_datasets))

    for dataset in successful_datasets:

        logging.info("SUCCESS: %s", dataset)

    logging.info("Failed datasets: %d", len(failed_datasets))

    for dataset in failed_datasets:

        logging.error("FAILED: %s", dataset)

    if failed_datasets:  # 如果有資料集失敗，則觸發 RuntimeError

        raise RuntimeError(
            "Some JCIC datasets failed. "
            "Please check the execution logs.")

    logging.info("All JCIC ETL tasks completed successfully.")


# ==================================================
# 14. Entry point
# ==================================================

if __name__ == "__main__":

    main()
