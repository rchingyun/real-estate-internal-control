# 匯入必要套件
from pathlib import Path

import pandas as pd  # 用來處理資料表（DataFrame）
from loguru import logger  # 日誌工具，用來輸出 log 訊息
from sqlalchemy import URL, create_engine, text  # 建立資料庫連線的工具（SQLAlchemy）

try:
    from .config import (
        MYSQL_HOST,
        MYSQL_PORT,
        MYSQL_ACCOUNT,
        MYSQL_PASSWORD,
        MYSQL_DATABASE,)
    
except ImportError:
    from config import (
        MYSQL_HOST,
        MYSQL_PORT,
        MYSQL_ACCOUNT,
        MYSQL_PASSWORD,
        MYSQL_DATABASE,)

# 專案根目錄
PROJECT_DIR = Path(__file__).resolve().parents[2]

# 資料輸出位置一致
PROCESSED_DIR = PROJECT_DIR / "data" / "processed"

# 只列出已確認的資料檔案
DATASETS = {
    "housing_txn_qtr": PROCESSED_DIR / "residential_transactions_quarterly.csv",
    "jcic_mtg_region": PROCESSED_DIR / "jcic_mortgage_by_region.csv",
    "jcic_mtg_inst": PROCESSED_DIR / "jcic_mortgage_by_institution.csv",
    "jcic_new_mtg_inst": PROCESSED_DIR / "jcic_new_mortgage_by_institution.csv"
}

from config import (
    APP_ENV,
    INI_PATH,
    MYSQL_HOST,
    MYSQL_PORT,
    MYSQL_ACCOUNT,
    MYSQL_DATABASE,
)

logger.info(f"APP_ENV: {APP_ENV}")
logger.info(f"INI_PATH: {INI_PATH}")
logger.info(f"INI exists: {INI_PATH.exists()}")
logger.info(f"MYSQL_HOST: {MYSQL_HOST}")
logger.info(f"MYSQL_PORT: {MYSQL_PORT}")
logger.info(f"MYSQL_ACCOUNT: {MYSQL_ACCOUNT}")
logger.info(f"MYSQL_DATABASE: {MYSQL_DATABASE}")

def create_db_engine():
    """使用 crawler.config 的設定建立 MySQL 連線
    MYSQL_ACCOUNT：使用現有設定中的帳號名稱
    MYSQL_PASSWORD：沿用 config.py 從環境變數或 local.ini 取得的密碼
    MYSQL_HOST、MYSQL_PORT、MYSQL_DATABASE：由 config.py 管理。
    """
    url = URL.create(
        drivername="mysql+pymysql",
        username=MYSQL_ACCOUNT,
        password=MYSQL_PASSWORD,
        host=MYSQL_HOST,
        port=MYSQL_PORT,
        database=MYSQL_DATABASE,)

    return create_engine(
        url,
        pool_pre_ping=True,
        pool_recycle=3600,)

def upload_csv(engine, table_name: str, file_path: Path):

    # 1. 檢查 CSV 檔案是否存在
    if not file_path.exists():
        raise FileNotFoundError(f"CSV file not found: {file_path}")

    # 2. 讀取 CSV
    df = pd.read_csv(
        file_path,
        encoding="utf-8-sig")

    logger.info(f"CSV columns: {df.columns.tolist()}")

    # 3. 檢查資料是否為空
    if df.empty:
        raise ValueError(f"CSV file is empty: {file_path}")

    # 4. 檢查是否有重複欄位
    if df.columns.duplicated().any():
        raise ValueError(f"Duplicate columns found: {df.columns.tolist()}")

    # 5. 檢查住宅交易資料的必要欄位
    if table_name == "housing_txn_qtr":

        required_columns = [
            "period",
            "municipality",
            "transaction_type"]

        missing_columns = [
            col for col in required_columns
            if col not in df.columns]

        if missing_columns:
            raise ValueError(
                f"Missing required columns: {missing_columns}")

        # 6. 額外檢查住宅交易資料
        logger.info(df["transaction_type"].value_counts(dropna=False))

        logger.info(
            df[["period", "municipality", "transaction_type"]].head(10))

        logger.info(
            f"Missing transaction_type: "
            f"{df['transaction_type'].isna().sum()}")

    # 7. 寫入 MySQL
    df.to_sql(
        name=table_name,
        con=engine,
        if_exists="append",
        index=False,
        chunksize=500,
        method="multi")

    logger.success(f"Uploaded {len(df)} rows to {table_name}")


def main():
    engine = create_db_engine()

    try:
        # 先確認資料庫可以連線
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))

        logger.success("MySQL connection successful")

        # 逐一匯入資料表
        for table_name, file_path in DATASETS.items():
            upload_csv(engine, table_name, file_path)

    except Exception:
        logger.exception("MySQL data upload failed")
        raise

    finally:
        engine.dispose()  # 釋放資料庫連線資源


if __name__ == "__main__":
    main()
