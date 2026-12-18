"""
General-purpose Celery tasks. 管理此專案所有 Celery Tasks 的入口

WebCrawler Pipelines:
- Real Estate Historical Transaction ETL
- JCIC Mortgage Statistics ETL
"""
# 從 worker.py 匯入 Celery app 實例
# 所有 task 都要透過 @app 註冊, 才能被 Celery worker 識別
from datetime import datetime, timezone
from loguru import logger
from worker import app

# Import 2 WebCrawler ETL Pipelines
from WebCrawler_real_estate import run_real_estate_pipeline_etl
import WebCrawler_jcic_mortgage

# @app.task() 是 Celery 的裝飾器 (decorator)
# 有了這個裝飾器, 普通的 Python 函式就會變成「可派送的任務」
# 沒有裝飾的函式只能在本地呼叫, 無法透過 RabbitMQ 派送

# ============================================================
# Basic Celery Tasks
# ============================================================
@app.task(name="crawler.tasks.health_check")
def health_check():
    """確認 Celery Worker 可以正常執行任務。"""

    result = {
        "status": "success",
        "task": "health_check",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
    }
    # Loguru 使用 {} 作為格式化佔位符，並非標準 logging 的 %s
    logger.info("Celery health check: {result}", result=result)

    return result


@app.task(name="crawler.tasks.echo")
def echo(message: str):
    """測試 Celery 任務的參數傳遞與回傳值。"""
    # Loguru 使用 {} 作為格式化佔位符，並非標準 logging 的 %s
    logger.info("Received message: {message}", message=message)

    return {
        "status": "success",
        "message": message,
    }

# ============================================================
# Real Estate Historical Transaction ETL
# ============================================================

@app.task(name="crawler.tasks.run_real_estate_pipeline")
def run_real_estate_pipeline(
    start_year=105,
    start_quarter=1,
    end_year=None,
    end_quarter=None,
    sleep_seconds=1,
):
    """
    Celery Task：
    執行實價登錄歷史資料 ETL。

    Parameters
    ----------
    start_year : int
        起始民國年度，預設 105 年。

    start_quarter : int
        起始季度，預設第 1 季。

    end_year : int or None
        結束民國年度。

    end_quarter : int or None
        結束季度。

    sleep_seconds : int or float
        每次下載之間的間隔秒數。

    Returns
    -------
    dict
        ETL 執行結果。
    """

    logger.info(
        "Starting real estate pipeline: "
        "Period: {}Q{} to {}Q{}",
        start_year,
        start_quarter,
        end_year,
        end_quarter,
    )

    try:
        result = run_real_estate_pipeline_etl(
            start_year=start_year,
            start_quarter=start_quarter,
            end_year=end_year,
            end_quarter=end_quarter,
            sleep_seconds=sleep_seconds,
        )

        logger.info(
            "Real estate pipeline completed | "
            "Success: {}/{}",
            result["succeeded"],
            result["total"],
        )

        if result["failed"]:
            logger.warning(
                "Real estate failed quarters: {}",
                result["failed"],
            )

        return result

    except Exception:
        logger.exception("Real estate pipeline failed.")
        raise


# ============================================================
# JCIC Mortgage Statistics ETL
# ============================================================

@app.task(name="crawler.tasks.run_jcic_mortgage_pipeline")
def run_jcic_mortgage_pipeline(sleep_seconds=1):
    """
    Celery Task：
    執行 JCIC 房貸統計資料 ETL。

    爬取以下三份 JCIC 官方 CSV：

    1. 房貸擔保品所在地區別授信統計
    2. 房貸往來金融機構類別授信統計
    3. 金融機構類別新增授信統計

    Parameters
    ----------
    sleep_seconds : int or float
        每份資料下載之間的間隔秒數。

    Returns
    -------
    dict
        ETL 執行結果。
    """

    logger.info("Starting JCIC mortgage pipeline")

    try:
        # pylint: disable=no-member
        result = WebCrawler_jcic_mortgage.run_pipeline(
            sleep_seconds=sleep_seconds
        )
        # pylint: enable=no-member

        logger.info(
            "JCIC mortgage pipeline completed | "
            "Success: {}/{}",
            result["succeeded"],
            result["total"],
        )

        if result["failed"]:
            logger.warning(
                "JCIC mortgage failed datasets: {}",
                result["failed"],
            )

        return result

    except Exception:
        logger.exception("JCIC mortgage pipeline failed.")
        raise