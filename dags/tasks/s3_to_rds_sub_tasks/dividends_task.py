import datetime as dt

import dateutil.relativedelta as du
import fsspec
import polars as pl
import tools
from airflow.sdk import task
from aws.rds import db
from aws.s3 import polars_storage_options, storage_options


def clean_dividends_data(df: pl.DataFrame) -> pl.DataFrame:
    dividends_column_mapping = {
        "ReportDate": "report_date",
        "ClientAccountID": "client_account_id",
        "AssetClass": "asset_class",
        "SubCategory": "sub_category",
        "Description": "description",
        "CUSIP": "cusip",
        "ISIN": "isin",
        "Symbol": "symbol",
        "ActionID": "action_id",
        "ExDate": "ex_date",
        "PayDate": "pay_date",
        "Quantity": "quantity",
        "GrossRate": "gross_rate",
        "GrossAmount": "gross_amount",
        "Tax": "tax",
        "Fee": "fee",
        "NetAmount": "net_amount",
    }

    dividends_schema = {
        "report_date": pl.Date,
        "client_account_id": pl.String,
        "asset_class": pl.String,
        "sub_category": pl.String,
        "description": pl.String,
        "cusip": pl.String,
        "isin": pl.String,
        "symbol": pl.String,
        "action_id": pl.String,
        "ex_date": pl.Date,
        "pay_date": pl.Date,
        "quantity": pl.Float64,
        "gross_rate": pl.Float64,
        "gross_amount": pl.Float64,
        "tax": pl.Float64,
        "fee": pl.Float64,
        "net_amount": pl.Float64,
    }

    return (
        df.filter(pl.col("ClientAccountID").ne("ClientAccountID"))
        .select(dividends_column_mapping.keys())
        .rename(dividends_column_mapping)
        .with_columns(pl.col("report_date", "ex_date", "pay_date").cast(pl.String))
        .with_columns(pl.col("ex_date", "pay_date").replace({"": None}))
        .with_columns(
            pl.col("report_date", "ex_date", "pay_date").str.strptime(pl.Date, "%Y%m%d")
        )
        .filter(
            pl.col("ex_date").eq(pl.col("report_date"))
        )  # only keep dividend observations when they occur on the ex_date
        .cast(dividends_schema)
    )


@task(task_id="dividends_transform_and_load")
def dividends_transform_and_load_daily():
    yesterday = dt.date.today() - du.relativedelta(days=1)
    last_market_date = tools.get_last_market_date(reference_date=yesterday)

    # 1. Process raw dividends data
    source_pattern = (
        f"s3://ibkr-flex-query-files/daily-files/{last_market_date}/*/*-dividends.csv"
    )

    fs = fsspec.filesystem("s3", **storage_options)
    file_list = fs.glob(source_pattern)

    dfs = []
    for file in file_list:
        try:
            df = pl.read_csv(
                f"s3://{file}",
                storage_options=polars_storage_options,
                infer_schema_length=10000,
            )
            df_clean = clean_dividends_data(df)
            if not df_clean.is_empty():
                dfs.append(df_clean)
        except Exception:
            continue

    if not dfs:
        return

    df = pl.concat(dfs).unique(
        subset=["report_date", "client_account_id", "symbol", "action_id"]
    )

    # 2. Create core table if not exists
    db.execute_sql_file("dags/sql/dividends_create.sql")

    # 3. Load into stage table
    stage_table = f"{last_market_date}_DIVIDENDS"
    db.stage_dataframe(df, stage_table)

    # 4. Merge into core table
    db.execute_sql_template_file(
        "dags/sql/dividends_merge.sql", params={"stage_table": stage_table}
    )

    # 5. Drop stage table
    db.execute(f'DROP TABLE "{stage_table}";')


@task(task_id="dividends_transform_and_load")
def dividends_transform_and_load_backfill(from_date: dt.date, to_date: dt.date):
    # 1. Process raw dividends data from all S3 sources
    fs = fsspec.filesystem("s3", **storage_options)

    backfill_files = fs.glob(
        f"s3://ibkr-flex-query-files/backfill-files/{from_date}_{to_date}/*/*-dividends.csv"
    )
    history_files = fs.glob(
        "s3://ibkr-flex-query-files/history-files/*/*dividends*.csv"
    )
    daily_files = fs.glob("s3://ibkr-flex-query-files/daily-files/*/*/*dividends.csv")

    file_list = list(set(backfill_files + history_files + daily_files))

    dfs = []
    for file in file_list:
        try:
            df = pl.read_csv(
                f"s3://{file}",
                storage_options=polars_storage_options,
                infer_schema_length=10000,
            )
            df_clean = clean_dividends_data(df)
            df_filtered = df_clean.filter(
                pl.col("report_date").is_between(from_date, to_date)
            )
            if not df_filtered.is_empty():
                dfs.append(df_filtered)
        except Exception:
            continue

    if not dfs:
        return

    df = pl.concat(dfs).unique(
        subset=["report_date", "client_account_id", "symbol", "action_id"]
    )

    if df.is_empty():
        return

    # 2. Create core table if not exists
    db.execute_sql_file("dags/sql/dividends_create.sql")

    # 3. Load into stage table
    stage_table = f"{from_date}_{to_date}_DIVIDENDS"
    db.stage_dataframe(df, stage_table)

    # 4. Merge into core table
    db.execute_sql_template_file(
        "dags/sql/dividends_merge.sql", params={"stage_table": stage_table}
    )

    # 5. Drop stage table
    db.execute(f'DROP TABLE "{stage_table}";')


@task(task_id="dividends_transform_and_load")
def dividends_transform_and_load_reload():
    # 1. Get all files in S3

    def get_file_list(source_pattern: str) -> list[str]:
        fs = fsspec.filesystem("s3", **storage_options)
        return fs.glob(source_pattern)

    history_pattern = "s3://ibkr-flex-query-files/history-files/*/*dividends*.csv"
    history_files = get_file_list(history_pattern)

    backfill_pattern = "s3://ibkr-flex-query-files/backfill-files/*/*/*dividends.csv"
    backfill_files = get_file_list(backfill_pattern)

    daily_pattern = "s3://ibkr-flex-query-files/daily-files/*/*/*dividends.csv"
    daily_files = get_file_list(daily_pattern)

    file_list = history_files + backfill_files + daily_files

    # 2. Read, clean, and concatenate files
    dfs = []
    for file in file_list:
        df = pl.read_csv(
            f"s3://{file}",
            storage_options=polars_storage_options,
            infer_schema_length=10000,
        )
        df_clean = clean_dividends_data(df)
        dfs.append(df_clean)

    df = pl.concat(dfs).unique(
        subset=["report_date", "client_account_id", "symbol", "action_id"]
    )

    # 3. Create core table if not exists
    db.execute_sql_file("dags/sql/dividends_create.sql")

    # 4. Load into stage table
    stage_table = "RELOAD_DIVIDENDS"
    db.stage_dataframe(df, stage_table)

    # 5. Merge into core table
    db.execute_sql_template_file(
        "dags/sql/dividends_merge.sql", params={"stage_table": stage_table}
    )

    # 6. Drop stage table
    db.execute(f'DROP TABLE "{stage_table}";')
