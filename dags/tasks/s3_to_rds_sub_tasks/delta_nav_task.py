import datetime as dt

import dateutil.relativedelta as du
import fsspec
import polars as pl
import tools
from airflow.sdk import task
from backfill_sources import select_backfill_sources
from aws.rds import db
from aws.s3 import polars_storage_options, storage_options


def clean_delta_nav_data(df: pl.DataFrame) -> pl.DataFrame:
    delta_nav_column_mapping = {
        "FromDate": "from_date",
        "ToDate": "to_date",
        "ClientAccountID": "client_account_id",
        "StartingValue": "starting_value",
        "EndingValue": "ending_value",
        "DepositsWithdrawals": "deposits_withdrawals",
        "Dividends": "dividends",
    }

    delta_nav_schema = {
        "from_date": pl.Date,
        "to_date": pl.Date,
        "client_account_id": pl.String,
        "starting_value": pl.Float64,
        "ending_value": pl.Float64,
        "deposits_withdrawals": pl.Float64,
        "dividends": pl.Float64,
    }

    return (
        df.filter(pl.col("ClientAccountID").ne("ClientAccountID"))
        .select(delta_nav_column_mapping.keys())
        .rename(delta_nav_column_mapping)
        .with_columns(
            pl.col("from_date", "to_date")
            .cast(pl.String)
            .str.strptime(pl.Date, "%Y%m%d"),
        )
        .filter(pl.col("from_date").eq(pl.col("to_date")))
        .cast(delta_nav_schema)
        .select(
            pl.col("to_date").alias("date"),
            "client_account_id",
            "starting_value",
            "ending_value",
            "deposits_withdrawals",
            "dividends",
        )
    )


@task(task_id="delta_nav_transform_and_load")
def delta_nav_transform_and_load_daily():
    yesterday = dt.date.today() - du.relativedelta(days=1)
    last_market_date = tools.get_last_market_date(reference_date=yesterday)

    # 1. Process raw delta_nav data
    source_pattern = (
        f"s3://ibkr-flex-query-files/daily-files/{last_market_date}/*/*-delta_nav.csv"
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
            df_clean = clean_delta_nav_data(df)
            if not df_clean.is_empty():
                dfs.append(df_clean)
        except Exception:
            continue

    if not dfs:
        return

    df = pl.concat(dfs)

    # 2. Create core table if not exists
    db.execute_sql_file("dags/sql/delta_nav_create.sql")

    # 3. Load into stage table
    stage_table = f"{last_market_date}_DELTA_NAV"
    db.stage_dataframe(df, stage_table)

    # 4. Merge into core table
    db.execute_sql_template_file(
        "dags/sql/delta_nav_merge.sql", params={"stage_table": stage_table}
    )

    # 5. Drop stage table
    db.execute(f'DROP TABLE "{stage_table}";')


@task(task_id="delta_nav_transform_and_load")
def delta_nav_transform_and_load_backfill(from_date: dt.date, to_date: dt.date):
    # 1. Process raw delta_nav data from all S3 sources
    fs = fsspec.filesystem("s3", **storage_options)

    backfill_files, daily_files, history_files = select_backfill_sources(
        fs, "delta_nav", from_date, to_date
    )

    source_files = (
        [(3, path) for path in sorted(backfill_files)]
        + [(2, path) for path in sorted(daily_files)]
        + [(1, path) for path in sorted(history_files)]
    )

    dfs = []
    for priority, file in source_files:
        try:
            df = pl.read_csv(
                f"s3://{file}",
                storage_options=polars_storage_options,
                infer_schema_length=10000,
            )
            df_clean = clean_delta_nav_data(df)
            df_filtered = df_clean.filter(pl.col("date").is_between(from_date, to_date))
            if not df_filtered.is_empty():
                dfs.append(
                    df_filtered.with_columns(pl.lit(priority).alias("_source_priority"))
                )
        except Exception:
            continue

    if not dfs:
        return

    df = (
        pl.concat(dfs)
        .sort("_source_priority", descending=True, maintain_order=True)
        .unique(subset=["date", "client_account_id"], keep="first", maintain_order=True)
        .drop("_source_priority")
    )

    if df.is_empty():
        return

    # 2. Create core table if not exists
    db.execute_sql_file("dags/sql/delta_nav_create.sql")

    # 3. Load into stage table
    stage_table = f"{from_date}_{to_date}_DELTA_NAV"
    db.stage_dataframe(df, stage_table)

    # 4. Merge into core table
    db.execute_sql_template_file(
        "dags/sql/delta_nav_merge.sql", params={"stage_table": stage_table}
    )

    # 5. Drop stage table
    db.execute(f'DROP TABLE "{stage_table}";')


@task(task_id="delta_nav_transform_and_load")
def delta_nav_transform_and_load_reload():
    # 1. Get all files in S3

    def get_file_list(source_pattern: str) -> list[str]:
        fs = fsspec.filesystem("s3", **storage_options)
        return fs.glob(source_pattern)

    history_pattern = "s3://ibkr-flex-query-files/history-files/*/*delta_nav*.csv"
    history_files = get_file_list(history_pattern)

    backfill_pattern = "s3://ibkr-flex-query-files/backfill-files/*/*/*delta_nav.csv"
    backfill_files = get_file_list(backfill_pattern)

    daily_pattern = "s3://ibkr-flex-query-files/daily-files/*/*/*delta_nav.csv"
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
        df_clean = clean_delta_nav_data(df)
        dfs.append(df_clean)

    df = pl.concat(dfs).unique()

    # 3. Create core table if not exists
    db.execute_sql_file("dags/sql/delta_nav_create.sql")

    # 4. Load into stage table
    stage_table = "RELOAD_DELTA_NAV"
    db.stage_dataframe(df, stage_table)

    # 5. Merge into core table
    db.execute_sql_template_file(
        "dags/sql/delta_nav_merge.sql", params={"stage_table": stage_table}
    )

    # 6. Drop stage table
    db.execute(f'DROP TABLE "{stage_table}";')
