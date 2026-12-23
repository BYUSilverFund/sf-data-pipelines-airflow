import datetime as dt

import dateutil.relativedelta as du
from slack_notifier import slack_on_failure
from tasks.benchmark_tasks import (
    benchmark_etl_backfill,
    benchmark_etl_daily,
    benchmark_etl_reload,
)
from tasks.calendar_tasks import (
    calendar_etl_backfill,
    calendar_etl_daily,
    calendar_etl_reload,
)
from tasks.ibkr_to_s3_tasks import ibkr_to_s3_backfill, ibkr_to_s3_daily
from tasks.return_materialization_tasks import (
    return_materializations_backfill,
    return_materializations_daily,
    return_materializations_reload,
)
from tasks.risk_free_rate_tasks import (
    risk_free_rate_etl_backfill,
    risk_free_rate_etl_daily,
    risk_free_rate_etl_reload,
)
from tasks.s3_to_rds_tasks import s3_to_rds_backfill, s3_to_rds_daily, s3_to_rds_reload

from airflow.sdk import dag, get_current_context, task


# Default args applied to DAGs in this module. Sends Slack alerts on task failures.
default_args = {"on_failure_callback": slack_on_failure}


# Runs at 10am UTC every day. (this translates to 3am MST),
# we need to run this after 2 AM MST because that is when the historical data pipeline runs on the fulton.
# Barra data is uploaded to the fulton usually between 1 and 2 AM MST
@dag(schedule="0 10 * * *", max_active_tasks=1, default_args=default_args)
def dashboard_dag_daily():
    [
        [ibkr_to_s3_daily() >> s3_to_rds_daily(), calendar_etl_daily()]
        >> return_materializations_daily(),
        risk_free_rate_etl_daily(),
        benchmark_etl_daily(),
    ]


@dag(schedule=None, max_active_tasks=1, default_args=default_args)
def dashboard_dag_backfill():
    @task
    def get_dates() -> dict[str, dt.date | list[str] | None]:
        context = get_current_context()
        from_date = context["dag_run"].conf.get("from_date")
        to_date = context["dag_run"].conf.get("to_date")
        funds = context["dag_run"].conf.get("funds")

        min_start_date = dt.date.today() - du.relativedelta(years=1)
        min_start_date = min_start_date.replace(day=1) + du.relativedelta(months=1)

        max_end_date = dt.date.today() - du.relativedelta(days=1)

        if from_date is None and to_date is None:
            return {
                "from_date": min_start_date,
                "to_date": max_end_date,
                "funds": funds,
            }

        else:
            from_date = dt.datetime.strptime(from_date, "%Y-%m-%d").date()
            to_date = dt.datetime.strptime(to_date, "%Y-%m-%d").date()
            return {"from_date": from_date, "to_date": to_date, "funds": funds}

    dates = get_dates()
    from_date = dates["from_date"]
    to_date = dates["to_date"]
    funds = dates["funds"]

    [
        [
            ibkr_to_s3_backfill(from_date, to_date, funds)
            >> s3_to_rds_backfill(from_date, to_date),
            calendar_etl_backfill(from_date, to_date),
        ]
        >> return_materializations_backfill(from_date, to_date),
        risk_free_rate_etl_backfill(from_date, to_date),
        benchmark_etl_backfill(from_date, to_date),
    ]


@dag(schedule=None, default_args=default_args)
def dashboard_dag_reload():
    [
        [s3_to_rds_reload(), calendar_etl_reload()] >> return_materializations_reload(),
        risk_free_rate_etl_reload(),
        benchmark_etl_reload(),
    ]


dashboard_dag_daily()
dashboard_dag_backfill()
dashboard_dag_reload()
