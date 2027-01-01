import datetime as dt

from airflow.sdk import dag, get_current_context, task

from failure_summary import summarize_failures


@dag(
    dag_id="failure_summary",
    schedule="*/5 * * * *",
    start_date=dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": dt.timedelta(minutes=1)},
)
def failure_summary_dag():
    @task
    def summarize():
        summarize_failures(get_current_context()["dag_run"].start_date)

    summarize()


failure_summary_dag()
