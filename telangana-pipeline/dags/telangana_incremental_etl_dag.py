import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task, task_group
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.sensors.sql import SqlSensor
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

CLICKHOUSE_CONN_ID = "click_test"


def on_failure_alert(context):
    """Вызывается один раз, когда у таска исчерпаны все retries."""
    ti = context["task_instance"]
    logging.error(
        f"[ALERT] Task '{ti.task_id}' в DAG '{ti.dag_id}' "
        f"окончательно упал (run_id={context['run_id']})."
    )


default_args = {
    "owner": "airflow",
    "start_date": datetime(2026, 10, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "on_failure_callback": on_failure_alert,
    "sla": timedelta(minutes=15),
}

with DAG(
    dag_id="telangana_incremental_etl_dag",
    default_args=default_args,
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["clickhouse", "telangana", "lab8"],
) as dag:

    wait_for_new_raw_data = SqlSensor(
        task_id="wait_for_new_raw_data",
        conn_id=CLICKHOUSE_CONN_ID,
        sql="""
            SELECT count()
            FROM staging.telangana_raw
            WHERE record_inserted_at > greatest(
                    (SELECT max(raw_record_inserted_at) FROM storage.telangana_clean),
                    (SELECT max(raw_record_inserted_at) FROM staging.telangana_errors)
                )
        """,
        mode="reschedule",
        poke_interval=5,
        timeout=60,
        soft_fail=True,
        do_xcom_push=True,
    )

    @task_group(group_id="load_group")
    def load_group():
        get_max_raw_inserted_at = SQLExecuteQueryOperator(
            task_id="get_max_raw_inserted_at",
            conn_id=CLICKHOUSE_CONN_ID,
            sql="""
                SELECT toString(max(record_inserted_at)) AS max_raw_inserted_at,
                       count() AS expected_rows
                FROM staging.telangana_raw
                WHERE record_inserted_at > greatest(
                        (SELECT max(raw_record_inserted_at) FROM storage.telangana_clean),
                        (SELECT max(raw_record_inserted_at) FROM staging.telangana_errors)
                    )
            """,
            do_xcom_push=True,
        )

        @task(task_id="load_valid_data")
        def load_valid_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs["ti"]
            xcom_result = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")
            param2 = xcom_result[0][0]
            param1 = hook.get_first(
                "SELECT toString(max(raw_record_inserted_at)) FROM storage.telangana_clean"
            )[0]

            rows_before = hook.get_first("SELECT count() FROM storage.telangana_clean")[0]
            insert_sql = f"""
                INSERT INTO storage.telangana_clean
                (
                    district, mandal, event_time, rain_mm, temp_min_c, temp_max_c,
                    humidity_min_pct, humidity_max_pct, wind_min_kmph, wind_max_kmph,
                    raw_record_inserted_at
                )
                SELECT
                    district, mandal, event_time, rain_mm, temp_min_c, temp_max_c,
                    humidity_min_pct, humidity_max_pct, wind_min_kmph, wind_max_kmph,
                    '{param2}' AS raw_record_inserted_at
                FROM staging.telangana_valid_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)
            rows_after = hook.get_first("SELECT count() FROM storage.telangana_clean")[0]
            inserted_rows = rows_after - rows_before
            logging.info("Вставлено в storage.telangana_clean: %s", inserted_rows)
            return inserted_rows

        @task(task_id="load_error_data")
        def load_error_data(**kwargs) -> int:
            hook = ClickHouseHook(clickhouse_conn_id=CLICKHOUSE_CONN_ID)
            ti = kwargs["ti"]
            xcom_result = ti.xcom_pull(task_ids="load_group.get_max_raw_inserted_at")
            param2 = xcom_result[0][0]
            param1 = hook.get_first(
                "SELECT toString(max(raw_record_inserted_at)) FROM staging.telangana_errors"
            )[0]

            rows_before = hook.get_first("SELECT count() FROM staging.telangana_errors")[0]
            insert_sql = f"""
                INSERT INTO staging.telangana_errors
                (
                    district, mandal, event_time, rain_mm, temp_min_c, temp_max_c,
                    humidity_min_pct, humidity_max_pct, wind_min_kmph, wind_max_kmph,
                    _message_timestamp, _topic, _partition, _offset, _error, _raw_message,
                    raw_record_inserted_at, error_reason
                )
                SELECT
                    district, mandal, event_time, rain_mm, temp_min_c, temp_max_c,
                    humidity_min_pct, humidity_max_pct, wind_min_kmph, wind_max_kmph,
                    _message_timestamp, _topic, _partition, _offset, _error, _raw_message,
                    '{param2}' AS raw_record_inserted_at, error_reason
                FROM staging.telangana_errors_view(
                    inserted_at_start = '{param1}',
                    inserted_at_end = '{param2}'
                )
            """
            hook.run(insert_sql)
            rows_after = hook.get_first("SELECT count() FROM staging.telangana_errors")[0]
            inserted_errors = rows_after - rows_before
            logging.info("Вставлено в staging.telangana_errors: %s", inserted_errors)
            return inserted_errors

        valid = load_valid_data()
        errors = load_error_data()
        get_max_raw_inserted_at >> valid
        get_max_raw_inserted_at >> errors
        return {"valid": valid, "errors": errors, "max_raw_inserted_at": get_max_raw_inserted_at}

    @task(task_id="check_results")
    def get_check_results(valid_rows: int, error_rows: int, **kwargs) -> dict:
        window = kwargs["ti"].xcom_pull(task_ids="load_group.get_max_raw_inserted_at")
        expected = int(window[0][1])
        summary = {"inserted_rows": valid_rows, "inserted_errors": error_rows}
        logging.info("В окне raw: %s. Итог загрузки: %s", expected, summary)
        if valid_rows + error_rows != expected:
            raise ValueError(f"Нарушен баланс: {expected} != {valid_rows} + {error_rows}")
        return summary

    @task(task_id="notify")
    def do_notify(summary: dict):
        logging.info("Загрузка завершена: %s", summary)

    load_result = load_group()
    check_task = get_check_results(load_result["valid"], load_result["errors"])
    notify_task = do_notify(check_task)

    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["valid"] >> check_task >> notify_task
    wait_for_new_raw_data >> load_result["max_raw_inserted_at"] >> load_result["errors"] >> check_task >> notify_task
