from datetime import datetime

from airflow import DAG
from airflow.providers.apache.kafka.sensors.kafka import AwaitMessageSensor
from airflow.providers.apache.kafka.operators.consume import ConsumeFromTopicOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator

KAFKA_CONN_ID = "kafka_default"
TOPIC_NAME = "telangana_stream"


with DAG(
    dag_id="telangana_kafka_watcher_dag",
    start_date=datetime(2026, 10, 1),
    schedule_interval="@continuous",
    max_active_runs=1,
    catchup=False,
    tags=["lab8", "kafka", "deferrable"],
) as dag:
    wait_for_signal = AwaitMessageSensor(
        task_id="wait_for_signal",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="my_kafka_callbacks.check_kafka_message",
        commit_offset=False,
        poll_timeout=5,
        poll_interval=10,
    )

    consume_microbatch = ConsumeFromTopicOperator(
        task_id="consume_microbatch",
        kafka_config_id=KAFKA_CONN_ID,
        topics=[TOPIC_NAME],
        apply_function="my_kafka_callbacks.process_consumed_batch",
        commit_cadence="end_of_operator",
        max_messages=200000,
        max_batch_size=50000,
        poll_timeout=60,
    )

    trigger_etl_dag = TriggerDagRunOperator(
        task_id="trigger_incremental_etl_dag",
        trigger_dag_id="telangana_incremental_etl_dag",
        wait_for_completion=False,
        poke_interval=10,
        deferrable=True,
    )

    wait_for_signal >> consume_microbatch >> trigger_etl_dag
