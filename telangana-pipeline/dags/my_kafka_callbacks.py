import logging


def check_kafka_message(message):
    if message.value():
        logging.info("Сигнал Kafka: partition=%s, offset=%s", message.partition(), message.offset())
        return True
    return False


def process_consumed_batch(message):
    # Данные записывает ClickHouse. Watcher только продвигает смещение группы Airflow.
    pass
