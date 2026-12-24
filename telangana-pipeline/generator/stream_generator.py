#!/usr/bin/env python3
import argparse
import csv
import json
import subprocess
import time
from datetime import datetime
from pathlib import Path


CSV_FILE = Path(__file__).resolve().parent.parent / "data" / "Telangana_combined_weather_data.csv"

HEADERS = [
    "District", "Mandal", "Date", "Rain (mm)",
    "Min Temp (°C)", "Max Temp (°C)",
    "Min Humidity (%)", "Max Humidity (%)",
    "Min Wind Speed (Kmph)", "Max Wind Speed (Kmph)"
]

FIELDS = [
    "district", "mandal", "event_time", "rain_mm",
    "temp_min_c", "temp_max_c", "humidity_min_pct", "humidity_max_pct",
    "wind_min_kmph", "wind_max_kmph"
]

parser = argparse.ArgumentParser()
parser.add_argument("--topic", default="telangana_stream")
parser.add_argument("--batch-size", type=int, default=500)
parser.add_argument("--delay", type=float, default=0.9)
parser.add_argument("--inject", action="store_true")
parser.add_argument("--send", action="store_true")
args = parser.parse_args()

if args.batch_size < 1 or args.delay < 0:
    parser.error("Размер пакета должен быть положительным, задержка — неотрицательной")

cmd = [
    "docker", "exec", "-i", "kafka-kraft-single",
    "/opt/kafka/bin/kafka-console-producer.sh",
    "--bootstrap-server", "kafka:9092",
    "--topic", args.topic,
    "--producer-property", "partitioner.class=org.apache.kafka.clients.producer.RoundRobinPartitioner"
]

with open(CSV_FILE, encoding="utf-8-sig", newline="") as file:
    reader = csv.reader(file)
    if next(reader, None) != HEADERS:
        raise SystemExit("Проверьте заголовок CSV")

    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, text=True, encoding="utf-8") if args.send else None
    total = 0
    try:
        for i, row in enumerate(reader, start=1):
            if len(row) != len(FIELDS):
                raise ValueError(f"Неверное число полей в записи {i}")
            record = dict(zip(FIELDS, row))
            if args.inject and i % 25 == 0:
                message = '{"broken_json_payload": 12345'
            else:
                try:
                    date = datetime.strptime(record["event_time"], "%d-%b-%y")
                    record["event_time"] = date.strftime("%Y-%m-%d 00:00:00")
                except ValueError:
                    pass  # Неверную дату проверит представление ошибок.
                if args.inject and i % 10 == 0:
                    record["rain_mm"] = "-1.0"
                message = json.dumps(record, ensure_ascii=False)

            if proc:
                proc.stdin.write(message + "\n")
                if i % args.batch_size == 0:
                    proc.stdin.flush()
                    time.sleep(args.delay)
            else:
                print(message)
            total = i
    finally:
        if proc:
            try:
                proc.stdin.close()
            finally:
                proc.wait()

    if proc:
        if proc.returncode:
            raise SystemExit(f"Код завершения Producer: {proc.returncode}")
        print(f"Передано в Producer: {total}")
