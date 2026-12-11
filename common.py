import json
import os
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from confluent_kafka import Consumer, KafkaException, Producer
from pyiceberg.catalog import load_catalog

ROOT = Path(__file__).resolve().parent
SOURCE = ROOT / "vacancies.jsonl"
BROKER = "127.0.0.1:29092"


def now():
    return datetime.now(ZoneInfo("Europe/Moscow")).isoformat(timespec="milliseconds")


def log(message):
    print(f"{now()} {message}", flush=True)


def lakehouse():
    default = ROOT.parent / "vk_edu_lab6" / "lakehouse"
    return Path(os.environ.get("HW6_LAKEHOUSE", default)).expanduser().resolve()


def open_catalog():
    root = lakehouse()
    database = root / "catalog.sqlite"
    if not database.is_file():
        raise FileNotFoundError(f"Укажите каталог ДЗ № 6 через HW6_LAKEHOUSE: {database}")
    return load_catalog(
        "lake",
        type="sql",
        uri=f"sqlite:///{database}",
        warehouse=(root / "warehouse").as_uri(),
    )


def read_vacancies():
    with SOURCE.open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def kafka_producer():
    return Producer({
        "bootstrap.servers": BROKER,
        "enable.idempotence": True,
        "message.timeout.ms": 30_000,
    })


def send(producer, topic, row):
    errors = []

    def on_delivery(error, _message):
        if error is not None:
            errors.append(error)

    producer.produce(
        topic,
        key=str(row["vacancy_id"]),
        value=json.dumps(row, ensure_ascii=False).encode("utf-8"),
        on_delivery=on_delivery,
    )
    if producer.flush(30):
        raise TimeoutError(f"Kafka не подтвердила запись в {topic}")
    if errors:
        raise KafkaException(errors[0])


def consume(topic, group, handle):
    consumer = Consumer({
        "bootstrap.servers": BROKER,
        "group.id": group,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 10_000,
    })
    try:
        consumer.subscribe([topic])
        log(f"group={group} topic={topic} started")
        while True:
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            row = json.loads(message.value())
            log(f"{topic} read_offset={message.offset()} vacancy_id={row['vacancy_id']}")
            handle(row)
            committed = consumer.commit(message=message, asynchronous=False)[0]
            if committed.error is not None:
                raise KafkaException(committed.error)
            log(f"{topic} committed_offset={committed.offset} vacancy_id={row['vacancy_id']}")
    except KeyboardInterrupt:
        log(f"group={group} stopped")
    finally:
        consumer.close()
