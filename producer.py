import argparse
import json
from pathlib import Path

from common import SOURCE, kafka_producer, lakehouse, log, now, open_catalog, read_vacancies, send


def prepare():
    root = lakehouse()
    catalog = open_catalog()
    link = Path("/tmp/vk-edu-lab6-tables")
    link.symlink_to(root, target_is_directory=True)
    try:
        silver = catalog.load_table("silver.vacancies")
        fields = ("vacancy_id", "name", "description", "published_at")
        rows = silver.scan(selected_fields=fields).to_arrow().to_pylist()
        snapshot = silver.current_snapshot().snapshot_id
    finally:
        link.unlink()

    rows.sort(key=lambda row: (row["published_at"], row["vacancy_id"]), reverse=True)
    seen = set()
    selected = []
    for row in rows:
        description = row["description"]
        if description in seen:
            continue
        seen.add(description)
        selected.append(row)
        if len(selected) == 150:
            break

    if len(selected) != 150 or len({row["vacancy_id"] for row in selected}) != 150:
        raise ValueError("В выборке должно быть 150 вакансий с разными ID")
    with SOURCE.open("w", encoding="utf-8") as stream:
        for row in selected:
            row["published_at"] = row["published_at"].isoformat()
            stream.write(json.dumps(row, ensure_ascii=False) + "\n")
    log(f"silver_rows={len(rows)} snapshot={snapshot} selected={len(selected)}")
    log(f"latest={selected[0]['published_at']} oldest={selected[-1]['published_at']}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--prepare", action="store_true")
    if parser.parse_args().prepare:
        prepare()
        return

    producer = kafka_producer()
    rows = read_vacancies()
    for index, row in enumerate(rows, start=1):
        message = {field: row[field] for field in ("vacancy_id", "name", "description")}
        message["sent_at"] = now()
        send(producer, "vacancies", message)
        log(f"vacancies sent={index} vacancy_id={row['vacancy_id']}")
    log(f"sent_total={len(rows)}")


if __name__ == "__main__":
    main()
