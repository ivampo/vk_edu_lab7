import argparse
import csv
from collections import Counter

import pyarrow as pa
from pyiceberg.expressions import EqualTo

from common import ROOT, consume, log, open_catalog, read_vacancies

TABLE = "stream.answers"
SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int64(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
])


def receive():
    catalog = open_catalog()
    catalog.create_namespace_if_not_exists("stream")
    table = catalog.create_table_if_not_exists(TABLE, schema=SCHEMA)

    def save(row):
        vacancy_id = row["vacancy_id"]
        table.refresh()
        existing = table.scan(
            row_filter=EqualTo("vacancy_id", vacancy_id),
            selected_fields=("vacancy_id",),
            limit=1,
        ).to_arrow()
        if existing.num_rows:
            log(f"{TABLE} already_saved vacancy_id={vacancy_id}")
            return
        table.append(pa.Table.from_pylist([row], schema=SCHEMA))
        log(f"{TABLE} appended vacancy_id={vacancy_id}")

    consume("answers", "lab7-sink", save)


def export():
    table = open_catalog().load_table(TABLE)
    rows = table.scan().to_arrow().to_pylist()
    source_ids = [row["vacancy_id"] for row in read_vacancies()]
    counts = Counter(row["vacancy_id"] for row in rows)
    missing = set(source_ids) - counts.keys()
    extra = counts.keys() - set(source_ids)
    duplicates = sum(count - 1 for count in counts.values())
    log(f"expected={len(source_ids)} rows={len(rows)} unique={len(counts)} "
        f"duplicates={duplicates} missing={len(missing)} extra={len(extra)}")
    if len(rows) != len(source_ids) or missing or extra or duplicates:
        raise ValueError(f"Пропущенные ID: {sorted(missing)}. Лишние ID: {sorted(extra)}")

    by_id = {row["vacancy_id"]: row for row in rows}
    with (ROOT / "answers.csv").open("w", newline="", encoding="utf-8") as stream:
        writer = csv.DictWriter(stream, fieldnames=SCHEMA.names)
        writer.writeheader()
        writer.writerows(by_id[vacancy_id] for vacancy_id in source_ids)
    log(f"table={TABLE} snapshot={table.current_snapshot().snapshot_id} export=answers.csv")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--export", action="store_true")
    if parser.parse_args().export:
        export()
    else:
        receive()


if __name__ == "__main__":
    main()
