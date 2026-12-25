"""Микропакет CDC → таблицы Iceberg → проверка состояния на дату."""
import csv
from datetime import datetime
import os
from pathlib import Path

import duckdb
import psycopg
import pyarrow as pa
from pyiceberg.catalog.sql import SqlCatalog

from cdc import acknowledge, peek, start_slot

ROOT = Path(__file__).resolve().parent
SCHEMA = pa.schema([
    ("end_lsn", pa.int64()), ("seq", pa.int32()), ("op", pa.string()),
    ("account_id", pa.int64()), ("owner_name", pa.string()), ("status", pa.string()),
    ("effective_at", pa.timestamp("us", tz="UTC")),
])


def sql(name):
    return (ROOT / "sql" / (name + ".sql")).read_text(encoding="utf-8")


def create_lake(folder):
    folder.mkdir(parents=True, exist_ok=True)
    catalog = SqlCatalog("lake", uri="sqlite:///" + (folder / "catalog.db").as_posix(),
                         warehouse=(folder / "warehouse").as_posix())
    for schema in ("bronze", "silver"):
        catalog.create_namespace_if_not_exists(schema)
    catalog.create_table_if_not_exists("bronze.events", schema=SCHEMA)
    return catalog


def consume(pg, lake, db, confirm=True):
    batch = peek(pg)
    if not batch:
        print("Слот: новых изменений нет")
        return 0
    bronze = lake.load_table("bronze.events")
    old = bronze.scan(selected_fields=("end_lsn", "seq")).to_arrow()
    seen = set(zip(old["end_lsn"].to_pylist(), old["seq"].to_pylist()))
    fresh = [x for x in batch if (x["end_lsn"], x["seq"]) not in seen]
    if fresh:
        bronze.append(pa.Table.from_pylist(fresh, schema=SCHEMA))
    # При сбое после записи Bronze повторно строим Silver даже при пустом fresh.
    db.register("events", bronze.scan().to_arrow())
    history = db.sql(sql("history")).to_arrow_table()
    silver = lake.create_table_if_not_exists("silver.accounts", schema=history.schema)
    silver.overwrite(history)
    saved = silver.scan().to_arrow()
    db.register("history", saved)
    db.register("expected", history)
    diff = db.sql("""
        (SELECT * FROM history EXCEPT ALL SELECT * FROM expected)
        UNION ALL (SELECT * FROM expected EXCEPT ALL SELECT * FROM history)
    """).fetchall()
    if diff:
        raise ValueError("Расхождение при чтении Silver")
    lsn = acknowledge(pg, batch[-1]["end_lsn"]) if confirm else "нет (проверка повтора)"
    print(f"CDC: получено {len(batch)}, добавлено {len(fresh)}, версий {len(saved)}, ACK: {lsn}")
    return len(fresh)


def demo_step(pg, number, name):
    with pg.transaction():
        if pg.execute("INSERT INTO demo_steps VALUES (%s) ON CONFLICT DO NOTHING RETURNING step",
                      (number,)).fetchone():
            pg.execute(sql(name))


def verify(lake, db, out):
    out.mkdir(exist_ok=True, parents=True)
    for name, alias in [("bronze.events", "events"), ("silver.accounts", "history")]:
        db.register(alias, lake.load_table(name).scan().to_arrow())
    events = db.sql("SELECT * FROM events ORDER BY end_lsn, seq").to_arrow_table()
    versions = db.sql("SELECT * FROM history ORDER BY account_id, valid_from").to_arrow_table()
    assert len(events) == 8 and len(versions) == 6
    assert db.sql("SELECT count(DISTINCT (end_lsn, seq)) FROM events").fetchall() == [(8,)]
    assert not db.sql("""
        SELECT * FROM (
          SELECT *, lead(valid_from) OVER (PARTITION BY account_id ORDER BY valid_from) AS next_start
          FROM history
        ) t WHERE valid_to <= valid_from OR is_current <> (valid_to IS NULL)
            OR (next_start IS NOT NULL AND (valid_to IS NULL OR valid_to > next_start))
    """).fetchall()
    assert db.sql("SELECT account_id FROM history WHERE is_current ORDER BY 1").fetchall() == [(101,), (202,)]
    for key, stamp, answer in [
        (101, "2026-02-19 00:00", []),
        (101, "2026-03-01 00:00", [("Анна", "active")]),
        (101, "2026-03-03 11:59", [("Анна", "active")]),
        (101, "2026-03-03 12:00", [("Борис", "active")]),
        (101, "2026-03-12 09:00", [("Борис", "blocked")]),
        (202, "2026-03-04 15:00", [("Ирина", "closed")]),
    ]:
        point = datetime.fromisoformat(stamp + "+00:00")
        rows = db.execute(sql("as_of"), {"id": key, "at_time": point}).fetchall()
        assert rows == [(key, *row) for row in answer], (stamp, rows)
        print(key, stamp, "UTC", rows)
    for filename, table in [("events.csv", events), ("history.csv", versions)]:
        with (out / filename).open("w", encoding="utf-8", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=table.column_names, lineterminator="\n")
            writer.writeheader()
            writer.writerows(table.to_pylist())
    print("Итог: 8 событий, 6 версий, 2 текущие строки. Проверки пройдены.")


def main():
    lake = create_lake(Path(os.environ.get("LAKE_DIR", ROOT / "work" / "lake")).resolve())
    out = Path(os.environ.get("OUTPUT_DIR", ROOT / "results")).resolve()
    with psycopg.connect(autocommit=True) as pg, duckdb.connect() as db:
        pg.execute("SET TIME ZONE 'UTC'")
        db.execute("SET TimeZone='UTC'")
        print("PostgreSQL", pg.execute("SHOW server_version").fetchone()[0],
              "wal_level =", pg.execute("SHOW wal_level").fetchone()[0])
        pg.execute(sql("source"))
        start_slot(pg)
        demo_step(pg, 1, "open")
        consume(pg, lake, db)
        demo_step(pg, 2, "changes")
        consume(pg, lake, db, confirm=False)
        if consume(pg, lake, db) != 0:
            raise RuntimeError("Дублирование изменений при повторе")
        assert not peek(pg)
        verify(lake, db, out)


if __name__ == "__main__":
    main()
