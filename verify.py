"""Независимая сверка выгрузки SCD с событиями. Только стандартная библиотека."""
from collections import Counter
import csv
from datetime import datetime, timedelta
from pathlib import Path
import sys


def load(path):
    with path.open(encoding="utf-8", newline="") as src:
        for record in csv.DictReader(src):
            for name in ("effective_at", "valid_from", "valid_to"):
                if name in record:
                    record[name] = datetime.fromisoformat(record[name]) if record[name] else None
            yield record


def check(folder):
    events = list(load(folder / "events.csv"))
    history = list(load(folder / "history.csv"))
    assert Counter(e["op"] for e in events) == {"I": 3, "U": 4, "D": 1}
    assert len({(e["end_lsn"], e["seq"]) for e in events}) == len(events)
    assert len(history) == 6 and sum(h["valid_to"] is None for h in history) == 2
    for h in history:
        assert (h["valid_to"] is None) == (h["is_current"] == "True")
        assert h["valid_to"] is None or h["valid_to"] > h["valid_from"]

    count = 0
    for account in ("101", "202", "303"):
        source = sorted((e for e in events if e["account_id"] == account),
                        key=lambda r: (r["effective_at"], int(r["end_lsn"]), int(r["seq"])))
        versions = [v for v in history if v["account_id"] == account]
        for event in source:
            for delta in (-1, 0, 1):
                at = event["effective_at"] + timedelta(minutes=delta)
                last = next((e for e in reversed(source) if e["effective_at"] <= at), None)
                expected = [] if last is None or last["op"] == "D" else [(last["owner_name"], last["status"])]
                actual = [(v["owner_name"], v["status"]) for v in versions
                          if v["valid_from"] <= at and (v["valid_to"] is None or at < v["valid_to"])]
                assert actual == expected, (account, at, actual, expected)
                count += 1
        print(f"Счёт {account}. Событий — {len(source)}, версий — {len(versions)}")
    print(f"Все {count} среза совпали")


if __name__ == "__main__":
    check(Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).parent / "results")
