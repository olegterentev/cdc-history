"""Чтение pgoutput v1 для одного справочника с неизменяемым ключом."""
from datetime import datetime, timedelta, timezone
from io import BytesIO
from struct import unpack

SLOT = "accounts_slot"
EPOCH = datetime(2000, 1, 1, tzinfo=timezone.utc)
FIELDS = ["account_id", "owner_name", "status", "effective_at"]


def start_slot(conn):
    if not conn.execute("SELECT 1 FROM pg_replication_slots WHERE slot_name=%s", (SLOT,)).fetchone():
        conn.execute("SELECT * FROM pg_create_logical_replication_slot(%s, 'pgoutput')", (SLOT,))


def cstring(stream):
    buf = bytearray()
    while True:
        char = stream.read(1)
        if char == b"\0":
            return buf.decode()
        if not char:
            raise ValueError("Оборванное имя поля")
        buf.extend(char)


def relation(stream):
    relid = unpack(">I", stream.read(4))[0]
    if (cstring(stream), cstring(stream)) != ("public", "accounts"):
        raise ValueError("Неизвестный источник")
    stream.read(1)  # REPLICA IDENTITY
    names = []
    for _ in range(unpack(">H", stream.read(2))[0]):
        stream.read(1)
        names.append(cstring(stream))
        stream.read(8)  # OID типа и модификатор
    if names != FIELDS:
        raise ValueError(f"Изменилась схема: {names}")
    return relid


def values(stream):
    count = unpack(">H", stream.read(2))[0]
    if count != len(FIELDS):
        raise ValueError("Неожиданное число колонок")
    result = []
    for _ in range(count):
        kind = stream.read(1)
        if kind == b"n":
            result.append(None)
        elif kind == b"t":
            length = unpack(">I", stream.read(4))[0]
            result.append(stream.read(length).decode("utf-8"))
        else:
            raise ValueError(f"Нет поддержки значения {kind!r}")
    return result


def decode(messages):
    batch, pending = [], None
    relid = None
    for message in messages:
        stream = BytesIO(message)
        tag = stream.read(1)
        if tag == b"B":
            if pending is not None:
                raise ValueError("Вложенный BEGIN")
            pending = []
        elif tag == b"R":
            relid = relation(stream)
        elif tag in (b"I", b"U", b"D") and pending is not None:
            if unpack(">I", stream.read(4))[0] != relid:
                raise ValueError("Неизвестная таблица")
            marker = stream.read(1)
            if marker == b"N" and tag in (b"I", b"U"):
                key, owner, status, dt = values(stream)
                when = datetime.fromisoformat(dt)
            elif tag == b"D" and marker in (b"K", b"O"):
                key = values(stream)[0]
                owner = status = when = None
            else:
                raise ValueError("Ключ счёта изменять нельзя")
            pending.append((tag.decode(), int(key), owner, status, when))
        elif tag == b"C" and pending is not None:
            _, _, end, micros = unpack(">BQQq", stream.read(25))
            for seq, (op, key, owner, status, when) in enumerate(pending):
                batch.append(dict(end_lsn=end, seq=seq, op=op, account_id=key, owner_name=owner,
                                  status=status, effective_at=when or EPOCH + timedelta(microseconds=micros)))
            pending = None
        else:
            raise ValueError(f"Неожиданное сообщение pgoutput: {tag!r}")
    if pending is not None:
        raise ValueError("Неполная транзакция")
    return batch


def peek(conn):
    rows = conn.execute("""
        SELECT data FROM pg_logical_slot_peek_binary_changes(
            %s, NULL, 500, 'proto_version', '1', 'publication_names', 'accounts_pub')
    """, (SLOT,))
    return decode(data for (data,) in rows)


def acknowledge(conn, end):
    position = f"{end >> 32:X}/{end & 0xFFFFFFFF:X}"
    saved = conn.execute("""
        SELECT end_lsn = %s::pg_lsn FROM pg_replication_slot_advance(%s, %s::pg_lsn)
    """, (position, SLOT, position)).fetchone()[0]
    if not saved:
        raise RuntimeError("Позиция слота не совпала с границей пакета")
    return position
