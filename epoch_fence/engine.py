"""Transactional input journal and rebuild of business state."""

from contextlib import contextmanager
import hashlib
import json
import sqlite3


class Refused(ValueError):
    def __init__(self, code, **details):
        super().__init__(code)
        self.code = code
        self.details = details


def require(condition, code, **details):
    if not condition:
        raise Refused(code, **details)


def text(value):
    require(isinstance(value, str) and bool(value.strip()), "invalid_text")
    return value


def integer(value, minimum=0):
    require(type(value) is int and minimum <= value <= 2**63 - 1, "invalid_integer")
    return value


def encode(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value):
    return hashlib.sha256(encode(value).encode("utf-8")).hexdigest()


def one(db, query, params=(), code="unknown_reference"):
    row = db.execute(query, params).fetchone()
    require(row is not None, code)
    return row


def rows(db, query, params=()):
    return db.execute(query, params).fetchall()


class Journal:
    def __init__(self, path, domains):
        self.domains = domains
        self.db = sqlite3.connect(path, isolation_level=None, timeout=10)
        try:
            self.db.row_factory = sqlite3.Row
            self.db.execute("PRAGMA foreign_keys=ON")
            # WAL avoids repeatedly creating a rollback journal on file-backed workbenches.
            if self.db.execute("PRAGMA journal_mode").fetchone()[0] == "delete":
                self.db.execute("PRAGMA journal_mode=WAL")
            self.db.executescript("""
                CREATE TABLE IF NOT EXISTS journal (
                    ordinal INTEGER PRIMARY KEY, receipt TEXT UNIQUE NOT NULL,
                    raw TEXT NOT NULL, result TEXT NOT NULL
                );
            """)
            for domain in domains.values():
                self.db.executescript(domain.DDL)
            self.actions = {name: fn for module in domains.values()
                            for name, fn in module.ACTIONS.items()}
            if len(self.actions) != sum(len(module.ACTIONS) for module in domains.values()):
                raise RuntimeError("Duplicate business command")
        except BaseException:
            self.db.close()
            raise

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.db.close()

    @contextmanager
    def transaction(self, *, write=False):
        self.db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        try:
            yield
            self.db.commit()
        except BaseException:
            self.db.rollback()
            raise

    def apply(self, event):
        require(isinstance(event, dict), "invalid_envelope")
        receipt = text(event.get("id"))
        cmd = text(event.get("op"))
        body = event.get("data")
        require(isinstance(body, dict), "invalid_envelope")
        raw = encode(event)
        with self.transaction(write=True):
            old = self.db.execute("SELECT raw,result FROM journal WHERE receipt=?", (receipt,)).fetchone()
            if old is not None:
                require(old["raw"] == raw, "receipt_conflict", receipt=receipt)
                return json.loads(old["result"])
            self.db.execute("SAVEPOINT command")
            try:
                require(cmd in self.actions, "unknown_operation", operation=cmd)
                result = self.actions[cmd](self.db, body, receipt)
                result = {"ok": True, "receipt": receipt, **result}
            except (Refused, KeyError, TypeError) as error:
                self.db.execute("ROLLBACK TO command")
                result = {"ok": False, "receipt": receipt}
                if isinstance(error, Refused):
                    result.update(code=error.code, **error.details)
                elif isinstance(error, KeyError):
                    result.update(code="missing_input", field=str(error.args[0]))
                else:
                    result.update(code="invalid_input")
            self.db.execute("RELEASE command")
            self.db.execute("INSERT INTO journal(receipt,raw,result) VALUES (?,?,?)",
                            (receipt, raw, encode(result)))
        return result

    def snapshot(self):
        tables = rows(self.db, "SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        view = {}
        for table in tables:
            name = table["name"]
            if name == "journal" or name.startswith("sqlite_"):
                continue
            # Identifiers come from SQLite metadata, not from user arguments.
            quoted = '"' + name.replace('"', '""') + '"'
            values = [dict(row) for row in rows(self.db, f"SELECT * FROM {quoted}")]
            view[name] = sorted(values, key=encode)
        return view

    def audit(self):
        with self.transaction():
            receipts = rows(self.db, "SELECT * FROM journal ORDER BY ordinal")
            snapshot = self.snapshot()
        with Journal(":memory:", self.domains) as rebuilt:
            mismatches = []
            for entry in receipts:
                try:
                    event = json.loads(entry["raw"])
                    require(event.get("id") == entry["receipt"], "receipt_identity_mismatch")
                    actual = rebuilt.apply(event)
                    if encode(actual) != entry["result"]:
                        mismatches.append(entry["receipt"])
                except (ValueError, AttributeError):
                    mismatches.append(entry["receipt"])
            expected = rebuilt.snapshot()
        divergent = sorted(key for key in snapshot.keys() | expected.keys()
                           if snapshot.get(key) != expected.get(key))
        return {"verified": not (mismatches or divergent), "receipts": len(receipts),
                "decision_mismatches": mismatches, "divergent_tables": divergent}
