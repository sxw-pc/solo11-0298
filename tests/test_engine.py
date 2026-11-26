from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

from epoch_fence.__main__ import open_engine, read_fixture
from epoch_fence.engine import Refused


ROOT = Path(__file__).resolve().parents[1]
MODULE = "epoch_fence"
SUBSYSTEMS = ('lease', 'storage', 'repair')


def fixture(name):
    return read_fixture(ROOT / "fixtures" / f"{name}.json")


def event(receipt, op, **data):
    return {"id": receipt, "op": op, "data": data}


class Scenario(unittest.TestCase):
    persistent = False

    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="material-source-", dir=ROOT)
        self.addCleanup(self.temp.cleanup)
        self.db = Path(self.temp.name) / "case.sqlite"
        self.on_disk = self.persistent
        self.engine = self.open_disposable(self.db) if self.on_disk else open_engine(":memory:")
        self.addCleanup(self.close)

    @staticmethod
    def open_disposable(path):
        engine = open_engine(path)
        # CLI subprocess checks use production SQLite durability defaults.
        engine.db.execute("PRAGMA synchronous=OFF")
        return engine

    def reopen(self):
        if not self.on_disk:
            # Move the exact state at failure to a private file, then close/reopen it.
            with self.open_disposable(self.db) as on_disk:
                self.engine.db.backup(on_disk.db)
            self.on_disk = True
        self.close()
        self.engine = self.open_disposable(self.db)

    def close(self):
        if getattr(self, "engine", None) is not None:
            self.engine.db.close()
            self.engine = None

    def run_events(self, events):
        return {e["id"]: self.engine.apply(e) for e in events}

    def before(self, receipt):
        events = fixture("demo")
        return self.run_events(events[:next(i for i, entry in enumerate(events) if entry["id"] == receipt)])

    def command(self, receipt, op, **data):
        return self.engine.apply(event(receipt, op, **data))

    def put(self, receipt, op, **data):
        actual = self.command(receipt, op, **data)
        self.assertTrue(actual["ok"], actual)
        return actual

    def refused(self, code, receipt, op, **data):
        actual = self.command(receipt, op, **data)
        self.assertFalse(actual["ok"], actual)
        self.assertEqual(code, actual["code"], actual)
        return actual

    def run_cli(self, *args, expected=0):
        result = subprocess.run([sys.executable, "-I", "-B", "-c",
                                 "import runpy,sys; sys.path.insert(0,'.'); "
                                 "runpy.run_module(sys.argv.pop(1),run_name='__main__')",
                                 MODULE, "--db", str(self.db), *args],
                                cwd=ROOT, capture_output=True, encoding="utf-8", timeout=15)
        self.assertEqual(expected, result.returncode, result.stderr + result.stdout)
        return json.loads(result.stdout) if result.stdout else result.stderr


class JournalTests(Scenario):
    persistent = True

    def test_demo_uses_unique_receipts_and_replays_fresh_file(self):
        raw = fixture("demo")
        expected = self.run_events(raw)
        self.assertEqual(len(raw), len(expected))
        self.assertTrue(any(not outcome["ok"] for outcome in expected.values()))
        self.assertTrue(any(outcome["ok"] for outcome in expected.values()))
        self.reopen()
        self.assertEqual(self.engine.audit(), {"verified": True, "receipts": len(raw),
                                              "decision_mismatches": [], "divergent_tables": []})
        with open_engine(Path(self.temp.name) / "rebuilt.sqlite") as rebuilt:
            rebuilt.db.execute("PRAGMA synchronous=OFF")
            self.assertEqual(expected, {e["id"]: rebuilt.apply(e) for e in raw})
            self.assertEqual(self.engine.snapshot(), rebuilt.snapshot())

    def test_concurrent_exact_receipts_commit_only_once(self):
        entry = fixture("demo")[0]
        def submit(_):
            with open_engine(self.db) as local:
                return local.apply(entry)
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(submit, range(8)))
        self.assertTrue(results[0]["ok"], results[0])
        self.assertEqual(results, [results[0]] * 8)
        self.assertEqual(self.engine.audit()["receipts"], 1)

    def test_conflicting_receipt_is_rejected_without_state_change(self):
        entry = fixture("demo")[0]
        self.assertTrue(self.engine.apply(entry)["ok"])
        initial = self.engine.snapshot()
        with self.assertRaisesRegex(Refused, "receipt_conflict"):
            self.engine.apply({**entry, "data": {**entry["data"], "changed": True}})
        self.assertEqual(self.engine.snapshot(), initial)
        self.assertEqual(self.engine.audit()["receipts"], 1)

    def test_late_retry_of_refused_receipt_stays_refused(self):
        entries = fixture("demo")
        results = self.run_events(entries)
        failed = next(entry for entry in entries if not results[entry["id"]]["ok"])
        initial = self.engine.snapshot()
        self.reopen()
        self.assertEqual(results[failed["id"]], self.engine.apply(failed))
        self.assertEqual(initial, self.engine.snapshot())
        self.assertEqual(self.engine.audit()["receipts"], len(entries))

    def test_audit_detects_deleted_state_and_forged_result(self):
        self.run_events(fixture("demo"))
        table = next(name for name, data in self.engine.snapshot().items() if data)
        # Use a separate connection to simulate out-of-band corruption.
        import sqlite3
        with closing(sqlite3.connect(self.db)) as corrupt, corrupt:
            corrupt.execute(f'DELETE FROM "{table}"')
            corrupt.execute("UPDATE journal SET result='{}' WHERE ordinal=1")
        audit = self.run_cli("audit", expected=1)
        self.assertFalse(audit["verified"])
        self.assertIn(table, audit["divergent_tables"])
        self.assertEqual(audit["decision_mismatches"], [fixture("demo")[0]["id"]])

    def test_each_subsystem_cli_runs_on_a_separate_fresh_database(self):
        for subsystem in SUBSYSTEMS:
            with self.subTest(subsystem=subsystem):
                self.close()
                self.db = Path(self.temp.name) / f"{subsystem}.sqlite"
                normal = self.run_cli(subsystem, f"fixtures/{subsystem}_normal.json")
                failure = self.run_cli(subsystem, f"fixtures/{subsystem}_failure.json")
                self.assertTrue(all(item["ok"] for item in normal), normal)
                self.assertTrue(all(not item["ok"] for item in failure), failure)
                audit = self.run_cli("audit")
                self.assertTrue(audit["verified"])
                self.assertEqual(audit["receipts"], len(normal) + len(failure))

    def test_subsystem_refuses_mixed_fixture_before_mutation(self):
        self.assertIn("wrong_subsystem", self.run_cli(SUBSYSTEMS[-1], "fixtures/demo.json", expected=2))
        self.assertFalse(any(self.engine.snapshot().values()))

    def test_unexpected_crash_rolls_back_without_closing_the_receipt(self):
        entry = fixture("demo")[0]
        actual = self.engine.actions[entry["op"]]
        def fail_after_mutation(db, body, key):
            actual(db, body, key)
            raise RuntimeError("simulated adapter interruption")
        self.engine.actions[entry["op"]] = fail_after_mutation
        with self.assertRaisesRegex(RuntimeError, "simulated adapter interruption"):
            self.engine.apply(entry)
        self.reopen()
        self.assertFalse(any(self.engine.snapshot().values()))
        self.assertEqual(self.engine.audit()["receipts"], 0)
        self.assertTrue(self.engine.apply(entry)["ok"])
        self.assertTrue(self.engine.audit()["verified"])
