"""Portable-reader regressions on a fresh PostgreSQL 17 cluster, with Flower offline."""

from contextlib import closing
import tempfile
import unittest
from pathlib import Path

import psycopg2

import logical
from processes import postgres


class PortableReader(unittest.TestCase):
    def test_reader_keeps_published_generation_across_replacement(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with postgres(directory) as dsn:
                path = directory / "domain.jsonl"
                state = {"source": "pg/1", "generation": "A", "snapshot": "0/1",
                         "position": "0/5", "serial": 1}
                first = {"id": "a", "route": "West", "stops": "10",
                         "command_id": "arrived-a", "version": 1}
                receipt = {k: first[k] for k in ("id", "command_id", "version")}
                logical.write_snapshot(path, state, [first], [receipt])
                logical.load(dsn, path)
                for identical in (True, False):
                    with self.subTest(identical=identical), closing(psycopg2.connect(dsn)) as old:
                        old.set_session(isolation_level="REPEATABLE READ", readonly=True)
                        with old.cursor() as cur:
                            # Establish the snapshot without touching either data table.
                            cur.execute("SELECT ready,boundary->>'generation' FROM delivery_stage.control")
                            self.assertEqual(cur.fetchone(), (True, "A"))
                            if not identical:
                                next_row = dict(first, id="b", route=None, command_id="arrived-b")
                                next_receipt = dict(receipt, id="b", command_id="arrived-b")
                                logical.write_snapshot(path, dict(state, generation="B"),
                                                       [next_row], [next_receipt])
                                complete = path.read_bytes()
                                path.write_bytes(complete[:complete.rfind(b'{"commit"')])
                                with self.assertRaisesRegex(ValueError, "Missing commit"):
                                    logical.load(dsn, path)
                                with closing(psycopg2.connect(dsn)) as fresh, fresh.cursor() as now:
                                    now.execute("SELECT ready,boundary FROM delivery_stage.control")
                                    self.assertEqual(now.fetchone(), (False, None))
                                path.write_bytes(complete)
                            logical.load(dsn, path)
                            cur.execute("SELECT * FROM delivery_stage.plans")
                            self.assertEqual(cur.fetchall(), [("a", "West", 10, "arrived-a", 1)])
                            cur.execute("SELECT * FROM delivery_stage.receipts")
                            self.assertEqual(cur.fetchall(), [("arrived-a", "a", 1)])
                with closing(psycopg2.connect(dsn)) as fresh, fresh.cursor() as now:
                    now.execute("SELECT ready,boundary->>'generation' FROM delivery_stage.control")
                    self.assertEqual(now.fetchone(), (True, "B"))
                    now.execute("SELECT id,command_id FROM delivery_stage.plans")
                    self.assertEqual(now.fetchall(), [("b", "arrived-b")])

    def test_snapshot_incremental_and_failed_import(self):
        with tempfile.TemporaryDirectory() as tmp:
            directory = Path(tmp)
            with postgres(directory) as dsn, closing(psycopg2.connect(dsn)) as reader:
                reader.autocommit = True
                path = directory / "domain.jsonl"
                state = {"source": "pg-system-A/timeline-1/db-1", "generation": "A",
                         "snapshot": "0/1", "position": "0/F", "serial": 1}
                rows = [{"id": "a", "route": "Depot", "stops": "9007199254740993",
                         "command_id": "ok", "version": 1},
                        {"id": "b", "route": "Old", "stops": "-9223372036854775808",
                         "command_id": None, "version": 0}]
                receipts = [{"command_id": "ok", "id": "a", "version": 1}]
                logical.write_snapshot(path, state, rows, receipts)
                logical.load(dsn, path)
                changes = [{"op": "move", "old_id": "a", "id": "c"},
                           {"op": "patch", "id": "c", "route": None},
                           {"op": "delete", "id": "b"},
                           {"op": "put", "id": "a", "route": "New", "stops": "9223372036854775807"}]
                logical.write_transaction(path, state, "0/F", "0/10", changes)
                result = logical.load(dsn, path)
                self.assertEqual(logical.load(dsn, path), result)
                with reader.cursor() as cur:
                    cur.execute("SELECT * FROM delivery_stage.plans ORDER BY id")
                    self.assertEqual(cur.fetchall(), [("a", "New", 2**63-1, "ok", 1),
                                                      ("c", None, 9007199254740993, None, 0)])
                logical.write_transaction(path, state, "0/F", "0/10", [])
                with self.assertRaisesRegex(ValueError, "Conflicting replay"):
                    logical.load(dsn, path)
                for previous, modified in [("0/20", state), ("0/10", dict(state, source="other"))]:
                    logical.write_transaction(path, modified, previous, "0/30", [])
                    with self.assertRaisesRegex(ValueError, "gap or different"):
                        logical.load(dsn, path)

                # Within a single driver batch, earlier changes roll back when a later
                # key is missing. Driver quoting preserves SQL punctuation in text.
                invalid = [{"op": "patch", "id": "c", "route": "driver's stop; SELECT 1"},
                           {"op": "delete", "id": "missing"}]
                logical.write_transaction(path, state, "0/10", "0/30", invalid)
                with self.assertRaisesRegex(psycopg2.Error, "missing plan"):
                    logical.load(dsn, path)
                with reader.cursor() as cur:
                    cur.execute("SELECT route FROM delivery_stage.plans WHERE id='c'")
                    self.assertEqual(cur.fetchone(), (None,))

                # A late malformed commit also leaves the earlier checkpoint intact.
                logical.write_transaction(path, state, "0/10", "0/30", [{"op": "delete", "id": "a"}])
                content = path.read_bytes()
                path.write_bytes(content[:content.rfind(b'{"commit"')])
                with self.assertRaisesRegex(ValueError, "Missing commit"):
                    logical.load(dsn, path)
                with reader.cursor() as cur:
                    cur.execute("SELECT boundary->>'position' FROM delivery_stage.control WHERE ready")
                    self.assertEqual(cur.fetchone(), ("0/10",))
                    cur.execute("SELECT stops FROM delivery_stage.plans WHERE id='a'")
                    self.assertEqual(cur.fetchone(), (2**63-1,))

                # Fail beyond a previously committed staging batch, then reload from byte zero.
                many = [dict(rows[1], id=str(n)) for n in range(70)]
                logical.write_snapshot(path, dict(state, serial=0), many, [])
                clean = path.read_bytes()
                path.write_bytes(clean.replace(b'"Old"', b'"Bad"', 1))
                with self.assertRaisesRegex(ValueError, "checksum"):
                    logical.load(dsn, path)
                with reader.cursor() as cur:
                    cur.execute("SELECT ready FROM delivery_stage.control")
                    self.assertEqual(cur.fetchone(), (False,))
                path.write_bytes(clean)
                self.assertEqual(logical.load(dsn, path)["records"], len(many))


if __name__ == "__main__":
    unittest.main()
