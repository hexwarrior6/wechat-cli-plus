"""Synthetic shard snapshots, with all state isolated from the user's cursor."""
import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from click.testing import CliRunner

from wechat_cli.commands.new_messages import new_messages
from wechat_cli.core import messages
from wechat_cli.core.message_delta import full_page


class QueryFixture(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        for ctx in [
            patch.dict(os.environ, {'XDG_STATE_HOME': tmp.name}),
            patch('wechat_cli.core.search_index.tempfile.gettempdir', return_value=tmp.name),
            patch('wechat_cli.core.message_delta.get_contact_names', return_value={}),
        ]:
            ctx.start()
            self.addCleanup(ctx.stop)
        self.table = 'Msg_' + hashlib.md5(b'demo').hexdigest()
        self.paths = {k: str(self.root / k) for k in ('a.db', 'b.db')}
        self.app = SimpleNamespace(db_dir=tmp.name, decrypted_dir=tmp.name,
                                   msg_db_keys=list(self.paths), cache=self.paths,
                                   display_name_fn=lambda u, _: u)
        for path in self.paths.values():
            with closing(sqlite3.connect(path)) as conn:
                conn.executescript(f"""
                    CREATE TABLE Name2Id (user_name TEXT);
                    INSERT INTO Name2Id VALUES ('demo');
                    CREATE TABLE {self.table} (
                        local_id INTEGER PRIMARY KEY AUTOINCREMENT, server_id INTEGER,
                        local_type INTEGER, create_time INTEGER, sort_seq INTEGER,
                        real_sender_id INTEGER, message_content TEXT, WCDB_CT_message_content INTEGER);
                    CREATE INDEX by_seq ON {self.table}(sort_seq);
                """)

    def add(self, stamp, seq, server, key='a.db'):
        with closing(sqlite3.connect(self.paths[key])) as conn, conn:
            conn.execute(f'INSERT INTO {self.table} VALUES(NULL, ?, 1, ?, ?, 1, ?, 0)',
                         (server, stamp, seq, f'hello {server}'))

    def search(self, start=None, end=None, limit=20):
        rows, errors = messages.search_all_messages(
            self.app.msg_db_keys, self.paths, {}, 'hello', self.app.display_name_fn,
            start_ts=start, end_ts=end, candidate_limit=limit)
        self.assertFalse(errors)
        return messages._page_ranked_entries(rows, limit, 0)

    def read(self, since=None, limit=20):
        with full_page(self.app, since, limit) as result:
            return result

    def test_large_clock_skew_and_changed_snapshot(self):
        self.add(100, 100000, 1)
        self.assertEqual(len(self.search(100, 100)), 1)
        self.add(100, 99000000, 2)
        self.add(100, -99000000, 3)
        self.add(101, 100000, 4)
        self.assertEqual(len(self.search(100, 100)), 3)
        self.assertEqual(len(self.search(100, 100)), 3)

    def test_null_sort_key_falls_back_to_timestamp(self):
        self.add(100, None, 1)
        self.assertEqual(len(self.search(100, 100)), 1)

    def test_recent_window_falls_back_and_respects_offset(self):
        cutoff = 2000000 - 7 * 86400
        for i, ts in enumerate((cutoff - 1, cutoff, cutoff + 1)):
            self.add(ts, ts * 1000, i + 1, 'b.db' if i == 2 else 'a.db')
        with patch.object(messages.time, 'time', return_value=2000000):
            self.assertEqual([x[0] for x in self.search(limit=2)], [cutoff, cutoff + 1])
            rows = self.search(limit=3)
            self.assertEqual(len(rows), 3)
            self.assertEqual(messages._page_ranked_entries(rows, 1, 2)[0][0], cutoff - 1)

    def test_same_second_late_arrival_and_shard_duplicate(self):
        self.add(20, 20000, 10)
        self.add(20, 20000, 11)
        self.add(20, 20000, 10, 'b.db')
        self.add(20, 20000, 12, 'b.db')
        first = self.read(20, 1)
        self.assertTrue(first['has_more'])
        self.add(5, 5000, 13, 'b.db')
        second = self.read()
        self.assertFalse(second['has_more'])
        self.assertCountEqual([x['server_id'] for x in first['messages'] + second['messages']],
                              ['10', '11', '12', '13'])
        self.assertEqual(self.read()['new_count'], 0)

    def test_baseline_then_backdated_inserts_without_server_id(self):
        self.add(200, 200000, 1)
        self.assertEqual(self.read()['new_count'], 0)
        self.add(100, 100000, 0)
        self.add(100, 100000, 0)
        self.assertEqual(self.read()['new_count'], 2)
        self.assertEqual(self.read()['new_count'], 0)

    def test_deleting_latest_does_not_replay_old_history(self):
        self.add(100, 100000, 1)
        self.add(101, 101000, 2)
        self.assertEqual(self.read()['new_count'], 0)
        with closing(sqlite3.connect(self.paths['a.db'])) as conn, conn:
            conn.execute(f'DELETE FROM {self.table} WHERE local_id=2')
        self.assertEqual(self.read()['new_count'], 0)
        self.add(98, 98000, 3)
        self.assertEqual(self.read()['messages'][0]['server_id'], '3')

    def test_failed_page_rolls_back_and_since_does_not_reset(self):
        self.add(123, 123000, 1)
        with self.assertRaises(BrokenPipeError):
            with full_page(self.app, 100, 1):
                raise BrokenPipeError()
        self.assertEqual(self.read(100)['new_count'], 1)
        with self.assertRaises(ValueError):
            self.read(99)
        self.assertEqual(self.read()['new_count'], 0)

    def test_missing_shard_does_not_commit_other_shards(self):
        self.add(123, 123000, 1)
        with patch.dict(self.paths, {'b.db': None}), self.assertRaises(ValueError):
            self.read(100)
        self.assertEqual(self.read(100)['new_count'], 1)

    def test_cli_isolated_from_summary_and_account(self):
        self.add(200, 200000, 1)
        runner = CliRunner()
        result = runner.invoke(new_messages, ['--full', '--since', '1969-12-30'], obj=self.app)
        self.assertEqual(result.exit_code, 0, result.exception)
        self.assertEqual(json.loads(result.output)['new_count'], 1)
        self.assertFalse((self.root / 'wechat-cli' / 'last_check.json').exists())
        self.app.db_dir = str(self.root / 'other')
        self.assertEqual(self.read(100)['new_count'], 1)
