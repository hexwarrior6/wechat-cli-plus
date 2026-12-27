import hashlib
import json
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

from click.testing import CliRunner

from wechat_cli.commands import new_messages as delta
from wechat_cli.core.messages import (
    _format_message_text, _image_path, _page_ranked_entries, format_msg_type, session_type_sql,
)
from wechat_cli.core.state_io import write_state


class LocalQueryTests(unittest.TestCase):
    def test_session_subtype_and_legacy_schema(self):
        db = sqlite3.connect(':memory:')
        self.addCleanup(db.close)
        db.execute('CREATE TABLE SessionTable(last_msg_type INTEGER)')
        self.assertEqual(session_type_sql(db), 'last_msg_type')
        db.execute('ALTER TABLE SessionTable ADD last_msg_sub_type INTEGER')
        db.executemany('INSERT INTO SessionTable VALUES (49, ?)', [(1,), (57,), (6,), (5,)])
        rows = db.execute(f'SELECT {session_type_sql(db)} FROM SessionTable')
        self.assertEqual([format_msg_type(t) for t, in rows], ['文本', '引用回复', '文件', '链接'])

    def test_bot_text_link_and_literal_markup(self):
        def render(kind, content):
            return _format_message_text(1, kind, content, False, 'demo', 'demo', {}, None)[1]
        self.assertEqual(render(1, 'use <div>'), 'use <div>')
        self.assertEqual(render(49, '<msg><appmsg><type>1</type><title>Hello</title></appmsg></msg>'), 'Hello')
        self.assertIn('https://example.org', render(49, '<msg><appmsg><type>5</type><url>https://example.org</url></appmsg></msg>'))

    def test_image_requires_unique_existing_basename(self):
        with tempfile.TemporaryDirectory() as root:
            t = datetime(2026, 12, 1).timestamp()
            folder = Path(root, 'msg', 'attach', hashlib.md5(b'demo').hexdigest(), '2026-12', 'Img')
            folder.mkdir(parents=True)
            args = (os.path.join(root, 'db_storage'), 'demo', t)
            for key in ('a', 'b'):
                path = folder / (key * 32 + '.dat')
                path.touch()
                self.assertEqual(_image_path(*args, key.encode() * 32), str(path))
            for data in (None, b'c' * 32, b'a' * 32 + b' ' + b'b' * 32):
                self.assertIsNone(_image_path(*args, data))

    def test_same_second_paging(self):
        entries = [(1, k, str(k)) for k in (1, 4, 2, 3)]
        self.assertEqual(_page_ranked_entries(entries, 2, 2) + _page_ranked_entries(entries, 2, 0),
                         _page_ranked_entries(entries, 4, 0))

    def test_unwritable_state_directory_uses_private_cursor(self):
        with tempfile.TemporaryDirectory() as root, patch.dict(os.environ, {'XDG_STATE_HOME': root}), \
                patch.object(delta, 'STATE_DIR', os.path.join(root, 'legacy')):
            db_path = os.path.join(root, 'session.db')
            db = sqlite3.connect(db_path)
            db.execute('CREATE TABLE SessionTable(username, unread_count, summary, last_timestamp, '
                       'last_msg_type, last_msg_sender, last_sender_display_name, last_msg_sub_type)')
            db.execute("INSERT INTO SessionTable VALUES ('demo', 1, 'test', 1, 49, '', '', 57)")
            db.commit()
            db.close()
            from unittest.mock import Mock
            app = Mock()
            app.cache.get.return_value = db_path
            runner = CliRunner()
            with patch.object(delta, 'get_contact_names', return_value={}):
                def invoke():
                    result = runner.invoke(delta.new_messages, obj=app)
                    self.assertEqual(result.exit_code, 0, result.exception)
                    return json.loads(result.output)
                self.assertEqual(invoke()['messages'][0]['msg_type'], '引用回复')
                self.assertEqual(invoke()['new_count'], 0)
            cursor = Path(delta._state_paths()[0])
            self.assertEqual(cursor.stat().st_mode & 0o777, 0o600)
            with self.assertRaises(TypeError):
                write_state(cursor, {'bad': object()})
            self.assertEqual(delta._load_last_state(), {'demo': 1})
