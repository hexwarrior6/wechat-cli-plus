"""Independent, transactional cursor for new-messages --full."""

import hashlib
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from .contacts import get_contact_names
from .messages import (
    _build_history_line, _is_safe_msg_table_name, _load_name2id_maps,
    _load_search_contexts_from_db, _packed_info_column, format_msg_type,
)
from .search_index import search_reader, time_bounds


def _cursor_path(db_dir):
    root = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    account = hashlib.sha256(os.fsencode(os.path.realpath(db_dir))).hexdigest()[:24]
    return Path(root, "wechat-cli", f"messages-{account}.sqlite3")


def _read_table(conn, table, last, initial_max, since, bounds):
    # local_id is AUTOINCREMENT within each shard/table. A delayed insertion
    # may have an older create_time and sort_seq than the last delivered row.
    columns = 'local_id, local_type, create_time, real_sender_id, message_content, WCDB_CT_message_content, server_id, ' + _packed_info_column(conn, table)
    if last < initial_max:
        sql = f'SELECT {columns} FROM [{table}] WHERE local_id > ? AND local_id <= ? AND create_time >= ?'
        params = [last, initial_max, since]
        if bounds:
            sql += ' AND sort_seq >= ?'
            params.append(since * 1000 + bounds[0])
        yield from conn.execute(sql + ' ORDER BY local_id', params)
    yield from conn.execute(
        f'SELECT {columns} FROM [{table}] WHERE local_id > ? ORDER BY local_id',
        (max(last, initial_max),))


def _collect(app, state, since, limit):
    state.execute('CREATE TABLE IF NOT EXISTS settings (since INTEGER)')
    state.execute('CREATE TABLE IF NOT EXISTS progress (shard TEXT, tbl TEXT, last_id INTEGER, '
                  'initial_max INTEGER, PRIMARY KEY(shard, tbl))')
    state.execute('CREATE TABLE IF NOT EXISTS delivered (tbl TEXT, server_id INTEGER, PRIMARY KEY(tbl, server_id))')
    previous = state.execute('SELECT since FROM settings').fetchone()
    first = previous is None
    if first:
        state.execute('INSERT INTO settings VALUES (?)', (since,))
    elif since is not None and since != previous[0]:
        raise ValueError('--since 仅用于首次读取，当前游标已经初始化')
    else:
        since = previous[0]

    if not app.msg_db_keys:
        raise ValueError('没有可用的消息分库')
    names = get_contact_names(app.cache, app.decrypted_dir)
    messages = []
    more = False
    for key in app.msg_db_keys:
        path = app.cache.get(key)
        if not path:
            raise ValueError(f'无法读取分库 {key}')
        with search_reader(path) as (conn, snapshot):
            contexts = _load_search_contexts_from_db(conn, path, names)
            ids = _load_name2id_maps(conn)
            # Deleting the newest row reduces max(local_id), but does not
            # reset the AUTOINCREMENT sequence. Avoid replaying older chats.
            sequences = {}
            if conn.execute("SELECT 1 FROM sqlite_master WHERE name='sqlite_sequence'").fetchone():
                sequences = dict(conn.execute('SELECT name, seq FROM sqlite_sequence'))
            bounds = None
            for ctx in contexts:
                table = ctx['table_name']
                if not _is_safe_msg_table_name(table):
                    continue
                saved = state.execute('SELECT last_id, initial_max FROM progress WHERE shard=? AND tbl=?',
                                      (key, table)).fetchone()
                maximum = sequences.get(table)
                if maximum is None:
                    maximum = conn.execute(f'SELECT max(local_id) FROM [{table}]').fetchone()[0] or 0
                if saved:
                    last, initial_max = saved
                elif first and since is None:
                    last, initial_max = maximum, 0
                else:
                    last, initial_max = 0, maximum if first else 0
                if maximum < last:
                    # A replaced shard can restart its local sequence.
                    last, initial_max = 0, 0
                if not more and maximum > last:
                    if initial_max > last and bounds is None:
                        bounds = time_bounds(conn, path, snapshot, [
                            c['table_name'] for c in contexts if _is_safe_msg_table_name(c['table_name'])])
                    for row in _read_table(conn, table, last, initial_max, since, (bounds or {}).get(table)):
                        local_id, kind, timestamp, _, _, _, server_id, packed_info = row
                        if server_id and state.execute(
                            'SELECT 1 FROM delivered WHERE tbl=? AND server_id=?', (table, server_id)
                        ).fetchone():
                            last = local_id
                            continue
                        if len(messages) == limit:
                            more = True
                            break
                        line = _build_history_line((*row[:6], packed_info), ctx, names, ids, app.display_name_fn)[2]
                        messages.append({
                            'chat': ctx['display_name'], 'username': ctx['username'],
                            'is_group': ctx['is_group'], 'timestamp': timestamp,
                            'msg_type': format_msg_type(kind), 'message': line,
                            'shard': key, 'local_id': local_id,
                            'server_id': str(server_id) if server_id else None,
                        })
                        if server_id:
                            state.execute('INSERT INTO delivered VALUES (?, ?)', (table, server_id))
                        last = local_id
                    else:
                        last = maximum
                if not saved or saved[0] != last:
                    state.execute('INSERT OR REPLACE INTO progress VALUES (?, ?, ?, ?)',
                                  (key, table, last, initial_max))
        if more and not first:
            break  # First call must snapshot the starting IDs of every table.
    messages.sort(key=lambda msg: (msg['timestamp'], msg['shard'], msg['local_id']))
    return {'first_call': first, 'new_count': len(messages), 'has_more': more, 'messages': messages}


@contextmanager
def full_page(app, since, limit):
    """Serialize readers and commit only after the caller flushes successful output."""
    path = _cursor_path(app.db_dir)
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.touch(mode=0o600, exist_ok=True)
    with closing(sqlite3.connect(path)) as state, state:
        state.execute('BEGIN IMMEDIATE')
        yield _collect(app, state, since, limit)
