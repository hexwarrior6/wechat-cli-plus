"""Use the existing sort_seq index only with verified timestamp bounds."""

import hashlib
import json
import os
import sqlite3
import tempfile
from contextlib import closing, contextmanager
from pathlib import Path

from .state_io import write_state


def _snapshot(path):
    # DBCache publishes immutable snapshots by rename. Don't cache live WALs.
    for suffix in ('-wal', '-journal'):
        try:
            if os.stat(path + suffix).st_size:
                return None
        except FileNotFoundError:
            pass
    st = os.stat(path)
    return [st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns]


@contextmanager
def search_reader(path):
    path = os.path.abspath(path)
    before = _snapshot(path)
    with closing(sqlite3.connect(Path(path).as_uri() + '?mode=ro', uri=True)) as conn:
        conn.execute('PRAGMA mmap_size=2147483648')
        conn.execute('BEGIN')
        conn.execute('SELECT count(*) FROM sqlite_master').fetchone()
        # A replacement during open must not associate bounds with the wrong file.
        yield conn, before if before and before == _snapshot(path) else None


def time_bounds(conn, path, snapshot, tables):
    """Cache only extrema, never message content. Missing/NULL sort keys use a scan."""
    digest = hashlib.sha256(os.fsencode(os.path.abspath(path))).hexdigest()[:24]
    target = Path(tempfile.gettempdir(), 'wechat_cli_cache', digest + '.bounds.json')
    bounds = {}
    if snapshot:
        try:
            data = json.loads(target.read_text(encoding='utf-8'))
            if data['snapshot'] == snapshot and isinstance(data['bounds'], dict):
                bounds = {k: v for k, v in data['bounds'].items()
                          if isinstance(v, list) and len(v) == 2
                          and all(isinstance(x, int) for x in v) and v[0] <= v[1]}
        except (OSError, ValueError, TypeError, KeyError):
            pass

    pending = [t for t in tables if t not in bounds]
    if not pending:
        return bounds
    for table in pending:
        # Caller validates the table name against Msg_<32 hex digits>.
        try:
            lo, hi, missing = conn.execute(
                f'SELECT min(sort_seq - create_time * 1000), '
                f'max(sort_seq - create_time * 1000), count(*) - count(sort_seq) FROM [{table}]'
            ).fetchone()
        except sqlite3.OperationalError:
            continue
        if not missing and isinstance(lo, int) and isinstance(hi, int):
            bounds[table] = [lo, hi]
    if snapshot and any(t in bounds for t in pending):
        try:
            write_state(target, {'snapshot': snapshot, 'bounds': bounds})
        except OSError:
            pass
    return bounds
