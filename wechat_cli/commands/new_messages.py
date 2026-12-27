"""get-new-messages 命令 — 增量消息查询，状态持久化到磁盘"""

import json
import os
import sqlite3
import sys
from contextlib import closing
from datetime import datetime

import click

from ..core.config import STATE_DIR
from ..core.state_io import write_state
from ..core.contacts import get_contact_names
from ..core.messages import decompress_content, format_msg_type, session_type_sql, parse_time_value
from ..core.message_delta import full_page
from ..output.formatter import output

def _state_paths():
    legacy = os.path.join(STATE_DIR, "last_check.json")
    root = os.environ.get("XDG_STATE_HOME") or os.path.expanduser("~/.local/state")
    fallback = os.path.join(root, "wechat-cli", "last_check.json")
    # Keep using an existing fallback cursor even if permissions change later.
    if os.path.exists(fallback) or not os.access(STATE_DIR, os.W_OK):
        return fallback, legacy
    return legacy, legacy


def _load_last_state():
    path, legacy = _state_paths()
    try:
        with open(path if os.path.exists(path) else legacy, encoding="utf-8") as f:
            return json.load(f)
    except (json.JSONDecodeError, FileNotFoundError):
        return {}


def _save_last_state(state):
    path, _ = _state_paths()
    write_state(path, state)


@click.command("new-messages")
@click.option("--format", "fmt", default="json", type=click.Choice(["json", "text"]), help="输出格式")
@click.option("--full", is_flag=True, help="逐条读取，独立游标。首次默认从现在开始，之后按分库读取，页内按时间排序。")
@click.option("--since", help="首次 --full 回读起点（含），例如 2026-12-27。后续调用可省略。")
@click.option("--limit", type=click.IntRange(1, 5000), help="--full 每页最多返回的消息数（默认 200）")
@click.pass_context
def new_messages(ctx, fmt, full, since, limit):
    """默认返回有更新的会话摘要，--full 逐条读取。

    \b
    示例:
      wechat-cli new-messages               # 首次: 返回未读消息并记录状态
      wechat-cli new-messages               # 再次: 仅返回新增消息
      wechat-cli new-messages --format text  # 纯文本输出
      wechat-cli new-messages --full --since 2026-12-27
      wechat-cli new-messages --full        # has_more 为 true 时继续读取

    --full 按账号保存到 $XDG_STATE_HOME/wechat-cli/messages-*.sqlite3，默认根目录 ~/.local/state。

    摘要状态文件: ~/.wechat-cli/last_check.json，不可写时使用 $XDG_STATE_HOME/wechat-cli/last_check.json（默认 ~/.local/state）
    """
    app = ctx.obj

    if full:
        try:
            start = parse_time_value(since, '--since')
            with full_page(app, start, limit or 200) as page:
                if fmt == 'json':
                    output(page, fmt)
                else:
                    lines = [f"[{m['chat']}] {m['message']}" for m in page['messages']]
                    lines.append(f"共 {page['new_count']} 条" + ("，还有下一页" if page['has_more'] else ""))
                    output("\n".join(lines), fmt)
                sys.stdout.flush()
        except (ValueError, sqlite3.Error) as exc:
            raise click.ClickException(f"逐条读取失败，游标未推进：{exc}") from exc
        return
    if since is not None or limit is not None:
        raise click.UsageError('--since 和 --limit 仅用于 --full')

    path = app.cache.get(os.path.join("session", "session.db"))
    if not path:
        click.echo("错误: 无法解密 session.db", err=True)
        ctx.exit(3)

    names = get_contact_names(app.cache, app.decrypted_dir)
    with closing(sqlite3.connect(path)) as conn:
        rows = conn.execute(f"""
            SELECT username, unread_count, summary, last_timestamp,
                   {session_type_sql(conn)}, last_msg_sender, last_sender_display_name
            FROM SessionTable
            WHERE last_timestamp > 0
            ORDER BY last_timestamp DESC
        """).fetchall()

    curr_state = {}
    for r in rows:
        username, unread, summary, ts, msg_type, sender, sender_name = r
        curr_state[username] = {
            'unread': unread, 'summary': summary, 'timestamp': ts,
            'msg_type': msg_type, 'sender': sender or '', 'sender_name': sender_name or '',
        }

    last_state = _load_last_state()

    if not last_state:
        # 首次调用：保存状态，返回未读
        _save_last_state({u: s['timestamp'] for u, s in curr_state.items()})

        unread_msgs = []
        for username, s in curr_state.items():
            if s['unread'] and s['unread'] > 0:
                display = names.get(username, username)
                is_group = '@chatroom' in username
                summary = s['summary']
                if isinstance(summary, bytes):
                    summary = decompress_content(summary, 4) or '(压缩内容)'
                if isinstance(summary, str) and ':\n' in summary:
                    summary = summary.split(':\n', 1)[1]
                time_str = datetime.fromtimestamp(s['timestamp']).strftime('%H:%M')
                unread_msgs.append({
                    'chat': display,
                    'username': username,
                    'is_group': is_group,
                    'unread': s['unread'],
                    'last_message': str(summary or ''),
                    'msg_type': format_msg_type(s['msg_type']),
                    'time': time_str,
                    'timestamp': s['timestamp'],
                })

        if fmt == 'json':
            output({'first_call': True, 'unread_count': len(unread_msgs), 'messages': unread_msgs}, 'json')
        else:
            if unread_msgs:
                lines = []
                for m in unread_msgs:
                    tag = " [群]" if m['is_group'] else ""
                    lines.append(f"[{m['time']}] {m['chat']}{tag} ({m['unread']}条未读): {m['last_message']}")
                output(f"当前 {len(unread_msgs)} 个未读会话:\n\n" + "\n".join(lines), 'text')
            else:
                output("当前无未读消息（已记录状态，下次调用将返回新消息）", 'text')
        return

    # 后续调用：对比差异
    new_msgs = []
    for username, s in curr_state.items():
        prev_ts = last_state.get(username, 0)
        if s['timestamp'] > prev_ts:
            display = names.get(username, username)
            is_group = '@chatroom' in username
            summary = s['summary']
            if isinstance(summary, bytes):
                summary = decompress_content(summary, 4) or '(压缩内容)'
            if isinstance(summary, str) and ':\n' in summary:
                summary = summary.split(':\n', 1)[1]

            sender_display = ''
            if is_group and s['sender']:
                sender_display = names.get(s['sender'], s['sender_name'] or s['sender'])

            new_msgs.append({
                'chat': display,
                'username': username,
                'is_group': is_group,
                'last_message': str(summary or ''),
                'msg_type': format_msg_type(s['msg_type']),
                'sender': sender_display,
                'time': datetime.fromtimestamp(s['timestamp']).strftime('%H:%M:%S'),
                'timestamp': s['timestamp'],
            })

    _save_last_state({u: s['timestamp'] for u, s in curr_state.items()})

    new_msgs.sort(key=lambda m: m['timestamp'])

    if fmt == 'json':
        output({'first_call': False, 'new_count': len(new_msgs), 'messages': new_msgs}, 'json')
    else:
        if not new_msgs:
            output("无新消息", 'text')
        else:
            lines = []
            for m in new_msgs:
                entry = f"[{m['time']}] {m['chat']}"
                if m['is_group']:
                    entry += " [群]"
                entry += f": {m['msg_type']}"
                if m['sender']:
                    entry += f" ({m['sender']})"
                entry += f" - {m['last_message']}"
                lines.append(entry)
            output(f"{len(new_msgs)} 条新消息:\n\n" + "\n".join(lines), 'text')
