"""消息查询 — 分表查找、分页、格式化"""

import hashlib
import os
import re
import sqlite3
import time
import xml.etree.ElementTree as ET
from contextlib import ExitStack, closing
from datetime import datetime

import zstandard as zstd

from .key_utils import key_path_variants
from .search_index import search_reader, time_bounds

_zstd_dctx = zstd.ZstdDecompressor()
_XML_UNSAFE_RE = re.compile(r'<!DOCTYPE|<!ENTITY', re.IGNORECASE)
_XML_PARSE_MAX_LEN = 20000
_QUERY_LIMIT_MAX = 500
_HISTORY_QUERY_BATCH_SIZE = 500

# 消息类型过滤映射: 名称 -> (base_type,) 或 (base_type, sub_type)
MSG_TYPE_FILTERS = {
    'text': (1,),
    'image': (3,),
    'voice': (34,),
    'video': (43,),
    'sticker': (47,),
    'location': (48,),
    'link': (49, 5),
    'quote': (49, 57),
    'app': (49,),
    'file': (49, 6),
    'call': (50,),
    'system': (10000,),
}
MSG_TYPE_NAMES = list(MSG_TYPE_FILTERS.keys())


# ---- 消息 DB 发现 ----

def find_msg_db_keys(all_keys):
    return sorted([
        k for k in all_keys
        if any(v.startswith("message/") for v in key_path_variants(k))
        and any(re.search(r"message_\d+\.db$", v) for v in key_path_variants(k))
    ])


def _is_safe_msg_table_name(table_name):
    return bool(re.fullmatch(r'Msg_[0-9a-f]{32}', table_name))


def _find_msg_tables_for_user(username, msg_db_keys, cache):
    table_hash = hashlib.md5(username.encode()).hexdigest()
    table_name = f"Msg_{table_hash}"
    if not _is_safe_msg_table_name(table_name):
        return []
    matches = []
    for rel_key in msg_db_keys:
        path = cache.get(rel_key)
        if not path:
            continue
        conn = sqlite3.connect(path)
        try:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (table_name,)
            ).fetchone()
            if not exists:
                continue
            max_ct = conn.execute(f"SELECT MAX(create_time) FROM [{table_name}]").fetchone()[0] or 0
            matches.append({'db_path': path, 'table_name': table_name, 'max_create_time': max_ct})
        except Exception:
            pass
        finally:
            conn.close()
    matches.sort(key=lambda x: x['max_create_time'], reverse=True)
    return matches


# ---- 消息类型 ----

def _split_msg_type(t):
    try:
        t = int(t)
    except (TypeError, ValueError):
        return 0, 0
    if t > 0xFFFFFFFF:
        return t & 0xFFFFFFFF, t >> 32
    return t, 0


def session_type_sql(conn):
    # SessionTable stores the subtype separately on recent WeChat versions.
    if any(c[1] == 'last_msg_sub_type' for c in conn.execute('PRAGMA table_info(SessionTable)')):
        return 'last_msg_type | (coalesce(last_msg_sub_type, 0) << 32)'
    return 'last_msg_type'


def format_msg_type(t):
    base_type, subtype = _split_msg_type(t)
    if base_type == 49:
        return {1: '文本', 5: '链接', 6: '文件', 57: '引用回复',
                33: '小程序', 36: '小程序', 44: '小程序'}.get(subtype, '链接/文件')
    return {
        1: '文本', 3: '图片', 34: '语音', 42: '名片',
        43: '视频', 47: '表情', 48: '位置',
        50: '通话', 66: '名片', 10000: '系统', 10002: '撤回',
    }.get(base_type, f'type={t}')


# ---- 内容解压 ----

def decompress_content(content, ct):
    if ct and ct == 4 and isinstance(content, bytes):
        try:
            return _zstd_dctx.decompress(content).decode('utf-8', errors='replace')
        except Exception:
            return None
    if isinstance(content, bytes):
        try:
            return content.decode('utf-8', errors='replace')
        except Exception:
            return None
    return content


# ---- 内容解析 ----

# 群消息里 system/app 消息的前缀形如 `56108690204@chatroom: <?xml ...>`（冒号后是空格），
# 而普通文本用的是 `wxid_xxx:\n正文`。只在冒号后面紧跟 XML 时才剥前缀，
# 避免把「张三: 你好」这类正常文本误当成发送者前缀。
_GROUP_XML_PREFIX_RE = re.compile(r'^([^\s:]{2,80}):\s*(<\?xml|<msg|<sysmsg|<appmsg).*$', re.S)
_HTML_TAG_RE = re.compile(r'<[^>]{0,4000}>')
_XML_ENTITY_MAP = {'&lt;': '<', '&gt;': '>', '&amp;': '&', '&quot;': '"', '&apos;': "'"}


def _parse_message_content(content, local_type, is_group):
    if content is None:
        return '', ''
    if isinstance(content, bytes):
        return '', '(二进制内容)'
    sender = ''
    text = content
    if is_group and ':\n' in content:
        sender, text = content.split(':\n', 1)
    elif is_group:
        m = _GROUP_XML_PREFIX_RE.match(content.lstrip())
        if m and ('wxid_' in m.group(1) or '@' in m.group(1) or m.group(1).isdigit()):
            sender, text = m.group(1), m.group(2)
    return sender, text


def _collapse_text(text):
    if not text:
        return ''
    return re.sub(r'\s+', ' ', text).strip()


def _unescape(text):
    if not text:
        return ''
    for entity, char in _XML_ENTITY_MAP.items():
        text = text.replace(entity, char)
    return text


def _strip_tags(text):
    """去掉 HTML/XML 标签，保留可读文字（用于系统消息、公众号改名等）。"""
    if not text or '<' not in text:
        return _collapse_text(text)
    text = re.sub(r'<!\[CDATA\[(.*?)\]\]>', r'\1', text, flags=re.S)
    text = _HTML_TAG_RE.sub(' ', text)
    return _collapse_text(_unescape(text))


def _xml_leaf_text(root, *paths):
    """按顺序找第一个非空叶子文本。"""
    for path in paths:
        try:
            el = root.find(path)
        except (SyntaxError, KeyError):
            continue
        if el is None:
            continue
        value = _strip_tags(''.join(el.itertext()))
        if value:
            return value
    return ''


def _fmt_duration(seconds):
    seconds = _parse_int(seconds, 0)
    if seconds <= 0:
        return ''
    hours, rest = divmod(seconds, 3600)
    minutes, secs = divmod(rest, 60)
    if hours:
        return f'{hours}:{minutes:02d}:{secs:02d}'
    return f'{minutes}:{secs:02d}'


def _fmt_size(num_bytes):
    size = _parse_int(num_bytes, 0)
    if size <= 0:
        return ''
    if size >= 1024 * 1024:
        return f'{size / (1024 * 1024):.1f}MB'
    if size >= 10 * 1024:
        return f'{size / 1024:.0f}KB'
    if size >= 1024:
        return f'{size / 1024:.1f}KB'
    return f'{size}B'


def _parse_xml_root(content):
    if not content or len(content) > _XML_PARSE_MAX_LEN or _XML_UNSAFE_RE.search(content):
        return None
    try:
        return ET.fromstring(content)
    except ET.ParseError:
        return None


def _parse_int(value, fallback=0):
    try:
        return int(value)
    except (TypeError, ValueError):
        return fallback


def _format_app_message_text(content, local_type, is_group, chat_username, chat_display_name, names, _display_name_fn, resolve_media=False, db_dir=None, create_time_ts=0):
    if not content or '<appmsg' not in content:
        return None
    _, sub_type = _split_msg_type(local_type)
    root = _parse_xml_root(content)
    if root is None:
        return None
    appmsg = root.find('.//appmsg')
    if appmsg is None:
        return None
    title = _collapse_text(appmsg.findtext('title') or '')
    app_type = _parse_int((appmsg.findtext('type') or '').strip(), _parse_int(sub_type, 0))

    # 微信客户端对不认识的消息类型会写入这条占位文案；直接标成"不支持"，
    # 免得下游把它当成一条真链接收进收集箱。
    if title.startswith('当前微信版本不支持展示该内容'):
        return "[不支持的消息类型] 微信客户端未识别的消息（可能是新版微信新增类型）"

    if app_type == 1:
        return (appmsg.findtext('title') or appmsg.findtext('des') or '[文本]').strip()
    if app_type == 57:
        ref = appmsg.find('.//refermsg')
        ref_content = ''
        ref_display_name = ''
        ref_type = 0
        if ref is not None:
            ref_display_name = (ref.findtext('displayname') or '').strip()
            ref_type = _parse_int((ref.findtext('type') or '').strip(), 0)
            ref_content = _summarize_quoted_content(
                ref.findtext('content') or '', ref_type, names, _display_name_fn
            )
        if len(ref_content) > 160:
            ref_content = ref_content[:160] + "..."
        quote_text = title or "[引用消息]"
        if ref_content:
            prefix = f"回复 {ref_display_name}: " if ref_display_name else "回复: "
            quote_text += f"\n  ↳ {prefix}{ref_content}"
        return quote_text
    if app_type == 6:
        if resolve_media and db_dir and title and os.path.basename(title) == title:
            month = datetime.fromtimestamp(create_time_ts).strftime("%Y-%m")
            target = os.path.join(os.path.dirname(db_dir), "msg", "file", month, title)
            if os.path.isfile(target):
                return f"[文件] {title}\n  {target}"
        return f"[文件] {title}" if title else "[文件]"
    if app_type == 5:
        label = f"[链接] {title}" if title else "[链接]"
        url = (appmsg.findtext("url") or "").strip()
        return f"{label}\n  {url}" if url.startswith(("https://", "http://")) and url != title else label
    if app_type in (33, 36, 44):
        return f"[小程序] {title}" if title else "[小程序]"
    if title:
        return f"[链接/文件] {title}"
    return "[链接/文件]"


def _format_voip_message_text(content):
    if not content or '<voip' not in content:
        return None
    root = _parse_xml_root(content)
    if root is None:
        return "[通话]"
    raw_text = _collapse_text(root.findtext('.//msg') or '')
    if not raw_text:
        return "[通话]"
    status_map = {
        'Canceled': '已取消', 'Line busy': '对方忙线',
        'Call not answered': '未接听', "Call wasn't answered": '未接听',
    }
    if raw_text.startswith('Duration:'):
        duration = raw_text.split(':', 1)[1].strip()
        return f"[通话] 通话时长 {duration}" if duration else "[通话]"
    return f"[通话] {status_map.get(raw_text, raw_text)}"


def _format_voice_message_text(content):
    """语音消息（type 34）是 `<voicemsg voicelength="899" .../>`，同样不能吐 XML。"""
    if not content or '<voicemsg' not in content:
        return None
    root = _parse_xml_root(content)
    if root is None:
        return "[语音]"
    node = root if root.tag == 'voicemsg' else root.find('.//voicemsg')
    if node is None:
        return "[语音]"
    ms = _parse_int(node.get('voicelength'), 0)
    if ms > 0:
        seconds = ms / 1000
        duration = _fmt_duration(seconds) if seconds >= 60 else f"{max(1, round(seconds))}s"
    else:
        duration = ''
    size = _fmt_size(node.get('length'))
    parts = [p for p in (duration, size) if p]
    return f"[语音] {' · '.join(parts)}" if parts else "[语音]"


def _read_varint(data, pos):
    value = shift = 0
    while True:
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if byte < 0x80:
            return value, pos
        shift += 7


def _proto_bytes(data, field):
    """返回 protobuf 中第一个指定编号的 length-delimited 字段，数据异常时返回 None。"""
    pos = 0
    try:
        while pos < len(data):
            key, pos = _read_varint(data, pos)
            wire = key & 7
            if wire == 0:
                _, pos = _read_varint(data, pos)
            elif wire == 2:
                size, pos = _read_varint(data, pos)
                if pos + size > len(data):
                    return None
                if key >> 3 == field:
                    return data[pos:pos + size]
                pos += size
            elif wire in (1, 5):
                pos += 8 if wire == 1 else 4
            else:
                return None
    except IndexError:
        return None
    return None


def _voice_transcript(packed_info):
    """微信自带“语音转文字”的结果存在 packed_info_data 的 5.2 字段。"""
    if not isinstance(packed_info, bytes):
        return None
    result = _proto_bytes(packed_info, 5)
    raw = _proto_bytes(result, 2) if result else None
    if not raw:
        return None
    return ' '.join(raw.decode('utf-8', 'replace').split()) or None


def _format_video_message_text(content):
    """视频消息（type 43）在 4.x 里是 `<videomsg .../>`，不能把 aeskey 直接吐给用户。"""
    if not content or '<videomsg' not in content:
        return None
    root = _parse_xml_root(content)
    if root is None:
        return "[视频]"
    node = root if root.tag == 'videomsg' else root.find('.//videomsg')
    if node is None:
        return "[视频]"
    duration = _fmt_duration(node.get('playlength'))
    size = _fmt_size(node.get('length'))
    parts = [p for p in (duration, size) if p]
    return f"[视频] {' · '.join(parts)}" if parts else "[视频]"


def _format_card_message_text(content):
    """名片 / 企业微信名片（type 42 / 66）。"""
    if not content or '<msg' not in content:
        return None
    root = _parse_xml_root(content)
    if root is None:
        return "[名片]"
    nickname = (root.get('nickname') or root.get('nick_name') or '').strip()
    username = (root.get('username') or '').strip()
    if nickname and username:
        return f"[名片] {nickname} ({username})"
    if nickname:
        return f"[名片] {nickname}"
    return f"[名片] {username}" if username else "[名片]"


def _format_location_message_text(content):
    """位置消息（type 48）。"""
    if not content or '<location' not in content:
        return None
    root = _parse_xml_root(content)
    if root is None:
        return "[位置]"
    node = root if root.tag == 'location' else root.find('.//location')
    if node is None:
        return "[位置]"
    label = (node.get('label') or '').strip()
    poi = (node.get('poiname') or '').strip()
    title = label or poi
    if label and poi and poi != label:
        return f"[位置] {poi} · {label}"
    return f"[位置] {title}" if title else "[位置]"


_SYSMSG_PLACEHOLDER_RE = re.compile(r'\$[A-Za-z0-9_]{1,30}\$')


def _format_sysmsg_template(block, names=None, display_name_fn=None):
    """sysmsgtemplate：优先用 plain，否则用 template 并把 $username$ 换成昵称。"""
    if block is None:
        return ''
    plain = _xml_leaf_text(block, './/plain')
    if plain:
        return plain

    template_el = block.find('.//template')
    template = _strip_tags(''.join(template_el.itertext())) if template_el is not None else ''
    if not template:
        return ''

    # link_list 里 link@name 对应模板里的 $name$，memberlist 给出 username 列表
    replacements = {}
    for link in block.findall('.//link_list/link'):
        key = (link.get('name') or '').strip()
        if not key:
            continue
        display = ''
        member = link.find('.//memberlist/member/username')
        if member is not None and member.text:
            raw = member.text.strip()
            if display_name_fn and names is not None:
                try:
                    display = display_name_fn(raw, names)
                except Exception:
                    display = ''
            display = display or raw
        if display:
            replacements[f'${key}$'] = display
    for key, value in replacements.items():
        template = template.replace(key, value)
    return template


def _format_system_message_text(content, names=None, display_name_fn=None):
    """系统消息（type 10000）：XML 的 sysmsg 和人话文本都要能出可读结果。"""
    if not content:
        return "[系统]"
    if '<sysmsg' not in content and '<msg' not in content:
        text = _strip_tags(content)
        return f"[系统] {text}" if text else "[系统]"

    root = _parse_xml_root(content)
    if root is None:
        return "[系统]"

    sysmsg_type = (root.get('type') or '').strip()
    if not sysmsg_type:
        inner = root.find('.//sysmsg')
        if inner is not None:
            sysmsg_type = (inner.get('type') or '').strip()

    text = ''
    if sysmsg_type == 'revokemsg':
        text = _xml_leaf_text(root, './/revokemsg/content', './/replacemsg', './/content')
    elif sysmsg_type == 'sysmsgtemplate':
        text = _format_sysmsg_template(root.find('.//sysmsgtemplate'), names, display_name_fn)
    elif sysmsg_type == 'mmchatroomtopmsg':
        text = '群公告已更新'
    elif sysmsg_type == 'delchatroommember':
        text = _xml_leaf_text(root, './/delchatroommember/plain', './/plain')
    elif sysmsg_type == 'paymsg':
        text = _xml_leaf_text(root, './/content', './/plain')
    else:
        text = _xml_leaf_text(root, './/plain', './/content', './/text', './/replacemsg')

    if not text:
        text = _strip_tags(''.join(root.itertext()))
    text = _SYSMSG_PLACEHOLDER_RE.sub('某人', text) if text else ''
    return f"[系统] {text}" if text else "[系统]"


_QUOTE_GROUP_PREFIX_RE = re.compile(r'^[^\s:<>]{2,80}:\s*(?=<)')
_XML_SNIFF_RE = re.compile(r'^<\?xml|<msg\b|<img\b|<appmsg\b|<sysmsg\b|<videomsg\b')


def _summarize_quoted_content(ref_content, ref_type, names=None, display_name_fn=None):
    """引用消息里被引用的原文：非文本类型要折叠成标签，不能整段 XML 贴进去。"""
    ref_type = _parse_int(ref_type, 0)
    raw = (ref_content or '').strip()
    if not raw:
        return ''

    # 群聊里的被引用内容可能带 `username: ` 前缀（如 `igenfang: <img aeskey=...>`）
    prefix = _QUOTE_GROUP_PREFIX_RE.match(raw)
    if prefix:
        raw = raw[prefix.end():].lstrip()

    if not _XML_SNIFF_RE.match(raw):
        return _collapse_text(raw)

    if ref_type == 3:
        return '[图片]'
    if ref_type == 34:
        return '[语音]'
    if ref_type == 43:
        return _format_video_message_text(raw) or '[视频]'
    if ref_type == 47:
        return '[表情]'
    if ref_type == 48:
        return _format_location_message_text(raw) or '[位置]'
    if ref_type in (42, 66):
        return _format_card_message_text(raw) or '[名片]'
    if ref_type == 49:
        appmsg_text = _format_app_message_text(
            raw, 49, False, '', '', names or {}, display_name_fn or (lambda u, n: u)
        )
        if appmsg_text:
            return appmsg_text
    if ref_type == 50:
        return _format_voip_message_text(raw) or '[通话]'
    if ref_type == 10000:
        return _format_system_message_text(raw, names, display_name_fn)
    return '[非文本消息]'


def _sanitize_text(text, names=None, display_name_fn=None):
    """兜底：任何还剩 XML/HTML 的文本都折叠掉，绝不把 aeskey 之类泄给调用方。"""
    if not text or '<' not in text:
        return text
    if '<sysmsg' in text:
        return _format_system_message_text(text, names, display_name_fn)
    stripped = _strip_tags(text)
    if not stripped:
        return '[非文本内容]'
    return stripped


def _image_path(db_dir, chat_username, create_time_ts, packed_info):
    """BoCodeLab 252ed5e: never substitute a random file from the month."""
    if not chat_username or not isinstance(packed_info, bytes):
        return None
    digest = hashlib.md5(chat_username.encode()).hexdigest()
    month = datetime.fromtimestamp(create_time_ts).strftime("%Y-%m")
    folder = os.path.join(os.path.dirname(db_dir), "msg", "attach", digest, month, "Img")
    tokens = set(re.findall(rb"(?<![0-9a-fA-F])[0-9a-fA-F]{32}(?![0-9a-fA-F])", packed_info))
    matches = []
    for token in tokens:
        for suffix in (".dat", "_h.dat", "_t.dat"):
            path = os.path.join(folder, token.decode("ascii").lower() + suffix)
            if os.path.isfile(path):
                matches.append(path)
                break
    return matches[0] if len(matches) == 1 else None


def _format_message_text(local_id, local_type, content, is_group, chat_username, chat_display_name, names, display_name_fn, db_dir=None, create_time_ts=0, resolve_media=False, packed_info=None):
    sender, text = _parse_message_content(content, local_type, is_group)
    base_type, _ = _split_msg_type(local_type)

    if base_type == 3:
        path = _image_path(db_dir, chat_username, create_time_ts, packed_info) if resolve_media and db_dir else None
        text = f"[图片] {path}" if path else f"[图片] (local_id={local_id})"
    elif base_type == 47:
        text = "[表情]"
    elif base_type == 50:
        text = _format_voip_message_text(text) or "[通话]"
    elif base_type == 49:
        text = _format_app_message_text(
            text, local_type, is_group, chat_username, chat_display_name, names, display_name_fn,
            resolve_media=resolve_media, db_dir=db_dir, create_time_ts=create_time_ts
        ) or "[链接/文件]"
    elif base_type == 43:
        text = _format_video_message_text(text) or "[视频]"
    elif base_type == 34:
        text = _format_voice_message_text(text) or "[语音]"
    elif base_type in (42, 66):
        text = _format_card_message_text(text) or "[名片]"
    elif base_type == 48:
        text = _format_location_message_text(text) or "[位置]"
    elif base_type == 10000:
        text = _format_system_message_text(text, names, display_name_fn)
    elif base_type == 10002:
        text = _format_system_message_text(text, names, display_name_fn)
    elif base_type != 1:
        type_label = format_msg_type(local_type)
        text = f"[{type_label}] {text}" if text else f"[{type_label}]"
    if base_type != 1:
        text = _sanitize_text(text, names, display_name_fn)
    if base_type == 34:
        # 转写是纯文本，放在 XML 清理之后拼接，避免尖括号内容被当标签删掉。
        transcript = _voice_transcript(packed_info)
        text = f"{text} · 转写：{transcript}" if transcript else f"{text} · 未转写"
    return sender, text


# ---- Name2Id ----

def _load_name2id_maps(conn):
    id_to_username = {}
    try:
        rows = conn.execute("SELECT rowid, user_name FROM Name2Id").fetchall()
    except sqlite3.Error:
        return id_to_username
    for rowid, user_name in rows:
        if not user_name:
            continue
        id_to_username[rowid] = user_name
    return id_to_username


# ---- 发送者解析 ----

def _resolve_sender_label(real_sender_id, sender_from_content, is_group, chat_username, chat_display_name, names, id_to_username, display_name_fn):
    sender_username = id_to_username.get(real_sender_id, '')
    if is_group:
        if sender_username and sender_username != chat_username:
            return display_name_fn(sender_username, names)
        if sender_from_content:
            return display_name_fn(sender_from_content, names)
        return ''
    if sender_username == chat_username:
        return chat_display_name
    if sender_username:
        return display_name_fn(sender_username, names)
    return ''


# ---- SQL 查询 ----

def _build_message_filters(start_ts=None, end_ts=None, keyword='', msg_type_filter=None, voice_text=False):
    clauses = []
    params = []
    if start_ts is not None:
        clauses.append('create_time >= ?')
        params.append(start_ts)
    if end_ts is not None:
        clauses.append('create_time <= ?')
        params.append(end_ts)
    if msg_type_filter is not None:
        base_type = msg_type_filter[0]
        if msg_type_filter == (1,):
            clauses.append('((local_type & 0xFFFFFFFF) = ? OR local_type = ?)')
            params.extend((1, (1 << 32) | 49))
        else:
            clauses.append('(local_type & 0xFFFFFFFF) = ?')
            params.append(base_type)
        if len(msg_type_filter) > 1:
            clauses.append('((local_type >> 32) & 0xFFFFFFFF) = ?')
            params.append(msg_type_filter[1])
    if keyword:
        # Apply time/type filters first. Decode before ordering and pagination.
        match = """CASE WHEN typeof(message_content) = 'blob'
            THEN wechat_text(message_content, WCDB_CT_message_content)
            ELSE message_content END LIKE ?"""
        params.append(f'%{keyword}%')
        if voice_text:
            match = f"""({match} OR ((local_type & 0xFFFFFFFF) = 34
                AND wechat_voice(packed_info_data) LIKE ?))"""
            params.append(f'%{keyword}%')
        clauses.append(match)
    return clauses, params


def _packed_info_column(conn, table_name):
    columns = conn.execute(f'PRAGMA table_info([{table_name}])')
    return 'packed_info_data' if any(col[1] == 'packed_info_data' for col in columns) else 'NULL'


def _query_messages(conn, table_name, start_ts=None, end_ts=None, keyword='', limit=20, offset=0, msg_type_filter=None, bounds=None):
    if not _is_safe_msg_table_name(table_name):
        raise ValueError(f'非法消息表名: {table_name}')
    packed = _packed_info_column(conn, table_name)
    clauses, params = _build_message_filters(start_ts, end_ts, keyword, msg_type_filter,
                                             voice_text=packed != 'NULL')
    if bounds is not None:
        lo, hi = bounds
        if start_ts is not None:
            clauses.append('sort_seq >= ?')
            params.append(start_ts * 1000 + lo)
        if end_ts is not None:
            clauses.append('sort_seq <= ?')
            params.append(end_ts * 1000 + hi)
    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ''
    sql = f"""
        SELECT local_id, local_type, create_time, real_sender_id, message_content,
               WCDB_CT_message_content, {packed}
        FROM [{table_name}]
        {where_sql}
        ORDER BY create_time DESC, local_id DESC
    """
    if limit is None:
        return conn.execute(sql, params).fetchall()
    sql += "\n        LIMIT ? OFFSET ?"
    return conn.execute(sql, (*params, limit, offset)).fetchall()


# ---- 时间解析 ----

def parse_time_value(value, field_name, is_end=False):
    value = (value or '').strip()
    if not value:
        return None
    formats = [
        ('%Y-%m-%d %H:%M:%S', False),
        ('%Y-%m-%d %H:%M', False),
        ('%Y-%m-%d', True),
    ]
    for fmt, date_only in formats:
        try:
            dt = datetime.strptime(value, fmt)
            if date_only and is_end:
                dt = dt.replace(hour=23, minute=59, second=59)
            return int(dt.timestamp())
        except ValueError:
            continue
    raise ValueError(f"{field_name} 格式无效: {value}。支持 YYYY-MM-DD / YYYY-MM-DD HH:MM / YYYY-MM-DD HH:MM:SS")


def parse_time_range(start_time='', end_time=''):
    start_ts = parse_time_value(start_time, 'start_time', is_end=False)
    end_ts = parse_time_value(end_time, 'end_time', is_end=True)
    if start_ts is not None and end_ts is not None and start_ts > end_ts:
        raise ValueError('start_time 不能晚于 end_time')
    return start_ts, end_ts


def validate_pagination(limit, offset=0, limit_max=_QUERY_LIMIT_MAX):
    if limit <= 0:
        raise ValueError("limit 必须大于 0")
    if limit_max is not None and limit > limit_max:
        raise ValueError(f"limit 不能大于 {limit_max}")
    if offset < 0:
        raise ValueError("offset 不能小于 0")


# ---- 聊天上下文 ----

def resolve_chat_context(chat_name, msg_db_keys, cache, decrypted_dir):
    from .contacts import resolve_username, get_contact_names
    username = resolve_username(chat_name, cache, decrypted_dir)
    if not username:
        return None
    names = get_contact_names(cache, decrypted_dir)
    display_name = names.get(username, username)
    message_tables = _find_msg_tables_for_user(username, msg_db_keys, cache)
    if not message_tables:
        return {
            'query': chat_name, 'username': username, 'display_name': display_name,
            'db_path': None, 'table_name': None, 'message_tables': [],
            'is_group': '@chatroom' in username,
        }
    primary = message_tables[0]
    return {
        'query': chat_name, 'username': username, 'display_name': display_name,
        'db_path': primary['db_path'], 'table_name': primary['table_name'],
        'message_tables': message_tables, 'is_group': '@chatroom' in username,
    }


def _iter_table_contexts(ctx):
    tables = ctx.get('message_tables') or []
    if not tables and ctx.get('db_path') and ctx.get('table_name'):
        tables = [{'db_path': ctx['db_path'], 'table_name': ctx['table_name']}]
    for table in tables:
        yield {
            'query': ctx['query'], 'username': ctx['username'], 'display_name': ctx['display_name'],
            'db_path': table['db_path'], 'table_name': table['table_name'],
            'is_group': ctx['is_group'],
        }


def _candidate_page_size(limit, offset):
    return limit + offset


def _page_ranked_entries(entries, limit, offset):
    # 排序键必须和 SQL 的 `ORDER BY create_time DESC, local_id DESC` 完全一致。
    # 只在 Python 侧按时间排、SQL 侧却按 local_id 截断时，边界处的并列消息
    # 会在两页里被切错（实测跨 4 个分片的群，翻页与整页结果对不上）。
    ordered = sorted(entries, key=lambda item: (item[0], item[1]), reverse=True)
    paged = ordered[offset:offset + limit]
    paged.sort(key=lambda item: (item[0], item[1]))
    return paged


# ---- 构建行 ----

def _build_history_line(row, ctx, names, id_to_username, display_name_fn, resolve_media=False, db_dir=None):
    local_id, local_type, create_time, real_sender_id, content, ct = row[:6]
    time_str = datetime.fromtimestamp(create_time).strftime('%Y-%m-%d %H:%M')
    content = decompress_content(content, ct)
    if content is None:
        content = '(无法解压)'
    sender, text = _format_message_text(
        local_id, local_type, content, ctx['is_group'], ctx['username'], ctx['display_name'], names, display_name_fn,
        db_dir=db_dir, create_time_ts=create_time, resolve_media=resolve_media,
        packed_info=row[6] if len(row) > 6 else None,
    )
    sender_label = _resolve_sender_label(
        real_sender_id, sender, ctx['is_group'], ctx['username'], ctx['display_name'], names, id_to_username, display_name_fn
    )
    if sender_label:
        return create_time, local_id, f'[{time_str}] {sender_label}: {text}'
    return create_time, local_id, f'[{time_str}] {text}'


def _build_search_entry(row, ctx, names, id_to_username, display_name_fn, resolve_media=False, db_dir=None):
    local_id, local_type, create_time, real_sender_id, content, ct = row[:6]
    content = decompress_content(content, ct)
    if content is None:
        return None
    sender, text = _format_message_text(
        local_id, local_type, content, ctx['is_group'], ctx['username'], ctx['display_name'], names, display_name_fn,
        db_dir=db_dir, create_time_ts=create_time, resolve_media=resolve_media,
        packed_info=row[6] if len(row) > 6 else None,
    )
    if text and len(text) > 300:
        text = text[:300] + '...'
    sender_label = _resolve_sender_label(
        real_sender_id, sender, ctx['is_group'], ctx['username'], ctx['display_name'], names, id_to_username, display_name_fn
    )
    time_str = datetime.fromtimestamp(create_time).strftime('%Y-%m-%d %H:%M')
    entry = f"[{time_str}] [{ctx['display_name']}]"
    if sender_label:
        entry += f" {sender_label}:"
    entry += f" {text}"
    return create_time, local_id, entry


# ---- 聊天记录查询 ----

def collect_chat_history(ctx, names, display_name_fn, start_ts=None, end_ts=None, limit=20, offset=0, msg_type_filter=None, resolve_media=False, db_dir=None):
    collected = []
    failures = []
    candidate_limit = _candidate_page_size(limit, offset)
    batch_size = min(candidate_limit, _HISTORY_QUERY_BATCH_SIZE)

    for table_ctx in _iter_table_contexts(ctx):
        try:
            with closing(sqlite3.connect(table_ctx['db_path'])) as conn:
                id_to_username = _load_name2id_maps(conn)
                fetch_offset = 0
                before = len(collected)
                while len(collected) - before < candidate_limit:
                    rows = _query_messages(conn, table_ctx['table_name'], start_ts=start_ts, end_ts=end_ts, limit=batch_size, offset=fetch_offset, msg_type_filter=msg_type_filter)
                    if not rows:
                        break
                    fetch_offset += len(rows)
                    for row in rows:
                        try:
                            collected.append(_build_history_line(row, table_ctx, names, id_to_username, display_name_fn, resolve_media=resolve_media, db_dir=db_dir))
                        except Exception as e:
                            failures.append(f"local_id={row[0]}: {e}")
                        if len(collected) - before >= candidate_limit:
                            break
                    if len(rows) < batch_size:
                        break
        except Exception as e:
            failures.append(f"{table_ctx['db_path']}: {e}")

    paged = _page_ranked_entries(collected, limit, offset)
    return [entry[2] for entry in paged], failures


# ---- 搜索查询 ----

def _collect_search_entries(conn, contexts, names, keyword, display_name_fn, start_ts=None, end_ts=None, candidate_limit=20, msg_type_filter=None, bounds=None):
    collected = []
    failures = []
    id_to_username = _load_name2id_maps(conn)
    batch_size = candidate_limit
    undecodable = 0

    def search_text(content, ct):
        nonlocal undecodable
        text = decompress_content(content, ct) if ct in (None, 0, 4) else None
        if text is None:
            undecodable += 1
        return text

    conn.create_function("wechat_text", 2, search_text, deterministic=True)
    conn.create_function("wechat_voice", 1, _voice_transcript, deterministic=True)

    for ctx in contexts:
        try:
            fetch_offset = 0
            before = len(collected)
            while len(collected) - before < candidate_limit:
                rows = _query_messages(
                    conn, ctx['table_name'], start_ts=start_ts, end_ts=end_ts, keyword=keyword,
                    limit=batch_size, offset=fetch_offset, msg_type_filter=msg_type_filter,
                    bounds=(bounds or {}).get(ctx['table_name']),
                )
                if not rows:
                    break
                fetch_offset += len(rows)
                for row in rows:
                    formatted = _build_search_entry(row, ctx, names, id_to_username, display_name_fn)
                    if formatted:
                        collected.append(formatted)
                        if len(collected) - before >= candidate_limit:
                            break
                if len(rows) < batch_size:
                    break
        except Exception as e:
            failures.append(f"{ctx['display_name']}: {e}")
    if undecodable:
        failures.append(f"解压失败或不支持的压缩类型：{undecodable} 次，搜索结果可能不完整")
    return collected, failures


def collect_chat_search(ctx, names, keyword, display_name_fn, start_ts=None, end_ts=None, candidate_limit=20, msg_type_filter=None):
    contexts_by_db = {}
    for table_ctx in _iter_table_contexts(ctx):
        contexts_by_db.setdefault(table_ctx['db_path'], []).append(table_ctx)

    return _search_sources(contexts_by_db, names, keyword, display_name_fn,
                           start_ts, end_ts, candidate_limit, msg_type_filter)


def _search_sources(sources, names, keyword, display_name_fn, start_ts, end_ts,
                    candidate_limit, msg_type_filter):
    collected, failures = [], []
    with ExitStack() as stack:
        readers = []
        for path, contexts in sources.items():
            try:
                conn, snapshot = stack.enter_context(search_reader(path))
                if contexts is None:
                    contexts = _load_search_contexts_from_db(conn, path, names)
                tables = [c['table_name'] for c in contexts if _is_safe_msg_table_name(c['table_name'])]
                bounds = time_bounds(conn, path, snapshot, tables)
                readers.append((conn, contexts, bounds))
            except (OSError, sqlite3.Error) as exc:
                failures.append(f"{path}: {exc}")

        # All shards must finish the newer interval before we can stop. Keep
        # the same read snapshots for the older interval, including offset pages.
        windows = [(start_ts, end_ts)]
        if start_ts is None:
            cutoff = (end_ts if end_ts is not None else int(time.time())) - 7 * 86400
            windows = [(cutoff, end_ts), (None, cutoff - 1)]
        for lower, upper in windows:
            for conn, contexts, bounds in readers:
                rows, errors = _collect_search_entries(
                    conn, contexts, names, keyword, display_name_fn, lower, upper,
                    candidate_limit, msg_type_filter, bounds)
                collected.extend(rows)
                failures.extend(errors)
            if len(collected) >= candidate_limit:
                break
    return collected, failures


def search_all_messages(msg_db_keys, cache, names, keyword, display_name_fn, start_ts=None, end_ts=None, candidate_limit=20, msg_type_filter=None):
    sources, missing = {}, []
    for key in msg_db_keys:
        path = cache.get(key)
        if path:
            sources[path] = None
        else:
            missing.append(f"{key}: 无法读取消息库")
    entries, failures = _search_sources(sources, names, keyword, display_name_fn,
                                        start_ts, end_ts, candidate_limit, msg_type_filter)
    return entries, missing + failures


def _load_search_contexts_from_db(conn, db_path, names):
    tables = conn.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'Msg_%'"
    ).fetchall()
    table_to_username = {}
    try:
        for (user_name,) in conn.execute("SELECT user_name FROM Name2Id").fetchall():
            if not user_name:
                continue
            table_hash = hashlib.md5(user_name.encode()).hexdigest()
            table_to_username[f"Msg_{table_hash}"] = user_name
    except sqlite3.Error:
        pass
    contexts = []
    for (table_name,) in tables:
        username = table_to_username.get(table_name, '')
        display_name = names.get(username, username) if username else table_name
        contexts.append({
            'query': display_name, 'username': username, 'display_name': display_name,
            'db_path': db_path, 'table_name': table_name, 'is_group': '@chatroom' in username,
        })
    return contexts


# ---- 多聊天上下文解析 ----

def resolve_chat_contexts(chat_names, msg_db_keys, cache, decrypted_dir):
    resolved = []
    unresolved = []
    missing_tables = []
    seen = set()
    for chat_name in chat_names:
        name = (chat_name or '').strip()
        if not name:
            unresolved.append('(空)')
            continue
        ctx = resolve_chat_context(name, msg_db_keys, cache, decrypted_dir)
        if not ctx:
            unresolved.append(name)
            continue
        if not ctx['message_tables']:
            missing_tables.append(ctx['display_name'])
            continue
        if ctx['username'] in seen:
            continue
        seen.add(ctx['username'])
        resolved.append(ctx)
    return resolved, unresolved, missing_tables


# ---- 聊天统计 ----

def collect_chat_stats(ctx, names, display_name_fn, start_ts=None, end_ts=None):
    """聚合统计指定聊天的消息数据。

    返回: {
        total, type_breakdown: {type_name: count},
        top_senders: [{name, count}],
        hourly: {0:N, ..., 23:N}
    }
    """
    total = 0
    type_counts = {}
    sender_counts = {}
    hourly_counts = {}

    for table_ctx in _iter_table_contexts(ctx):
        try:
            with closing(sqlite3.connect(table_ctx['db_path'])) as conn:
                id_to_username = _load_name2id_maps(conn)
                tbl = table_ctx['table_name']
                if not _is_safe_msg_table_name(tbl):
                    continue

                where_parts = []
                params = []
                if start_ts is not None:
                    where_parts.append('create_time >= ?')
                    params.append(start_ts)
                if end_ts is not None:
                    where_parts.append('create_time <= ?')
                    params.append(end_ts)
                where_sql = f"WHERE {' AND '.join(where_parts)}" if where_parts else ''

                # 总数 + 类型分布
                for bt, cnt in conn.execute(
                    f"SELECT local_type, COUNT(*) FROM [{tbl}] {where_sql} GROUP BY local_type",
                    params
                ).fetchall():
                    label = format_msg_type(bt)
                    type_counts[label] = type_counts.get(label, 0) + cnt
                    total += cnt

                # 发送者排名
                for sid, cnt in conn.execute(
                    f"SELECT real_sender_id, COUNT(*) FROM [{tbl}] {where_sql} GROUP BY real_sender_id ORDER BY COUNT(*) DESC LIMIT 20",
                    params
                ).fetchall():
                    uname = id_to_username.get(sid, str(sid))
                    if uname:
                        sender_counts[uname] = sender_counts.get(uname, 0) + cnt

                # 24小时分布
                for h, cnt in conn.execute(
                    f"SELECT cast(strftime('%H', create_time, 'unixepoch', 'localtime') as integer), COUNT(*) FROM [{tbl}] {where_sql} GROUP BY cast(strftime('%H', create_time, 'unixepoch', 'localtime') as integer)",
                    params
                ).fetchall():
                    if h is not None:
                        hourly_counts[h] = hourly_counts.get(h, 0) + cnt
        except Exception:
            pass

    top_senders = sorted(sender_counts.items(), key=lambda x: x[1], reverse=True)[:10]
    top_senders = [{'name': display_name_fn(u, names), 'count': c} for u, c in top_senders]

    hourly = {h: hourly_counts.get(h, 0) for h in range(24)}

    return {
        'total': total,
        'type_breakdown': dict(sorted(type_counts.items(), key=lambda x: x[1], reverse=True)),
        'top_senders': top_senders,
        'hourly': hourly,
    }
