# SPDX-License-Identifier: Apache-2.0
"""Separate durable cursor, owner and queues; no sharing with Feishu state."""
import json
import time
from .state import State
from .files import filename


class WeixinState(State):
    def __init__(self, directory, clock=time.time):
        super().__init__(directory, clock=clock)
        self.last_poll_at: float | None = None

    def initialize(self, credentials, baseline):
        with self.lock, self.db:
            expected = {'open_id': credentials['user_id'], 'chat_id': credentials['user_id']}
            if self.owner() and self.owner() != expected:
                raise ValueError('owner_change_requires_new_state')
            self._put('owner', expected)
            if self.get('baseline_seq') is None:
                self._put('baseline_seq', baseline)
                self._put('attachment_baseline_seq', baseline)
                self._put('weixin_cursor', credentials.get('cursor', ''))
                self._put('weixin_context', {'token': credentials.get('context_token'),
                    'updated': credentials.get('context_updated', 0), 'version': 1})
                self._put('enabled_at', time.time())

    def _row_quote_summary(self, row) -> str:
        if not row:
            return ""
        text = row['text'] if row['text'] else ""
        if text:
            return text
        if row['kind'] == 'file':
            try:
                payload = json.loads(row['payload'] or '{}')
            except (ValueError, TypeError):
                return "[附件]"
            if payload.get('media_kind') == 'image':
                caption = (payload.get('caption') or '').strip()
                return f"[图片] {caption}" if caption else "[图片]"
            name = payload.get('filename')
            return f"[文件: {name}]" if name else "[文件]"
        return ""

    def _ref_prefix(self, ref) -> str:
        if not isinstance(ref, dict):
            return ""
        mi = ref.get("message_item")
        if isinstance(mi, list):
            mi = next((x for x in mi if isinstance(x, dict)), {}) or {}
        if not isinstance(mi, dict):
            mi = {}
        raw = (
            (mi.get("text_item") or {}).get("text")
            or (mi.get("voice_item") or {}).get("text")
            or ref.get("title")
            or ""
        )
        if not raw:
            ref_id = str(mi.get("msg_id") or ref.get("msg_id") or "")
            if ref_id:
                row = self.db.execute(
                    "SELECT text, kind, payload FROM outbox WHERE remote_id=? ORDER BY rowid DESC LIMIT 1",
                    (ref_id,)).fetchone()
                if not row:
                    row = self.db.execute(
                        "SELECT text, kind, payload FROM inbox WHERE id LIKE ? ORDER BY rowid DESC LIMIT 1",
                        ("wx:" + ref_id + ":%",)).fetchone()
                raw = self._row_quote_summary(row)
        raw = str(raw).strip()
        if not raw:
            return ""
        if len(raw) > 500:
            raw = raw[:500] + "…"
        return f"[引用：{raw}]\n"

    def _extract_ref(self, msg, items):
        if msg.get('ref_msg'):
            return msg.get('ref_msg')
        for item in items:
            if isinstance(item, dict) and item.get('ref_msg'):
                return item.get('ref_msg')
        return None

    def ingest(self, result, user_id, max_chars=20000, *, status_provider=None, filter_provider=None, on_command=None):
        # Cursor and every accepted message commit together. Replayed pages
        # cannot re-submit a Muse task; context updates also persist atomically.
        now = time.time()
        self.last_poll_at = now
        msgs = result.get('msgs') or []
        new_cursor = result.get('get_updates_buf')
        with self.lock:
            if self.owner() != {'open_id': user_id, 'chat_id': user_id}:
                raise ValueError('owner_not_initialized')
            current_cursor = self.get('weixin_cursor', '')
            if not msgs and (not new_cursor or new_cursor == current_cursor):
                return
        pending_commands: list[tuple[str, str, str]] = []
        with self.lock, self.db:
            if self.owner() != {'open_id': user_id, 'chat_id': user_id}:
                raise ValueError('owner_not_initialized')
            for msg in msgs:
                if (msg.get('from_user_id') != user_id or msg.get('message_type') != 1
                        or msg.get('group_id') or msg.get('message_state') not in (None, 2)):
                    continue
                mid = str(msg.get('message_id') or '')
                if not mid or len(mid) > 128:
                    continue
                # Discard the pre-onboarding backlog, even if the cursor was old.
                created = msg.get('create_time_ms')
                if isinstance(created, (int, float)) and created / 1000 < self.get('enabled_at', 0):
                    continue
                seen_key = 'wx-received:' + mid
                if self.get(seen_key):
                    continue
                context = self.get('weixin_context', {})
                if msg.get('context_token'):
                    version = context.get('version', 0) + 1
                    self._put('weixin_context', {'token': msg['context_token'], 'updated': now, 'version': version})
                    self._refresh_blocked_media()
                    self.db.execute("UPDATE outbox SET state='pending',next_attempt=0,error=NULL WHERE state='blocked'")
                items = (msg.get('item_list') or [])[:100]
                images = [item['image_item'] for item in items if item.get('type') == 2 and isinstance(item.get('image_item'), dict)]
                caption = ''.join((item.get('text_item') or {}).get('text', '') for item in items if item.get('type') == 1)
                if images:
                    ref = self._extract_ref(msg, items)
                    if ref:
                        caption = self._ref_prefix(ref) + caption
                    self._insert_incoming('wx:' + mid + ':images', user_id, '', 'file', {'media_kind':'image',
                        'caption':caption,'images':[{'file_key':image,'filename':'image','size':None} for image in images]})
                for index, item in enumerate(items):
                    key = 'wx:' + mid + ':' + str(index)
                    item_type = item.get('type')
                    if item_type == 1:
                        if images:
                            continue
                        raw_text = (item.get('text_item') or {}).get('text')
                        if not isinstance(raw_text, str) or not raw_text.strip():
                            continue
                        cmd = raw_text.strip()
                        if cmd == '/status':
                            if callable(status_provider):
                                reply = status_provider()
                            else:
                                counts = self.counts()
                                unknown = counts['inbox'].get('unknown', 0) + counts['outbox'].get('unknown', 0)
                                blocked = counts['outbox'].get('blocked', 0)
                                reply = f'微信桥接运行中。单文件上限 200 MiB；待核对 {unknown} 条；待会话恢复 {blocked} 条。'
                            self._queue_text('status:' + key, user_id, reply)
                            continue
                        if cmd == '/help':
                            self._queue_text('help:' + key, user_id,
                                '【Muse 微信桥指令】\n'
                                '• /status — 查看连接与队列状态\n'
                                '• /filter — 查看或开关出站过滤（/filter on|off|reload）\n'
                                '• /wake — 立即唤醒 Muse VM\n'
                                '• /help — 查看此帮助\n'
                                '支持：文字、引用回复、语音（自动转文字）、图片（单批最多 10 张）、普通文件（≤ 200 MiB）。')
                            continue
                        if cmd == '/filter' or cmd.startswith('/filter '):
                            arg = cmd[7:].strip().lower()
                            if arg in ('on', 'off'):
                                self._put('filter_enabled', arg == 'on')
                                if callable(filter_provider):
                                    reply = filter_provider('status')
                                else:
                                    reply = '出站内容过滤已开启。' if arg == 'on' else '出站内容过滤已暂停。'
                            elif arg in ('', 'status', 'reload'):
                                action = 'reload' if arg == 'reload' else 'status'
                                if callable(filter_provider):
                                    reply = filter_provider(action)
                                else:
                                    enabled = bool(self.get('filter_enabled', True))
                                    reply = f'出站内容过滤：{"已开启" if enabled else "已暂停"}。'
                            else:
                                reply = '用法：/filter 查看状态；/filter on 开启；/filter off 暂停；/filter reload 重载词库。'
                            self._queue_text('filter:' + key, user_id, reply)
                            continue
                        if cmd == '/wake':
                            if callable(on_command):
                                pending_commands.append(('wake', key, user_id))
                            else:
                                self._queue_text('wake:' + key, user_id, '正在尝试唤醒 Muse VM。')
                            continue
                        text = raw_text
                        ref = item.get('ref_msg') or msg.get('ref_msg')
                        if ref:
                            text = self._ref_prefix(ref) + text
                        if len(text) > max_chars:
                            self._queue_text('oversize:' + key, user_id, '这条文字太长，请分成几条发送。')
                        else:
                            self._insert_incoming(key, user_id, text, 'text', {})
                    elif item_type == 3 and isinstance(item.get('voice_item'), dict):
                        voice_text = (item['voice_item'].get('text') or '').strip()
                        if voice_text:
                            ref = item.get('ref_msg') or msg.get('ref_msg')
                            prefix = self._ref_prefix(ref) if ref else ''
                            text = f'{prefix}[语音] {voice_text}'
                            if len(text) > max_chars:
                                self._queue_text('oversize:' + key, user_id, '这条语音转文字太长，请分段发送。')
                            else:
                                self._insert_incoming(key, user_id, text, 'text', {})
                        else:
                            self._queue_text('unsupported:' + key, user_id,
                                '收到语音消息，但微信未返回语音转文字内容；请改发文字，或将音频作为文件附件发送。')
                    elif item_type == 4 and isinstance(item.get('file_item'), dict):
                        file = item['file_item']
                        try:
                            size = int(file['len']) if file.get('len') is not None else None
                        except (TypeError, ValueError):
                            size = -1
                        self._insert_incoming(key, user_id, '', 'file', {
                            'filename': filename(file.get('file_name')), 'file_key': file, 'size': size})
                    elif item_type != 2 or not isinstance(item.get('image_item'), dict):
                        self._queue_text('unsupported:' + key, user_id,
                            '目前支持文字、语音（自动转文字）、图片和普通文件附件。视频请先以文件附件发送。')
                self._put(seen_key, True)
                self._put('last_weixin_incoming_at', now)
            if new_cursor and new_cursor != current_cursor:
                self._put('weixin_cursor', new_cursor)
        for cmd_name, key, chat_id in pending_commands:
            try:
                on_command(cmd_name, key, chat_id)
            except Exception:
                pass

    def _insert_incoming(self, key, user, text, kind, payload):
        import uuid
        self.db.execute("INSERT OR IGNORE INTO inbox(id,chat_id,text,request_id,created,kind,payload) VALUES (?,?,?,?,?,?,?)",
            (key, user, text, str(uuid.uuid5(uuid.NAMESPACE_URL, 'muse-weixin:' + key)),
             self.clock(), kind, json.dumps(payload, ensure_ascii=False)))

    def claim_outgoing(self):
        with self.lock, self.db:
            row = self.db.execute("SELECT * FROM outbox WHERE state='pending' AND next_attempt<=? ORDER BY rowid LIMIT 1",
                (self.clock(),)).fetchone()
            if not row:
                return None
            self.db.execute("UPDATE outbox SET state='preparing',attempts=attempts+1 WHERE id=?", (row['id'],))
            return dict(row)

    def outgoing_submitting(self, key):
        with self.lock, self.db:
            self.db.execute("UPDATE outbox SET state='sending',first_attempt=COALESCE(first_attempt,?) WHERE id=?",
                (self.clock(), key))

    def outgoing_unknown(self, key):
        with self.lock, self.db:
            self.db.execute("UPDATE outbox SET state='unknown',error='delivery_unknown' WHERE id=?", (key,))

    def outgoing_blocked(self, key, context_version):
        with self.lock, self.db:
            newer = self.get('weixin_context', {}).get('version', 0) > context_version
            if newer:
                self._refresh_blocked_media(key)
            self.db.execute("UPDATE outbox SET state=?,error='weixin_rejected',next_attempt=0 WHERE id=?",
                ('pending' if newer else 'blocked', key))

    def _refresh_blocked_media(self, key=None):
        # A rejected file may have an expired CDN receipt as well as an old
        # context. Keep the original source/cache but acquire a fresh receipt.
        query = "SELECT id,payload FROM outbox WHERE kind='file' AND "
        query += "id=?" if key is not None else "state='blocked'"
        for row in self.db.execute(query, (key,) if key is not None else ()):
            payload = json.loads(row['payload'])
            payload.pop('weixin_media', None)
            self.db.execute("UPDATE outbox SET payload=? WHERE id=?", (json.dumps(payload, ensure_ascii=False), row['id']))

    def recover(self):
        with self.lock, self.db:
            count = sum(self.db.execute(f"SELECT count(*) FROM {table} WHERE state='sending'").fetchone()[0]
                for table in ('inbox', 'outbox'))
            for table in ('inbox', 'outbox'):
                self.db.execute(f"UPDATE {table} SET state='unknown',error='restart_during_send' WHERE state='sending'")
                self.db.execute(f"UPDATE {table} SET state='pending' WHERE state='preparing'")
            return count

    def retained_files(self):
        with self.lock:
            keys = super().retained_files()
            for row in self.db.execute("SELECT id FROM outbox WHERE kind='file' AND state='blocked'"):
                keys.add('outbox:' + row['id'])
            return keys
