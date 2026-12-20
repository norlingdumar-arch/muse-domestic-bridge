# SPDX-License-Identifier: Apache-2.0
from __future__ import annotations

import json
from contextlib import nullcontext
import logging
import threading
import time
import uuid

from .bridge import Bridge
from .config import write_private_json
from .content_filter import DEFAULT_FILTER_NOTICE, OutboundContentFilter
from .files import FileError, MAX_FILE_BYTES
from .formatting import format_for_weixin, split_weixin_text
from .muse import AuthExpired, MuseError
from .transport import ChannelError

LOG = logging.getLogger(__name__)

TYPING_REFRESH_SECONDS = 20.0
TYPING_MAX_SECONDS = 120.0
HEALTH_WRITE_INTERVAL = 30.0
CHECKPOINT_INTERVAL = 1800.0


def _format_age(ts: float | None) -> str:
    if not ts:
        return "暂无"
    delta = max(0, int(time.time() - ts))
    if delta < 60:
        return f"{delta} 秒前"
    if delta < 3600:
        return f"{delta // 60} 分钟前"
    if delta < 86400:
        return f"{delta // 3600} 小时前"
    return f"{delta // 86400} 天前"


class WeixinBridge(Bridge):
    def __init__(self, config, state, muse, feishu):
        super().__init__(config, state, muse, feishu)
        self._typing_lock = threading.Lock()
        self._typing_active = False
        self._typing_deadline = 0.0
        self._typing_wake = threading.Event()
        self._wake_lock = threading.Lock()
        self._wake_in_flight = False
        self.content_filter = OutboundContentFilter(
            getattr(config, 'filter_words_file', None),
            getattr(config, 'filter_notice', DEFAULT_FILTER_NOTICE),
        )

    def _filter_enabled(self) -> bool:
        return bool(self.state.get('filter_enabled', True))

    def _format_filter_status(self, action: str = 'status') -> str:
        if action == 'reload':
            self.content_filter.reload(force=True)
        stats = self.content_filter.stats()
        enabled = self._filter_enabled()
        state_label = '已开启' if enabled else '已暂停'
        file_label = '已加载' if stats['exists'] else '未创建词库文件'
        extra = f'（忽略无效正则 {stats["invalid"]} 条）' if stats['invalid'] else ''
        header = '【出站内容过滤（已重载）】' if action == 'reload' else '【出站内容过滤】'
        return (
            f'{header}\n'
            f'• 状态：{state_label}（{file_label}）\n'
            f'• 规则：共 {stats["total"]} 条（关键词 {stats["keywords"]}｜正则 {stats["regexes"]}）{extra}\n'
            f'• 命中替换：{self.content_filter.notice}\n'
            f'• 指令：/filter on｜/filter off｜/filter reload'
        )

    def _start_typing(self) -> None:
        if not hasattr(self.feishu, 'send_typing'):
            return
        with self._typing_lock:
            self._typing_active = True
            self._typing_deadline = time.monotonic() + TYPING_MAX_SECONDS
            self._typing_wake.set()

    def _stop_typing(self) -> None:
        if not hasattr(self.feishu, 'send_typing'):
            return
        with self._typing_lock:
            if not self._typing_active:
                return
            self._typing_active = False
            self._typing_wake.set()

    def _typing_loop(self) -> None:
        was_active = False
        next_refresh = 0.0
        while not self.stop_event.is_set():
            with self._typing_lock:
                active = self._typing_active
                deadline = self._typing_deadline
            now = time.monotonic()
            if active and now >= deadline:
                with self._typing_lock:
                    self._typing_active = False
                    active = False
            owner = self.state.owner() if (active or was_active) else None
            chat_id = owner['chat_id'] if owner else None
            if active and chat_id:
                if not was_active or now >= next_refresh:
                    try:
                        self.feishu.send_typing(chat_id, typing=True)
                    except Exception:
                        pass
                    was_active = True
                    next_refresh = time.monotonic() + TYPING_REFRESH_SECONDS
                wait_for = max(0.2, min(1.0, next_refresh - time.monotonic()))
            else:
                if was_active and chat_id:
                    try:
                        self.feishu.send_typing(chat_id, typing=False)
                    except Exception:
                        pass
                    was_active = False
                wait_for = 1.0
            self._typing_wake.wait(wait_for)
            self._typing_wake.clear()
        if was_active:
            owner = self.state.owner()
            if owner:
                try:
                    self.feishu.send_typing(owner['chat_id'], typing=False)
                except Exception:
                    pass

    def on_incoming_start(self, row: dict) -> None:
        self._start_typing()

    def on_incoming_failed(self, row: dict) -> None:
        self._stop_typing()

    def receive_muse(self, event: dict) -> None:
        if event.get("is_thread") is True or event.get("role") != "assistant" or not event.get("completed"):
            return
        if event.get('kind') == 'file' and isinstance(event.get('file'), dict):
            self._stop_typing()
            with self.health_lock:
                self.health["last_muse_event_at"] = time.time()
            self.state.record_muse(event, [])
            return
        text = event.get("text")
        if not isinstance(text, str) or not text:
            return
        self._stop_typing()
        with self.health_lock:
            self.health["last_muse_event_at"] = time.time()
        if self._filter_enabled() and self.content_filter.matches(text):
            LOG.info("weixin_outbound_filtered")
            self.state.record_muse(event, [self.content_filter.notice])
            return
        formatted = format_for_weixin(text) if getattr(self.config, "format_markdown", True) else text
        chunks = split_weixin_text(formatted, self.config.outbound_chunk_chars)
        self.state.record_muse(event, chunks)

    def _format_status(self) -> str:
        counts = self.state.counts()
        in_pending = counts['inbox'].get('pending', 0) + counts['inbox'].get('preparing', 0)
        in_sent = counts['inbox'].get('sent', 0)
        out_pending = counts['outbox'].get('pending', 0) + counts['outbox'].get('preparing', 0)
        out_sent = counts['outbox'].get('sent', 0)
        unknown = counts['inbox'].get('unknown', 0) + counts['outbox'].get('unknown', 0)
        blocked = counts['outbox'].get('blocked', 0)
        with self.health_lock:
            muse_status = self.health.get('muse', 'unknown')
            weixin_status = self.health.get('weixin', 'polling')
            last_muse = self.health.get('last_muse_event_at')
        last_in = self.state.get('last_weixin_incoming_at')
        fstats = self.content_filter.stats()
        filter_label = f'已开启（{fstats["total"]} 条规则）' if self._filter_enabled() else '已暂停'
        return (
            f'【Muse 微信桥状态】\n'
            f'• Muse 连接：{muse_status}\n'
            f'• 微信通道：{weixin_status}\n'
            f'• 内容过滤：{filter_label}\n'
            f'• 队列：待转交 {in_pending}｜待回传 {out_pending}｜待会话恢复 {blocked}｜待核对 {unknown}\n'
            f'• 累计：收到 {in_sent} 条｜回传 {out_sent} 条\n'
            f'• 活跃：上次发信 {_format_age(last_in)}｜上次回复 {_format_age(last_muse)}\n'
            f'• 附件上限：200 MiB（发送 /help 查看指令）'
        )

    def _handle_command(self, cmd: str, key: str, chat_id: str) -> None:
        if cmd != 'wake':
            return
        with self._wake_lock:
            if self._wake_in_flight:
                self.state.queue_text('wake:' + key, chat_id, 'Muse VM 唤醒请求正在进行中，请稍候。')
                return
            self._wake_in_flight = True

        def _do_wake():
            try:
                ok = bool(self.muse.wake(self.stop_event)) if hasattr(self.muse, 'wake') else False
                msg = '已向 Muse VM 发送唤醒请求，通常数秒内可响应。' if ok else '唤醒请求未返回成功状态，请稍后重试或发送 /status 查看状态。'
            except AuthExpired:
                self.authentication_failed()
                msg = 'Muse 登录信息已失效，无法唤醒 VM，需要更新 Cookie。'
            except Exception:
                LOG.warning('muse_manual_wake_failed')
                msg = '唤醒 Muse VM 时遇到网络异常，请稍后重试。'
            finally:
                with self._wake_lock:
                    self._wake_in_flight = False
            self.state.queue_text('wake:' + key, chat_id, msg)

        threading.Thread(target=_do_wake, name='muse-wake', daemon=True).start()

    def _poll(self):
        try:
            self.feishu.api('msg/notifystart', {})
        except ChannelError:
            LOG.warning('weixin_start_notice_failed')
        failures = 0
        while not self.stop_event.is_set():
            if not self.baseline_ready.wait(1):
                continue
            with self.health_lock:
                self.health['weixin_poll_activity'] = time.time()
            try:
                result = self.feishu.get_updates(self.state.get('weixin_cursor', ''))
                self.state.ingest(
                    result,
                    self.feishu.credentials['user_id'],
                    self.config.max_message_chars,
                    status_provider=self._format_status,
                    filter_provider=self._format_filter_status,
                    on_command=self._handle_command,
                )
                with self.health_lock:
                    self.health['weixin'] = 'polling'
                failures = 0
            except ChannelError as error:
                failures += 1
                with self.health_lock:
                    self.health['weixin'] = 'login_required' if error.code == -14 else 'reconnecting'
                LOG.warning('weixin_poll_failed category=%s code=%s', error.category, error.code)
                # Official client pauses expired account sessions for one hour.
                self.stop_event.wait(3600 if error.code == -14 else min(60, 2 ** min(failures, 6)))

    def _outgoing(self):
        while not self.stop_event.is_set():
            row = self.state.claim_outgoing()
            if row is None:
                self.stop_event.wait(0.5)
                continue
            submitting = False
            context_version = self.state.get('weixin_context', {}).get('version', 0)
            try:
                with self.file_transfer_lock if row['kind'] == 'file' else nullcontext():
                    if row['kind'] == 'file':
                        payload = json.loads(row['payload'])
                        media = payload.get('weixin_media')
                        if media is None:
                            data = self.files.read('outbox:' + row['id'])
                            if data is None:
                                data = self.muse.read_file(payload['path'], payload.get('size'))
                                self.files.write('outbox:' + row['id'], data)
                            upload = self.feishu.upload_image if payload.get('media_kind') == 'image' else self.feishu.upload_file
                            media = upload(payload['filename'], data)
                            payload['weixin_media'] = media
                            self.state.file_payload('outbox', row['id'], payload)
                        # Drop the large buffer before waiting for chat delivery.
                        data = None
                    context_version = self.state.get('weixin_context', {}).get('version', 0)
                    if not self.state.get('weixin_context', {}).get('token'):
                        self.state.outgoing_blocked(row['id'], context_version)
                        continue
                    self.state.outgoing_submitting(row['id'])
                    submitting = True
                    client_id = 'muse-wx-' + uuid.uuid5(uuid.NAMESPACE_URL, row['id']).hex
                    if row['kind'] == 'file':
                        send = self.feishu.send_image if payload.get('media_kind') == 'image' else self.feishu.send_file
                        remote_id = send(row['chat_id'], media, client_id)
                    else:
                        remote_id = self.feishu.send_text(row['chat_id'], row['text'], client_id)
                    self.state.outgoing_sent(row['id'], remote_id)
                    with self.health_lock:
                        self.health['last_weixin_delivery_at'] = time.time()
                        self.health['weixin'] = 'last_delivery_accepted'
            except ChannelError as error:
                if submitting:
                    if error.category == 'api':
                        # Explicit rejection is safe to retry with the next
                        # owner interaction; network ambiguity is not.
                        self.state.outgoing_blocked(row['id'], context_version)
                        status_label = 'login_required' if error.code == -14 else 'delivery_rejected_waiting_for_user_message'
                        with self.health_lock:
                            self.health['weixin'] = status_label
                    else:
                        self.state.outgoing_unknown(row['id'])
                        with self.health_lock:
                            self.health['weixin'] = 'delivery_requires_check'
                else:
                    self.state.outgoing_failed(row['id'], error.retryable, error.category,
                        min(180, 5 * 2 ** min(row['attempts'], 5)))
                    if not error.retryable and row['kind'] == 'file':
                        self.file_failed('out:' + row['id'], error.category)
                LOG.warning('weixin_delivery_failed category=%s code=%s submitted=%s',
                    error.category, error.code, submitting)
            except FileError as error:
                self.state.outgoing_failed(row['id'], False, error.code)
                self.file_failed('out:' + row['id'], error.code)
            except AuthExpired:
                self.state.outgoing_failed(row['id'], True, 'authentication_required', 60)
                self.authentication_failed()
            except MuseError as error:
                self.state.outgoing_failed(row['id'], error.retryable, error.code, 15)
                if not error.retryable:
                    self.file_failed('out:' + row['id'], error.code)
            except Exception as error:
                if submitting:
                    self.state.outgoing_unknown(row['id'])
                else:
                    self.state.outgoing_failed(row['id'], True, 'preparation_interrupted', 30)
                LOG.warning('weixin_delivery_interrupted type=%s', type(error).__name__)

    def _health(self):
        next_cleanup = 0.0
        next_write = 0.0
        next_checkpoint = time.monotonic() + CHECKPOINT_INTERVAL
        last_fingerprint = None
        while not self.stop_event.is_set():
            with self.health_lock:
                snapshot = dict(self.health)
            snapshot.pop('last_feishu_delivery_at', None)
            last_in = self.state.get('last_weixin_incoming_at')
            last_poll = getattr(self.state, 'last_poll_at', None) or self.state.get('last_weixin_poll_at')
            queues = self.state.counts()
            owner_bound = bool(self.state.owner())
            ctx_updated = self.state.get('weixin_context', {}).get('updated')
            snapshot.update(
                last_incoming_at=last_in,
                updated_at=time.time(),
                owner_bound=owner_bound,
                queues=queues,
                max_file_bytes=MAX_FILE_BYTES,
                last_poll=last_poll,
                last_incoming=last_in,
                context_updated=ctx_updated,
            )
            fingerprint = (
                snapshot.get('muse'),
                snapshot.get('weixin'),
                owner_bound,
                json.dumps(queues, sort_keys=True),
                last_in,
                snapshot.get('last_muse_event_at'),
                snapshot.get('last_weixin_delivery_at'),
            )
            now = time.monotonic()
            if fingerprint != last_fingerprint or now >= next_write:
                try:
                    write_private_json(self.config.data_dir / 'health.json', snapshot)
                    last_fingerprint = fingerprint
                    next_write = now + HEALTH_WRITE_INTERVAL
                except Exception:
                    LOG.warning('health_snapshot_write_failed')
            if now >= next_cleanup:
                try:
                    self.files.cleanup(self.state.retained_files())
                except OSError:
                    LOG.warning('attachment_cache_cleanup_failed')
                next_cleanup = now + 60.0
            if now >= next_checkpoint:
                try:
                    if hasattr(self.state, 'checkpoint'):
                        busy, log_pages, checkpointed = self.state.checkpoint()
                        LOG.info('sqlite_wal_checkpoint busy=%d log=%d checkpointed=%d', busy, log_pages, checkpointed)
                except Exception:
                    LOG.warning('sqlite_wal_checkpoint_failed')
                next_checkpoint = now + CHECKPOINT_INTERVAL
            self.stop_event.wait(5)

    def start(self):
        super().start()
        for name, target in (('weixin-poll', self._poll), ('weixin-typing', self._typing_loop)):
            thread = threading.Thread(target=target, name=name, daemon=True)
            self.threads.append(thread)
            thread.start()
        LOG.info('weixin_bridge_started')

    def stop(self):
        self._typing_wake.set()
        super().stop()
