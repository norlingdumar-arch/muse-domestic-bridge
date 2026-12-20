import json
import threading
import time
from types import SimpleNamespace

import pytest

from muse_weixin_bridge import formatting, muse, protocol as p
from muse_weixin_bridge.config import Config, write_private_json
from muse_weixin_bridge.runtime import WeixinBridge
from muse_weixin_bridge.transport import ChannelError, WeixinClient
from muse_weixin_bridge.weixin_state import WeixinState


@pytest.fixture
def state(tmp_path):
    s = WeixinState(tmp_path / 'state')
    s.initialize({'user_id': 'owner'}, 100)
    s.put('enabled_at', 1)
    yield s
    s.close()


def wx_msg(mid=1, **changes):
    return dict({
        'message_id': mid,
        'from_user_id': 'owner',
        'message_type': 1,
        'message_state': 2,
        'create_time_ms': 2000,
        'context_token': 'ctx-1',
        'item_list': [{'type': 1, 'text_item': {'text': 'hello'}}],
    }, **changes)


def test_format_for_weixin_preserves_code_urls_and_dunders():
    src = (
        "### 标题说明\n\n"
        "请查看 **重要内容** 和 [官网](https://example.com/a) 以及 `__init__` 与 my__var__name。\n"
        "- 第一项\n"
        "- 第二项\n\n"
        "| 列A | 列B |\n"
        "| --- | --- |\n"
        "| 1 | 2 |\n\n"
        "```python\n"
        "def __init__(self):\n"
        "    return '**keep**'\n"
        "```\n"
    )
    out = formatting.format_for_weixin(src)
    assert "【标题说明】" in out
    assert "重要内容" in out and "**重要内容**" not in out
    assert "官网 (https://example.com/a)" in out
    assert "__init__" in out and "my__var__name" in out
    assert "• 第一项" in out
    assert "列A | 列B" in out and "---" not in out
    assert "── 代码 (python) ──" in out
    assert "return '**keep**'" in out


def test_split_weixin_text_respects_limit_and_numbers_chunks():
    text = "\n\n".join(f"段落{i}：" + ("测试内容" * 15) for i in range(10))
    chunks = formatting.split_weixin_text(text, 200)
    assert len(chunks) > 1
    assert all(len(c) <= 200 for c in chunks)
    assert chunks[0].startswith(f"[1/{len(chunks)}]\n")
    assert chunks[-1].startswith(f"[{len(chunks)}/{len(chunks)}]\n")


def test_empty_poll_does_not_write_sqlite(state, monkeypatch):
    state.ingest({'msgs': [], 'get_updates_buf': 'cur-1'}, 'owner')
    assert state.get('weixin_cursor') == 'cur-1'
    # Verify empty poll with same cursor performs zero writes.
    writes = []
    orig_put = state._put
    def track_put(k, v):
        writes.append(k)
        return orig_put(k, v)
    monkeypatch.setattr(state, '_put', track_put)
    state.ingest({'msgs': [], 'get_updates_buf': 'cur-1'}, 'owner')
    state.ingest({'msgs': []}, 'owner')
    assert writes == []
    assert state.last_poll_at is not None


def test_sqlite_indexes_and_checkpoint(state):
    indexes = {r[0] for r in state.db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {'idx_inbox_state', 'idx_outbox_state_next', 'idx_outbox_remote_id'} <= indexes
    mode = state.db.execute("PRAGMA synchronous").fetchone()[0]
    assert mode == 1  # NORMAL
    busy, log_pages, checkpointed = state.checkpoint()
    assert busy == 0


def test_voice_asr_and_voice_without_text(state):
    state.ingest({'msgs': [
        wx_msg(10, item_list=[{'type': 3, 'voice_item': {'text': '明天九点提醒我开会'}}]),
        wx_msg(11, item_list=[{'type': 3, 'voice_item': {'playtime': 5}}]),
    ]}, 'owner')
    inbox = list(state.db.execute("SELECT id, text FROM inbox ORDER BY rowid"))
    assert len(inbox) == 1
    assert inbox[0]['text'] == '[语音] 明天九点提醒我开会'
    outbox = list(state.db.execute("SELECT id, text FROM outbox ORDER BY rowid"))
    assert len(outbox) == 1 and '语音转文字' in outbox[0]['text']


def test_quote_reply_for_image_caption_and_quoted_attachment(state):
    # Previous image sent by owner
    state.ingest({'msgs': [wx_msg(20, item_list=[
        {'type': 1, 'text_item': {'text': '这是图表'}},
        {'type': 2, 'image_item': {'media': {'encrypt_query_param': 'p1'}}},
    ])]}, 'owner')
    # Now quote that image message in a new image+caption message
    state.ingest({'msgs': [wx_msg(21, item_list=[
        {'type': 1, 'text_item': {'text': '看这张对比'}, 'ref_msg': {'message_item': {'msg_id': '20'}}},
        {'type': 2, 'image_item': {'media': {'encrypt_query_param': 'p2'}}},
    ])]}, 'owner')
    rows = list(state.db.execute("SELECT payload FROM inbox ORDER BY rowid"))
    payload = json.loads(rows[1]['payload'])
    assert payload['caption'].startswith('[引用：[图片] 这是图表]\n')
    assert payload['caption'].endswith('看这张对比')


def test_local_commands_status_help_and_wake(state):
    called = []
    state.ingest({'msgs': [
        wx_msg(30, item_list=[{'type': 1, 'text_item': {'text': '/status'}}]),
        wx_msg(31, item_list=[{'type': 1, 'text_item': {'text': '/help'}}]),
        wx_msg(32, item_list=[{'type': 1, 'text_item': {'text': '/wake'}}]),
    ]}, 'owner', status_provider=lambda: 'CUSTOM_STATUS', on_command=lambda *a: called.append(a))
    assert state.counts()['inbox'] == {}
    outbox_texts = [r[0] for r in state.db.execute("SELECT text FROM outbox ORDER BY rowid")]
    assert outbox_texts[0] == 'CUSTOM_STATUS'
    assert '/wake' in outbox_texts[1]
    assert called == [('wake', 'wx:32:0', 'owner')]


def test_typing_ticket_cached_and_invalidated_on_api_error(state, tmp_path):
    creds = tmp_path / 'creds.json'
    write_private_json(creds, {'token': 'fake', 'user_id': 'owner', 'bot_id': 'bot', 'base_url': p.API})
    state.put('weixin_context', {'token': 'ctx-1', 'version': 1})
    client = WeixinClient(creds, state)
    calls = []
    fail_typing = [False]
    def fake_api(endpoint, body, timeout=40):
        calls.append((endpoint, body))
        if endpoint == 'getconfig':
            return {'ret': 0, 'typing_ticket': 'ticket-abc'}
        if endpoint == 'sendtyping':
            if fail_typing[0]:
                raise ChannelError('api', code=-2)
            return {'ret': 0}
        return {}
    client.api = fake_api
    assert client.send_typing('owner', typing=True) is True
    assert client.send_typing('owner', typing=False) is True
    # getconfig should have been called only once due to caching
    assert [c[0] for c in calls] == ['getconfig', 'sendtyping', 'sendtyping']
    assert calls[1][1]['status'] == 1 and calls[2][1]['status'] == 2
    fail_typing[0] = True
    assert client.send_typing('owner', typing=True) is False
    assert client._typing_cache is None


def test_muse_auth_cache_reused_and_invalidated_on_cookie_change(monkeypatch):
    session_calls = []
    access_calls = []
    def fake_session(cookie):
        session_calls.append(cookie)
        return {'vm_id': 'vm-1'}
    def fake_access(cookie):
        access_calls.append(cookie)
        return 'acc-' + cookie
    monkeypatch.setattr(muse, 'fetch_session_info', fake_session)
    monkeypatch.setattr(muse, 'fetch_access_token', fake_access)
    cookie_box = ['hatch_sess=aaa']
    client = muse.MainChatClient(lambda: cookie_box[0], lambda e: None)
    vm1, at1, cached1 = client._resolve_auth(cookie_box[0], muse._Stop())
    vm2, at2, cached2 = client._resolve_auth(cookie_box[0], muse._Stop())
    assert (vm1, at1, cached1) == ('vm-1', 'acc-hatch_sess=aaa', False)
    assert (vm2, at2, cached2) == ('vm-1', 'acc-hatch_sess=aaa', True)
    assert len(session_calls) == 1 and len(access_calls) == 1
    # Rotating cookie invalidates cache immediately
    cookie_box[0] = 'hatch_sess=bbb'
    vm3, at3, cached3 = client._resolve_auth(cookie_box[0], muse._Stop())
    assert (vm3, at3, cached3) == ('vm-1', 'acc-hatch_sess=bbb', False)
    assert len(session_calls) == 2 and len(access_calls) == 2


def test_weixin_bridge_formats_markdown_and_handles_cleanup_oserror(state, tmp_path):
    config = Config(path=tmp_path / 'config', app_id='', secrets_file=tmp_path / 'none',
                    data_dir=tmp_path / 'state', outbound_chunk_chars=2000, format_markdown=True)
    typing_events = []
    channel = SimpleNamespace(send_typing=lambda chat, typing=True: typing_events.append((chat, typing)) or True)
    bridge = WeixinBridge(config, state, SimpleNamespace(), channel)
    bridge.on_incoming_start({'id': '1'})
    assert bridge._typing_active is True
    bridge.receive_muse({
        'message_id': 'm1', 'seq': 105, 'role': 'assistant', 'completed': True,
        'text': '## 结论\n这是 **重点**',
    })
    assert bridge._typing_active is False
    row = state.db.execute("SELECT text FROM outbox WHERE id='muse:m1:0'").fetchone()
    assert row['text'] == '【结论】\n这是 重点'
    # Health cleanup OSError must not crash _health thread
    def boom(*args):
        bridge.stop_event.set()
        raise OSError('transient')
    bridge.files.cleanup = boom
    bridge._health()


def test_outbound_content_filter_hot_reload_and_regex(tmp_path):
    from muse_weixin_bridge.content_filter import OutboundContentFilter
    wl = tmp_path / 'filter_words.txt'
    f = OutboundContentFilter(wl)
    assert f.matches('anything') is False
    assert f.stats() == {'exists': False, 'keywords': 0, 'regexes': 0, 'total': 0, 'invalid': 0}

    wl.write_text('# comment\n\nSensitiveTerm\nre:code_[0-9]+\nre:[invalid\n', encoding='utf-8')
    assert f.matches('contains sensitiveterm inside') is True
    assert f.matches('normal text') is False
    assert f.matches('token CODE_42 found') is True
    st = f.stats()
    assert st == {'exists': True, 'keywords': 1, 'regexes': 1, 'total': 2, 'invalid': 1}

    # Hot-reload without explicit reload call when file changes
    wl.write_text('NewWordOnly\n', encoding='utf-8')
    assert f.matches('contains sensitiveterm inside') is False
    assert f.matches('has NewWordOnly here') is True


def test_weixin_bridge_filter_replaces_entire_long_message_and_toggle(state, tmp_path):
    wl = tmp_path / 'filter_words.txt'
    wl.write_text('BlockedPhrase\n', encoding='utf-8')
    config = Config(
        path=tmp_path / 'config.json', app_id='', secrets_file=tmp_path / 'none',
        data_dir=tmp_path / 'state', outbound_chunk_chars=200,
        filter_words_file=wl, filter_notice='命中规则，无法显示',
    )
    bridge = WeixinBridge(config, state, SimpleNamespace(), SimpleNamespace())
    long_text = ('正常段落内容。\n\n' * 30) + '包含 BlockedPhrase 的段落\n\n' + ('结尾内容。\n\n' * 20)
    bridge.receive_muse({
        'message_id': 'm-filtered', 'seq': 110, 'role': 'assistant', 'completed': True,
        'text': long_text,
    })
    rows = list(state.db.execute("SELECT id, text FROM outbox WHERE id LIKE 'muse:m-filtered:%'"))
    # Must be replaced as ONE single short notice, never split into chunks.
    assert len(rows) == 1 and rows[0]['text'] == '命中规则，无法显示'

    # Pause filter via /filter off -> subsequent matching message passes through.
    state.ingest(
        {'msgs': [wx_msg(40, item_list=[{'type': 1, 'text_item': {'text': '/filter off'}}])]},
        'owner', filter_provider=bridge._format_filter_status,
    )
    assert bridge._filter_enabled() is False
    bridge.receive_muse({
        'message_id': 'm-allowed', 'seq': 111, 'role': 'assistant', 'completed': True,
        'text': 'Allowed BlockedPhrase when paused',
    })
    row = state.db.execute("SELECT text FROM outbox WHERE id='muse:m-allowed:0'").fetchone()
    assert 'BlockedPhrase' in row['text']

    # Re-enable via /filter on and check /filter reload stays local
    state.ingest(
        {'msgs': [
            wx_msg(41, item_list=[{'type': 1, 'text_item': {'text': '/filter on'}}]),
            wx_msg(42, item_list=[{'type': 1, 'text_item': {'text': '/filter reload'}}]),
        ]},
        'owner', filter_provider=bridge._format_filter_status,
    )
    assert bridge._filter_enabled() is True
    assert state.counts()['inbox'] == {}
    replies = [r[0] for r in state.db.execute("SELECT text FROM outbox WHERE id LIKE 'filter:%' ORDER BY rowid")]
    assert len(replies) == 3 and '已暂停' in replies[0] and '已开启' in replies[1] and '已重载' in replies[2]

