# ruff: noqa: E402

import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

pytest.importorskip("lark_oapi")

from nanobot.bus.events import OutboundMessage
from nanobot.bus.outbound_events import ProgressEvent, TurnEndEvent, outbound_message_for_event
from nanobot.bus.queue import MessageBus
from nanobot.bus.runtime_events import RuntimeEventPublisher, TurnCompleted
from nanobot.channels.feishu.manifest import SETUP_SPEC
from nanobot.channels.feishu.runtime import FeishuChannel, FeishuConfig, _FeishuStreamBuf
from nanobot.channels.manager import ChannelManager
from nanobot.config.live_settings import SettingsStore
from nanobot.config.schema import AgentDefaults


def _make_channel(streaming: bool = True, reply_to_message: bool = False) -> FeishuChannel:
    config = FeishuConfig(
        enabled=True,
        app_id="cli_test",
        app_secret="secret",
        allow_from=["*"],
        streaming=streaming,
        reply_to_message=reply_to_message,
    )
    ch = FeishuChannel(config, MessageBus())
    ch._client = MagicMock()
    ch._loop = None
    return ch


def _mock_create_card_response(card_id: str = "card_stream_001"):
    resp = MagicMock()
    resp.success.return_value = True
    resp.data = SimpleNamespace(card_id=card_id)
    return resp


def _mock_send_response(message_id: str = "om_stream_001"):
    resp = MagicMock()
    resp.success.return_value = True
    resp.data = SimpleNamespace(message_id=message_id)
    return resp


def _mock_content_response(success: bool = True):
    resp = MagicMock()
    resp.success.return_value = success
    resp.code = 0 if success else 99999
    resp.msg = "ok" if success else "error"
    return resp


def _mock_failure_response(*, with_log_id: bool = False):
    resp = MagicMock()
    resp.success.return_value = False
    resp.code = 99999
    resp.msg = "error"
    if with_log_id:
        resp.get_log_id.return_value = "log1"
    return resp


class TestFeishuStreamingConfig:
    def test_streaming_config_and_capability(self):
        assert FeishuConfig().streaming is True
        assert _make_channel(streaming=True).supports_streaming is True
        assert _make_channel(streaming=False).supports_streaming is False

    def test_compact_progress_is_opt_in_and_editable(self):
        field = SETUP_SPEC.fields["compactProgress"]
        assert field.kind == "bool" and field.writable
        assert field.default is FeishuConfig().compact_progress is False
        assert FeishuConfig.model_validate({"compactProgress": True}).compact_progress


@pytest.fixture
def compact_channel():
    channel = _make_channel()
    channel.config.compact_progress = True
    client = channel._client
    client.cardkit.v1.card.create.return_value = _mock_create_card_response()
    client.im.v1.message.create.return_value = _mock_send_response()
    client.cardkit.v1.card.update.return_value = _mock_content_response(True)
    client.cardkit.v1.card.settings.return_value = _mock_content_response(True)
    client.cardkit.v1.card_element.content.return_value = _mock_content_response(True)
    client.cardkit.v1.card_element.patch.return_value = _mock_content_response(True)
    return channel


async def _progress(channel, chat, meta, text):
    await channel.send(OutboundMessage(
        channel="feishu", chat_id=chat, metadata=meta, content=text,
        event=ProgressEvent(content=text, tool_hint=True),
    ))


async def _complete_turn(channel, chat, meta):
    unsubscribe = channel.bus.subscribe(channel._turn_completed, TurnCompleted)
    try:
        await RuntimeEventPublisher(channel.bus).turn_completed(
            channel=channel.name, chat_id=chat, session_key=f"{channel.name}:{chat}", metadata=meta,
        )
        event = channel.bus.outbound.get_nowait()
        await ChannelManager._send_once(channel, event)
        await ChannelManager._send_once(channel, event)
    finally:
        unsubscribe()


@pytest.mark.asyncio
async def test_compact_start_queues_turn_end_behind_pending_progress(compact_channel, monkeypatch):
    channel = compact_channel
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    publisher = RuntimeEventPublisher(channel.bus)
    sdk = MagicMock()
    builder = sdk.Client.builder.return_value
    for method in ("app_id", "app_secret", "domain", "log_level"):
        getattr(builder, method).return_value = builder
    builder.build.return_value = channel._client
    monkeypatch.setattr("nanobot.channels.feishu.runtime._load_lark_runtime",
                        lambda: (sdk, "feishu", "lark"))
    monkeypatch.setattr("nanobot.channels.feishu.runtime.sync_saved_feishu_identity_boundary",
                        lambda **_: False)
    monkeypatch.setattr(channel, "_fetch_bot_open_id", lambda: "ou_bot")

    async def completed(name):
        await publisher.turn_completed(channel=name, chat_id=chat, session_key=name, metadata=meta)

    async def start_client(*_):
        await channel.bus.publish_event(
            ProgressEvent(content="checking", tool_hint=True), channel=channel.name,
            chat_id=chat, metadata=meta,
        )
        await completed("feishu.other")
        await completed(channel.name)
        channel._running = False

    channel._ws_runner = MagicMock(start_client=AsyncMock(side_effect=start_client))
    await channel.start()
    await completed(channel.name)
    progress = channel.bus.outbound.get_nowait()
    end = channel.bus.outbound.get_nowait()
    assert isinstance(progress.event, ProgressEvent) and isinstance(end.event, TurnEndEvent)
    assert channel.bus.outbound.empty()
    await ChannelManager._send_once(channel, progress)
    await ChannelManager._send_once(channel, end)
    channel._client.cardkit.v1.card.settings.assert_called_once()
    assert not channel._stream_bufs


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["media", "buttons", "suppressed"])
async def test_compact_completion_closes_progress_after_separate_reply(
    compact_channel, tmp_path, kind,
):
    channel = compact_channel
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    channel.config.done_emoji = "DONE"
    channel._add_reaction = AsyncMock()
    await _progress(channel, chat, meta, "checking")
    if kind != "suppressed":
        file = tmp_path / "report.txt"
        file.write_text("report")
        with patch.object(channel, "_upload_file_sync", return_value="file_key"):
            await channel.send(OutboundMessage(
                channel="feishu", chat_id=chat, metadata=meta, content="delivered",
                media=[str(file)] if kind == "media" else [],
                buttons=[["next"]] if kind == "buttons" else [],
            ))
    api = channel._client.cardkit.v1
    api.card.settings.assert_not_called()
    messages = channel._client.im.v1.message.create.call_count
    assert messages == {"suppressed": 1, "buttons": 2, "media": 3}[kind]
    await _complete_turn(channel, chat, meta)
    assert not channel._stream_bufs
    assert api.card.settings.call_count == 1
    config = json.loads(api.card.settings.call_args.args[0].body.settings)["config"]
    assert config["streaming_mode"] is False
    assert all(
        call.args[0].element_id != "streaming_md" for call in api.card_element.content.call_args_list
    )
    channel._add_reaction.assert_awaited_once_with("om_user", "DONE")
    assert channel._client.im.v1.message.create.call_count == messages


@pytest.mark.asyncio
@pytest.mark.parametrize("streamed", [True, False])
async def test_compact_attachment_before_answer_keeps_the_original_card(
    compact_channel, tmp_path, streamed,
):
    channel = compact_channel
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    channel.config.done_emoji = "DONE"
    channel._add_reaction = AsyncMock()
    await _progress(channel, chat, meta, "checking")
    report = tmp_path / "report.txt"
    report.write_text("report")
    with patch.object(channel, "_upload_file_sync", return_value="file_key"):
        await channel.send(OutboundMessage(
            channel="feishu", chat_id=chat, metadata=meta, content="", media=[str(report)],
        ))
    api = channel._client.cardkit.v1
    if streamed:
        await channel.send_delta(chat, "final", meta)
        await channel.send_delta(chat, "", meta, stream_end=True)
    else:
        await channel.send_delta(chat, "", meta, stream_end=True)
        await channel.send(OutboundMessage(
            channel="feishu", chat_id=chat, metadata=meta, content="final",
        ))
    await _complete_turn(channel, chat, meta)
    assert not channel._stream_bufs
    assert api.card_element.content.call_args.args[0].body.content == "final"
    api.card.create.assert_called_once()
    api.card.settings.assert_called_once()
    messages = channel._client.im.v1.message.create.call_args_list
    assert [call.args[0].body.msg_type for call in messages] == ["interactive", "file"]
    channel._add_reaction.assert_awaited_once_with("om_user", "DONE")


@pytest.mark.asyncio
async def test_compact_quiet_completion_flushes_a_throttled_intermediate_answer(compact_channel):
    channel = compact_channel
    channel._STREAM_EDIT_INTERVAL = float("inf")
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    await channel.send_delta(chat, "first <step>", meta)
    await channel.send_delta(chat, "", meta, resuming=True, stream_end=True)
    await _complete_turn(channel, chat, meta)
    api = channel._client.cardkit.v1
    body = json.loads(api.card.update.call_args.args[0].body.card.data)["body"]
    assert not body["elements"][0]["expanded"] and not body["elements"][-1]["content"]
    updates = [call.args[0] for call in api.card_element.content.call_args_list]
    assert updates[-1].element_id == "progress_text"
    assert "first &lt;step&gt;" in updates[-1].body.content
    api.card.settings.assert_called_once()


@pytest.mark.asyncio
async def test_compact_idle_cleanup_ignores_a_turn_that_resumed(compact_channel):
    channel = compact_channel
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    await _progress(channel, chat, meta, "checking")
    buf = channel._stream_bufs["om_user"]
    buf.last_activity -= 7200
    await channel._expire_idle_streams()
    stale = channel.bus.outbound.get_nowait()
    await _progress(channel, chat, meta, "resumed")
    await ChannelManager._send_once(channel, stale)
    assert channel._stream_bufs["om_user"] is buf
    await channel._expire_idle_streams()
    assert channel.bus.outbound.empty()
    buf.last_activity -= 7200
    await channel._expire_idle_streams()
    await ChannelManager._send_once(channel, channel.bus.outbound.get_nowait())
    assert not channel._stream_bufs
    channel._client.cardkit.v1.card.settings.assert_called_once()


@pytest.mark.asyncio
async def test_compact_progress_tail_escapes_text_and_publishes_after_truncation(compact_channel):
    channel = compact_channel
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    await channel.send_delta(chat, "first <step> & more", meta)
    await channel.send_delta(chat, "", meta, resuming=True, stream_end=True)
    buf = channel._stream_bufs["om_user"]
    assert "&lt;step&gt; &amp; more" in buf.progress_text()
    channel._STREAM_EDIT_INTERVAL = 0
    for index in range(70):
        await _progress(channel, chat, meta, f"{index} " + "测" * 600)
    await _progress(channel, chat, meta, "last")
    await _progress(channel, chat, meta, "last")
    api = channel._client.cardkit.v1
    details = [
        call.args[0].body.content for call in api.card_element.content.call_args_list
        if call.args[0].element_id == "progress_text"
    ]
    assert "省略" in details[-1] and "× 2" in details[-1] and "last" in details[-1]
    assert len(details[-1].encode()) <= 8192
    assert "first" not in details[-1] and len(buf.progress) < 70
    await channel.send(OutboundMessage(
        channel="feishu", chat_id=chat, metadata=meta, content="final",
    ))
    await _complete_turn(channel, chat, meta)
    methods = {"card.update", "card.settings", "card_element.content", "card_element.patch"}
    updates = [call.args[0].body.sequence for call in api.mock_calls if call[0] in methods]
    assert updates == sorted(set(updates))
    assert api.card_element.content.call_args.args[0].body.content == "final"
    assert channel._client.im.v1.message.create.call_count == 1


@pytest.mark.asyncio
async def test_compact_whitespace_and_failed_close_update_the_original_card(compact_channel):
    channel = compact_channel
    channel.config.domain = "lark"
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    await _progress(channel, chat, meta, "checking")
    api = channel._client.cardkit.v1
    api.card.settings.return_value = _mock_content_response(False)
    await channel.send_delta(chat, "  \n ", meta, stream_end=True)
    final = api.card_element.content.call_args.args[0].body.content
    assert final == "No answer to display."
    assert api.card.settings.call_count == 2
    snapshot = json.loads(api.card.update.call_args.args[0].body.card.data)
    assert snapshot["config"]["streaming_mode"] is False
    assert snapshot["body"]["elements"][0]["expanded"] is False
    assert snapshot["body"]["elements"][-1]["content"] == final
    assert channel._client.im.v1.message.create.call_count == 1
    assert not channel._stream_bufs


@pytest.mark.asyncio
async def test_compact_exhausted_close_does_not_resend_a_delivered_answer(compact_channel):
    channel = compact_channel
    chat, meta = "oc_chat1", {"message_id": "om_user"}
    await _progress(channel, chat, meta, "checking")
    api = channel._client.cardkit.v1
    api.card.settings.return_value = _mock_content_response(False)
    api.card.update.return_value = _mock_content_response(False)
    await channel.send_delta(chat, "final", meta, stream_end=True)
    await _complete_turn(channel, chat, meta)
    assert api.card.settings.call_count == 2
    api.card.update.assert_called_once()
    assert api.card_element.content.call_args.args[0].body.content == "final"
    channel._client.im.v1.message.create.assert_called_once()
    assert not channel._stream_bufs


class TestCreateStreamingCard:
    def test_create_streaming_card_outcomes(self):
        ch = _make_channel()
        ch._client.cardkit.v1.card.create.return_value = _mock_create_card_response("card_123")
        ch._client.im.v1.message.create.return_value = _mock_send_response()
        assert ch._create_streaming_card_sync("chat_id", "oc_chat1") == "card_123"
        ch._client.cardkit.v1.card.create.assert_called_once()
        ch._client.im.v1.message.create.assert_called_once()

        ch = _make_channel()
        ch._client.cardkit.v1.card.create.return_value = _mock_failure_response()
        assert ch._create_streaming_card_sync("chat_id", "oc_chat1") is None

        ch = _make_channel()
        ch._client.cardkit.v1.card.create.side_effect = RuntimeError("network")
        assert ch._create_streaming_card_sync("chat_id", "oc_chat1") is None

        ch = _make_channel()
        ch._client.cardkit.v1.card.create.return_value = _mock_create_card_response("card_123")
        ch._client.im.v1.message.create.return_value = _mock_failure_response(with_log_id=True)
        assert ch._create_streaming_card_sync("chat_id", "oc_chat1") is None


class TestStreamingCardUpdates:
    def test_close_streaming_mode_outcomes(self):
        for outcome, expected in (
            (_mock_content_response(True), True),
            (_mock_content_response(False), False),
            (RuntimeError("err"), False),
        ):
            ch = _make_channel()
            if isinstance(outcome, Exception):
                ch._client.cardkit.v1.card.settings.side_effect = outcome
            else:
                ch._client.cardkit.v1.card.settings.return_value = outcome
            assert ch._close_streaming_mode_sync("card_1", 10) is expected

    def test_stream_update_text_and_reopen_retry(self):
        for outcome, expected in (
            (_mock_content_response(True), True),
            (_mock_content_response(False), False),
            (RuntimeError("err"), False),
        ):
            ch = _make_channel()
            if isinstance(outcome, Exception):
                ch._client.cardkit.v1.card_element.content.side_effect = outcome
            else:
                ch._client.cardkit.v1.card_element.content.return_value = outcome
            assert ch._stream_update_text_sync("card_1", "hello", 1) is expected

        ch = _make_channel()
        ch._client.cardkit.v1.card_element.content.side_effect = [
            _mock_content_response(False),
            _mock_content_response(True),
        ]
        ch._client.cardkit.v1.card.settings.return_value = _mock_content_response(True)

        assert ch._stream_update_text_with_reopen_sync("card_1", "hello", 4) == (True, 6)
        assert ch._client.cardkit.v1.card_element.content.call_count == 2
        settings_call = ch._client.cardkit.v1.card.settings.call_args[0][0]
        assert settings_call.body.sequence == 5
        assert '"streaming_mode": true' in settings_call.body.settings


class TestSendDelta:
    @pytest.mark.asyncio
    async def test_first_delta_creation_and_blank_card_cleanup(self):
        ch = _make_channel()
        ch._client.cardkit.v1.card.create.return_value = _mock_create_card_response("card_new")
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_new")
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()

        await ch.send_delta("oc_chat1", "Hello ")

        assert "oc_chat1" in ch._stream_bufs
        buf = ch._stream_bufs["oc_chat1"]
        assert buf.text == "Hello "
        assert buf.card_id == "card_new"
        assert buf.sequence == 1
        ch._client.cardkit.v1.card.create.assert_called_once()
        ch._client.im.v1.message.create.assert_called_once()
        ch._client.cardkit.v1.card_element.content.assert_called_once()

        ch = _make_channel()
        ch._client.cardkit.v1.card.create.return_value = _mock_create_card_response("card_new")
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_new")
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response(False)
        ch._client.cardkit.v1.card.settings.return_value = _mock_content_response(True)

        await ch.send_delta("oc_chat1", "Hello ")

        buf = ch._stream_bufs["oc_chat1"]
        assert buf.text == "Hello "
        assert buf.card_id is None
        assert ch._client.cardkit.v1.card_element.content.call_count == 2
        assert ch._client.cardkit.v1.card.settings.call_count == 2
        close_call = ch._client.cardkit.v1.card.settings.call_args_list[-1][0][0]
        assert '"streaming_mode": false' in close_call.body.settings

    @pytest.mark.asyncio
    async def test_first_delta_group_reply_and_topic_routing(self):
        cases = [
            (
                False,
                {"message_id": "om_001", "chat_type": "group"},
                "create",
                None,
            ),
            (
                False,
                {"message_id": "om_001", "chat_type": "group", "thread_id": "ot_001"},
                "reply",
                False,
            ),
            (
                True,
                {"message_id": "om_001", "chat_type": "group"},
                "reply",
                True,
            ),
        ]
        for reply_to_message, metadata, expected_api, expected_in_thread in cases:
            ch = _make_channel(reply_to_message=reply_to_message)
            ch._client.cardkit.v1.card.create.return_value = _mock_create_card_response("card_new")
            ch._client.im.v1.message.create.return_value = _mock_send_response("om_new")
            reply_resp = MagicMock()
            reply_resp.success.return_value = True
            ch._client.im.v1.message.reply.return_value = reply_resp
            ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()

            await ch.send_delta("oc_chat1", "Hello ", metadata=metadata)

            if expected_api == "create":
                ch._client.im.v1.message.create.assert_called_once()
                ch._client.im.v1.message.reply.assert_not_called()
            else:
                ch._client.im.v1.message.reply.assert_called_once()
                ch._client.im.v1.message.create.assert_not_called()
                request = ch._client.im.v1.message.reply.call_args[0][0]
                if expected_in_thread:
                    assert request.request_body.reply_in_thread is True
                else:
                    assert request.request_body.reply_in_thread is not True

    @pytest.mark.asyncio
    async def test_delta_throttling_sequence_and_noop_guards(self):
        ch = _make_channel()
        buf = _FeishuStreamBuf(
            text="Hello ", card_id="card_1", sequence=1, last_edit=time.monotonic(),
        )
        ch._stream_bufs["oc_chat1"] = buf
        await ch.send_delta("oc_chat1", "world")
        assert buf.text == "Hello world"
        ch._client.cardkit.v1.card_element.content.assert_not_called()

        ch = _make_channel()
        buf = _FeishuStreamBuf(
            text="Hello ", card_id="card_1", sequence=1, last_edit=time.monotonic() - 1.0,
        )
        ch._stream_bufs["oc_chat1"] = buf
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        await ch.send_delta("oc_chat1", "world")
        assert buf.text == "Hello world"
        assert buf.sequence == 2
        ch._client.cardkit.v1.card_element.content.assert_called_once()

        ch = _make_channel()
        buf = _FeishuStreamBuf(text="a", card_id="card_1", sequence=5, last_edit=0.0)
        ch._stream_bufs["oc_chat1"] = buf
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        await ch.send_delta("oc_chat1", "b")
        assert buf.sequence == 6
        buf.last_edit = 0.0
        await ch.send_delta("oc_chat1", "c")
        assert buf.sequence == 7

        ch = _make_channel()
        await ch.send_delta("oc_chat1", "", stream_end=True)
        ch._client.cardkit.v1.card_element.content.assert_not_called()

        ch = _make_channel()
        await ch.send_delta("oc_chat1", "   ")
        assert "oc_chat1" in ch._stream_bufs
        ch._client.cardkit.v1.card.create.assert_not_called()

        ch = _make_channel()
        ch._client = None
        await ch.send_delta("oc_chat1", "text")
        assert "oc_chat1" not in ch._stream_bufs

    @pytest.mark.asyncio
    async def test_stream_end_final_update_reopen_fallback_and_merge_next(self):
        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Final content", card_id="card_1", sequence=3, last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        ch._client.cardkit.v1.card.settings.return_value = _mock_content_response()
        await ch.send_delta("oc_chat1", "", stream_end=True)
        assert "oc_chat1" not in ch._stream_bufs
        ch._client.cardkit.v1.card_element.content.assert_called_once()
        ch._client.cardkit.v1.card.settings.assert_called_once()
        settings_call = ch._client.cardkit.v1.card.settings.call_args[0][0]
        assert settings_call.body.sequence == 5

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="first-", card_id="card_1", sequence=3, last_edit=time.monotonic(),
        )
        await ch.send_delta("oc_chat1", "boundary", stream_end=True, merge_next=True)
        assert ch._stream_bufs["oc_chat1"].text == "first-boundary"
        ch._client.cardkit.v1.card_element.content.assert_not_called()
        ch._client.cardkit.v1.card.settings.assert_not_called()

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Recovered content", card_id="card_1", sequence=3, last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.side_effect = [
            _mock_content_response(False),
            _mock_content_response(True),
        ]
        ch._client.cardkit.v1.card.settings.return_value = _mock_content_response(True)
        await ch.send_delta("oc_chat1", "", stream_end=True)
        assert "oc_chat1" not in ch._stream_bufs
        assert ch._client.cardkit.v1.card_element.content.call_count == 2
        assert ch._client.cardkit.v1.card.settings.call_count == 2
        ch._client.im.v1.message.create.assert_not_called()

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Lost content", card_id="card_1", sequence=3, last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response(False)
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_fb")
        await ch.send_delta("oc_chat1", "", stream_end=True)
        assert "oc_chat1" not in ch._stream_bufs
        assert ch._client.cardkit.v1.card.settings.call_count == 2
        ch._client.im.v1.message.create.assert_called_once()

    @pytest.mark.asyncio
    async def test_stream_end_fallback_without_card_id_and_group_routing(self):
        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Fallback content", card_id=None, sequence=0, last_edit=0.0,
        )
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_fb")
        await ch.send_delta("oc_chat1", "", stream_end=True)
        assert "oc_chat1" not in ch._stream_bufs
        ch._client.cardkit.v1.card_element.content.assert_not_called()
        ch._client.im.v1.message.create.assert_called_once()

        cases = [
            (
                False,
                {"message_id": "om_001", "chat_type": "group"},
                "create",
                None,
            ),
            (
                False,
                {"message_id": "om_001", "chat_type": "group", "thread_id": "ot_001"},
                "reply",
                False,
            ),
            (
                True,
                {"message_id": "om_001", "chat_type": "group"},
                "reply",
                True,
            ),
        ]
        for reply_to_message, metadata, expected_api, expected_in_thread in cases:
            ch = _make_channel(reply_to_message=reply_to_message)
            ch._stream_bufs["om_001"] = _FeishuStreamBuf(
                text="Fallback content", card_id=None, sequence=0, last_edit=0.0,
            )
            ch._client.im.v1.message.create.return_value = _mock_send_response("om_fb")
            reply_resp = MagicMock()
            reply_resp.success.return_value = True
            ch._client.im.v1.message.reply.return_value = reply_resp

            await ch.send_delta("oc_chat1", "", metadata=metadata, stream_end=True)

            if expected_api == "create":
                ch._client.im.v1.message.create.assert_called_once()
                ch._client.im.v1.message.reply.assert_not_called()
            else:
                ch._client.im.v1.message.reply.assert_called_once()
                ch._client.im.v1.message.create.assert_not_called()
                request = ch._client.im.v1.message.reply.call_args[0][0]
                if expected_in_thread:
                    assert request.request_body.reply_in_thread is True
                else:
                    assert request.request_body.reply_in_thread is not True


class TestToolHintInlineStreaming:
    @pytest.mark.asyncio
    async def test_tool_hint_inlining_chaining_stream_end_and_empty_noop(self):
        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Partial answer", card_id="card_1", sequence=2, last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        msg = OutboundMessage(
            channel="feishu",
            chat_id="oc_chat1",
            content='web_fetch("https://example.com")',
            event=ProgressEvent(content='web_fetch("https://example.com")', tool_hint=True),
        )
        await ch.send(msg)
        buf = ch._stream_bufs["oc_chat1"]
        assert '🔧 web_fetch("https://example.com")' in buf.text
        assert buf.sequence == 3
        ch._client.cardkit.v1.card_element.content.assert_called_once()
        ch._client.im.v1.message.create.assert_not_called()

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text='Partial answer\n\n🔧 web_fetch("url")\n\n',
            card_id="card_1",
            sequence=3,
            last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        await ch.send_delta("oc_chat1", " continued")
        buf = ch._stream_bufs["oc_chat1"]
        assert "Partial answer" in buf.text
        assert "🔧 web_fetch" in buf.text
        assert buf.text.endswith(" continued")

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Partial answer", card_id="card_1", sequence=2, last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        for cmd in ("$ cd /project", "$ git status"):
            await ch.send(
                OutboundMessage(
                    channel="feishu",
                    chat_id="oc_chat1",
                    content=cmd,
                    event=ProgressEvent(content=cmd, tool_hint=True),
                )
            )
        buf = ch._stream_bufs["oc_chat1"]
        assert buf.text.startswith("Partial answer")
        assert "🔧 $ cd /project" in buf.text
        assert "🔧 $ git status" in buf.text

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text='Final content\n\n🔧 web_fetch("url")\n\n',
            card_id="card_1",
            sequence=3,
            last_edit=0.0,
        )
        ch._client.cardkit.v1.card_element.content.return_value = _mock_content_response()
        ch._client.cardkit.v1.card.settings.return_value = _mock_content_response()
        await ch.send_delta("oc_chat1", "", stream_end=True)
        assert "oc_chat1" not in ch._stream_bufs
        update_call = ch._client.cardkit.v1.card_element.content.call_args[0][0]
        assert "🔧" in update_call.body.content

        ch = _make_channel()
        ch._stream_bufs["oc_chat1"] = _FeishuStreamBuf(
            text="Partial answer", card_id="card_1", sequence=2, last_edit=0.0,
        )
        for content in ("", "   ", "\t\n"):
            await ch.send(
                OutboundMessage(
                    channel="feishu",
                    chat_id="oc_chat1",
                    content=content,
                    event=ProgressEvent(content=content, tool_hint=True),
                )
            )
        buf = ch._stream_bufs["oc_chat1"]
        assert buf.text == "Partial answer"
        assert buf.sequence == 2
        ch._client.cardkit.v1.card_element.content.assert_not_called()

    @pytest.mark.asyncio
    async def test_tool_hint_fallback_and_group_topic_routing(self):
        ch = _make_channel()
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_hint")
        await ch.send(
            OutboundMessage(
                channel="feishu",
                chat_id="oc_chat1",
                content='read_file("path")',
                event=ProgressEvent(content='read_file("path")', tool_hint=True),
            )
        )
        assert "oc_chat1" not in ch._stream_bufs
        ch._client.im.v1.message.create.assert_called_once()

        ch = _make_channel(reply_to_message=False)
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_hint")
        await ch.send(
            OutboundMessage(
                channel="feishu",
                chat_id="oc_chat1",
                content='read_file("path")',
                event=ProgressEvent(content='read_file("path")', tool_hint=True),
                metadata={"message_id": "om_001", "chat_type": "group"},
            )
        )
        ch._client.im.v1.message.create.assert_called_once()
        ch._client.im.v1.message.reply.assert_not_called()

        ch = _make_channel(reply_to_message=False)
        ch.bind_settings(SettingsStore.from_defaults(AgentDefaults(tool_hint_max_length=20)))
        reply_resp = MagicMock()
        reply_resp.success.return_value = True
        ch._client.im.v1.message.reply.return_value = reply_resp
        msg = outbound_message_for_event(
            channel="feishu",
            chat_id="oc_chat1",
            event=ProgressEvent(
                tool_hint=True,
                tool_events=[
                    {
                        "phase": "start",
                        "call_id": "call-1",
                        "name": "web_search",
                        "arguments": {"query": "abcdefghijklmnopqrstuvwxyz"},
                    }
                ],
            ),
            metadata={
                "message_id": "om_001",
                "chat_type": "group",
                "thread_id": "ot_001",
            },
        )
        await ChannelManager._send_once(ch, ch.prepare_tool_events(msg))
        ch._client.im.v1.message.reply.assert_called_once()
        ch._client.im.v1.message.create.assert_not_called()
        request = ch._client.im.v1.message.reply.call_args[0][0]
        assert request.message_id == "om_001"
        assert request.request_body.reply_in_thread is not True
        assert request.request_body.msg_type == "interactive"
        card = json.loads(request.request_body.content)
        assert card["elements"][0]["content"] == '🔧 search "abcdefghijklmnopqrs…"'
        assert msg.content == ""
        assert msg.event.content == ""

        ch = _make_channel(reply_to_message=True)
        reply_resp = MagicMock()
        reply_resp.success.return_value = True
        ch._client.im.v1.message.reply.return_value = reply_resp
        await ch.send(
            OutboundMessage(
                channel="feishu",
                chat_id="oc_chat1",
                content='read_file("path")',
                event=ProgressEvent(content='read_file("path")', tool_hint=True),
                metadata={"message_id": "om_001", "chat_type": "group"},
            )
        )
        ch._client.im.v1.message.reply.assert_called_once()
        ch._client.im.v1.message.create.assert_not_called()
        request = ch._client.im.v1.message.reply.call_args[0][0]
        assert request.request_body.reply_in_thread is True


class TestSendMessageReturnsId:
    def test_send_message_returns_id_or_none(self):
        ch = _make_channel()
        ch._client.im.v1.message.create.return_value = _mock_send_response("om_abc")
        assert ch._send_message_sync("chat_id", "oc_chat1", "text", '{"text":"hi"}') == "om_abc"

        ch = _make_channel()
        ch._client.im.v1.message.create.return_value = _mock_failure_response(with_log_id=True)
        assert ch._send_message_sync("chat_id", "oc_chat1", "text", '{"text":"hi"}') is None


@pytest.fixture
def mock_feishu_channel():
    config = MagicMock()
    config.app_id = "test_app_id"
    config.app_secret = "test_app_secret"
    config.encrypt_key = None
    config.verification_token = None
    config.tool_hint_prefix = "\U0001f527"
    bus = MagicMock()
    channel = FeishuChannel(config, bus)
    channel._client = MagicMock()
    return channel


def _get_tool_hint_card(mock_send):
    call_args = mock_send.call_args[0]
    _, _, msg_type, content = call_args
    assert msg_type == "interactive"
    return json.loads(content)


@pytest.mark.asyncio
async def test_tool_hint_sends_interactive_card(mock_feishu_channel):
    msg = OutboundMessage(
        channel="feishu",
        chat_id="oc_123456",
        content='web_search("test query")',
        event=ProgressEvent(tool_hint=True),
    )

    with patch.object(mock_feishu_channel, "_send_message_sync") as mock_send:
        await mock_feishu_channel.send(msg)

        assert mock_send.call_count == 1
        card = _get_tool_hint_card(mock_send)
        assert card["config"]["wide_screen_mode"] is True
        md = card["elements"][0]["content"]
        assert "\U0001f527" in md
        assert "web_search" in md


@pytest.mark.asyncio
async def test_tool_hint_empty_content_does_not_send(mock_feishu_channel):
    msg = OutboundMessage(
        channel="feishu",
        chat_id="oc_123456",
        content="   ",
        event=ProgressEvent(tool_hint=True),
    )

    with patch.object(mock_feishu_channel, "_send_message_sync") as mock_send:
        await mock_feishu_channel.send(msg)
        mock_send.assert_not_called()


@pytest.mark.asyncio
async def test_tool_hint_without_metadata_sends_as_normal(mock_feishu_channel):
    msg = OutboundMessage(
        channel="feishu",
        chat_id="oc_123456",
        content="Hello, world!",
        metadata={},
    )

    with patch.object(mock_feishu_channel, "_send_message_sync") as mock_send:
        await mock_feishu_channel.send(msg)

        assert mock_send.call_count == 1
        call_args = mock_send.call_args[0]
        _, _, msg_type, content = call_args
        assert msg_type == "text"
        assert json.loads(content) == {"text": "Hello, world!"}


@pytest.mark.asyncio
async def test_tool_hint_multiple_tools_in_one_message(mock_feishu_channel):
    msg = OutboundMessage(
        channel="feishu",
        chat_id="oc_123456",
        content='web_search("query"), read_file("/path/to/file")',
        event=ProgressEvent(tool_hint=True),
    )

    with patch.object(mock_feishu_channel, "_send_message_sync") as mock_send:
        await mock_feishu_channel.send(msg)

        card = _get_tool_hint_card(mock_send)
        md = card["elements"][0]["content"]
        assert "web_search" in md
        assert "read_file" in md
        assert "\U0001f527" in md


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "content, first_hint, second_hint",
    [
        pytest.param(
            'read src/main.py, grep "TODO"',
            "read src/main.py",
            'grep "TODO"',
            id="new_format_basic",
        ),
        pytest.param(
            'grep "hello, world", $ echo test',
            'grep "hello, world"',
            "$ echo test",
            id="new_format_with_comma_in_quotes",
        ),
        pytest.param(
            'read path × 3, grep "pattern"',
            "× 3",
            'grep "pattern"',
            id="new_format_with_folding",
        ),
        pytest.param(
            'web_search("foo, bar"), read_file("/path/to/file")',
            'web_search("foo, bar")',
            'read_file("/path/to/file")',
            id="keeps_commas_inside_arguments",
        ),
    ],
)
async def test_tool_hint_preserves_arguments(mock_feishu_channel, content, first_hint, second_hint):
    msg = OutboundMessage(
        channel="feishu",
        chat_id="oc_123456",
        content=content,
        event=ProgressEvent(tool_hint=True),
    )

    with patch.object(mock_feishu_channel, "_send_message_sync") as mock_send:
        await mock_feishu_channel.send(msg)

        card = _get_tool_hint_card(mock_send)
        md = card["elements"][0]["content"]
        assert first_hint in md
        assert second_hint in md


@pytest.mark.asyncio
async def test_tool_hint_new_format_mcp(mock_feishu_channel):
    msg = OutboundMessage(
        channel="feishu",
        chat_id="oc_123456",
        content='4_5v::analyze_image("photo.jpg")',
        event=ProgressEvent(tool_hint=True),
    )

    with patch.object(mock_feishu_channel, "_send_message_sync") as mock_send:
        await mock_feishu_channel.send(msg)

        card = _get_tool_hint_card(mock_send)
        md = card["elements"][0]["content"]
        assert "4_5v::analyze_image" in md


def _mock_reaction_create_response(reaction_id: str = "reaction_001", success: bool = True):
    resp = MagicMock()
    resp.success.return_value = success
    resp.code = 0 if success else 99999
    resp.msg = "ok" if success else "error"
    if success:
        resp.data = SimpleNamespace(reaction_id=reaction_id)
    else:
        resp.data = None
    return resp


class TestReactionOperations:
    def test_add_reaction_sync_outcomes(self):
        ch = _make_channel()
        ch._client.im.v1.message_reaction.create.return_value = _mock_reaction_create_response("rx_42")
        assert ch._add_reaction_sync("om_001", "THUMBSUP") == "rx_42"

        ch = _make_channel()
        ch._client.im.v1.message_reaction.create.return_value = _mock_reaction_create_response(success=False)
        assert ch._add_reaction_sync("om_001", "THUMBSUP") is None

        ch = _make_channel()
        resp = MagicMock()
        resp.success.return_value = True
        resp.data = None
        ch._client.im.v1.message_reaction.create.return_value = resp
        assert ch._add_reaction_sync("om_001", "THUMBSUP") is None

        ch = _make_channel()
        ch._client.im.v1.message_reaction.create.side_effect = RuntimeError("network error")
        assert ch._add_reaction_sync("om_001", "THUMBSUP") is None

    @pytest.mark.asyncio
    async def test_add_reaction_async_outcomes(self):
        ch = _make_channel()
        ch._add_reaction_sync = MagicMock(return_value="rx_99")
        assert await ch._add_reaction("om_001", "EYES") == "rx_99"

        ch = _make_channel()
        ch._client = None
        assert await ch._add_reaction("om_001", "THUMBSUP") is None

    def test_remove_reaction_sync_outcomes(self):
        ch = _make_channel()
        resp = MagicMock()
        resp.success.return_value = True
        ch._client.im.v1.message_reaction.delete.return_value = resp
        ch._remove_reaction_sync("om_001", "rx_42")
        ch._client.im.v1.message_reaction.delete.assert_called_once()

        ch = _make_channel()
        resp = MagicMock()
        resp.success.return_value = False
        resp.code = 99999
        resp.msg = "not found"
        ch._client.im.v1.message_reaction.delete.return_value = resp
        ch._remove_reaction_sync("om_001", "rx_42")
        ch._client.im.v1.message_reaction.delete.assert_called_once()

        ch = _make_channel()
        ch._client.im.v1.message_reaction.delete.side_effect = RuntimeError("network error")
        ch._remove_reaction_sync("om_001", "rx_42")
        ch._client.im.v1.message_reaction.delete.assert_called_once()

    @pytest.mark.asyncio
    async def test_remove_reaction_async_outcomes(self):
        ch = _make_channel()
        ch._remove_reaction_sync = MagicMock()
        await ch._remove_reaction("om_001", "rx_42")
        ch._remove_reaction_sync.assert_called_once_with("om_001", "rx_42")

        ch = _make_channel()
        ch._client = None
        ch._remove_reaction_sync = MagicMock()
        await ch._remove_reaction("om_001", "rx_42")
        ch._remove_reaction_sync.assert_not_called()


class TestStreamEndReactionCleanup:
    @pytest.mark.asyncio
    async def test_stream_buffers_and_non_final_delta_preserve_reactions(self):
        ch = _make_channel()
        ch._create_streaming_card_sync = MagicMock(return_value=None)
        await ch.send_delta("oc_chat1", "first", metadata={"message_id": "om_first"})
        await ch.send_delta("oc_chat1", "second", metadata={"message_id": "om_second"})
        assert ch._stream_bufs["om_first"].text == "first"
        assert ch._stream_bufs["om_second"].text == "second"
        assert "oc_chat1" not in ch._stream_bufs

        ch = _make_channel()
        ch._reaction_ids["om_001"] = "rx_42"
        ch._create_streaming_card_sync = MagicMock(return_value=None)
        ch._remove_reaction = AsyncMock()
        ch._add_reaction = AsyncMock()
        ch.config.done_emoji = "DONE"
        await ch.send_delta("oc_chat1", "more text", metadata={"message_id": "om_001"})
        ch._remove_reaction.assert_not_awaited()
        ch._add_reaction.assert_not_awaited()
        assert ch._reaction_ids == {"om_001": "rx_42"}
        assert ch._stream_bufs["om_001"].text == "more text"
        assert "oc_chat1" not in ch._stream_bufs

        ch = _make_channel()
        ch._reaction_ids["om_001"] = "rx_42"
        ch._remove_reaction = AsyncMock()
        await ch.send_delta("oc_chat1", "", stream_end=True)
        ch._remove_reaction.assert_not_awaited()
        assert ch._reaction_ids == {"om_001": "rx_42"}

        ch = _make_channel()
        ch._remove_reaction = AsyncMock()
        await ch.send_delta("oc_chat1", "", metadata={"message_id": "om_001"}, stream_end=True)
        ch._remove_reaction.assert_not_called()

    @pytest.mark.asyncio
    async def test_stream_end_and_resuming_reaction_lifecycle(self):
        ch = _make_channel()
        ch._reaction_ids.update({"om_001": "rx_42", "om_other": "rx_other"})
        ch._remove_reaction = AsyncMock()
        await ch.send_delta("oc_chat1", "", metadata={"message_id": "om_001"}, stream_end=True)
        ch._remove_reaction.assert_awaited_once_with("om_001", "rx_42")
        assert ch._reaction_ids == {"om_other": "rx_other"}

        ch = _make_channel()
        ch.config.done_emoji = "DONE"
        ch._reaction_ids.update({"om_001": "rx_42", "om_other": "rx_other"})
        ch._remove_reaction = AsyncMock()
        ch._add_reaction = AsyncMock()

        await ch.send_delta(
            "oc_chat1", "",
            metadata={"message_id": "om_001"},
            stream_end=True,
            resuming=True,
        )
        ch._remove_reaction.assert_not_called()
        ch._add_reaction.assert_not_called()
        assert ch._reaction_ids == {"om_001": "rx_42", "om_other": "rx_other"}

        await ch.send_delta(
            "oc_chat1", "",
            metadata={"message_id": "om_001"},
            stream_end=True,
            resuming=False,
        )
        ch._remove_reaction.assert_awaited_once_with("om_001", "rx_42")
        ch._add_reaction.assert_awaited_once_with("om_001", "DONE")
        assert ch._reaction_ids == {"om_other": "rx_other"}
