"""Offline Desktop waits against Telegram history and the regular live event handler."""

import asyncio
import json
import sqlite3
import tempfile
import time
from pathlib import Path
from types import SimpleNamespace as Obj
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from telegram_mcp import reply_codex
from telegram_mcp.reply_store import ReplyStore
from telegram_mcp.tools import events, replies


def incoming(mid, sender, bot=False, reply=None, topic=None, out=False):
    return Obj(
        id=mid,
        sender_id=sender,
        out=out,
        sender=Obj(id=sender, bot=bot, is_self=out),
        reply_to=Obj(reply_to_msg_id=reply, reply_to_top_id=topic, forum_topic=bool(topic)),
    )


@pytest.fixture
def offline(monkeypatch):
    chat = Obj(id=-100, forum=False)
    history = []

    async def get_history(entity, **kwargs):
        assert entity is chat and kwargs["min_id"] == 10
        for item in history:
            yield item

    anchor = incoming(10, 99, out=True)
    client = Obj(get_messages=AsyncMock(return_value=anchor), iter_messages=get_history)
    monkeypatch.setattr(replies, "clients", {"work": client})
    monkeypatch.setattr(replies, "get_client", lambda account=None: client)
    monkeypatch.setattr(replies, "resolve_entity", AsyncMock(return_value=chat))
    monkeypatch.setattr(replies, "get_marked_id", lambda e: e.id)
    monkeypatch.setattr(events, "_watched_chats", {-100: None})
    monkeypatch.setattr(events, "_pending_msgs", {})
    monkeypatch.setattr(
        replies, "find_codex_endpoint", AsyncMock(side_effect=reply_codex.CodexUnavailable())
    )
    args = dict(chat_id=-100, after_message_id=10, session_id=str(uuid4()), sender_id=7)
    return Obj(chat=chat, history=history, anchor=anchor, args=args, session=args["session_id"])


async def active(session):
    (row,) = json.loads(await replies.list_reply_subscriptions(session))
    return row


@pytest.mark.asyncio
async def test_real_unloaded_socket_returns_offline_mode():
    from websockets.asyncio.server import unix_serve

    sid = str(uuid4())
    calls = []

    async def handler(ws):
        async for message in ws:
            body = json.loads(message)
            calls.append(body["method"])
            if "id" in body:
                thread = {"id": sid, "status": {"type": "notLoaded"}}
                await ws.send(json.dumps({"id": body["id"], "result": {"thread": thread}}))

    with tempfile.TemporaryDirectory(prefix="tgr-", dir="/tmp") as short:
        path = Path(short) / "s"
        async with unix_serve(handler, str(path)):
            path.chmod(0o600)
            with pytest.raises(reply_codex.CodexUnavailable):
                await reply_codex.find_codex_endpoint(sid, directory=short)
    assert calls == ["initialize", "initialized", "thread/read"]


@pytest.mark.asyncio
async def test_offline_history_ack_and_restart(offline, monkeypatch):
    offline.history.extend([incoming(11, 7, reply=10), incoming(12, 7), incoming(13, 9)])
    first = json.loads(await replies.subscribe_reply(**offline.args, mode="first_reply"))
    assert first["endpoint"] == "" and first["poll_interval_seconds"] == 900
    again = json.loads(await replies.subscribe_reply(**offline.args, mode="first_reply"))
    assert first["id"] == again["id"]
    store = ReplyStore()
    store.prepare(now=time.time() + 10)
    calls = []
    monkeypatch.setattr(reply_codex, "CodexConnection", lambda path: calls.append(path))
    await reply_codex.dispatch_once(ReplyStore())
    assert not calls
    assert json.loads(await replies.list_reply_subscriptions(str(uuid4()))) == []
    row = await active(offline.session)
    batch = row["pending"]
    assert batch["message_ids"] == [11, 12]
    assert (await active(offline.session))["pending"] == batch
    with pytest.raises(ValueError):
        await replies.ack_reply_event(batch["id"], str(uuid4()))
    await replies.ack_reply_event(batch["id"], offline.session)
    await replies.recover_reply_history(store)
    assert store.prepare(now=time.time() + 20) == []
    done = await active(offline.session)
    assert done["status"] == "completed" and not done.get("pending")


@pytest.mark.asyncio
async def test_offline_checks_identity_and_topic(offline):
    for invalid in ("", "unspecified"):
        with pytest.raises(ValueError):
            await replies.subscribe_reply(**{**offline.args, "session_id": invalid})
    offline.anchor.out = False
    with pytest.raises(ValueError):
        await replies.subscribe_reply(**offline.args)
    offline.anchor.out = True
    with pytest.raises(ValueError):
        await replies.subscribe_reply(**offline.args, topic_id=56)
    with pytest.raises(ValueError):
        await replies.subscribe_reply(**offline.args, allowed_bot_id=-5)
    assert ReplyStore().list_subscriptions() == []


@pytest.mark.asyncio
async def test_authorized_bot_history_live_and_no_cross_delivery(offline):
    allow = {**offline.args, "allowed_bot_id": 88}
    offline.history.extend(
        [
            incoming(11, 88, True, 10),
            incoming(12, 88, True, 9),
            incoming(13, 89, True, 10),
            incoming(14, 88, True, 10, out=True),
        ]
    )
    await replies.subscribe_reply(**allow)
    await replies.subscribe_reply(
        **{**offline.args, "session_id": str(uuid4()), "sender_id": None}
    )
    store = ReplyStore()
    await replies.recover_reply_history(store)
    for m in [
        incoming(11, 88, True, 10),
        incoming(15, 88, True, 10),
        incoming(16, 89, True, 10),
        incoming(17, 88, True, 9),
    ]:
        event = Obj(
            chat_id=-100,
            is_private=False,
            message=m,
            get_sender=AsyncMock(return_value=m.sender),
            get_chat=AsyncMock(return_value=offline.chat),
        )
        await events._on_new_incoming(event, account="work")
    (batch,) = store.prepare(now=time.time() + 10)
    assert batch["session_id"] == offline.session
    assert batch["message_ids"] == [11, 15]
    assert events._pending_msgs == {}
    with store.connection() as db:
        assert db.execute("SELECT COUNT(*) FROM events").fetchone()[0] == 2


@pytest.mark.asyncio
async def test_recovery_timer_and_cancelled_pending(offline, monkeypatch):
    sub = json.loads(await replies.subscribe_reply(**offline.args))
    offline.history.append(incoming(11, 7))
    sleep = AsyncMock(side_effect=[None, asyncio.CancelledError()])
    monkeypatch.setattr(replies.asyncio, "sleep", sleep)
    with pytest.raises(asyncio.CancelledError):
        await replies.reply_history_loop()
    assert [a.args for a in sleep.await_args_list] == [(900,), (900,)]
    store = ReplyStore()
    store.prepare(now=time.time() + 10)
    assert (await active(offline.session))["pending"]["message_ids"] == [11]
    await replies.cancel_reply_subscription(sub["id"], offline.session)
    assert not (await active(offline.session)).get("pending")
    assert not store.inactive_deliveries()


def test_upgrade_old_database_once(tmp_path):
    path = tmp_path / "db"
    db = sqlite3.connect(path)
    db.executescript("""
        CREATE TABLE events (id INTEGER PRIMARY KEY,account,chat_id,message_id,sender_id,topic_id,
            reply_to,received_at,UNIQUE(account,chat_id,message_id));
        CREATE TABLE subscriptions(id TEXT PRIMARY KEY,account,chat_id,anchor,sender_id,topic_id,
            client,session_id,endpoint,mode,settle,created_at,expires_at,status);
        INSERT INTO subscriptions VALUES('old','work',-100,10,7,NULL,'codex','a','/old',
            'first_reply',0,1,100,'active');
        INSERT INTO events VALUES(1,'work',-100,11,7,NULL,10,10);
    """)
    db.close()
    ReplyStore(path)
    store = ReplyStore(path)
    assert store.list_subscriptions()[0]["allowed_bot_id"] is None
    assert store.prepare(now=20)[0]["message_ids"] == [11]


@pytest.mark.asyncio
async def test_mcp_poll_scope_user_bot_and_independent_thread(offline):
    from telegram_mcp.runtime import mcp

    contract = {tool.name: tool for tool in await mcp.list_tools()}
    assert "allowed_bot_id" in contract["subscribe_reply"].inputSchema["properties"]
    offline.history.extend(
        [
            incoming(11, 88, True, 10),
            incoming(12, 88, True, 11),
            incoming(13, 7),
            incoming(14, 8, reply=10),
            incoming(15, 7, reply=10),
        ]
    )
    offline.anchor.reply_to = Obj(reply_to_top_id=None, forum_topic=False)
    another = str(uuid4())
    await replies.subscribe_reply(**{**offline.args, "session_id": another, "sender_id": None})
    await replies.subscribe_reply(**offline.args, allowed_bot_id=88)
    store = ReplyStore()
    store.prepare(now=time.time() + 9)
    assert (await active(offline.session))["pending"]["message_ids"] == [11, 13, 15]
    assert (await active(another))["pending"]["message_ids"] == [14, 15]
    await replies.ack_reply_event(
        (await active(offline.session))["pending"]["id"], offline.session
    )
    offline.history.append(incoming(16, 7))
    await replies.recover_reply_history(store, deferred_only=True)
    store.prepare(now=time.time() + 10)
    assert (await active(offline.session))["pending"]["message_ids"] == [16]
    assert (await active(another))["pending"]["message_ids"] == [14, 15]


@pytest.mark.asyncio
async def test_bot_isolation_across_topics_and_accounts(offline):
    offline.anchor.reply_to.reply_to_top_id = 51
    offline.history.extend(
        [
            incoming(11, 88, True, 10, topic=52),
            incoming(12, 88, True, 10, topic=51),
            incoming(13, 7, topic=52),
            incoming(14, 7, topic=51),
        ]
    )
    await replies.subscribe_reply(**offline.args, allowed_bot_id=88)
    store = ReplyStore()
    store.observe(
        account="other",
        chat_id=-100,
        message_id=15,
        sender_id=88,
        reply_to=10,
        topic_id=51,
        is_bot=True,
    )
    store.observe(
        account="work",
        chat_id=-200,
        message_id=16,
        sender_id=88,
        reply_to=10,
        topic_id=51,
        is_bot=True,
    )
    store.prepare(now=time.time() + 9)
    assert (await active(offline.session))["pending"]["message_ids"] == [12, 14]
    with store.connection() as db:
        assert db.execute("SELECT COUNT(*) FROM events WHERE is_bot=1").fetchone()[0] == 1


@pytest.mark.asyncio
async def test_rebind_after_recovery_preserves_delivery_id(offline, monkeypatch):
    offline.history.append(incoming(11, 7))
    before = json.loads(await replies.subscribe_reply(**offline.args))
    store = ReplyStore()
    store.prepare(now=time.time() + 9)
    item = (await active(offline.session))["pending"]
    monkeypatch.setattr(replies, "find_codex_endpoint", AsyncMock(return_value="/restored"))
    after = json.loads(await replies.subscribe_reply(**offline.args))
    assert before["id"] == after["id"]
    assert "poll_interval_seconds" not in after
    assert "pending" not in (await active(offline.session))
    (batch,) = store.prepare(now=time.time() + 10)
    assert batch["id"] == item["id"] and batch["endpoint"] == "/restored"
    monkeypatch.setattr(
        replies, "find_codex_endpoint", AsyncMock(side_effect=reply_codex.CodexUnavailable())
    )
    await replies.subscribe_reply(**offline.args)
    assert not store.claim(item["id"], endpoint="/restored")
    assert (await active(offline.session))["pending"] == item
