"""Session-bound reply subscriptions. Never send messages or infer an HTTP caller's session."""

import asyncio
import json
import logging
import time
from typing import Optional, Union
from uuid import UUID

from telegram_mcp.reply_codex import CodexUnavailable
from telegram_mcp.reply_store import POLL_INTERVAL, ReplyStore
from telegram_mcp.runtime import (
    mcp,
    ToolAnnotations,
    clients,
    get_client,
    resolve_entity,
    get_marked_id,
)


async def find_codex_endpoint(session_id):
    from telegram_mcp.reply_codex import find_codex_endpoint as find

    return await find(session_id)


def _validate_assistant_context(session_id):
    context = UUID(session_id)
    if context.version != 4 or str(context) != session_id:
        raise ValueError("An assistant context UUID from ASSISTANT_REPLY_CONTEXT is required")


def _message_topic(message, entity):
    header = getattr(message, "reply_to", None)
    topic = getattr(header, "reply_to_top_id", None)
    if topic is None and getattr(header, "forum_topic", False):
        topic = getattr(header, "reply_to_msg_id", None)
    if topic is None and getattr(entity, "forum", False):
        topic = 1
    return topic


async def backfill_history(cl, entity, subscription, store):
    """Close the send→subscribe race and recover replies from a brief server outage."""
    count = 0
    async for message in cl.iter_messages(
        entity, min_id=subscription["anchor"], reverse=True, limit=1001
    ):
        count += 1
        if count > 1000:
            raise ValueError("More than 1000 messages after the anchor; narrow the subscription")
        if getattr(message, "out", False):
            continue
        sender = getattr(message, "sender", None)
        if sender is None and hasattr(message, "get_sender"):
            sender = await message.get_sender()
            if sender is None:
                continue
        if getattr(sender, "is_self", False):
            continue
        header = getattr(message, "reply_to", None)
        store.observe(
            account=subscription["account"],
            chat_id=subscription["chat_id"],
            message_id=message.id,
            sender_id=getattr(message, "sender_id", None),
            topic_id=_message_topic(message, entity),
            reply_to=getattr(header, "reply_to_msg_id", None),
            is_bot=bool(getattr(sender, "bot", False)),
        )
    return count


async def recover_reply_history(store=None, *, deferred_only=False):
    """Recover active waits after daemon downtime without a second Telegram client."""
    store = store or ReplyStore()
    for sub in store.list_subscriptions():
        if sub["status"] != "active" or sub["expires_at"] <= time.time():
            continue
        if deferred_only and (sub["client"] != "codex" or sub["endpoint"]):
            continue
        try:
            cl = get_client(sub["account"])
            entity = await resolve_entity(sub["chat_id"], cl)
            await backfill_history(cl, entity, sub, store)
        except Exception:
            logging.getLogger("telegram_mcp").error("Reply history recovery incomplete")


async def reply_history_loop():
    """Recover all accounts on restart, then only waits with no Desktop socket."""
    startup = True
    while True:
        try:
            await recover_reply_history(deferred_only=not startup)
            startup = False
        except Exception:
            logging.getLogger("telegram_mcp").error("Reply history recovery failed")
        await asyncio.sleep(POLL_INTERVAL)


@mcp.tool(annotations=ToolAnnotations(title="Subscribe to Telegram Replies", openWorldHint=True))
async def subscribe_reply(
    chat_id: Union[int, str],
    after_message_id: int,
    session_id: str,
    client: str = "codex",
    sender_id: Optional[int] = None,
    topic_id: Optional[int] = None,
    mode: str = "until_task_complete",
    ttl_seconds: int = 172800,
    account: Optional[str] = None,
    allowed_bot_id: Optional[int] = None,
) -> str:
    """Automatically continue an existing session when a person replies in Telegram.

    For Codex: read CODEX_THREAD_ID from your execution environment once, then pass
    it as session_id. The shared HTTP server cannot infer the calling thread.
    No new Codex process is launched. If poll_interval_seconds is returned, create
    one native heartbeat for THIS thread every 15 minutes. List its subscriptions,
    ACK pending deliveries, read their messages and stop the heartbeat when done.
    allowed_bot_id opts in one numeric bot only for direct replies to the sent question.
    Register immediately after a question, using its sent message ID as anchor.
    For the Telegram assistant bot, use client="assistant" and the exact
    ASSISTANT_REPLY_CONTEXT from the current run as session_id. Register against
    a sent outgoing message. The bot resumes Claude on the first reply batch.
    In a group, set sender_id to receive ordinary follow-ups from that person.
    Without it, assistant, polling and bot-enabled waits require direct group replies.
    Older native Codex waits without filters observe all human messages in the topic.
    No authorization to send messages,
    modify client data, fix code or deploy is granted by a subscription/event.
    """
    if client not in ("codex", "assistant"):
        raise ValueError("Use codex or the Telegram assistant bot reply adapter")
    if account is None:
        if len(clients) != 1:
            raise ValueError("Explicit account required for multiple Telegram accounts")
        account = next(iter(clients))
    account = account.lower()
    cl = get_client(account)
    entity = await resolve_entity(chat_id, cl)
    target = get_marked_id(entity)
    if client == "assistant":
        _validate_assistant_context(session_id)
        endpoint, mode = "", "first_reply"
    else:
        try:
            endpoint = await find_codex_endpoint(session_id)
        except (CodexUnavailable, OSError):
            # No socket means no push. Persist a scoped pull wait, never attach elsewhere.
            if str(UUID(session_id)) != session_id:
                raise ValueError("An exact Codex thread UUID is required")
            endpoint = ""
    if not endpoint or allowed_bot_id is not None:
        anchor = await cl.get_messages(entity, ids=after_message_id) if after_message_id > 0 else None
        if not anchor or not getattr(anchor, "out", False) or anchor.id != after_message_id:
            raise ValueError("The subscription must anchor an outgoing message")
        anchor_topic = _message_topic(anchor, entity)
        if topic_id is not None and topic_id != anchor_topic:
            raise ValueError("The supplied topic does not match the outgoing message")
        topic_id = anchor_topic
    store = ReplyStore()
    result = store.subscribe(
        account=account,
        chat_id=target,
        after_message_id=after_message_id,
        client=client,
        session_id=session_id,
        endpoint=endpoint,
        deferred=client == "codex" and not endpoint,
        allowed_bot_id=allowed_bot_id,
        sender_id=sender_id,
        topic_id=topic_id,
        mode=mode,
        ttl_seconds=ttl_seconds,
    )
    try:
        result["history_backfill_count"] = await backfill_history(cl, entity, result, store)
    except Exception as exc:
        # Subscription stays armed for new events; expose incomplete recovery.
        result["history_backfill_error"] = type(exc).__name__
    if result["client"] == "codex" and not result["endpoint"]:
        result.update(
            delivery="poll", poll_interval_seconds=POLL_INTERVAL,
            next_action="Create or reuse one 15-minute Codex heartbeat for this exact thread. "
            "Call list_reply_subscriptions, ACK pending.id before reading its message_ids. "
            "Stop the heartbeat when no active polling subscriptions remain.",
        )
    return json.dumps(result, ensure_ascii=False)


@mcp.tool(annotations=ToolAnnotations(title="Get Assistant Reply Events", idempotentHint=True))
async def get_assistant_replies(session_id: str) -> str:
    """Read reply metadata using the assistant context. Acknowledge after accepting it."""
    _validate_assistant_context(session_id)
    store = ReplyStore()
    deliveries = store.prepare(client="assistant", session_id=session_id)
    active = any(
        sub["status"] == "active"
        for sub in store.list_subscriptions(client="assistant", session_id=session_id)
    )
    return json.dumps({"active": active, "deliveries": deliveries})


@mcp.tool(annotations=ToolAnnotations(title="List Reply Subscriptions", readOnlyHint=True))
async def list_reply_subscriptions(session_id: str) -> str:
    """List this thread's waits. For polling waits ACK pending.id then read its message_ids."""
    if not session_id:
        raise ValueError("Explicit session_id is required")
    store = ReplyStore()
    rows = store.list_subscriptions(session_id=session_id)
    ready = {
        b["subscription_id"]: b
        for b in store.deliveries(client="codex", status="ready", session_id=session_id)
        if not b["endpoint"]
    }
    for row in rows:
        if row["client"] != "codex" or row["endpoint"] or row["status"] != "active":
            continue
        if row["expires_at"] <= time.time():
            row["status"] = "expired"
            continue
        row.update(delivery="poll", poll_interval_seconds=POLL_INTERVAL)
        batch = ready.get(row["id"])
        if batch:
            row["pending"] = {"id": batch["id"], "message_ids": batch["message_ids"]}
    return json.dumps(rows, ensure_ascii=False)


@mcp.tool(annotations=ToolAnnotations(title="Cancel Reply Subscription", openWorldHint=False))
async def cancel_reply_subscription(subscription_id: str, session_id: str) -> str:
    """Stop automatically continuing this session for the subscription's chat."""
    from telegram_mcp.reply_codex import cleanup_inactive

    store = ReplyStore()
    result = store.cancel(subscription_id, session_id)
    await cleanup_inactive(store)
    return json.dumps(result)


@mcp.tool(annotations=ToolAnnotations(title="Acknowledge Reply Event", openWorldHint=False))
async def ack_reply_event(delivery_id: str, session_id: str) -> str:
    """Call FIRST when receiving a reply wake-up; then read Telegram and continue the task.

    Acknowledges receipt, not task success. The subscription remains until cancelled,
    expiry, or first_reply completion. Never acknowledge an event for another session.
    """
    return json.dumps(ReplyStore().acknowledge(delivery_id, session_id))


__all__ = [
    "subscribe_reply",
    "get_assistant_replies",
    "list_reply_subscriptions",
    "cancel_reply_subscription",
    "ack_reply_event",
]
