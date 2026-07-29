"""Conversation identity helpers shared by Weixin inbound and outbound paths."""
from __future__ import annotations


def canonical_conversation_id(*, channel: str, conversation_id: object | None = None,
                              target: object | None = None) -> str:
    """Return the database identity for a channel conversation.

    A route target is deliberately not a database key.  Weixin keeps the
    ``weixin:`` prefix in its CLI route, but stores only the peer ID.
    """
    normalized_channel = str(channel or "").strip().lower()
    value = str(conversation_id if conversation_id is not None else target or "").strip()
    if normalized_channel == "weixin" and value.startswith("weixin:"):
        value = value[len("weixin:"):]
    if not value:
        if normalized_channel == "weixin":
            raise ValueError("WeChat conversation id is empty")
        raise ValueError("conversation id is empty")
    return value


def legacy_weixin_conversation_id(conversation_id: str) -> str:
    """The one legacy lookup form. Never use this for new writes."""
    return f"weixin:{canonical_conversation_id(channel='weixin', conversation_id=conversation_id)}"
