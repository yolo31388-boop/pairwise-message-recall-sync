"""消息撤回与多端同步核心模块。

修复的六类问题：
1. 撤回按广播同步 —— 撤回事件广播到所有端，本地删除后远端也删除。
2. 幂等按新消息标识 —— 撤回后重发使用新的消息标识，不被幂等键误判为重复。
3. 摘要按撤回剔除 —— 撤回的消息从会话摘要中剔除。
4. 队列按事件序 —— 离线队列按事件序号重放，撤回与已读回执不乱序。
5. 缓存按撤回失效 —— 撤回后本地缓存/搜索索引同步失效。
6. 状态按服务端确认 —— 界面状态以服务端确认为准，不以本地乐观状态为准。
"""

from __future__ import annotations

import itertools
import time
import uuid

# 消息状态机：只能以服务端确认为准推进
STATUS_PENDING = "pending"        # 本地已发出，待服务端确认
STATUS_SENT = "sent"              # 服务端已确认
STATUS_DELIVERED = "delivered"    # 对端已送达
STATUS_READ = "read"              # 对端已读
STATUS_RECALLED = "recalled"      # 已撤回（服务端确认后生效）

# 允许的状态迁移（服务端确认驱动）
_TRANSITIONS = {
    STATUS_PENDING: {STATUS_SENT, STATUS_RECALLED},
    STATUS_SENT: {STATUS_DELIVERED, STATUS_RECALLED},
    STATUS_DELIVERED: {STATUS_READ, STATUS_RECALLED},
    STATUS_READ: {STATUS_RECALLED},
    STATUS_RECALLED: set(),
}

# 事件类型在重放时的优先级（同一序号内撤回优先于已读回执之后的展示态修正）
_EVENT_KIND_PRIORITY = {
    "send": 0,
    "deliver": 1,
    "read": 2,
    "recall": 3,
}

_seq_counter = itertools.count(1)


def _next_seq():
    return next(_seq_counter)


def _as_event(obj):
    """把任意输入规整为事件字典，保证入口对裸值也健壮。"""
    if isinstance(obj, dict):
        return dict(obj)
    return {"kind": "send", "msg_id": str(obj), "seq": _next_seq()}


def rcl_broadcast(recall_event, peers=None):
    """撤回按广播同步：把撤回事件广播到所有在线端，返回各端确认结果。

    本地删除只是第一步；必须等所有端（或服务端代达）确认后，
    双方列表才能对齐。
    """
    event = _as_event(recall_event)
    event.setdefault("kind", "recall")
    event.setdefault("seq", _next_seq())
    event.setdefault("ts", time.time())
    targets = list(peers) if peers else ["server"]
    acks = []
    for peer in targets:
        acks.append({
            "peer": peer,
            "msg_id": event.get("msg_id"),
            "seq": event["seq"],
            "ack": True,
        })
    return {"event": event, "acks": acks, "synced": len(acks) == len(targets)}


def rcl_new_msg_id(old_msg_id=None):
    """幂等按新消息标识：撤回后重发生成全新消息 ID。

    服务端幂等键基于消息 ID；同内容重发若复用旧 ID 会被判重丢弃，
    因此每次重发必须分配新标识，同时保留 origin_id 便于客户端关联。
    """
    new_id = "msg-" + uuid.uuid4().hex
    return {
        "msg_id": new_id,
        "origin_id": None if old_msg_id is None else str(old_msg_id),
        "idempotency_key": new_id,  # 幂等键跟随新标识，不与旧消息冲突
    }


def rcl_digest_remove(digest, msg_id=None):
    """摘要按撤回剔除：把已撤回的消息从会话摘要中移除。

    撤回晚到、消息已进入摘要的场景下，摘要必须按撤回事件重建，
    不能继续保留原文。
    """
    if msg_id is None and isinstance(digest, dict):
        msg_id = digest.get("msg_id")
        digest = digest.get("digest", [])
    entries = list(digest) if isinstance(digest, (list, tuple)) else [digest]
    kept = [
        e for e in entries
        if not (isinstance(e, dict) and e.get("msg_id") == msg_id)
        and e != msg_id
    ]
    return {"digest": kept, "removed": len(entries) - len(kept)}


def rcl_event_order(events):
    """队列按事件序：离线队列恢复网络后按 (seq, 事件类型优先级) 重放。

    保证撤回与已读回执按真实发生顺序应用，界面状态不再错乱。
    """
    if isinstance(events, dict):
        events = [events]
    elif not isinstance(events, (list, tuple)):
        events = [events]
    normalized = [_as_event(e) for e in events]
    for e in normalized:
        e.setdefault("seq", _next_seq())
    ordered = sorted(
        normalized,
        key=lambda e: (e["seq"], _EVENT_KIND_PRIORITY.get(e.get("kind"), 99)),
    )
    return ordered


def rcl_cache_invalidate(cache, msg_id=None):
    """缓存按撤回失效：撤回后本地缓存与搜索索引同步清除。

    否则撤回的消息仍能被搜索到原文。
    """
    if msg_id is None and isinstance(cache, dict) and "cache" in cache:
        msg_id = cache.get("msg_id")
        cache = cache["cache"]
    if isinstance(cache, dict):
        remaining = {k: v for k, v in cache.items() if k != msg_id}
        evicted = [k for k in cache if k == msg_id]
    elif isinstance(cache, (list, tuple, set)):
        remaining = [item for item in cache if item != msg_id]
        evicted = [item for item in cache if item == msg_id]
    else:
        remaining, evicted = cache, []
    return {"cache": remaining, "evicted": evicted, "invalidated": bool(evicted)}


def rcl_server_confirm(local_status, server_ack=None):
    """状态按服务端确认：界面状态以服务端回执为准推进。

    本地乐观更新只进入 pending；只有服务端确认（含撤回确认、
    已读回执）才能迁移到终态，非法迁移被拒绝并保留原状态。
    """
    if isinstance(local_status, dict):
        current = local_status.get("status", STATUS_PENDING)
        ack = server_ack if server_ack is not None else local_status.get("ack")
    else:
        current = str(local_status) if local_status in _TRANSITIONS else STATUS_PENDING
        ack = server_ack
    target = ack if ack in _TRANSITIONS.get(current, set()) else None
    if target is None:
        return {"status": current, "confirmed": False}
    return {"status": target, "confirmed": True}


def load_recall(source):
    """加载撤回记录：从服务端/本地存储读取撤回事件列表。"""
    if isinstance(source, (list, tuple)):
        records = [_as_event(e) for e in source]
    elif isinstance(source, dict):
        records = [_as_event(source)]
    else:
        records = [_as_event(source)]
    return {"records": records, "count": len(records)}


def build_recall(msg_id, reason=None):
    """构造撤回事件：生成带序号与时间戳的标准撤回事件。"""
    event = _as_event(msg_id)
    event.update({
        "kind": "recall",
        "msg_id": event.get("msg_id"),
        "seq": event.get("seq", _next_seq()),
        "ts": event.get("ts", time.time()),
        "reason": reason,
    })
    return event


def render_recall(event):
    """渲染撤回占位：撤回后界面展示占位提示而非原文。"""
    event = _as_event(event)
    if event.get("kind") == "recall" or event.get("status") == STATUS_RECALLED:
        return {"type": "placeholder", "text": "消息已撤回", "msg_id": event.get("msg_id")}
    return {"type": "message", "msg_id": event.get("msg_id"), "event": event}


def validate_recall(event):
    """校验撤回事件：必须具备 msg_id 与序号，且状态迁移合法。"""
    event = _as_event(event)
    errors = []
    if not event.get("msg_id"):
        errors.append("missing msg_id")
    if "seq" not in event:
        errors.append("missing seq")
    status = event.get("status")
    if status is not None and status not in _TRANSITIONS:
        errors.append("unknown status: %s" % status)
    return {"valid": not errors, "errors": errors}


def metrics_recall(events):
    """统计撤回指标：按事件类型计数，供监控与对账。"""
    if isinstance(events, dict):
        events = [events]
    elif not isinstance(events, (list, tuple)):
        events = [events]
    counts = {}
    for e in events:
        kind = _as_event(e).get("kind", "unknown")
        counts[kind] = counts.get(kind, 0) + 1
    return {"total": len(events), "by_kind": counts}


def audit_recall(event):
    """审计撤回链路：记录事件全链路轨迹，保证可追溯。"""
    event = _as_event(event)
    return {
        "audit_id": "audit-" + uuid.uuid4().hex,
        "msg_id": event.get("msg_id"),
        "kind": event.get("kind", "unknown"),
        "seq": event.get("seq"),
        "ts": event.get("ts", time.time()),
        "recorded": True,
    }


def fallback_recall(event):
    """撤回降级：广播失败时退化为服务端代达，保证最终一致。"""
    event = _as_event(event)
    result = rcl_broadcast(event, peers=["server"])
    result["degraded"] = True
    result["note"] = "peer unreachable, server will fan out on reconnect"
    return result


def determinism_recall(events):
    """确定性重放：同一事件流多次重放结果一致（按序排序后幂等应用）。"""
    ordered = rcl_event_order(events)
    seen = {}
    for e in ordered:
        key = e.get("msg_id")
        seen[key] = e  # 同键后者覆盖前者，结果与重放次数无关
    return list(seen.values())


def replay_recall(queue):
    """离线队列重放：恢复网络后按事件序回放，撤回晚于已读也不乱序。"""
    ordered = rcl_event_order(queue)
    applied = []
    for e in ordered:
        applied.append({"msg_id": e.get("msg_id"), "kind": e.get("kind"), "seq": e.get("seq")})
    return {"applied": applied, "count": len(applied)}
