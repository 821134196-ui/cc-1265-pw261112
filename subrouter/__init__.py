"""subrouter —— 本地订阅路由器。

一个连接订阅多组重叠条件；多组命中只派送一次（保留完整匹配证据）；
条件修改按日志序号做版本边界，历史回放走旧条件、后续消息走新条件；
暂停 + 条件修改 + 确认丢失后，恢复时重放对应窗口；
提供从匹配证据到实际回执的链路查询，并附带删除重叠条件的回归验证。

公开入口::

    from subrouter import Router, InMemoryTransport, ScriptedClient, compile_condition
    from subrouter.scenario import build_canonical_scenario
"""

from .journal import EventJournal, Event
from .log import MessageLog
from .model import (
    AckLoss,
    Attempt,
    ConditionVersion,
    Connection,
    DeliveryRecord,
    DeliveryStatus,
    GroupEvidence,
    GroupState,
    Message,
    Receipt,
)
from .predicate import (
    ClauseResult,
    MatchResult,
    Predicate,
    compile_condition,
)
from .router import RecoveryReport, Router
from .trace import Trace, build_trace, render_trace
from .transport import InMemoryTransport, ScriptedClient, SendResult

__version__ = "1.0.0"

__all__ = [
    "Router",
    "RecoveryReport",
    "EventJournal",
    "Event",
    "MessageLog",
    "Message",
    "ConditionVersion",
    "Connection",
    "DeliveryRecord",
    "DeliveryStatus",
    "GroupEvidence",
    "GroupState",
    "Attempt",
    "AckLoss",
    "Receipt",
    "Predicate",
    "MatchResult",
    "ClauseResult",
    "compile_condition",
    "Trace",
    "build_trace",
    "render_trace",
    "InMemoryTransport",
    "ScriptedClient",
    "SendResult",
    "__version__",
]
