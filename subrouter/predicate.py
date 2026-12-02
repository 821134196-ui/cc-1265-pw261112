"""条件（谓词）DSL 与匹配证据。

条件规格（spec）是 JSON 可序列化的 dict / list，支持：

* 裸字段等值：``{"topic": "orders"}``、``{"region": "cn"}``
* 操作符后缀：``amount__gte`` / ``amount__gt`` / ``amount__lte`` /
  ``amount__lt`` / ``amount__eq`` / ``amount__ne`` / ``x__in`` / ``x__nin`` /
  ``x__contains`` / ``x__exists`` / ``x__regex`` / ``x__between``
* 组合：``{"$all": [spec, ...]}``、``{"$any": [...]}``、``{"$not": spec}``
* list 形式等价于 ``$all``（AND）
* 空 dict / None 匹配所有消息

每次求值都会产出逐子句的 :class:`ClauseResult`，作为“匹配证据”的最小单元。
"""

from __future__ import annotations

import re
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable

MISSING = object()

#: 支持的比较操作符（键后缀 -> 内部 op 名）
OPERATORS = (
    "eq", "ne", "gt", "gte", "lt", "lte",
    "in", "nin", "contains", "not_contains",
    "exists", "regex", "between",
)

_OP_SUFFIX = {
    "eq": "eq", "ne": "ne",
    "gt": "gt", "gte": "gte", "ge": "gte",
    "lt": "lt", "lte": "lte", "le": "lte",
    "in": "in", "nin": "nin", "not_in": "nin",
    "contains": "contains",
    "not_contains": "not_contains",
    "exists": "exists",
    "regex": "regex", "re": "regex",
    "between": "between",
}


@dataclass
class ClauseResult:
    """单个叶子条件的求值证据。"""

    field: str
    op: str
    expected: Any
    actual: Any
    matched: bool
    note: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "field": self.field,
            "op": self.op,
            "expected": _jsonable(self.expected),
            "actual": _jsonable(None if self.actual is MISSING else self.actual),
            "matched": bool(self.matched),
            "note": self.note,
        }


@dataclass
class MatchResult:
    """一个谓词（可能是组合谓词）对一条消息的求值结果。"""

    matched: bool
    description: str
    clauses: list[ClauseResult] = field(default_factory=list)

    def to_dict(self) -> dict[str, Any]:
        return {
            "matched": bool(self.matched),
            "description": self.description,
            "clauses": [c.to_dict() for c in self.clauses],
        }


def _jsonable(value: Any) -> Any:
    """把证据里的值转成 JSON 友好形式（保留可比较的原始值用于断言）。"""
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    return repr(value)


def resolve_field(message: Any, name: str) -> tuple[Any, bool]:
    """从消息上取字段。

    优先级：消息内建属性（topic/seq/published_at）-> ``fields`` ->
    ``payload``；支持 ``a.b.c`` 点路径。
    """
    if name == "topic":
        return message.topic, True
    if name == "seq":
        return message.seq, True
    if name == "published_at":
        return getattr(message, "published_at", None), True

    current: Any = message.fields if hasattr(message, "fields") else {}
    found_in_fields = name in current if isinstance(current, dict) else False
    if not found_in_fields and isinstance(name, str) and "." in name:
        return _resolve_dotted(message, name)
    if found_in_fields:
        return current[name], True

    payload = getattr(message, "payload", None)
    if isinstance(payload, dict) and name in payload:
        return payload[name], True

    # 允许直接写点路径
    if isinstance(name, str) and "." in name:
        return _resolve_dotted(message, name)
    return MISSING, False


def _resolve_dotted(message: Any, name: str) -> tuple[Any, bool]:
    parts = name.split(".")
    containers = [getattr(message, "fields", None), getattr(message, "payload", None)]
    for root in containers:
        cur = root
        ok = True
        for part in parts:
            if isinstance(cur, dict) and part in cur:
                cur = cur[part]
            else:
                ok = False
                break
        if ok:
            return cur, True
    return MISSING, False


def _compare(op: str, actual: Any, expected: Any) -> tuple[bool, str]:
    """返回 (是否匹配, 说明)。"""
    if actual is MISSING:
        if op == "exists":
            return bool(expected) is False or expected is False, "field absent"
        return False, "field missing"

    try:
        if op == "eq":
            return actual == expected, f"{actual!r} == {expected!r}"
        if op == "ne":
            return actual != expected, f"{actual!r} != {expected!r}"
        if op == "exists":
            return bool(expected), f"field present (exists={bool(expected)})"
        if op == "gt":
            return actual > expected, f"{actual!r} > {expected!r}"
        if op == "gte":
            return actual >= expected, f"{actual!r} >= {expected!r}"
        if op == "lt":
            return actual < expected, f"{actual!r} < {expected!r}"
        if op == "lte":
            return actual <= expected, f"{actual!r} <= {expected!r}"
        if op == "between":
            lo, hi = expected[0], expected[1]
            return lo <= actual <= hi, f"{lo!r} <= {actual!r} <= {hi!r}"
        if op == "in":
            if isinstance(expected, (list, tuple, set)):
                return actual in expected, f"{actual!r} in {list(expected)!r}"
            return actual == expected, f"{actual!r} in {expected!r}"
        if op == "nin":
            if isinstance(expected, (list, tuple, set)):
                return actual not in expected, f"{actual!r} not in {list(expected)!r}"
            return actual != expected, f"{actual!r} not in {expected!r}"
        if op == "contains":
            if isinstance(actual, str):
                return expected in actual, f"{expected!r} contained in {actual!r}"
            if isinstance(actual, (list, tuple, set, dict)):
                return expected in actual, f"{expected!r} contained in container"
            return False, "actual is not a container/string"
        if op == "not_contains":
            ok, note = _compare("contains", actual, expected)
            return (not ok), f"not contains ({note})"
        if op == "regex":
            return re.search(str(expected), str(actual)) is not None, \
                f"regex {expected!r} searched in {actual!r}"
    except TypeError as exc:  # 类型不可比较等
        return False, f"type error: {exc}"
    return False, f"unknown operator {op}"


class Predicate:
    """谓词基类。"""

    spec: Any = None

    def describe(self) -> str:
        return self.__class__.__name__

    def evaluate(self, message: Any) -> MatchResult:  # pragma: no cover - 接口
        raise NotImplementedError

    # 方便 Router 直接调用
    def matches(self, message: Any) -> bool:
        return self.evaluate(message).matched


class MatchAll(Predicate):
    def __init__(self) -> None:
        self.spec = {}

    def describe(self) -> str:
        return "*"

    def evaluate(self, message: Any) -> MatchResult:
        return MatchResult(True, "* (match all)", [])


class Clause(Predicate):
    """叶子条件：``field__op=value`` 或裸 ``field=value``。"""

    def __init__(self, key: str, expected: Any) -> None:
        self.key = key
        self.field, self.op = self._parse_key(key)
        self.expected = expected
        self.spec = {key: expected}

    @staticmethod
    def _parse_key(key: str) -> tuple[str, str]:
        if "__" in key:
            base, suffix = key.rsplit("__", 1)
            op = _OP_SUFFIX.get(suffix)
            if op is not None:
                return base, op
        return key, "eq"

    def describe(self) -> str:
        if self.op == "eq":
            return f"{self.field} == {self.expected!r}"
        if self.op == "exists":
            return f"{self.field} exists={bool(self.expected)}"
        return f"{self.field}__{self.op} = {self.expected!r}"

    def evaluate(self, message: Any) -> MatchResult:
        actual, present = resolve_field(message, self.field)
        matched, note = _compare(self.op, actual, self.expected)
        cr = ClauseResult(
            field=self.field,
            op=self.op,
            expected=self.expected,
            actual=actual,
            matched=matched,
            note=note if present or self.op == "exists" else "field missing",
        )
        return MatchResult(matched, self.describe(), [cr])


class _Composite(Predicate):
    def __init__(self, children: list[Predicate]) -> None:
        self.children = children

    def _results(self, message: Any) -> list[MatchResult]:
        return [c.evaluate(message) for c in self.children]

    @staticmethod
    def _flatten(results: list[MatchResult]) -> list[ClauseResult]:
        clauses: list[ClauseResult] = []
        for r in results:
            clauses.extend(r.clauses)
        return clauses


class AllOf(_Composite):
    def __init__(self, children: list[Predicate], spec: Any = None) -> None:
        super().__init__(children)
        self.spec = spec if spec is not None else {"$all": [c.spec for c in children]}

    def describe(self) -> str:
        if not self.children:
            return "*"
        return "(" + " AND ".join(c.describe() for c in self.children) + ")"

    def evaluate(self, message: Any) -> MatchResult:
        results = self._results(message)
        matched = all(r.matched for r in results)
        return MatchResult(matched, self.describe(), self._flatten(results))


class AnyOf(_Composite):
    def __init__(self, children: list[Predicate], spec: Any = None) -> None:
        super().__init__(children)
        self.spec = spec if spec is not None else {"$any": [c.spec for c in children]}

    def describe(self) -> str:
        return "(" + " OR ".join(c.describe() for c in self.children) + ")"

    def evaluate(self, message: Any) -> MatchResult:
        results = self._results(message)
        matched = any(r.matched for r in results)
        return MatchResult(matched, self.describe(), self._flatten(results))


class NotOf(Predicate):
    def __init__(self, child: Predicate, spec: Any = None) -> None:
        self.child = child
        self.spec = spec if spec is not None else {"$not": child.spec}

    def describe(self) -> str:
        return f"NOT({self.child.describe()})"

    def evaluate(self, message: Any) -> MatchResult:
        inner = self.child.evaluate(message)
        return MatchResult(not inner.matched, self.describe(), inner.clauses)


class CallablePredicate(Predicate):
    """把普通函数包装成谓词；函数返回 bool。"""

    def __init__(self, fn: Callable[[Any], bool], description: str | None = None) -> None:
        self.fn = fn
        self._desc = description or getattr(fn, "__name__", "callable")
        self.spec = {"$callable": self._desc}

    def describe(self) -> str:
        return f"<callable {self._desc}>"

    def evaluate(self, message: Any) -> MatchResult:
        try:
            ok = bool(self.fn(message))
            note = "callable returned"
        except Exception as exc:  # 谓词出错视为不匹配并留下证据
            ok = False
            note = f"callable raised {exc!r}"
        cr = ClauseResult(
            field="<callable>", op="call", expected=self._desc,
            actual=ok, matched=ok, note=note,
        )
        return MatchResult(ok, self.describe(), [cr])


def compile_condition(spec: Any) -> Predicate:
    """把条件规格编译成 :class:`Predicate`。

    接受：``None``/``{}``（匹配全部）、已编译的 Predicate、可调用对象、
    dict DSL、list（AND）。
    """
    if spec is None:
        return MatchAll()
    if isinstance(spec, Predicate):
        return spec
    if callable(spec):
        return CallablePredicate(spec)
    if isinstance(spec, list):
        return AllOf([compile_condition(item) for item in spec], spec=spec)
    if not isinstance(spec, dict):
        raise TypeError(f"unsupported condition spec: {spec!r}")

    nodes: list[Predicate] = []
    for key, value in spec.items():
        if key == "$all":
            nodes.append(AllOf([compile_condition(item) for item in value]))
        elif key == "$any":
            nodes.append(AnyOf([compile_condition(item) for item in value]))
        elif key == "$not":
            nodes.append(NotOf(compile_condition(value)))
        else:
            nodes.append(Clause(key, value))
    if not nodes:
        return MatchAll()
    if len(nodes) == 1:
        return nodes[0]
    return AllOf(nodes, spec=spec)


def now_ts() -> float:
    return time.time()
