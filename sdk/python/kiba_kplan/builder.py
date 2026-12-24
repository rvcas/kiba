"""Zero-dependency Python builder for Kiba's canonical KPLN v1 binary query plan IR.

Wire layout matches pkg/kplan/builder.go and src/kql/plan.odin byte-for-byte.
"""

from __future__ import annotations

from dataclasses import dataclass
from enum import IntEnum
import struct
from typing import Optional, Union

KPLAN_VERSION = 1
FLAG_HAS_TIME_RANGE = 1 << 0
MAX_EXPRS = 32767
MAX_EXPR_DEPTH = 64
MAX_GROUPS = 255
MAX_AGGS = 255

_HEADER_FMT = "<4sHHqqHhBBBBhHI"
_EXPR_FMT = "<BBBBIII"
_GROUP_FMT = "<B3sII4sq"
_AGG_FMT = "<B3sIIIIi"


class ResultMode(IntEnum):
    COUNT = 0
    AGGREGATE = 1
    ROWS = 2


class Op(IntEnum):
    AND = 1
    OR = 2
    NOT = 3
    EQ = 4
    NEQ = 5
    LT = 6
    LTE = 7
    GT = 8
    GTE = 9
    CONTAINS = 10
    EXISTS = 11
    IN = 12
    REGEX = 13
    NOT_REGEX = 14
    STARTS_WITH = 15
    ENDS_WITH = 16


class FieldKind(IntEnum):
    ATTR = 0
    ENV_TS = 1
    ENV_KIND = 2
    ENV_SEV = 3
    ENV_TRACE = 4
    ENV_SPAN = 5
    ENV_SHARD = 6


class ValType(IntEnum):
    NULL = 0
    BOOL = 1
    INT64 = 2
    FLOAT64 = 3
    STRING = 4
    TRACE16 = 5
    SPAN8 = 6


class GroupKind(IntEnum):
    ATTR_STR = 0
    ENV_KIND = 1
    ENV_SEV = 2
    TIME_BUCKET = 3


class AggOp(IntEnum):
    COUNT = 0
    SUM = 1
    MIN = 2
    MAX = 3
    AVG = 4
    P50 = 5
    P95 = 6
    P99 = 7
    P999 = 8
    RATE = 9


def _classify_field(name: str) -> FieldKind:
    if name in ("ts", "timestamp", "timestamp_ns"):
        return FieldKind.ENV_TS
    if name == "kind":
        return FieldKind.ENV_KIND
    if name in ("sev", "severity"):
        return FieldKind.ENV_SEV
    if name in ("trace", "trace_id"):
        return FieldKind.ENV_TRACE
    if name in ("span", "span_id"):
        return FieldKind.ENV_SPAN
    if name in ("shard", "shard_key"):
        return FieldKind.ENV_SHARD
    return FieldKind.ATTR


def _parse_id(raw: Union[str, bytes], want_len: int) -> bytes:
    if isinstance(raw, (bytes, bytearray)):
        b = bytes(raw)
        if len(b) != want_len:
            raise ValueError(f"expected {want_len} bytes, got {len(b)}")
        return b
    s = raw.strip()
    if s.lower().startswith("0x"):
        s = s[2:]
    b = bytes.fromhex(s)
    if len(b) != want_len:
        raise ValueError(f"expected {want_len} bytes from hex, got {len(b)}")
    return b


@dataclass(frozen=True)
class Expr:
    op: Op
    field: str = ""
    fk: FieldKind = FieldKind.ATTR
    vt: ValType = ValType.NULL
    left: Optional[Expr] = None
    right: Optional[Expr] = None
    int_val: int = 0
    float_val: float = 0.0
    bool_val: bool = False
    str_val: str = ""
    raw_val: bytes = b""


def and_(a: Expr, b: Expr) -> Expr:
    return Expr(op=Op.AND, left=a, right=b)


def or_(a: Expr, b: Expr) -> Expr:
    return Expr(op=Op.OR, left=a, right=b)


def not_(a: Expr) -> Expr:
    return Expr(op=Op.NOT, left=a)


def exists(field: str) -> Expr:
    return Expr(op=Op.EXISTS, field=field, fk=_classify_field(field))


def eq_str(field: str, val: str) -> Expr:
    return Expr(op=Op.EQ, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=val)


def neq_str(field: str, val: str) -> Expr:
    return Expr(op=Op.NEQ, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=val)


def contains(field: str, sub: str) -> Expr:
    return Expr(op=Op.CONTAINS, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=sub)


def regex(field: str, pattern: str) -> Expr:
    return Expr(op=Op.REGEX, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=pattern)


def not_regex(field: str, pattern: str) -> Expr:
    return Expr(op=Op.NOT_REGEX, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=pattern)


def starts_with(field: str, prefix: str) -> Expr:
    return Expr(op=Op.STARTS_WITH, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=prefix)


def ends_with(field: str, suffix: str) -> Expr:
    return Expr(op=Op.ENDS_WITH, field=field, fk=_classify_field(field), vt=ValType.STRING, str_val=suffix)


def eq_int(field: str, v: int) -> Expr:
    return Expr(op=Op.EQ, field=field, fk=_classify_field(field), vt=ValType.INT64, int_val=v)


def gt_int(field: str, v: int) -> Expr:
    return Expr(op=Op.GT, field=field, fk=_classify_field(field), vt=ValType.INT64, int_val=v)


def gte_int(field: str, v: int) -> Expr:
    return Expr(op=Op.GTE, field=field, fk=_classify_field(field), vt=ValType.INT64, int_val=v)


def lt_int(field: str, v: int) -> Expr:
    return Expr(op=Op.LT, field=field, fk=_classify_field(field), vt=ValType.INT64, int_val=v)


def lte_int(field: str, v: int) -> Expr:
    return Expr(op=Op.LTE, field=field, fk=_classify_field(field), vt=ValType.INT64, int_val=v)


def gt_float(field: str, v: float) -> Expr:
    return Expr(op=Op.GT, field=field, fk=_classify_field(field), vt=ValType.FLOAT64, float_val=v)


def eq_bool(field: str, v: bool) -> Expr:
    return Expr(op=Op.EQ, field=field, fk=_classify_field(field), vt=ValType.BOOL, bool_val=v)


def eq_trace(trace_id: Union[str, bytes]) -> Expr:
    return Expr(op=Op.EQ, field="trace", fk=FieldKind.ENV_TRACE, vt=ValType.TRACE16, raw_val=_parse_id(trace_id, 16))


def eq_span(span_id: Union[str, bytes]) -> Expr:
    return Expr(op=Op.EQ, field="span", fk=FieldKind.ENV_SPAN, vt=ValType.SPAN8, raw_val=_parse_id(span_id, 8))


class KPlanBuilder:
    def __init__(self) -> None:
        self._has_time = False
        self._start_ns = 0
        self._end_ns = 0
        self._root: Optional[Expr] = None
        self._groups: list[tuple[GroupKind, str, int]] = []
        self._aggs: list[tuple[AggOp, str, str, Optional[Expr]]] = []
        self._mode = ResultMode.COUNT
        self._limit = 0
        self._sort_col = ""
        self._has_sort_col = False
        self._sort_desc = False

    def time_range(self, start_ns: int, end_ns: int) -> KPlanBuilder:
        self._has_time = True
        self._start_ns = start_ns
        self._end_ns = end_ns
        return self

    def where(self, expr: Optional[Expr]) -> KPlanBuilder:
        if expr is None:
            return self
        self._root = expr if self._root is None else and_(self._root, expr)
        return self

    def group_by(self, field: str) -> KPlanBuilder:
        self._mode = ResultMode.AGGREGATE
        fk = _classify_field(field)
        gk = GroupKind.ATTR_STR
        if fk == FieldKind.ENV_KIND:
            gk = GroupKind.ENV_KIND
        elif fk == FieldKind.ENV_SEV:
            gk = GroupKind.ENV_SEV
        self._groups.append((gk, field, 0))
        return self

    def group_by_time_ns(self, bucket_ns: int) -> KPlanBuilder:
        self._mode = ResultMode.AGGREGATE
        self._groups.append((GroupKind.TIME_BUCKET, "", bucket_ns))
        return self

    def count(self, alias: str = "count") -> KPlanBuilder:
        self._mode = ResultMode.AGGREGATE
        self._aggs.append((AggOp.COUNT, "", alias or "count", None))
        return self

    def _add_agg(self, op: AggOp, col: str, alias: str = "") -> KPlanBuilder:
        self._mode = ResultMode.AGGREGATE
        self._aggs.append((op, col, alias or col, None))
        return self

    def avg(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.AVG, col, alias)
    def sum(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.SUM, col, alias)
    def min(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.MIN, col, alias)
    def max(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.MAX, col, alias)
    def p50(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.P50, col, alias)
    def p95(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.P95, col, alias)
    def p99(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.P99, col, alias)
    def p999(self, col: str, alias: str = "") -> KPlanBuilder: return self._add_agg(AggOp.P999, col, alias)

    def rate(self, pred: Expr, alias: str = "rate") -> KPlanBuilder:
        self._mode = ResultMode.AGGREGATE
        self._aggs.append((AggOp.RATE, "", alias or "rate", pred))
        return self

    def top(self, limit: int, by_alias: str = "") -> KPlanBuilder:
        self._limit = limit
        self._sort_desc = True
        self._sort_col = by_alias
        self._has_sort_col = bool(by_alias)
        return self

    def take(self, limit: int) -> KPlanBuilder:
        self._limit = limit
        if self._mode == ResultMode.COUNT:
            self._mode = ResultMode.ROWS
        return self

    def sort_by_time(self, desc: bool = True) -> KPlanBuilder:
        self._sort_col = "ts"
        self._has_sort_col = True
        self._sort_desc = desc
        return self

    def build(self) -> bytes:
        if len(self._groups) > MAX_GROUPS:
            raise ValueError(f"kplan: group count {len(self._groups)} exceeds max {MAX_GROUPS}")
        if len(self._aggs) > MAX_AGGS:
            raise ValueError(f"kplan: agg count {len(self._aggs)} exceeds max {MAX_AGGS}")
        if self._has_time and self._start_ns > self._end_ns:
            raise ValueError(f"kplan: invalid time range {self._start_ns}..{self._end_ns}")
        for gk, _, bns in self._groups:
            if gk == GroupKind.TIME_BUCKET and bns <= 0:
                raise ValueError(f"kplan: time bucket duration must be positive (got {bns})")

        exprs: list[tuple[int, int, int, int, int, int]] = []
        pool = bytearray()

        def put_raw_str(s: str) -> tuple[int, int]:
            b = s.encode("utf-8")
            off = len(pool)
            pool.extend(b)
            return off, len(b)

        def put_lit_str(s: str) -> int:
            b = s.encode("utf-8")
            off = len(pool)
            pool.extend(struct.pack("<I", len(b)))
            pool.extend(b)
            return off

        def emit_expr(e: Optional[Expr], depth: int) -> int:
            if e is None:
                raise ValueError("kplan: nil expression node")
            if depth >= MAX_EXPR_DEPTH:
                raise ValueError(f"kplan: expression nesting depth exceeds max {MAX_EXPR_DEPTH}")
            if len(exprs) >= MAX_EXPRS:
                raise ValueError(f"kplan: expression count exceeds max {MAX_EXPRS}")
            if e.op in (Op.AND, Op.OR):
                if e.left is None or e.right is None:
                    raise ValueError("kplan: binary operator requires non-nil children")
                l = emit_expr(e.left, depth + 1)
                r = emit_expr(e.right, depth + 1)
                if len(exprs) >= MAX_EXPRS:
                    raise ValueError(f"kplan: expression count exceeds max {MAX_EXPRS}")
                idx = len(exprs)
                exprs.append((int(e.op), 0, 0, l, r, 0))
                return idx
            if e.op == Op.NOT:
                if e.left is None:
                    raise ValueError("kplan: not operator requires non-nil child")
                inner = emit_expr(e.left, depth + 1)
                if len(exprs) >= MAX_EXPRS:
                    raise ValueError(f"kplan: expression count exceeds max {MAX_EXPRS}")
                idx = len(exprs)
                exprs.append((int(e.op), 0, 0, inner, 0, 0))
                return idx
            koff, klen = put_raw_str(e.field)
            if e.op == Op.EXISTS:
                idx = len(exprs)
                exprs.append((int(e.op), int(e.fk), 0, koff, klen, 0))
                return idx
            lit_off = 0
            if e.vt == ValType.NULL:
                pass
            elif e.vt == ValType.INT64:
                lit_off = len(pool)
                pool.extend(struct.pack("<q", e.int_val))
            elif e.vt == ValType.FLOAT64:
                lit_off = len(pool)
                pool.extend(struct.pack("<d", e.float_val))
            elif e.vt == ValType.BOOL:
                lit_off = len(pool)
                pool.append(1 if e.bool_val else 0)
            elif e.vt == ValType.STRING:
                lit_off = put_lit_str(e.str_val)
            elif e.vt == ValType.TRACE16:
                if len(e.raw_val) != 16:
                    raise ValueError("kplan: trace value must be 16 bytes")
                lit_off = len(pool)
                pool.extend(e.raw_val)
            elif e.vt == ValType.SPAN8:
                if len(e.raw_val) != 8:
                    raise ValueError("kplan: span value must be 8 bytes")
                lit_off = len(pool)
                pool.extend(e.raw_val)
            else:
                raise ValueError(f"kplan: unsupported value type {e.vt}")
            idx = len(exprs)
            exprs.append((int(e.op), int(e.fk), int(e.vt), koff, klen, lit_off))
            return idx

        root_idx = emit_expr(self._root, 0) if self._root is not None else -1

        raw_groups: list[tuple[int, int, int, int]] = []
        for gk, field, bns in self._groups:
            koff, klen = put_raw_str(field)
            raw_groups.append((int(gk), koff, klen, bns))

        raw_aggs: list[tuple[int, int, int, int, int, int]] = []
        sort_col_idx = -1
        found_sort = False
        if self._has_sort_col and self._sort_col in ("ts", "timestamp"):
            sort_col_idx = -2
            found_sort = True
        for i, (op, col, alias, pred) in enumerate(self._aggs):
            coff, clen = put_raw_str(col) if col else (0, 0)
            aoff, alen = put_raw_str(alias)
            froot = -1
            if op == AggOp.RATE:
                if pred is None:
                    raise ValueError(f'kplan: rate("{alias}") requires a predicate expression')
                froot = emit_expr(pred, 0)
            raw_aggs.append((int(op), coff, clen, aoff, alen, froot))
            if self._has_sort_col and alias == self._sort_col and not found_sort:
                sort_col_idx = i
                found_sort = True
        if self._has_sort_col and not found_sort:
            raise ValueError(f'kplan: sort/top column "{self._sort_col}" does not match any aggregation alias or \'ts\'')
        if self._limit > 0 and self._sort_desc and not self._has_sort_col and raw_aggs:
            sort_col_idx = 0

        flags = FLAG_HAS_TIME_RANGE if self._has_time else 0
        out = bytearray()
        out.extend(
            struct.pack(
                _HEADER_FMT,
                b"KPLN",
                KPLAN_VERSION,
                flags,
                self._start_ns,
                self._end_ns,
                len(exprs),
                root_idx,
                len(raw_groups),
                len(raw_aggs),
                int(self._mode),
                1 if self._sort_desc else 0,
                sort_col_idx,
                0,
                self._limit,
            )
        )
        for op, fk, vt, a, b, c in exprs:
            out.extend(struct.pack(_EXPR_FMT, op, fk, vt, 0, a, b, c))
        for gk, koff, klen, bns in raw_groups:
            out.extend(struct.pack(_GROUP_FMT, gk, b"\x00\x00\x00", koff, klen, b"\x00\x00\x00\x00", bns))
        for op, coff, clen, aoff, alen, froot in raw_aggs:
            out.extend(struct.pack(_AGG_FMT, op, b"\x00\x00\x00", coff, clen, aoff, alen, froot))
        out.extend(pool)
        return bytes(out)
