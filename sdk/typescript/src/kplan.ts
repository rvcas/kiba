// Zero-dependency TypeScript builder for Kiba's canonical KPLN v1 little-endian binary query plan IR.
// Wire layout matches pkg/kplan/builder.go and src/kql/plan.odin byte-for-byte.

export const KPLAN_VERSION = 1;
export const FLAG_HAS_TIME_RANGE = 1 << 0;
export const MAX_EXPRS = 32767;
export const MAX_EXPR_DEPTH = 64;
export const MAX_GROUPS = 255;
export const MAX_AGGS = 255;

const HEADER_SIZE = 40;
const EXPR_SIZE = 16;
const GROUP_SIZE = 24;
const AGG_SIZE = 24;

export const ResultMode = {
  Count: 0,
  Aggregate: 1,
  Rows: 2,
} as const;
export type ResultMode = (typeof ResultMode)[keyof typeof ResultMode];

export const Op = {
  And: 1,
  Or: 2,
  Not: 3,
  Eq: 4,
  Neq: 5,
  Lt: 6,
  Lte: 7,
  Gt: 8,
  Gte: 9,
  Contains: 10,
  Exists: 11,
  In: 12,
  Regex: 13,
  NotRegex: 14,
  StartsWith: 15,
  EndsWith: 16,
} as const;
export type Op = (typeof Op)[keyof typeof Op];

export const FieldKind = {
  Attr: 0,
  EnvTs: 1,
  EnvKind: 2,
  EnvSev: 3,
  EnvTrace: 4,
  EnvSpan: 5,
  EnvShard: 6,
} as const;
export type FieldKind = (typeof FieldKind)[keyof typeof FieldKind];

export const ValType = {
  Null: 0,
  Bool: 1,
  Int64: 2,
  Float64: 3,
  String: 4,
  Trace16: 5,
  Span8: 6,
} as const;
export type ValType = (typeof ValType)[keyof typeof ValType];

export const GroupKind = {
  AttrStr: 0,
  EnvKind: 1,
  EnvSev: 2,
  TimeBucket: 3,
} as const;
export type GroupKind = (typeof GroupKind)[keyof typeof GroupKind];

export const AggOp = {
  Count: 0,
  Sum: 1,
  Min: 2,
  Max: 3,
  Avg: 4,
  P50: 5,
  P95: 6,
  P99: 7,
  P999: 8,
  Rate: 9,
} as const;
export type AggOp = (typeof AggOp)[keyof typeof AggOp];

export interface Expr {
  op: Op;
  field?: string;
  fk?: FieldKind;
  vt?: ValType;
  left?: Expr;
  right?: Expr;
  intVal?: bigint;
  floatVal?: number;
  boolVal?: boolean;
  strVal?: string;
  traceVal?: Uint8Array;
  spanVal?: Uint8Array;
}

function classifyField(name: string): FieldKind {
  switch (name) {
    case "ts":
    case "timestamp":
    case "timestamp_ns":
      return FieldKind.EnvTs;
    case "kind":
      return FieldKind.EnvKind;
    case "sev":
    case "severity":
      return FieldKind.EnvSev;
    case "trace":
    case "trace_id":
      return FieldKind.EnvTrace;
    case "span":
    case "span_id":
      return FieldKind.EnvSpan;
    case "shard":
    case "shard_key":
      return FieldKind.EnvShard;
    default:
      return FieldKind.Attr;
  }
}

function parseHexBytes(hexOrBytes: string | Uint8Array, wantLen: number): Uint8Array {
  if (hexOrBytes instanceof Uint8Array) {
    if (hexOrBytes.length !== wantLen) {
      throw new Error(`expected ${wantLen} bytes, got ${hexOrBytes.length}`);
    }
    return hexOrBytes;
  }
  const clean = hexOrBytes.trim().replace(/^0x/i, "");
  if (clean.length !== wantLen * 2) {
    throw new Error(`expected ${wantLen * 2} hex chars, got ${clean.length}`);
  }
  const out = new Uint8Array(wantLen);
  for (let i = 0; i < wantLen; i++) {
    const v = parseInt(clean.slice(i * 2, i * 2 + 2), 16);
    if (Number.isNaN(v)) {
      throw new Error(`invalid hex string: ${hexOrBytes}`);
    }
    out[i] = v;
  }
  return out;
}

export const and = (a: Expr, b: Expr): Expr => ({ op: Op.And, left: a, right: b });
export const or = (a: Expr, b: Expr): Expr => ({ op: Op.Or, left: a, right: b });
export const not = (a: Expr): Expr => ({ op: Op.Not, left: a });
export const exists = (field: string): Expr => ({
  op: Op.Exists,
  field,
  fk: classifyField(field),
});
export const eqStr = (field: string, val: string): Expr => ({
  op: Op.Eq,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: val,
});
export const neqStr = (field: string, val: string): Expr => ({
  op: Op.Neq,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: val,
});
export const contains = (field: string, sub: string): Expr => ({
  op: Op.Contains,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: sub,
});
export const regex = (field: string, pattern: string): Expr => ({
  op: Op.Regex,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: pattern,
});
export const notRegex = (field: string, pattern: string): Expr => ({
  op: Op.NotRegex,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: pattern,
});
export const startsWith = (field: string, prefix: string): Expr => ({
  op: Op.StartsWith,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: prefix,
});
export const endsWith = (field: string, suffix: string): Expr => ({
  op: Op.EndsWith,
  field,
  fk: classifyField(field),
  vt: ValType.String,
  strVal: suffix,
});
export const eqInt = (field: string, v: number | bigint): Expr => ({
  op: Op.Eq,
  field,
  fk: classifyField(field),
  vt: ValType.Int64,
  intVal: BigInt(v),
});
export const gtInt = (field: string, v: number | bigint): Expr => ({
  op: Op.Gt,
  field,
  fk: classifyField(field),
  vt: ValType.Int64,
  intVal: BigInt(v),
});
export const gteInt = (field: string, v: number | bigint): Expr => ({
  op: Op.Gte,
  field,
  fk: classifyField(field),
  vt: ValType.Int64,
  intVal: BigInt(v),
});
export const ltInt = (field: string, v: number | bigint): Expr => ({
  op: Op.Lt,
  field,
  fk: classifyField(field),
  vt: ValType.Int64,
  intVal: BigInt(v),
});
export const lteInt = (field: string, v: number | bigint): Expr => ({
  op: Op.Lte,
  field,
  fk: classifyField(field),
  vt: ValType.Int64,
  intVal: BigInt(v),
});
export const gtFloat = (field: string, v: number): Expr => ({
  op: Op.Gt,
  field,
  fk: classifyField(field),
  vt: ValType.Float64,
  floatVal: v,
});
export const eqBool = (field: string, v: boolean): Expr => ({
  op: Op.Eq,
  field,
  fk: classifyField(field),
  vt: ValType.Bool,
  boolVal: v,
});
export const eqTrace = (id: string | Uint8Array): Expr => ({
  op: Op.Eq,
  field: "trace",
  fk: FieldKind.EnvTrace,
  vt: ValType.Trace16,
  traceVal: parseHexBytes(id, 16),
});
export const eqSpan = (id: string | Uint8Array): Expr => ({
  op: Op.Eq,
  field: "span",
  fk: FieldKind.EnvSpan,
  vt: ValType.Span8,
  spanVal: parseHexBytes(id, 8),
});

interface GroupSpec {
  kind: GroupKind;
  field: string;
  bucketNS: bigint;
}

interface AggSpec {
  op: AggOp;
  col: string;
  alias: string;
  pred?: Expr;
}

interface RawExpr {
  op: number;
  fk: number;
  vt: number;
  a: number;
  b: number;
  c: number;
}

interface RawGroup {
  kind: number;
  keyOff: number;
  keyLen: number;
  bucketNS: bigint;
}

interface RawAgg {
  op: number;
  colOff: number;
  colLen: number;
  aliasOff: number;
  aliasLen: number;
  filterRoot: number;
}

const utf8 = new TextEncoder();

export class KPlanBuilder {
  private hasTime = false;
  private startNS = 0n;
  private endNS = 0n;
  private root: Expr | undefined;
  private groups: GroupSpec[] = [];
  private aggs: AggSpec[] = [];
  private mode: ResultMode = ResultMode.Count;
  private limit = 0;
  private sortCol = "";
  private hasSortCol = false;
  private sortDesc = false;

  timeRange(startNS: number | bigint, endNS: number | bigint): this {
    this.hasTime = true;
    this.startNS = BigInt(startNS);
    this.endNS = BigInt(endNS);
    return this;
  }

  where(expr: Expr | undefined): this {
    if (!expr) return this;
    this.root = this.root ? and(this.root, expr) : expr;
    return this;
  }

  groupBy(field: string): this {
    this.mode = ResultMode.Aggregate;
    let gk: GroupKind = GroupKind.AttrStr;
    const fk = classifyField(field);
    if (fk === FieldKind.EnvKind) gk = GroupKind.EnvKind;
    else if (fk === FieldKind.EnvSev) gk = GroupKind.EnvSev;
    this.groups.push({ kind: gk, field, bucketNS: 0n });
    return this;
  }

  groupByTimeNS(bucketNS: number | bigint): this {
    this.mode = ResultMode.Aggregate;
    this.groups.push({ kind: GroupKind.TimeBucket, field: "", bucketNS: BigInt(bucketNS) });
    return this;
  }

  groupByTimeMS(bucketMS: number): this {
    return this.groupByTimeNS(BigInt(Math.round(bucketMS)) * 1_000_000n);
  }

  count(alias = "count"): this {
    this.mode = ResultMode.Aggregate;
    this.aggs.push({ op: AggOp.Count, col: "", alias: alias || "count" });
    return this;
  }

  private addAgg(op: AggOp, col: string, alias?: string): this {
    this.mode = ResultMode.Aggregate;
    this.aggs.push({ op, col, alias: alias || col });
    return this;
  }

  avg(col: string, alias?: string): this { return this.addAgg(AggOp.Avg, col, alias); }
  sum(col: string, alias?: string): this { return this.addAgg(AggOp.Sum, col, alias); }
  min(col: string, alias?: string): this { return this.addAgg(AggOp.Min, col, alias); }
  max(col: string, alias?: string): this { return this.addAgg(AggOp.Max, col, alias); }
  p50(col: string, alias?: string): this { return this.addAgg(AggOp.P50, col, alias); }
  p95(col: string, alias?: string): this { return this.addAgg(AggOp.P95, col, alias); }
  p99(col: string, alias?: string): this { return this.addAgg(AggOp.P99, col, alias); }
  p999(col: string, alias?: string): this { return this.addAgg(AggOp.P999, col, alias); }

  rate(pred: Expr, alias = "rate"): this {
    this.mode = ResultMode.Aggregate;
    this.aggs.push({ op: AggOp.Rate, col: "", alias: alias || "rate", pred });
    return this;
  }

  top(limit: number, byAlias = ""): this {
    this.limit = limit >>> 0;
    this.sortDesc = true;
    this.sortCol = byAlias;
    this.hasSortCol = byAlias !== "";
    return this;
  }

  take(limit: number): this {
    this.limit = limit >>> 0;
    if (this.mode === ResultMode.Count) {
      this.mode = ResultMode.Rows;
    }
    return this;
  }

  sortByTime(desc = true): this {
    this.sortCol = "ts";
    this.hasSortCol = true;
    this.sortDesc = desc;
    return this;
  }

  build(): Uint8Array {
    if (this.groups.length > MAX_GROUPS) {
      throw new Error(`kplan: group count ${this.groups.length} exceeds max ${MAX_GROUPS}`);
    }
    if (this.aggs.length > MAX_AGGS) {
      throw new Error(`kplan: agg count ${this.aggs.length} exceeds max ${MAX_AGGS}`);
    }
    if (this.hasTime && this.startNS > this.endNS) {
      throw new Error(`kplan: invalid time range ${this.startNS}..${this.endNS}`);
    }
    for (const g of this.groups) {
      if (g.kind === GroupKind.TimeBucket && g.bucketNS <= 0n) {
        throw new Error(`kplan: time bucket duration must be positive (got ${g.bucketNS})`);
      }
    }

    const exprs: RawExpr[] = [];
    const poolChunks: number[] = [];

    const pushBytes = (bytes: Uint8Array): number => {
      const off = poolChunks.length;
      for (let i = 0; i < bytes.length; i++) poolChunks.push(bytes[i]);
      return off;
    };
    const putRawStr = (s: string): [number, number] => {
      const b = utf8.encode(s);
      return [pushBytes(b), b.length];
    };
    const putLitStr = (s: string): number => {
      const b = utf8.encode(s);
      const off = poolChunks.length;
      const lenBuf = new ArrayBuffer(4);
      new DataView(lenBuf).setUint32(0, b.length, true);
      pushBytes(new Uint8Array(lenBuf));
      pushBytes(b);
      return off;
    };
    const putLitI64 = (v: bigint): number => {
      const buf = new ArrayBuffer(8);
      new DataView(buf).setBigInt64(0, v, true);
      return pushBytes(new Uint8Array(buf));
    };
    const putLitF64 = (v: number): number => {
      const buf = new ArrayBuffer(8);
      new DataView(buf).setFloat64(0, v, true);
      return pushBytes(new Uint8Array(buf));
    };

    const emitExpr = (e: Expr | undefined, depth: number): number => {
      if (!e) throw new Error("kplan: nil expression node");
      if (depth >= MAX_EXPR_DEPTH) {
        throw new Error(`kplan: expression nesting depth exceeds max ${MAX_EXPR_DEPTH}`);
      }
      if (exprs.length >= MAX_EXPRS) {
        throw new Error(`kplan: expression count exceeds max ${MAX_EXPRS}`);
      }
      if (e.op === Op.And || e.op === Op.Or) {
        if (!e.left || !e.right) throw new Error("kplan: binary operator requires non-nil children");
        const l = emitExpr(e.left, depth + 1);
        const r = emitExpr(e.right, depth + 1);
        if (exprs.length >= MAX_EXPRS) throw new Error(`kplan: expression count exceeds max ${MAX_EXPRS}`);
        const idx = exprs.length;
        exprs.push({ op: e.op, fk: 0, vt: 0, a: l, b: r, c: 0 });
        return idx;
      }
      if (e.op === Op.Not) {
        if (!e.left) throw new Error("kplan: not operator requires non-nil child");
        const inner = emitExpr(e.left, depth + 1);
        if (exprs.length >= MAX_EXPRS) throw new Error(`kplan: expression count exceeds max ${MAX_EXPRS}`);
        const idx = exprs.length;
        exprs.push({ op: e.op, fk: 0, vt: 0, a: inner, b: 0, c: 0 });
        return idx;
      }
      const field = e.field ?? "";
      const fk = e.fk ?? classifyField(field);
      const [koff, klen] = putRawStr(field);
      if (e.op === Op.Exists) {
        const idx = exprs.length;
        exprs.push({ op: e.op, fk, vt: 0, a: koff, b: klen, c: 0 });
        return idx;
      }
      const vt = e.vt ?? ValType.Null;
      let litOff = 0;
      switch (vt) {
        case ValType.Null:
          break;
        case ValType.Int64:
          litOff = putLitI64(e.intVal ?? 0n);
          break;
        case ValType.Float64:
          litOff = putLitF64(e.floatVal ?? 0);
          break;
        case ValType.Bool:
          litOff = poolChunks.length;
          poolChunks.push(e.boolVal ? 1 : 0);
          break;
        case ValType.String:
          litOff = putLitStr(e.strVal ?? "");
          break;
        case ValType.Trace16:
          if (!e.traceVal || e.traceVal.length !== 16) throw new Error("kplan: trace value must be 16 bytes");
          litOff = pushBytes(e.traceVal);
          break;
        case ValType.Span8:
          if (!e.spanVal || e.spanVal.length !== 8) throw new Error("kplan: span value must be 8 bytes");
          litOff = pushBytes(e.spanVal);
          break;
        default:
          throw new Error(`kplan: unsupported value type ${vt}`);
      }
      const idx = exprs.length;
      exprs.push({ op: e.op, fk, vt, a: koff, b: klen, c: litOff });
      return idx;
    };

    const rootIdx = this.root ? emitExpr(this.root, 0) : -1;

    const rawGroups: RawGroup[] = this.groups.map((g) => {
      const [keyOff, keyLen] = putRawStr(g.field);
      return { kind: g.kind, keyOff, keyLen, bucketNS: g.bucketNS };
    });

    const rawAggs: RawAgg[] = [];
    let sortColIdx = -1;
    let foundSort = false;
    if (this.hasSortCol && (this.sortCol === "ts" || this.sortCol === "timestamp")) {
      sortColIdx = -2;
      foundSort = true;
    }
    for (let i = 0; i < this.aggs.length; i++) {
      const ag = this.aggs[i];
      const [colOff, colLen] = ag.col ? putRawStr(ag.col) : [0, 0];
      const [aliasOff, aliasLen] = putRawStr(ag.alias);
      let filterRoot = -1;
      if (ag.op === AggOp.Rate) {
        if (!ag.pred) throw new Error(`kplan: rate("${ag.alias}") requires a predicate expression`);
        filterRoot = emitExpr(ag.pred, 0);
      }
      rawAggs.push({ op: ag.op, colOff, colLen, aliasOff, aliasLen, filterRoot });
      if (this.hasSortCol && ag.alias === this.sortCol && !foundSort) {
        sortColIdx = i;
        foundSort = true;
      }
    }
    if (this.hasSortCol && !foundSort) {
      throw new Error(`kplan: sort/top column "${this.sortCol}" does not match any aggregation alias or 'ts'`);
    }
    if (this.limit > 0 && this.sortDesc && !this.hasSortCol && rawAggs.length > 0) {
      sortColIdx = 0;
    }

    const total =
      HEADER_SIZE +
      exprs.length * EXPR_SIZE +
      rawGroups.length * GROUP_SIZE +
      rawAggs.length * AGG_SIZE +
      poolChunks.length;
    const out = new Uint8Array(total);
    const dv = new DataView(out.buffer);

    out[0] = 0x4b; // 'K'
    out[1] = 0x50; // 'P'
    out[2] = 0x4c; // 'L'
    out[3] = 0x4e; // 'N'
    dv.setUint16(4, KPLAN_VERSION, true);
    dv.setUint16(6, this.hasTime ? FLAG_HAS_TIME_RANGE : 0, true);
    dv.setBigInt64(8, this.startNS, true);
    dv.setBigInt64(16, this.endNS, true);
    dv.setUint16(24, exprs.length, true);
    dv.setInt16(26, rootIdx, true);
    out[28] = rawGroups.length;
    out[29] = rawAggs.length;
    out[30] = this.mode;
    out[31] = this.sortDesc ? 1 : 0;
    dv.setInt16(32, sortColIdx, true);
    dv.setUint32(36, this.limit >>> 0, true);

    let pos = HEADER_SIZE;
    for (const e of exprs) {
      out[pos] = e.op;
      out[pos + 1] = e.fk;
      out[pos + 2] = e.vt;
      dv.setUint32(pos + 4, e.a, true);
      dv.setUint32(pos + 8, e.b, true);
      dv.setUint32(pos + 12, e.c, true);
      pos += EXPR_SIZE;
    }
    for (const g of rawGroups) {
      out[pos] = g.kind;
      dv.setUint32(pos + 4, g.keyOff, true);
      dv.setUint32(pos + 8, g.keyLen, true);
      dv.setBigInt64(pos + 16, g.bucketNS, true);
      pos += GROUP_SIZE;
    }
    for (const a of rawAggs) {
      out[pos] = a.op;
      dv.setUint32(pos + 4, a.colOff, true);
      dv.setUint32(pos + 8, a.colLen, true);
      dv.setUint32(pos + 12, a.aliasOff, true);
      dv.setUint32(pos + 16, a.aliasLen, true);
      dv.setInt32(pos + 20, a.filterRoot, true);
      pos += AGG_SIZE;
    }
    out.set(poolChunks, pos);
    return out;
  }
}
