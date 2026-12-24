import assert from "node:assert/strict";
import http from "node:http";
import test from "node:test";
import {
  and,
  contains,
  endsWith,
  eqBool,
  eqStr,
  eqTrace,
  gteInt,
  gtInt,
  KibaClient,
  KPlanBuilder,
  not,
  notRegex,
  Op,
  exists,
  or,
  regex,
  startsWith,
} from "../src/index.ts";

// Generated directly from Go pkg/kplan.New()...Build()
const GOLDEN_HEX =
  "4b504c4e01000100e803000000000000d0070000000000000a00080002030101010000000a000000" +
  "0400040000000000070000000700000008000200130000000a0000001d0000000100000000000000" +
  "01000000000000000a00040025000000040000002900000004000100340000000500000039000000" +
  "040405003a000000050000003f000000010000000400000005000000000000000200000003000000" +
  "060000000000000001000000020000000700000000000000090002006e0000000b00000079000000" +
  "000000004f0000000600000000000000000000000000000003000000550000000000000000000000" +
  "005847f80d0000000000000000000000000000005500000005000000ffffffff070000005a000000" +
  "0a0000006400000003000000ffffffff090000000000000000000000670000000700000009000000" +
  "7365727669636508000000636865636b6f75746c6174656e63795f6d73fa00000000000000626f64" +
  "790700000074696d656f757472657472790174726163650102030405060708090a0b0c0d0e0f107265" +
  "67696f6e636f756e746c6174656e63795f6d737039396572725f706374687474702e737461747573" +
  "f401000000000000";

function toHex(b: Uint8Array): string {
  return Array.from(b, (x) => x.toString(16).padStart(2, "0")).join("");
}

test("KPLN v1 byte-for-byte parity with Go pkg/kplan", () => {
  const trace = new Uint8Array(16);
  for (let i = 0; i < 16; i++) trace[i] = i + 1;

  const raw = new KPlanBuilder()
    .timeRange(1000, 2000)
    .where(
      and(
        and(eqStr("service", "checkout"), gtInt("latency_ms", 250)),
        or(contains("body", "timeout"), and(eqBool("retry", true), eqTrace(trace))),
      ),
    )
    .groupBy("region")
    .groupByTimeNS(60_000_000_000n)
    .count()
    .p99("latency_ms", "p99")
    .rate(gteInt("http.status", 500), "err_pct")
    .top(10, "p99")
    .build();

  assert.equal(toHex(raw), GOLDEN_HEX);
});

test("KPlanBuilder validation errors", () => {
  assert.throws(() => new KPlanBuilder().timeRange(500, 100).build());
  assert.throws(() => new KPlanBuilder().groupByTimeNS(0).build());
  assert.throws(() => new KPlanBuilder().groupBy("svc").count().top(5, "missing").build());

  let deep = exists("ts");
  for (let i = 0; i < 70; i++) deep = not(deep);
  assert.throws(() => new KPlanBuilder().where(deep).build());
});

test("KibaClient queryPlan round-trip", async () => {
  let gotContentType = "";
  let gotBodyLen = 0;
  const srv = http.createServer((req, res) => {
    gotContentType = req.headers["content-type"] ?? "";
    const chunks: Buffer[] = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => {
      gotBodyLen = Buffer.concat(chunks).length;
      res.writeHead(200, { "Content-Type": "application/json" });
      res.end(
        JSON.stringify({
          mode: "aggregate",
          matched_rows: 7,
          columns: ["count"],
          rows: [{ count: 7 }],
          stats: { segments_scanned: 1, granules_scanned: 1, granules_pruned: 0, elapsed_ns: 1000 },
        }),
      );
    });
  });

  await new Promise<void>((resolve) => srv.listen(0, "127.0.0.1", resolve));
  const addr = srv.address();
  assert(addr && typeof addr === "object");

  try {
    const cli = new KibaClient(`http://127.0.0.1:${addr.port}`);
    const out = await cli.queryPlan(new KPlanBuilder().where(eqStr("service", "api")).count());
    assert.equal(gotContentType, "application/octet-stream");
    assert(gotBodyLen > 40);
    assert.equal(out.matched_rows, 7);
  } finally {
    srv.close();
  }
});

test("KQL v2 predicate ops encoding", () => {
  const raw = new KPlanBuilder()
    .where(
      and(
        and(regex("body", "err|timeout"), notRegex("body", "health")),
        and(startsWith("service", "auth-"), endsWith("service", "-api")),
      ),
    )
    .take(10)
    .build();
  const dv = new DataView(raw.buffer, raw.byteOffset, raw.byteLength);
  assert.equal(dv.getUint16(24, true), 7);
  assert.deepEqual(
    [raw[40 + 0 * 16], raw[40 + 1 * 16], raw[40 + 3 * 16], raw[40 + 4 * 16]],
    [Op.Regex, Op.NotRegex, Op.StartsWith, Op.EndsWith],
  );
});

