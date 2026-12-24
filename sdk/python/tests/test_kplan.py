import http.server
import json
import threading
import unittest

from kiba_kplan import (
    KibaClient,
    KPlanBuilder,
    and_,
    contains,
    ends_with,
    eq_bool,
    eq_str,
    eq_trace,
    exists,
    gt_int,
    gte_int,
    not_,
    not_regex,
    Op,
    or_,
    regex,
    starts_with,
)

GOLDEN_HEX = (
    "4b504c4e01000100e803000000000000d0070000000000000a00080002030101010000000a000000"
    "0400040000000000070000000700000008000200130000000a0000001d0000000100000000000000"
    "01000000000000000a00040025000000040000002900000004000100340000000500000039000000"
    "040405003a000000050000003f000000010000000400000005000000000000000200000003000000"
    "060000000000000001000000020000000700000000000000090002006e0000000b00000079000000"
    "000000004f0000000600000000000000000000000000000003000000550000000000000000000000"
    "005847f80d0000000000000000000000000000005500000005000000ffffffff070000005a000000"
    "0a0000006400000003000000ffffffff090000000000000000000000670000000700000009000000"
    "7365727669636508000000636865636b6f75746c6174656e63795f6d73fa00000000000000626f64"
    "790700000074696d656f757472657472790174726163650102030405060708090a0b0c0d0e0f107265"
    "67696f6e636f756e746c6174656e63795f6d737039396572725f706374687474702e737461747573"
    "f401000000000000"
)


class TestKPlanPythonSDK(unittest.TestCase):
    def test_golden_hex_parity(self):
        trace = bytes(range(1, 17))
        raw = (
            KPlanBuilder()
            .time_range(1000, 2000)
            .where(
                and_(
                    and_(eq_str("service", "checkout"), gt_int("latency_ms", 250)),
                    or_(contains("body", "timeout"), and_(eq_bool("retry", True), eq_trace(trace))),
                )
            )
            .group_by("region")
            .group_by_time_ns(60_000_000_000)
            .count()
            .p99("latency_ms", "p99")
            .rate(gte_int("http.status", 500), "err_pct")
            .top(10, "p99")
            .build()
        )
        self.assertEqual(raw.hex(), GOLDEN_HEX)

    def test_validation_errors(self):
        with self.assertRaises(ValueError):
            KPlanBuilder().time_range(500, 100).build()
        with self.assertRaises(ValueError):
            KPlanBuilder().group_by_time_ns(0).build()
        with self.assertRaises(ValueError):
            KPlanBuilder().group_by("svc").count().top(5, "missing").build()
        deep = exists("ts")
        for _ in range(70):
            deep = not_(deep)
        with self.assertRaises(ValueError):
            KPlanBuilder().where(deep).build()

    def test_client_query_plan(self):
        seen = {}

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", "0"))
                seen["ct"] = self.headers.get("Content-Type")
                seen["len"] = len(self.rfile.read(length))
                body = json.dumps({"mode": "aggregate", "matched_rows": 5, "rows": [{"count": 5}]}).encode()
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def log_message(self, format, *args):
                pass

        srv = http.server.HTTPServer(("127.0.0.1", 0), Handler)
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            cli = KibaClient(f"http://127.0.0.1:{srv.server_address[1]}")
            out = cli.query_plan(KPlanBuilder().where(eq_str("service", "api")).count())
            self.assertEqual(seen["ct"], "application/octet-stream")
            self.assertGreater(seen["len"], 40)
            self.assertEqual(out["matched_rows"], 5)
        finally:
            srv.shutdown()
            srv.server_close()

    def test_kql_v2_predicate_ops(self):
        raw = (
            KPlanBuilder()
            .where(
                and_(
                    and_(regex("body", "err|timeout"), not_regex("body", "health")),
                    and_(starts_with("service", "auth-"), ends_with("service", "-api")),
                )
            )
            .take(10)
            .build()
        )
        self.assertEqual(int.from_bytes(raw[24:26], "little"), 7)
        self.assertEqual(
            [raw[40 + 0 * 16], raw[40 + 1 * 16], raw[40 + 3 * 16], raw[40 + 4 * 16]],
            [int(Op.REGEX), int(Op.NOT_REGEX), int(Op.STARTS_WITH), int(Op.ENDS_WITH)],
        )


if __name__ == "__main__":
    unittest.main()
