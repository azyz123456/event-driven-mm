"""Execution measurement, evidence gating, and frozen-session calibration tests."""
import argparse
import json
import os
from pathlib import Path
import signal
import tempfile
import unittest
from unittest.mock import patch

from research.calibration import (ROOT, capture, check_model, compare, distance, evidence,
                                  run_signed, signed_source, validate_split)
from research.calibration_metrics import Measurements, decimal


FIXTURE = ROOT / "tests/fixtures/calibration-synthetic.jsonl"
BINARY = Path(os.environ.get("EVENT_MM_BINARY", ROOT / "target/debug/event-driven-mm")).resolve()


def event(at, kind, data):
    return {"at_us": at, "event": kind, "data": data}


class MeasurementTests(unittest.TestCase):
    def test_nonfinite_and_malformed_quantities_are_rejected(self):
        for value in ("NaN", "Infinity", "not-a-number", None):
            with self.assertRaises(ValueError):
                decimal(value)

    def test_terminal_before_fill_dedup_slippage_and_late_stale_update(self):
        m = Measurements()
        m.apply(event(1000, "intent", {"venue": "hyperliquid", "client": 2, "id": 1,
                                      "action": "place", "kind": "ioc", "side": "sell", "size": ".3"}))
        m.apply(event(1000, "intent_context", {"venue": "hyperliquid", "client": 2,
                                              "book_fresh": True, "touch": ["100", "101"]}))
        update = {"venue": "hyperliquid", "client": 2, "status": "terminal", "filled": ".2"}
        m.apply(event(4000, "order_update", update))
        early, _ = m.summarize(4000)
        self.assertEqual(early["hedge"]["outcomes"]["unresolved"], 1)
        fill = {"venue": "hyperliquid", "fill": {"id": "one", "client": 2, "size": ".2",
                                                  "price": "98", "fee": ".1", "side": "sell"}}
        m.apply(event(5000, "fill", fill))
        m.apply(event(6000, "fill", fill))
        m.apply(event(7000, "order_update", update | {"status": "open", "filled": "0"}))
        summary, rows = m.summarize(8000)
        self.assertEqual(summary["hedge"]["filled_base"], "0.2")
        self.assertEqual(rows[0]["response_ms"], 3)
        self.assertEqual(rows[0]["complete_ms"], 4)
        self.assertEqual(rows[0]["adverse_slippage_bps"], 200)
        self.assertEqual(rows[0]["outcome"], "partial")
        self.assertEqual(summary["abs_net_inventory_base_us"], "600.0")
        self.assertEqual(summary["open_residual_age_ms"], 3)

    def test_late_fill_after_zero_terminal_moves_completion_to_fill_receipt(self):
        m = Measurements()
        m.apply(event(0, "intent", {"venue": "hyperliquid", "client": 2, "id": 1,
                                   "action": "place", "kind": "ioc", "side": "buy", "size": ".3"}))
        m.apply(event(1000, "order_update", {"venue": "hyperliquid", "client": 2, "status": "terminal", "filled": "0"}))
        m.apply(event(3000, "fill", {"venue": "hyperliquid", "fill": {
            "id": "late", "client": 2, "size": ".3", "price": "101", "fee": "0", "side": "buy"}}))
        self.assertEqual(m.summarize(4000)[1][0]["complete_ms"], 3)

    def test_residual_episodes_require_flatness_and_preserve_open_tail(self):
        m = Measurements()
        for at, venue, size, side, identity in [
            (1000, "lighter", ".3", "buy", "maker"),
            (4000, "hyperliquid", ".2", "sell", "first"),
            (7000, "hyperliquid", ".1", "sell", "last"),
            (8000, "lighter", ".1", "sell", "open"),
        ]:
            m.apply(event(at, "fill", {"venue": venue, "fill": {
                "id": identity, "client": None, "size": size, "price": "100", "fee": "0", "side": side}}))
        result, _ = m.summarize(10000)
        self.assertEqual(result["residual_completion_ms"], {"samples": 1, "p50": 6, "p95": 6, "p99": 6})
        self.assertEqual(result["open_residual_age_ms"], 2)
        self.assertEqual(result["abs_net_inventory_base_us"], "1400.0")

    def test_no_latency_or_slippage_is_invented_for_missing_observations(self):
        m = Measurements()
        m.apply(event(1000, "intent", {"venue": "hyperliquid", "client": 2, "id": 1,
                                      "action": "place", "kind": "ioc", "side": "sell", "size": ".3"}))
        result, _ = m.summarize(2000)
        self.assertIsNone(result["hedge"]["response_ms"]["p50"])
        self.assertIsNone(result["hedge"]["adverse_slippage_bps"])
        self.assertIsNone(distance(result, result))
        self.assertTrue(evidence([{"measurements": {"observed": result}}], 20))


class CalibrationTests(unittest.TestCase):
    def test_capture_missing_credentials_never_launches_or_creates_output(self):
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {}, clear=True), \
                patch("research.calibration.binary_path", return_value=Path("unused")), \
                patch("research.calibration.run_signed") as run:
            args = argparse.Namespace(binary=Path("unused"), config=ROOT / "examples/maker-testnet.json",
                                      out=Path(tmp) / "capture")
            with self.assertRaisesRegex(ValueError, "configure HYPERLIQUID_TESTNET_AGENT_KEY"):
                capture(args)
            run.assert_not_called()
            self.assertFalse(args.out.exists())

    def test_synthetic_requires_explicit_opt_in_and_fixed_fee_policy(self):
        with self.assertRaisesRegex(ValueError, "synthetic"):
            signed_source(FIXTURE)
        source = signed_source(FIXTURE, True)
        self.assertTrue(source["synthetic"])
        self.assertEqual({v for v, _ in source["sent_clients"]}, {"hyperliquid", "lighter"})
        model = json.loads((ROOT / "research/calibration-grid.json").read_text())
        check_model(model)
        with self.assertRaisesRegex(ValueError, "recorded instrument fees"):
            check_model(model | {"fees_bps": {}})
        model["scenarios"][0]["maker_size"] = ".001"
        with self.assertRaisesRegex(ValueError, "strategy overrides"):
            check_model(model)

    def test_reused_overlapping_earlier_and_changed_config_sessions_are_rejected(self):
        source = signed_source(FIXTURE, True)
        with self.assertRaisesRegex(ValueError, "reused journal"):
            validate_split([source], [source])
        with self.assertRaisesRegex(ValueError, "overlapping"):
            validate_split([source | {"sha256": "different"}], [source])
        earlier = source | {"sha256": "earlier", "start_unix_ms": 0, "end_unix_ms": 1000}
        with self.assertRaisesRegex(ValueError, "must follow"):
            validate_split([earlier], [source])
        later = source | {"sha256": "later", "start_unix_ms": source["end_unix_ms"] + 1,
                          "end_unix_ms": source["end_unix_ms"] + 1000}
        validate_split([later], [source])
        with self.assertRaisesRegex(ValueError, "same recorded maker configuration"):
            validate_split([later | {"config": {}}], [source])

    def test_observe_shadow_wrong_endpoint_unclean_and_missing_write_evidence_rejected(self):
        rows = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
        for case in ("observe", "shadow", "endpoint", "unclean", "missing_write"):
            modified = json.loads(json.dumps(rows))
            if case == "observe":
                modified[0]["observe"] = True
            elif case == "shadow":
                modified[0]["shadow"] = {}
            elif case == "endpoint":
                modified[0]["capture"]["hyperliquid"] = "wss://api.hyperliquid.xyz/ws"
            elif case == "unclean":
                modified[-1]["summary"]["clean"] = False
            else:
                modified = [r for r in modified if r["event"] != "tx_first_write"]
                for seq, row in enumerate(modified):
                    row["seq"] = seq
            with tempfile.TemporaryDirectory() as tmp:
                path = Path(tmp) / "journal.jsonl"
                path.write_text("".join(json.dumps(r) + "\n" for r in modified))
                with self.assertRaises(ValueError, msg=case):
                    signed_source(path, True)

    def test_capture_interrupt_waits_for_engine_cleanup(self):
        class Process:
            pid = 1234
            def poll(self):
                return None
            def wait(self):
                handlers[signal.SIGINT](signal.SIGINT, None)
                return 0
        handlers = {}
        def register(sig, handler):
            previous = handlers.get(sig)
            handlers[sig] = handler
            return previous
        with tempfile.TemporaryDirectory() as tmp, patch("research.calibration.signal.signal", side_effect=register), \
                patch("research.calibration.subprocess.Popen", return_value=Process()) as spawn, \
                patch("research.calibration.os.killpg") as kill:
            self.assertEqual(run_signed(["maker"], Path(tmp)), 0)
            kill.assert_called_once_with(1234, signal.SIGINT)
            self.assertTrue(spawn.call_args.kwargs["start_new_session"])

    def test_interrupt_during_startup_is_forwarded_after_process_creation(self):
        handlers = {}
        class Process:
            pid = 4567
            def poll(self):
                return None
            def wait(self):
                return 0
        def register(sig, handler):
            previous = handlers.get(sig)
            handlers[sig] = handler
            return previous
        def spawn(*args, **kwargs):
            handlers[signal.SIGTERM](signal.SIGTERM, None)
            return Process()
        with tempfile.TemporaryDirectory() as tmp, patch("research.calibration.signal.signal", side_effect=register), \
                patch("research.calibration.subprocess.Popen", side_effect=spawn), \
                patch("research.calibration.os.killpg") as kill:
            self.assertEqual(run_signed(["maker"], Path(tmp)), 0)
            kill.assert_called_once_with(4567, signal.SIGTERM)

    @unittest.skipUnless(BINARY.is_file(), "build Rust binary for calibration integration tests")
    def test_fit_freeze_validate_and_insufficient_evidence_end_to_end(self):
        with tempfile.TemporaryDirectory() as tmp:
            tmp = Path(tmp)
            def args(out, minimum=1):
                return argparse.Namespace(command="fit", log=[FIXTURE], allow_synthetic=True,
                    binary=BINARY, out=tmp / out, min_samples=minimum, seed=71,
                    candidates=ROOT / "research/calibration-grid.json")
            small = compare(args("insufficient", 20))
            self.assertEqual(small["status"], "insufficient_evidence")
            self.assertFalse((tmp / "insufficient/model.json").exists())
            fitted = compare(args("fit"))
            self.assertEqual(fitted["status"], "synthetic_demo")
            self.assertIsNotNone(fitted["selected"])
            self.assertTrue((tmp / "fit/session_00.png").exists())
            self.assertTrue((tmp / "fit/session_00/orders.csv").exists())
            future = tmp / "future.jsonl"
            rows = [json.loads(line) for line in FIXTURE.read_text().splitlines()]
            for row in rows:
                row["local_time_unix_ms"] += 5000
            future.write_text("".join(json.dumps(row) + "\n" for row in rows))
            valid = args("validate")
            valid.command, valid.log, valid.calibration = "validate", [future], tmp / "fit"
            report = compare(valid)
            self.assertEqual(report["selected"], fitted["selected"])
            self.assertEqual(len(report["scores"]), 1)
            self.assertEqual(report["status"], "synthetic_demo")
            self.assertFalse((tmp / "validate/model.json").exists())
            (tmp / "fit/model.json").write_text("{}")
            with self.assertRaisesRegex(ValueError, "model has changed"):
                compare(valid)


if __name__ == "__main__":
    unittest.main()
