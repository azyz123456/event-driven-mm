"""Capture signed testnet sessions, select execution assumptions, and validate them offline."""
import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys

from research.calibration_metrics import Measurements, decimal


ROOT = Path(__file__).resolve().parents[1]
ENDPOINTS = {"hyperliquid": "wss://api.hyperliquid-testnet.xyz/ws",
             "lighter": "wss://api.testnet.lighter.xyz/stream"}


def digest(path):
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest() if hasattr(hashlib, "file_digest") else _hash(stream)


def _hash(stream):
    checksum = hashlib.sha256()
    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
        checksum.update(chunk)
    return checksum.hexdigest()


def write_json(path, value):
    Path(path).write_text(json.dumps(value, indent=2, allow_nan=False) + "\n")


def binary_path(path):
    path = Path(path).resolve()
    if not path.is_file() or not os.access(path, os.X_OK):
        raise ValueError(f"build the Rust binary first: {path}")
    return path


def signed_source(path, allow_synthetic=False):
    """Validate provenance shape; Rust replay subsequently verifies engine behavior."""
    path = Path(path).resolve()
    prepared, written, placements = set(), set(), {}
    elapsed_ms, end, header = 0, None, None
    with path.open() as stream:
        for seq, line in enumerate(stream):
            if not line.endswith("\n"):
                raise ValueError("unfinished journal record")
            row = json.loads(line)
            if row["seq"] != seq:
                raise ValueError("journal sequence mismatch")
            if end is not None:
                raise ValueError("record after maker end")
            if seq == 0:
                header = row
                if (row.get("event") != "maker_start" or row.get("observe") is not False
                        or row.get("shadow") is not None or row["config"]["mode"] != "hedged"):
                    raise ValueError("calibration requires a signed hedged journal, not observe or shadow")
                if row["config"].get("hedge_policy", {"kind": "ioc"}) != {"kind": "ioc"}:
                    raise ValueError("this calibration workflow requires IOC hedging")
                capture = row.get("capture") or {}
                if any(capture.get(k) != v for k, v in ENDPOINTS.items()) or capture.get("feed_copies") != 1:
                    raise ValueError("journal must identify both testnet endpoints and one feed copy")
                if row.get("calibration_fixture") and not allow_synthetic:
                    raise ValueError("synthetic fixture is not testnet evidence; use --allow-synthetic for an offline demo")
            elif row["event"] == "maker_input":
                elapsed_ms = max(elapsed_ms, row["elapsed_ms"])
            elif row["event"] == "maker_intent" and row["intent"]["action"] == "place":
                intent = row["intent"]
                placements[intent["id"]] = (intent["venue"], intent["client"])
            elif row["event"] == "maker_prepared":
                prepared.add(row["intent_id"])
            elif row["event"] == "tx_first_write":
                written.add(row["intent_id"])
            elif row["event"] == "maker_end":
                end = row["summary"]
    if header is None or not end or not end["clean"] or end["live_orders"]:
        raise ValueError("calibration requires a finished, clean session with resolved orders")
    sent = [placements[i] for i in sorted(prepared & written) if i in placements]
    if {v for v, _ in sent} != set(ENDPOINTS):
        raise ValueError("no prepared and written placements on both venues; collect actual maker and hedge fills")
    return {"path": str(path), "sha256": digest(path), "start_unix_ms": header["local_time_unix_ms"],
            "end_unix_ms": header["local_time_unix_ms"] + elapsed_ms,
            "config": header["config"], "sent_clients": sent,
            "synthetic": bool(header.get("calibration_fixture"))}


def validate_split(sources, training=()):
    all_sources = list(training) + list(sources)
    if len({s["sha256"] for s in all_sources}) != len(all_sources):
        raise ValueError("reused journal: calibration and validation must use separate sessions")
    ordered = sorted(all_sources, key=lambda s: s["start_unix_ms"])
    for left, right in zip(ordered, ordered[1:]):
        if left["end_unix_ms"] > right["start_unix_ms"]:
            raise ValueError("overlapping session windows are not independent captures")
    if training and min(s["start_unix_ms"] for s in sources) < max(s["end_unix_ms"] for s in training):
        raise ValueError("validation sessions must follow every calibration session")
    if any(s["config"] != all_sources[0]["config"] for s in all_sources):
        raise ValueError("use the same recorded maker configuration across sessions")
    if len({s["synthetic"] for s in all_sources}) != 1:
        raise ValueError("do not combine synthetic fixtures with testnet evidence")


def check_model(model):
    if not isinstance(model, dict) or set(model) != {"fees_bps", "scenarios"} or model["fees_bps"] is not None:
        raise ValueError("calibration must use recorded instrument fees")
    if not isinstance(model["scenarios"], list):
        raise ValueError("scenarios must be a list")
    names = []
    allowed = {"name", "hedge", "outbound_us", "inbound_us", "jitter_us", "cancel_ahead", "extra_taker_fee_bps"}
    for scenario in model["scenarios"]:
        if not isinstance(scenario, dict) or set(scenario) != allowed or scenario["hedge"] != {"kind": "ioc"}:
            raise ValueError("calibration varies IOC timing only; strategy overrides are not permitted")
        if decimal(scenario["cancel_ahead"]) != 0 or decimal(scenario["extra_taker_fee_bps"]) != 0:
            raise ValueError("keep queue credit and extra fees zero for IOC calibration")
        if any(type(scenario[k]) is not int or not 1 <= scenario[k] <= 60_000_000
               for k in ("outbound_us", "inbound_us")):
            raise ValueError("one-way delays must be integers in 1..60000000 microseconds")
        if type(scenario["jitter_us"]) is not int or not 0 <= scenario["jitter_us"] <= 60_000_000:
            raise ValueError("invalid jitter")
        if not isinstance(scenario["name"], str) or not scenario["name"].strip():
            raise ValueError("scenario names must be nonempty strings")
        names.append(scenario["name"])
    if not names or len(names) > 64 or len(set(names)) != len(names) or "observed" in names:
        raise ValueError("use 1..64 unique scenario names other than observed")


def run_offline(binary, args, destination):
    with destination.open("x") as output, destination.with_suffix(destination.suffix + ".stderr").open("x") as errors:
        result = subprocess.run([str(binary), *map(str, args)], stdin=subprocess.DEVNULL,
                                stdout=output, stderr=errors, check=False)
    if result.returncode:
        raise ValueError(f"offline {args[0]} failed; see {destination}.stderr")


def analyze(binary, source, model_path, out, seed):
    out.mkdir()
    journal = out / "session.jsonl"
    shutil.copyfile(source["path"], journal)
    if digest(journal) != source["sha256"]:
        raise ValueError("source journal changed while copying")
    run_offline(binary, ["replay", "--log", journal], out / "replay.txt")
    run_offline(binary, ["inspect-maker", "--log", journal], out / "inspection.json")
    run_offline(binary, ["simulate", "--log", journal, "--mode", "fixed-fills", "--config", model_path,
                         "--seed", seed, "--trace", out / "trace.jsonl"], out / "simulation.json")
    simulation = json.loads((out / "simulation.json").read_text())
    if not simulation["source_end"]["clean"] or not simulation["fixed_lighter_fills"]:
        raise ValueError("no clean signed maker-fill evidence")
    paths = {"observed": Measurements(), **{s["scenario"]["name"]: Measurements() for s in simulation["scenarios"]}}
    with (out / "trace.jsonl").open() as stream:
        for line in stream:
            row = json.loads(line)
            paths[row["scenario"]].apply(row)
    summaries, order_rows, residual_rows = {}, [], []
    reference = {"observed": simulation["observed"], **{s["scenario"]["name"]: s["metrics"] for s in simulation["scenarios"]}}
    for name, path in paths.items():
        summary, orders = path.summarize(simulation["duration_us"])
        metrics = reference[name]
        # An independent trace ledger must reconcile to the Rust report before comparison.
        for key in ("end_residual", "abs_net_inventory_base_us"):
            if decimal(summary[key]) != decimal(metrics[key]):
                raise ValueError(f"{name}: trace ledger disagrees with Rust {key}")
        if (decimal(summary["hedge"]["filled_base"]) != decimal(metrics["hedge_ioc"]["filled_base"])
                or summary["unmatched_hedge_fills"]):
            raise ValueError(f"{name}: hedge fills do not reconcile")
        summary.update({"net_pnl": metrics["net_pnl"], "max_residual_age_ms": metrics["max_residual_age_us"] / 1000,
                        "exposed_ms": metrics["exposed_us"] / 1000})
        summaries[name] = summary
        order_rows.extend({"scenario": name, **r} for r in orders)
        residual_rows.extend({"scenario": name, "at_us": at, "net_base": base} for at, base in path.residual_path)
        residual_rows.append({"scenario": name, "at_us": simulation["duration_us"], "net_base": str(path.residual)})
    observed = summaries["observed"]
    if not observed["maker"]["filled_orders"] or not observed["hedge"]["filled_orders"]:
        raise ValueError("actual fills are required on both legs")
    sent = {tuple(client) for client in source["sent_clients"]}
    if any((r["venue"], r["client"]) not in sent for r in order_rows
           if r["scenario"] == "observed" and decimal(r["filled_base"]) > 0):
        raise ValueError("a filled order lacks prepared/first-write evidence")
    for filename, rows in [("orders.csv", order_rows), ("residuals.csv", residual_rows)]:
        with (out / filename).open("x", newline="") as stream:
            writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    write_json(out / "measurements.json", summaries)
    return {"source": source, "directory": out.name, "duration_us": simulation["duration_us"], "measurements": summaries}


def evidence(sessions, minimum):
    reasons = []
    for i, session in enumerate(sessions):
        observed = session["measurements"]["observed"]
        counts = {"filled maker orders": observed["maker"]["filled_orders"],
                  "filled IOC orders": observed["hedge"]["filled_orders"],
                  "IOC responses": observed["hedge"]["response_ms"]["samples"],
                  "IOC slippage observations": observed["hedge"]["slippage_orders"],
                  "completed residual episodes": observed["residual_completion_ms"]["samples"]}
        reasons.extend(f"session {i}: {count} {label}, require {minimum}" for label, count in counts.items() if count < minimum)
    return reasons


def distance(actual, simulated):
    # Fixed, disclosed scale floors prevent near-zero observations from exploding.
    comparisons = [
        ("response_p50", actual["hedge"]["response_ms"]["p50"], simulated["hedge"]["response_ms"]["p50"], 1.),
        ("response_p95", actual["hedge"]["response_ms"]["p95"], simulated["hedge"]["response_ms"]["p95"], 1.),
        ("fill_fraction", actual["hedge"]["fill_fraction"], simulated["hedge"]["fill_fraction"], .05),
        ("slippage", actual["hedge"]["adverse_slippage_bps"], simulated["hedge"]["adverse_slippage_bps"], 1.),
        ("residual_p50", actual["residual_completion_ms"]["p50"], simulated["residual_completion_ms"]["p50"], 1.),
    ]
    if any(a is None or b is None for _, a, b, _ in comparisons):
        return None
    if simulated["hedge"]["outcomes"]["unresolved"] or decimal(simulated["end_residual"]):
        return None
    components = {name: abs(b - a) / max(abs(a), floor) for name, a, b, floor in comparisons}
    return {"score": sum(components.values()) / len(components), "components": components}


def compare(args):
    binary = binary_path(args.binary)
    sources = [signed_source(path, args.allow_synthetic) for path in args.log]
    frozen = None
    if args.command == "validate":
        frozen = json.loads((args.calibration / "calibration.json").read_text())
        model_path = args.calibration / "model.json"
        if digest(model_path) != frozen["model_sha256"]:
            raise ValueError("frozen calibration model has changed")
        if args.min_samples != frozen["minimum_samples"] or args.seed != frozen["seed"]:
            raise ValueError("validation must use the frozen sample threshold and simulation seed")
        validate_split(sources, frozen["sources"])
    else:
        model_path = args.candidates
        validate_split(sources)
    model = json.loads(model_path.read_text())
    check_model(model)
    args.out.mkdir(parents=True, exist_ok=False)
    write_json(args.out / "candidates.json", model)
    sessions = [analyze(binary, source, args.out / "candidates.json", args.out / f"session_{i:02d}", args.seed)
                for i, source in enumerate(sources)]
    reasons = evidence(sessions, args.min_samples)
    scores = []
    for scenario in model["scenarios"]:
        comparisons = [distance(s["measurements"]["observed"], s["measurements"][scenario["name"]]) for s in sessions]
        scores.append({"name": scenario["name"], "by_session": comparisons,
                       "score": (sum(c["score"] for c in comparisons) / len(comparisons)
                                 if all(c is not None for c in comparisons) else None)})
    eligible = [s for s in scores if s["score"] is not None]
    if not eligible:
        reasons.append("no candidate has complete comparable execution measurements")
    selected = min(eligible, key=lambda s: (s["score"], s["name"]))["name"] if eligible and not reasons else None
    report = {"version": 1, "command": args.command, "sources": sources, "seed": args.seed,
              "binary_sha256": digest(binary), "minimum_samples": args.min_samples,
              "status": "insufficient_evidence" if reasons else "synthetic_demo" if sources[0]["synthetic"] else
                        "validation_measured" if frozen else "selected_on_calibration",
              "limitations": ["Receipt-clock response includes transport, exchange processing, and possible readback polling.",
                              "One-way delays are assumptions, not independently identified network latency.",
                              "Fixed-fill replay calibrates hedges conditional on observed maker fills, not maker fill probability or queue position.",
                              "Slippage uses fresh local touch at the hedge intent; it is not venue-arrival slippage.",
                              "Testnet evidence does not establish mainnet execution quality or profitable quoting.",
                              "The sample threshold is a screening rule, not a statistical confidence guarantee.",
                              "Journals are replay-verified local records, not cryptographic attestations of venue execution."],
              "evidence_gaps": reasons, "selected": selected, "scores": scores, "sessions": sessions}
    if selected and not frozen:
        fitted = {"fees_bps": None, "scenarios": [s for s in model["scenarios"] if s["name"] == selected]}
        write_json(args.out / "model.json", fitted)
        report["model_sha256"] = digest(args.out / "model.json")
    if frozen:
        report["calibration_report_sha256"] = digest(args.calibration / "calibration.json")
        report["calibration_score"] = next(s["score"] for s in frozen["scores"] if s["name"] == frozen["selected"])
        report["binary_changed_since_calibration"] = report["binary_sha256"] != frozen["binary_sha256"]
    write_json(args.out / "calibration.json", report)
    from research.calibration_report import render
    render(report, args.out)
    return report


def capture(args):
    if os.name != "posix":
        raise ValueError("signed capture requires macOS or Linux")
    binary = binary_path(args.binary)
    config = json.loads(args.config.read_text())
    if config.get("mode") != "hedged" or config.get("hedge_policy", {"kind": "ioc"}) != {"kind": "ioc"}:
        raise ValueError("capture requires a hedged IOC maker config")
    required = ["HYPERLIQUID_TESTNET_AGENT_KEY", "LIGHTER_TESTNET_API_KEY", "LIGHTER_TESTNET_SIGNER_LIB"]
    missing = [key for key in required if not os.environ.get(key)]
    if missing:
        raise ValueError("configure " + ", ".join(missing))
    args.out.mkdir(parents=True, exist_ok=False)
    write_json(args.out / "maker.json", config)
    journal = args.out / "session.jsonl"
    command = [str(binary), "maker", "--config", str(args.out / "maker.json"), "--duration-secs", str(args.duration_secs),
               "--hyperliquid-account", args.hyperliquid_account, "--lighter-account", str(args.lighter_account),
               "--lighter-key-index", str(args.lighter_key_index), "--log", str(journal)]
    manifest = {"status": "running", "duration_secs": args.duration_secs, "binary_sha256": digest(binary),
                "config": config, "endpoints": ENDPOINTS}
    write_json(args.out / "capture.json", manifest)
    try:
        code = run_signed(command, args.out)
    except OSError:
        manifest["status"] = "launch_failed"
        write_json(args.out / "capture.json", manifest)
        raise
    manifest.update({"returncode": code, "status": "captured" if code == 0 else "failed",
                     "journal_sha256": digest(journal) if journal.exists() else None})
    write_json(args.out / "capture.json", manifest)
    if code == 0:
        try:
            run_offline(binary, ["replay", "--log", journal], args.out / "replay.txt")
            run_offline(binary, ["inspect-maker", "--log", journal], args.out / "inspection.json")
        except (ValueError, OSError):
            manifest["status"] = "verification_failed"
            write_json(args.out / "capture.json", manifest)
            raise
        inspection = json.loads((args.out / "inspection.json").read_text())
        manifest["ending_positions"] = inspection["end"]["positions"]
        manifest["next_session_requires_flattening"] = any(decimal(p) for p in manifest["ending_positions"])
        try:
            signed_source(journal)
            manifest["status"] = "captured_with_signed_execution"
        except ValueError as error:
            manifest.update({"status": "captured_insufficient_evidence", "evidence_gap": str(error)})
    write_json(args.out / "capture.json", manifest)
    if code:
        raise ValueError("signed session failed; inspect maker.stderr and reconcile the testnet accounts before another run")
    return manifest


def run_signed(command, out):
    """Forward cancellation, including a signal arriving during process startup."""
    process = None
    pending = None
    previous = {}
    def forward(signum, _frame):
        nonlocal pending
        pending = signum
        if process is not None and process.poll() is None:
            try:
                os.killpg(process.pid, signum)
            except ProcessLookupError:
                pass
    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.signal(sig, forward)
        with (out / "maker.stdout").open("x") as stdout, (out / "maker.stderr").open("x") as stderr:
            process = subprocess.Popen(command, stdin=subprocess.DEVNULL, stdout=stdout, stderr=stderr, start_new_session=True)
            if pending is not None:
                forward(pending, None)
            # The engine owns its cleanup deadline. Never kill it via a subprocess timeout.
            return process.wait()
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)


def positive(value):
    value = int(value)
    if value <= 0:
        raise argparse.ArgumentTypeError("must be positive")
    return value


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("fit", "validate"):
        p = sub.add_parser(name)
        p.add_argument("--log", type=Path, nargs="+", required=True)
        p.add_argument("--min-samples", type=positive, default=20)
        p.add_argument("--seed", type=positive, default=71)
        p.add_argument("--allow-synthetic", action="store_true")
        if name == "fit":
            p.add_argument("--candidates", type=Path, default=ROOT / "research/calibration-grid.json")
        else:
            p.add_argument("--calibration", type=Path, required=True)
    p = sub.add_parser("capture")
    p.add_argument("--config", type=Path, default=ROOT / "examples/maker-testnet.json")
    p.add_argument("--duration-secs", type=positive, default=60)
    p.add_argument("--hyperliquid-account", required=True)
    p.add_argument("--lighter-account", type=int, required=True)
    p.add_argument("--lighter-key-index", type=int, choices=range(256), required=True)
    for p in sub.choices.values():
        p.add_argument("--binary", type=Path, default=ROOT / "target/release/event-driven-mm")
        p.add_argument("--out", type=Path, required=True)
    args = parser.parse_args()
    args.out = args.out.resolve()
    try:
        result = capture(args) if args.command == "capture" else compare(args)
        summary = {"status": result["status"], "output": str(args.out)}
        if args.command == "capture":
            summary["next_session_requires_flattening"] = result.get("next_session_requires_flattening")
        print(json.dumps(summary, indent=2))
        return 2 if result["status"] in ("insufficient_evidence", "captured_insufficient_evidence") else 0
    except (ValueError, KeyError, TypeError, OSError) as error:
        print(f"calibration: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
