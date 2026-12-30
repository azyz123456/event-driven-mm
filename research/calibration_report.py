"""Readable comparison tables and charts for signed execution calibration."""
import csv


def number(value):
    return "—" if value is None else f"{float(value):.4g}"


def render(report, out):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    lines = ["# Testnet execution calibration", "", f"Status: **{report['status']}**.", "",
             "This report compares receipt-clock execution observations with fixed-fill hedge simulations. "
             "Maker fills are held fixed. It does not calibrate maker fill probability or demonstrate profitability.", ""]
    if report["sources"][0]["synthetic"]:
        lines += ["**Synthetic fixture demonstration. These are not actual venue fills.**", ""]
    if report["evidence_gaps"]:
        lines += ["## Evidence gaps", "", *[f"- {reason}" for reason in report["evidence_gaps"]], ""]
    lines += ["## Model comparison", "",
              "The score averages five absolute relative errors: IOC response p50 and p95, quantity fill fraction, "
              "size-weighted adverse slippage, and median time to remove net residual exposure. Denominators are "
              "the absolute observed value, floored at 1 ms for timing, 0.05 for fill fraction, and 1 bp for slippage. "
              "Sessions receive equal weight. Missing measurements, unresolved IOC orders, or ending residual exposure "
              "make a candidate ineligible. PnL is descriptive and is not used for selection.", "",
              "| Candidate | Mean calibration/validation error |", "|---|---:|"]
    for score in report["scores"]:
        lines.append(f"| {score['name']} | {number(score['score'])} |")
    lines += ["", f"Selected/frozen candidate: `{report['selected']}`.", ""]
    if report["command"] == "validate":
        lines += [f"Training score: {number(report['calibration_score'])}. The held-out report evaluates the frozen "
                  "candidate only; it does not retune or assert that the model is accurate enough for live trading.", ""]
        if report["binary_changed_since_calibration"]:
            lines += ["The Rust executable differs from the calibration run; inspect the recorded binary hashes.", ""]
    best = sorted((s for s in report["scores"] if s["score"] is not None), key=lambda s: (s["score"], s["name"]))
    shown = ["observed"] + [s["name"] for s in best[:3]]
    for i, session in enumerate(report["sessions"]):
        measurements = session["measurements"]
        lines += [f"## Session {i}", "", f"Journal SHA-256: `{session['source']['sha256']}`.", "",
                  "| Path | IOC orders / filled | Response p50 / p95 (ms) | Fill fraction | Adverse slippage (bps) | Residual completion p50 (ms) | Max residual age (ms) | Net PnL (USDC) |",
                  "|---|---:|---:|---:|---:|---:|---:|---:|"]
        for name, m in measurements.items():
            h = m["hedge"]
            lines.append(f"| {name} | {h['orders']} / {h['filled_orders']} | "
                         f"{number(h['response_ms']['p50'])} / {number(h['response_ms']['p95'])} | "
                         f"{number(h['fill_fraction'])} | {number(h['adverse_slippage_bps'])} | "
                         f"{number(m['residual_completion_ms']['p50'])} | {number(m['max_residual_age_ms'])} | {number(m['net_pnl'])} |")
        lines += ["", "Response time runs from intent to the first order update or confirmed fill. Terminal completion "
                  "waits for reported fills to be accounted for. Positive slippage means a worse fill than the fresh "
                  "local opposite touch at intent time. Cancel-to-terminal timing does not distinguish cancellation "
                  "from a fill racing the cancel.", "",
                  f"[Per-order timings and costs]({session['directory']}/orders.csv) · "
                  f"[All measurements and sample counts]({session['directory']}/measurements.json) · "
                  f"[Rust simulation report]({session['directory']}/simulation.json)", ""]
        fig, axes = plt.subplots(2, 2, figsize=(12, 8), constrained_layout=True)
        for axis, label, accessor in [
            (axes[0, 0], "IOC first private response p50 (ms)", lambda m: m["hedge"]["response_ms"]["p50"]),
            (axes[0, 1], "IOC quantity fill fraction", lambda m: m["hedge"]["fill_fraction"]),
            (axes[1, 0], "Adverse hedge slippage (bps)", lambda m: m["hedge"]["adverse_slippage_bps"]),
        ]:
            values = [accessor(measurements[name]) for name in shown]
            axis.bar(shown, [float(v) if v is not None else float("nan") for v in values])
            axis.set_ylabel(label)
            axis.tick_params(axis="x", rotation=25)
            axis.grid(axis="y", alpha=.2)
        with (out / session["directory"] / "residuals.csv").open() as stream:
            residuals = list(csv.DictReader(stream))
        for name in shown:
            rows = [r for r in residuals if r["scenario"] == name]
            axes[1, 1].step([int(r["at_us"]) / 1e6 for r in rows], [float(r["net_base"]) for r in rows], where="post", label=name)
        axes[1, 1].set_xlabel("Session elapsed time (seconds)")
        axes[1, 1].set_ylabel("Net residual (base units)")
        axes[1, 1].legend(fontsize=8)
        fig.suptitle(f"{'Synthetic fixture — ' if session['source']['synthetic'] else ''}execution comparison, session {i}")
        filename = f"session_{i:02d}.png"
        fig.savefig(out / filename, dpi=150)
        plt.close(fig)
        lines += [f"![Execution comparison]({filename})", ""]
    lines += ["## Interpretation limits", "", *[f"- {line}" for line in report["limitations"]], ""]
    (out / "README.md").write_text("\n".join(lines))
