//! Synthetic signed-format fixture; no keys, signatures, network, or venue fills.
use super::*;
use crate::event::MakerCapture;

fn sent(f: &mut Fixture, at_ms: u64, intents: &[Intent]) -> Result<()> {
    for intent in intents {
        f.journal.append(
            None,
            Event::MakerPrepared {
                intent_id: intent.id,
                nonce: intent.id,
                tx_hash: None,
            },
        )?;
        f.journal.append(
            None,
            Event::TxFirstWrite {
                intent_id: intent.id,
                enqueued_elapsed_ns: at_ms * 1_000_000,
                first_write_elapsed_ns: at_ms * 1_000_000 + 100_000,
            },
        )?;
        f.seq += 2;
    }
    Ok(())
}

fn journal() -> Result<Fixture> {
    let hl = Venue::Hyperliquid;
    let li = Venue::Lighter;
    let mut f = Fixture::new(Mode::Hedged)?;
    f.warm(hl, 1)?;
    f.apply(
        5,
        Input::Connected {
            venue: li,
            generation: 2,
        },
    )?;
    f.apply(6, instrument(li))?;
    f.apply(7, book(li, 1, None))?;
    let quotes = f.apply(8, account(li, 7, Decimal::ZERO))?;
    sent(&mut f, 8, &quotes)?;
    for (index, quote) in quotes.iter().enumerate() {
        f.apply(
            10,
            update(li, quote, 10 + index as u64, Status::Open, Decimal::ZERO),
        )?;
    }
    let hedges = f.apply(20, fill("maker", li, &quotes[0], 10, d(3, 1)))?;
    sent(&mut f, 20, &hedges)?;
    let hedge = hedges.iter().find(|i| i.venue == hl).unwrap();
    f.apply(21, update(li, &quotes[0], 10, Status::Terminal, d(3, 1)))?;
    // Terminal status precedes a fill; duplicate fill delivery must not double count.
    f.apply(40, update(hl, hedge, 20, Status::Terminal, d(2, 1)))?;
    let partial = fill("partial", hl, hedge, 20, d(2, 1));
    f.apply(41, partial.clone())?;
    f.apply(42, partial)?;
    let retries = f.apply(220, Input::Tick)?;
    sent(&mut f, 220, &retries)?;
    let retry = retries.iter().find(|i| i.venue == hl).unwrap();
    // Client-less fills are normalized through the exchange order ID.
    f.apply(230, update(hl, retry, 21, Status::Terminal, d(1, 1)))?;
    let mut remaining = fill("remainder", hl, retry, 21, d(1, 1));
    if let Input::Fill { fill, .. } = &mut remaining {
        fill.client = None;
    }
    f.apply(240, remaining)?;
    let cancels = f.apply(300, Input::Stop)?;
    sent(&mut f, 300, &cancels)?;
    f.apply(
        301,
        update(li, &quotes[1], 11, Status::Terminal, Decimal::ZERO),
    )?;
    f.apply(305, account(li, 304, d(3, 1)))?;
    f.apply(305, account(hl, 304, -d(3, 1)))?;
    f.apply(2000, Input::Tick)?; // Time for slower modeled hedges to settle.
    assert!(f.engine.end().clean);
    f.journal.append(
        None,
        Event::MakerEnd {
            summary: f.engine.end(),
        },
    )?;
    Ok(f)
}

fn fixture_text() -> Result<String> {
    let f = journal()?;
    let mut lines = Vec::new();
    for line in std::fs::read_to_string(f.file.path())?.lines() {
        let mut record: serde_json::Value = serde_json::from_str(line)?;
        record["local_time_unix_ms"] = 1_700_000_000_000_u64.into();
        if record["seq"] == 0 {
            record["calibration_fixture"] = true.into();
            record["capture"] = serde_json::to_value(MakerCapture {
                hyperliquid: crate::hyperliquid::TESTNET_ENDPOINT.into(),
                lighter: format!("wss://{}{}", crate::lighter::HOST, crate::lighter::PATH),
                feed_copies: 1,
            })?;
        }
        lines.push(serde_json::to_string(&record)?);
    }
    Ok(lines.join("\n") + "\n")
}

#[test]
fn calibration_trace_matches_actual_order_lifecycle_and_context() -> Result<()> {
    let fixture = tempfile::NamedTempFile::new()?;
    std::fs::write(fixture.path(), fixture_text()?)?;
    let mut trace = Vec::new();
    let mut report = Vec::new();
    crate::sim::run(
        fixture.path(),
        std::path::Path::new("research/calibration.json"),
        crate::sim::Flow::FixedFills,
        71,
        None,
        &mut report,
        crate::sim::Diagnostics {
            trace: Some(&mut trace),
            measure_processing: false,
        },
    )?;
    let rows = String::from_utf8(trace)?
        .lines()
        .map(serde_json::from_str::<serde_json::Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let observed: Vec<_> = rows
        .iter()
        .filter(|r| r["scenario"] == "observed")
        .collect();
    assert_eq!(observed.iter().filter(|r| r["event"] == "fill").count(), 3);
    assert_eq!(
        observed
            .iter()
            .filter(|r| r["event"] == "intent_context")
            .count(),
        4
    );
    assert!(observed.iter().any(|r| r["event"] == "order_update"
        && r["at_us"] == 40_000
        && r["data"]["status"] == "terminal"));
    assert!(
        observed
            .iter()
            .filter(|r| r["event"] == "fill")
            .all(|r| r["data"]["fill"]["client"].is_u64())
    );
    let report: serde_json::Value = serde_json::from_slice(&report)?;
    assert_eq!(report["fixed_lighter_fills"], 1);
    assert_eq!(report["observed"]["hedge_ioc"]["partial"], 1);
    assert_eq!(report["observed"]["hedge_ioc"]["full"], 1);
    assert_eq!(report["source_end"]["clean"], true);
    Ok(())
}

#[test]
#[ignore = "explicitly regenerate the synthetic calibration fixture"]
fn regenerate_calibration_fixture() -> Result<()> {
    std::fs::write(
        "tests/fixtures/calibration-synthetic.jsonl",
        fixture_text()?,
    )?;
    Ok(())
}
