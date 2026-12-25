use super::*;

fn warm_public(f: &mut Fixture, mode: Mode) -> Result<Vec<Intent>> {
    let mut at = 1;
    let mut actions = Vec::new();
    for venue in [Venue::Hyperliquid, Venue::Lighter] {
        if mode.uses(venue) {
            f.apply(
                at,
                Input::Connected {
                    venue,
                    generation: at,
                },
            )?;
            f.apply(at + 1, instrument(venue))?;
            actions.extend(f.apply(at + 2, book(venue, 1, None))?);
            at += 3;
        }
    }
    Ok(actions)
}

#[test]
fn shadow_quotes_all_modes_without_accounts_or_real_orders_and_replays() -> Result<()> {
    for mode in [Mode::Hyperliquid, Mode::Lighter, Mode::Hedged] {
        let mut f = Fixture::new_mode(mode, true)?;
        let quotes = warm_public(&mut f, mode)?;
        assert_eq!(quotes.len(), 2);
        assert!(quotes.iter().all(|i| i.venue == mode.maker()
            && matches!(
                i.action,
                Action::Place {
                    kind: Kind::PostOnly,
                    ..
                }
            )));
        assert_eq!(f.last_shadow.as_ref().unwrap().active_orders, 2);
        assert!(f.apply(100, Input::Tick)?.is_empty());
        assert!(
            f.last_shadow
                .as_ref()
                .unwrap()
                .desired
                .iter()
                .all(Option::is_some)
        );
        // Even a huge crossing public trade is not an account fill.
        assert!(
            f.apply(
                101,
                Input::PublicTrade {
                    venue: mode.maker(),
                    id: "public".into(),
                    connection: 1,
                    venue_ms: 100,
                    trade: Some(TradePrint {
                        price: d(90, 0),
                        size: d(100, 0),
                        aggressor: Side::Sell,
                    }),
                    is_snapshot: false,
                }
            )?
            .is_empty()
        );
        assert!(f.last_shadow.is_none());
        let cancels = f.apply(102, Input::Stop)?;
        assert_eq!(cancels.len(), 2);
        let decision = f.last_shadow.as_ref().unwrap();
        assert_eq!(decision.blocker, Some(strategy::Blocker::Stopping));
        assert_eq!(decision.active_orders, 0);
        assert!(f.engine.state.orders.is_empty());
        assert_eq!(f.engine.state.residual(), Decimal::ZERO);
        assert!(f.engine.end().clean);
        f.assert_replays()?;
        let text = std::fs::read_to_string(f.file.path())?;
        assert!(!text.contains("maker_intent"));
        assert!(!text.contains("maker_prepared"));
        let mut report = Vec::new();
        diagnostics::inspect(
            RecordSource::replay(f.file.reopen()?),
            None::<std::io::Empty>,
            &mut report,
        )?;
        let report: serde_json::Value = serde_json::from_slice(&report)?;
        assert_eq!(report["shadow"]["placements"], 2);
        assert_eq!(report["shadow"]["cancels"], 2);
        assert_eq!(report["diagnostics"]["intents"], 0);
        assert_eq!(report["venues"][0]["fills"], 0);
        assert_eq!(report["venues"][1]["fills"], 0);
        let mut exported = Vec::new();
        crate::research_export::run(RecordSource::replay(f.file.reopen()?), &mut exported)?;
        assert!(String::from_utf8(exported)?.contains("shadow_decision"));
        if mode == Mode::Hedged {
            let mut simulated = Vec::new();
            crate::sim::run(
                f.file.path(),
                std::path::Path::new("examples/simulation.json"),
                crate::sim::Flow::ClosedLoop,
                71,
                None,
                &mut simulated,
                crate::sim::Diagnostics {
                    trace: None::<std::io::Sink>,
                    measure_processing: false,
                },
            )?;
            let simulated: serde_json::Value = serde_json::from_slice(&simulated)?;
            assert!(simulated["observed"].is_null());
        }
    }
    Ok(())
}

#[test]
fn shadow_fee_assumptions_change_hedge_bounds_and_are_validated() -> Result<()> {
    let quotes = |taker: &str| -> Result<[Option<strategy::Quote>; 2]> {
        let mut assumptions = serde_json::to_value(shadow_assumptions())?;
        assumptions["fees_bps"]["hyperliquid_taker"] = taker.into();
        let mut engine = shadow::Shadow::new(
            config(Mode::Hedged),
            1,
            serde_json::from_value(assumptions)?,
        )?;
        let mut decision = None;
        for (i, venue) in [Venue::Hyperliquid, Venue::Lighter].into_iter().enumerate() {
            let at = i as u64 * 3;
            engine.apply(
                at,
                at,
                Input::Connected {
                    venue,
                    generation: at + 1,
                },
            )?;
            engine.apply(at + 1, at + 1, instrument(venue))?;
            decision = engine.apply(at + 2, at + 2, book(venue, 1, None))?;
        }
        Ok(decision.unwrap().desired)
    };
    let free = quotes("0")?;
    let costly = quotes("10")?;
    assert!(costly[0].unwrap().price < free[0].unwrap().price);
    assert!(costly[1].unwrap().price > free[1].unwrap().price);
    assert!(quotes("-1").is_err());
    assert!(quotes("101").is_err());
    Ok(())
}

#[test]
fn shadow_reprices_cancels_stale_quotes_and_recovers_after_gap_and_reconnect() -> Result<()> {
    let venue = Venue::Lighter;
    let mut f = Fixture::new_mode(Mode::Lighter, true)?;
    let original = warm_public(&mut f, Mode::Lighter)?;
    let mut moved = book(venue, 2, None);
    if let Input::Book { bids, asks, .. } = &mut moved {
        bids[0].price += d(10, 0);
        asks[0].price += d(10, 0);
    }
    let cancels = f.apply(400, moved)?;
    assert_eq!(cancels.len(), 2);
    assert!(
        cancels
            .iter()
            .zip(&original)
            .all(|(a, b)| a.client == b.client && matches!(a.action, Action::Cancel { .. }))
    );
    let replacements = f.apply(401, Input::Tick)?;
    assert_eq!(replacements.len(), 2);
    assert!(
        replacements
            .iter()
            .all(|i| matches!(i.action, Action::Place { price, .. } if price > d(109, 0)))
    );
    let stale = f.apply(5401, Input::Tick)?;
    assert_eq!(stale.len(), 2);
    assert_eq!(
        f.last_shadow.as_ref().unwrap().blocker,
        Some(strategy::Blocker::MakerBookUnavailable)
    );
    assert!(f.apply(5402, book(venue, 4, Some(3)))?.is_empty());
    assert!(f.apply(5403, book(venue, 5, Some(4)))?.is_empty());
    assert_eq!(f.apply(5404, book(venue, 6, None))?.len(), 2);
    assert!(
        f.apply(
            5500,
            Input::Disconnected {
                venue,
                reason: "test".into()
            }
        )?
        .is_empty()
    );
    assert_eq!(
        f.last_shadow.as_ref().unwrap().blocker,
        Some(strategy::Blocker::AccountUnverified)
    );
    let reconnect = f.apply(
        5800,
        Input::Connected {
            venue,
            generation: 2,
        },
    )?;
    assert_eq!(reconnect.len(), 2);
    assert!(
        reconnect
            .iter()
            .all(|i| matches!(i.action, Action::Cancel { .. }))
    );
    assert_eq!(f.apply(5801, book(venue, 7, None))?.len(), 2);
    assert_eq!(f.apply(5802, Input::Stop)?.len(), 2);
    f.assert_replays()
}

#[test]
fn shadow_rejects_private_inputs_and_cannot_be_enabled_for_signed_replay() -> Result<()> {
    let venue = Venue::Hyperliquid;
    let examples = [
        account(venue, 0, Decimal::ZERO),
        Input::Protection {
            expires_ms: Some(10000),
        },
        Input::Order {
            venue,
            client: Some(1),
            oid: Some(1),
            status: Status::Open,
            filled: Decimal::ZERO,
        },
        Input::Fill {
            venue,
            fill: Fill {
                id: "private".into(),
                client: Some(1),
                oid: 1,
                side: Side::Buy,
                maker: true,
                price: d(100, 0),
                size: d(1, 1),
                fee: Decimal::ZERO,
                venue_ms: 0,
            },
        },
    ];
    for input in examples {
        let mut shadow = shadow::Shadow::new(config(Mode::Hyperliquid), 1, shadow_assumptions())?;
        assert!(
            shadow
                .apply(1, 0, input)
                .unwrap_err()
                .to_string()
                .contains("only public inputs")
        );
    }
    let engine = Engine::new(config(Mode::Hyperliquid), 1, false)?;
    assert!(
        diagnostics::Replay::new(engine)
            .with_shadow(Some(shadow_assumptions()))
            .is_err()
    );
    Ok(())
}

#[test]
fn shadow_replay_rejects_missing_duplicate_or_altered_decisions() -> Result<()> {
    let mut f = Fixture::new_mode(Mode::Hedged, true)?;
    warm_public(&mut f, Mode::Hedged)?;
    f.apply(100, Input::Stop)?;
    f.assert_replays()?;
    let records: Vec<serde_json::Value> = std::fs::read_to_string(f.file.path())?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let index = records
        .iter()
        .position(|r| r["event"] == "maker_shadow")
        .unwrap();
    for mutation in [
        "missing",
        "duplicate",
        "altered",
        "unsigned_intent",
        "truncated",
    ] {
        let mut rows = records.clone();
        match mutation {
            "missing" => {
                rows.remove(index);
            }
            "duplicate" => rows.insert(index, rows[index].clone()),
            "altered" => rows[index]["decision"]["caused_by_seq"] = 999.into(),
            "unsigned_intent" => {
                let intent = rows
                    .iter()
                    .find_map(|r| r["decision"]["intents"].get(0))
                    .unwrap()
                    .clone();
                rows[index]["event"] = "maker_intent".into();
                rows[index]["intent"] = intent;
            }
            "truncated" => rows.truncate(index),
            _ => unreachable!(),
        }
        let bad = tempfile::NamedTempFile::new()?;
        for (seq, mut row) in rows.into_iter().enumerate() {
            row["seq"] = seq.into();
            writeln!(bad.as_file(), "{row}")?;
        }
        let error = crate::engine::run(
            RecordSource::replay(bad.reopen()?),
            || true,
            std::io::sink(),
        )
        .unwrap_err();
        let error = format!("{error:#}");
        assert!(
            error.contains("shadow") || error.contains("unexpected recorded maker intent"),
            "{mutation}: {error}"
        );
    }
    Ok(())
}
