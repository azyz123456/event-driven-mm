use super::*;

fn hedged() -> Result<(Fixture, Vec<Intent>)> {
    let mut f = Fixture::new(Mode::Hedged)?;
    f.warm(Venue::Hyperliquid, 1)?;
    f.apply(
        5,
        Input::Connected {
            venue: Venue::Lighter,
            generation: 2,
        },
    )?;
    f.apply(6, instrument(Venue::Lighter))?;
    f.apply(7, book(Venue::Lighter, 1, None))?;
    let quotes = f.apply(8, account(Venue::Lighter, 7, Decimal::ZERO))?;
    assert_eq!(quotes.len(), 2);
    for (i, quote) in quotes.iter().enumerate() {
        f.apply(
            9,
            update(
                Venue::Lighter,
                quote,
                10 + i as u64,
                Status::Open,
                Decimal::ZERO,
            ),
        )?;
    }
    Ok((f, quotes))
}

fn hedge_in(intents: &[Intent]) -> Intent {
    let hedges: Vec<_> = intents
        .iter()
        .filter(|i| i.venue == Venue::Hyperliquid)
        .collect();
    assert_eq!(
        hedges.len(),
        1,
        "exactly one hedge, no overlapping attempts"
    );
    hedges[0].clone()
}

fn no_hedge(intents: &[Intent]) {
    assert!(intents.iter().all(|i| i.venue != Venue::Hyperliquid));
}

#[test]
fn cancel_fill_race_is_replayable_in_both_arrival_orders_and_directions() -> Result<()> {
    for side in [Side::Buy, Side::Sell] {
        for fill_first in [false, true] {
            let (mut f, quotes) = hedged()?;
            let index = usize::from(side == Side::Sell);
            let quote = &quotes[index];
            let oid = 10 + index as u64;
            let cancels = f.apply(10, Input::Stop)?;
            assert_eq!(cancels.len(), 2);
            assert!(
                cancels
                    .iter()
                    .all(|i| matches!(i.action, Action::Cancel { .. }))
            );
            let maker_fill = fill("cancel-race", Venue::Lighter, quote, oid, d(3, 1));
            let terminal = update(Venue::Lighter, quote, oid, Status::Terminal, d(3, 1));
            let actions = if fill_first {
                let actions = f.apply(11, maker_fill.clone())?;
                no_hedge(&f.apply(12, terminal)?);
                actions
            } else {
                no_hedge(&f.apply(11, terminal)?);
                assert!(!f.engine.state.orders[&quote.client].done());
                f.apply(12, maker_fill.clone())?
            };
            let hedge = hedge_in(&actions);
            assert!(
                matches!(hedge.action, Action::Place { side: hedge_side, size, .. }
                if hedge_side != side && size == d(3, 1))
            );
            no_hedge(&f.apply(13, maker_fill)?);
            // A stale open update cannot resurrect the canceled order.
            f.apply(
                14,
                update(Venue::Lighter, quote, oid, Status::Open, Decimal::ZERO),
            )?;
            assert!(f.engine.state.orders[&quote.client].done());
            f.apply(
                15,
                update(
                    Venue::Lighter,
                    &quotes[1 - index],
                    10 + (1 - index) as u64,
                    Status::Terminal,
                    Decimal::ZERO,
                ),
            )?;
            f.apply(
                16,
                update(Venue::Hyperliquid, &hedge, 20, Status::Terminal, d(3, 1)),
            )?;
            no_hedge(&f.apply(250, Input::Tick)?);
            assert!(!f.engine.end().clean);
            let hedge_fill = fill("hedge-race", Venue::Hyperliquid, &hedge, 20, d(3, 1));
            no_hedge(&f.apply(251, hedge_fill.clone())?);
            no_hedge(&f.apply(252, hedge_fill)?);
            f.apply(254, account(Venue::Lighter, 253, side.signed(d(3, 1))))?;
            f.apply(254, account(Venue::Hyperliquid, 253, -side.signed(d(3, 1))))?;
            assert_eq!(f.engine.state.residual(), Decimal::ZERO);
            assert_eq!(f.engine.state.venue(Venue::Lighter).fills, 1);
            assert_eq!(f.engine.state.venue(Venue::Hyperliquid).fills, 1);
            assert!(f.engine.end().clean);
            f.assert_replays()?;
        }
    }
    Ok(())
}

#[test]
fn disconnect_during_partial_ioc_waits_for_terminal_and_missing_fill_before_retry() -> Result<()> {
    let (mut f, quotes) = hedged()?;
    let first = hedge_in(&f.apply(20, fill("maker", Venue::Lighter, &quotes[0], 10, d(3, 1)))?);
    f.apply(
        21,
        update(Venue::Lighter, &quotes[0], 10, Status::Terminal, d(3, 1)),
    )?;
    let first_fill = fill("first-part", Venue::Hyperliquid, &first, 20, d(1, 1));
    no_hedge(&f.apply(30, first_fill.clone())?);
    assert_eq!(f.engine.state.residual(), d(2, 1));
    let cancel = f.apply(
        31,
        Input::Disconnected {
            venue: Venue::Hyperliquid,
            reason: "lost reply".into(),
        },
    )?;
    assert!(
        cancel
            .iter()
            .any(|i| i.client == quotes[1].client && matches!(i.action, Action::Cancel { .. }))
    );
    f.apply(
        32,
        update(
            Venue::Lighter,
            &quotes[1],
            11,
            Status::Terminal,
            Decimal::ZERO,
        ),
    )?;
    assert!(f.apply(240, Input::Tick)?.is_empty());
    no_hedge(&f.apply(
        250,
        Input::Connected {
            venue: Venue::Hyperliquid,
            generation: 3,
        },
    )?);
    no_hedge(&f.apply(251, book(Venue::Hyperliquid, 2, None))?);
    no_hedge(&f.apply(253, account(Venue::Hyperliquid, 252, -d(1, 1)))?);
    // Account health alone does not settle an ambiguous IOC from the old connection.
    assert!(f.apply(254, Input::Tick)?.is_empty());
    no_hedge(&f.apply(
        255,
        update(Venue::Hyperliquid, &first, 20, Status::Terminal, d(2, 1)),
    )?);
    no_hedge(&f.apply(256, first_fill)?);
    assert!(!f.engine.state.orders[&first.client].done());
    let retry = hedge_in(&f.apply(
        260,
        fill("missing-part", Venue::Hyperliquid, &first, 20, d(1, 1)),
    )?);
    assert!(
        matches!(retry.action, Action::Place { size, side: Side::Sell, .. } if size == d(1, 1))
    );
    assert_ne!(retry.client, first.client);
    assert!(f.engine.state.orders[&first.client].done());
    f.apply(261, Input::Stop)?;
    f.apply(
        262,
        fill("remainder", Venue::Hyperliquid, &retry, 21, d(1, 1)),
    )?;
    f.apply(
        263,
        update(Venue::Hyperliquid, &retry, 21, Status::Terminal, d(1, 1)),
    )?;
    f.apply(265, account(Venue::Hyperliquid, 264, -d(3, 1)))?;
    f.apply(265, account(Venue::Lighter, 264, d(3, 1)))?;
    assert!(f.engine.end().clean);
    f.assert_replays()
}

#[test]
fn reconnect_cancels_ambiguous_quotes_by_original_client_before_replacing() -> Result<()> {
    let venue = Venue::Hyperliquid;
    let mut f = Fixture::new(Mode::Hyperliquid)?;
    let old = f.warm(venue, 1)?; // Placement acknowledgments are lost.
    assert_eq!(old.len(), 2);
    assert!(
        f.apply(
            10,
            Input::Disconnected {
                venue,
                reason: "lost ack".into()
            }
        )?
        .is_empty()
    );
    let cancels = f.apply(
        20,
        Input::Connected {
            venue,
            generation: 2,
        },
    )?;
    assert_eq!(cancels.len(), 2);
    for (cancel, original) in cancels.iter().zip(&old) {
        assert_eq!(cancel.client, original.client);
        assert!(matches!(cancel.action, Action::Cancel { oid: None }));
    }
    f.apply(21, book(venue, 4, None))?;
    f.apply(
        22,
        Input::Protection {
            expires_ms: Some(60_000),
        },
    )?;
    f.apply(24, account(venue, 23, Decimal::ZERO))?;
    // An empty open-order list is not authoritative evidence of cancellation.
    assert!(f.apply(400, Input::Tick)?.is_empty());
    assert!(!f.engine.end().clean);
    assert!(
        f.apply(
            401,
            update(venue, &old[0], 10, Status::Terminal, Decimal::ZERO)
        )?
        .is_empty()
    );
    let new = f.apply(
        402,
        update(venue, &old[1], 11, Status::Terminal, Decimal::ZERO),
    )?;
    assert_eq!(new.len(), 2);
    assert!(
        new.iter()
            .all(|i| old.iter().all(|old| old.client != i.client))
    );
    f.apply(403, Input::Stop)?;
    for (index, quote) in new.iter().enumerate() {
        f.apply(
            404,
            update(
                venue,
                quote,
                20 + index as u64,
                Status::Terminal,
                Decimal::ZERO,
            ),
        )?;
    }
    f.apply(406, account(venue, 405, Decimal::ZERO))?;
    assert!(f.engine.end().clean);
    f.assert_replays()
}

#[test]
fn cold_restart_blocks_unknown_working_orders_and_nonzero_positions() -> Result<()> {
    let venue = Venue::Hyperliquid;
    let mut previous = Fixture::new(Mode::Hyperliquid)?;
    let old = previous.warm(venue, 1)?;
    // A new process has no authority to adopt orders from a previous session.
    let mut f = Fixture::new(Mode::Hyperliquid)?;
    f.apply(
        1,
        Input::Connected {
            venue,
            generation: 2,
        },
    )?;
    f.apply(2, instrument(venue))?;
    f.apply(3, book(venue, 1, None))?;
    f.apply(
        4,
        Input::Protection {
            expires_ms: Some(60_000),
        },
    )?;
    for at in [5, 500] {
        assert!(
            f.apply(
                at,
                Input::Account {
                    venue,
                    position: Decimal::ZERO,
                    available: d(100, 0),
                    open: vec![(Some(old[0].client), 99)],
                    requested_ms: at,
                }
            )?
            .is_empty()
        );
        assert!(!f.engine.state.account_verified(venue, &f.engine.config));
    }
    assert!(f.apply(501, account(venue, 501, d(1, 1)))?.is_empty());
    assert!(!f.engine.end().clean);
    // Only a subsequent flat, empty authoritative snapshot permits fresh quoting.
    let quotes = f.apply(502, account(venue, 502, Decimal::ZERO))?;
    assert_eq!(quotes.len(), 2);
    f.apply(503, Input::Stop)?;
    for (i, quote) in quotes.iter().enumerate() {
        f.apply(
            504,
            update(
                venue,
                quote,
                100 + i as u64,
                Status::Terminal,
                Decimal::ZERO,
            ),
        )?;
    }
    f.apply(506, account(venue, 505, Decimal::ZERO))?;
    assert!(f.engine.end().clean);
    f.assert_replays()
}
