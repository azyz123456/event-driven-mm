use std::sync::Arc;

use super::*;
use crate::maker::{Instrument, Kind, Level};

#[test]
fn shadow_network_session_journals_decisions_without_dispatch_or_signers() -> Result<()> {
    let file = tempfile::NamedTempFile::new()?;
    let clock = Arc::new(crate::latency::Latency::new());
    let (mut journal, _) = crate::queue::file_queue(file.reopen()?, file.reopen()?, clock);
    let assumptions = serde_json::from_str(include_str!("../../../examples/shadow.json"))?;
    let config = crate::maker::tests::config(Mode::Hyperliquid);
    journal.append(
        None,
        Event::MakerStart {
            version: MAKER_FORMAT_VERSION,
            config: config.clone(),
            seed: 1,
            observe: true,
            shadow: Some(assumptions),
            capture: None,
        },
    )?;
    let mut session = Session {
        engine: Engine::new(config.clone(), 1, true)?,
        shadow: Some(crate::maker::shadow::Shadow::new(config, 1, assumptions)?),
        accounts: Account {
            hyperliquid: None,
            lighter: None,
            key_index: None,
        },
        journal,
        reactor: Reactor::new()?,
        feeds: vec![],
        seed: 1,
        start_wall: unix_ms()?,
        lighter: None,
        hyperliquid: None,
        replies: BTreeMap::new(),
        next_connection: 1,
        protect: None,
        next_protection_id: 1 << 40,
        next_protection: Instant::now(),
        disarmed: false,
    };
    let venue = Venue::Hyperliquid;
    for input in [
        Input::Connected {
            venue,
            generation: 1,
        },
        Input::Instrument {
            venue,
            instrument: Instrument {
                asset: 0,
                size_decimals: 2,
                price_decimals: 4,
                min_size: Decimal::new(1, 2),
                min_notional: Decimal::ONE,
                maker_fee: Decimal::ZERO,
                taker_fee: Decimal::new(4, 4),
            },
        },
        Input::Book {
            venue,
            sequence: 1,
            previous: None,
            bids: vec![Level {
                price: Decimal::from(99),
                size: Decimal::from(5),
            }],
            asks: vec![Level {
                price: Decimal::from(101),
                size: Decimal::from(5),
            }],
        },
        Input::Stop,
    ] {
        session.input(None, None, input)?;
    }
    // A second boundary refuses dispatch even if a future caller hands it an intent.
    let intent = Intent {
        id: 1,
        caused_by_seq: 1,
        ordinal: 0,
        venue,
        client: 1,
        action: Action::Place {
            side: crate::intent::Side::Buy,
            kind: Kind::PostOnly,
            price: Decimal::from(99),
            size: Decimal::new(3, 1),
        },
    };
    let error = session.dispatch(&intent, Instant::now()).unwrap_err();
    assert!(
        error
            .to_string()
            .contains("public-only sessions cannot dispatch orders")
    );
    assert!(session.engine.state.orders.is_empty());
    assert!(session.replies.is_empty());
    session.journal.append(
        None,
        Event::MakerEnd {
            summary: session.engine.end(),
        },
    )?;
    let rows: Vec<crate::event::Record> = std::fs::read_to_string(file.path())?
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?;
    let mut placements = 0;
    let mut cancels = 0;
    for record in rows {
        match record.event {
            Event::MakerShadow { decision } => {
                for intent in decision.intents {
                    match intent.action {
                        Action::Place { .. } => placements += 1,
                        Action::Cancel { .. } => cancels += 1,
                    }
                }
            }
            Event::MakerStart { .. } | Event::MakerInput { .. } | Event::MakerEnd { .. } => {}
            other => panic!("unexpected transport/order event: {other:?}"),
        }
    }
    assert_eq!((placements, cancels), (2, 2));
    crate::engine::run(
        crate::queue::RecordSource::replay(file.reopen()?),
        || true,
        std::io::sink(),
    )
}
