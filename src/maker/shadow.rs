//! Public-feed quoting with an isolated, zero-fill virtual order ledger.
//!
//! Decisions never enter the network command path. Local acknowledgments are
//! immediate; collateral and cancellation protection are assumed available.
use anyhow::{Result, ensure};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use super::{Action, Config, Engine, Input, Intent, Status, Venue, strategy};

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Decision {
    pub caused_by_seq: u64,
    pub elapsed_ms: u64,
    pub venue: Venue,
    /// First global gate, evaluated before reconciling hypothetical orders.
    pub blocker: Option<strategy::Blocker>,
    /// Buy, then sell. Null without a blocker means a sizing/pricing/depth constraint.
    pub desired: [Option<strategy::Quote>; 2],
    /// Hypothetical place/cancel actions; never dispatch these to a venue.
    pub intents: Vec<Intent>,
    pub active_orders: usize,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Assumptions {
    pub fees_bps: super::fees::FeeOverrides,
}

pub struct Shadow {
    engine: Engine,
    assumptions: Assumptions,
}

impl Shadow {
    pub fn new(config: Config, seed: u64, assumptions: Assumptions) -> Result<Self> {
        assumptions.fees_bps.validate()?;
        Ok(Self {
            engine: Engine::new(config, seed, false)?,
            assumptions,
        })
    }

    pub fn apply(&mut self, seq: u64, at_ms: u64, mut input: Input) -> Result<Option<Decision>> {
        // Reject private events, including those in edited/replayed journals.
        ensure!(
            !matches!(
                input,
                Input::Account { .. }
                    | Input::Fill { .. }
                    | Input::Order { .. }
                    | Input::Protection { .. }
            ),
            "shadow quoting accepts only public inputs and recorded timers"
        );
        if let Input::Instrument { venue, instrument } = &mut input {
            self.assumptions.fees_bps.apply(*venue, instrument);
        }
        let diagnostic = matches!(input, Input::PublicBook { .. } | Input::PublicTrade { .. });
        let config = &self.engine.config;
        self.engine.state.apply(config, at_ms, input, false)?;
        if diagnostic {
            return Ok(None);
        }
        for venue in [Venue::Hyperliquid, Venue::Lighter] {
            if config.mode.uses(venue) {
                self.engine
                    .state
                    .refresh_shadow_account(venue, config.min_available_collateral);
            }
        }
        self.engine.state.protection_ms = Some(at_ms.saturating_add(60_000));
        let blocker = strategy::blocker(config, &self.engine.state);
        let desired = strategy::desired(config, &self.engine.state, true);
        // The public input was already applied. Tick runs ordinary strategy and
        // reconciliation exactly once with the original input's causal sequence.
        let intents = self.engine.apply(seq, at_ms, Input::Tick)?;
        for intent in &intents {
            let status = match intent.action {
                Action::Place { .. } => Status::Open,
                Action::Cancel { .. } => Status::Terminal,
            };
            self.engine.state.apply(
                &self.engine.config,
                at_ms,
                Input::Order {
                    venue: intent.venue,
                    client: Some(intent.client),
                    oid: Some(intent.client),
                    status,
                    filled: Decimal::ZERO,
                },
                false,
            )?;
        }
        Ok(Some(Decision {
            caused_by_seq: seq,
            elapsed_ms: at_ms,
            venue: self.engine.config.mode.maker(),
            blocker,
            desired,
            intents,
            active_orders: self.engine.state.active_orders().count(),
        }))
    }
}
