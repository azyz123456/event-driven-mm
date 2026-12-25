//! Explicit fee assumptions shared by simulation and shadow quoting.
use super::Venue;
use anyhow::{Result, ensure};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FeeOverrides {
    hyperliquid_maker: Decimal,
    hyperliquid_taker: Decimal,
    lighter_maker: Decimal,
    lighter_taker: Decimal,
}

impl FeeOverrides {
    pub fn validate(self) -> Result<()> {
        for value in [self.hyperliquid_maker, self.lighter_maker] {
            ensure!(
                (-Decimal::from(100)..=Decimal::from(100)).contains(&value),
                "maker fee override outside ±100 bps"
            );
        }
        for value in [self.hyperliquid_taker, self.lighter_taker] {
            ensure!(
                (Decimal::ZERO..=Decimal::from(100)).contains(&value),
                "taker fee override outside 0 to 100 bps"
            );
        }
        Ok(())
    }

    pub fn apply(self, venue: Venue, instrument: &mut crate::maker::Instrument) {
        let (maker, taker) = match venue {
            Venue::Hyperliquid => (self.hyperliquid_maker, self.hyperliquid_taker),
            Venue::Lighter => (self.lighter_maker, self.lighter_taker),
        };
        instrument.maker_fee = maker / Decimal::from(10_000);
        instrument.taker_fee = taker / Decimal::from(10_000);
    }
}
