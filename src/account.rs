//! A futures account: whole contracts, one net position per contract.
//!
//! The fill simulator grades a trade in R, which is the same number at any
//! size. A future cannot be bought at any size: an order is a whole number of
//! contracts, and the account holds one net position per contract, so a sell
//! while long reduces the long instead of opening a second, independent trade.
//! This module holds those broker facts. It makes no trading decision: how
//! many contracts to send, which product, and what to do while a position is
//! open are the strategy's, and the engine applies the account's rules to
//! whatever it is sent.
//!
//! Declared in the strategy file:
//!
//! ```toml
//! [account]
//! size = 50000          # starting balance, dollars
//! risk_usd = 250        # the default risk budget of one trade, dollars
//! products = "full_first"   # default sizing rule: "full", "micro", "full_first"
//!
//! [[contract]]
//! asset = "EXAMPLE"
//! point_value = 20.0
//! round_turn = 5.76
//! micro = { point_value = 2.0, round_turn = 1.90 }   # optional second size
//! ```
//!
//! A strategy that says nothing about size gets the default rule:
//! `floor(risk_usd / (|entry - stop| * point_value))` contracts of the
//! product `products` names. `full_first` takes the asset's own contract and
//! falls back to its micro only when one full contract is over the budget. An
//! order that comes to zero contracts is not placed.

use std::collections::HashMap;

use crate::fees::ContractSpec;

/// The default sizing rule, used when a strategy does not choose a size.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Products {
    /// Only the asset's own contract.
    Full,
    /// Only the asset's micro.
    Micro,
    /// The asset's own contract; its micro when one contract is over budget.
    FullFirst,
}

impl Products {
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "full" => Some(Products::Full),
            "micro" => Some(Products::Micro),
            "full_first" => Some(Products::FullFirst),
            _ => None,
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Products::Full => "full",
            Products::Micro => "micro",
            Products::FullFirst => "full_first",
        }
    }
}

/// The tradable sizes of one asset: its own contract and, optionally, a micro
/// of the same product priced off the same series.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct AssetContracts {
    pub full: ContractSpec,
    pub micro: Option<ContractSpec>,
}

/// What a strategy says about an order's size. Every field is optional; what
/// is left out falls to the account's default rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct OrderSize {
    /// Whole contracts to send. `None` = size from the risk budget.
    pub contracts: Option<u32>,
    /// `Some(true)` = the micro, `Some(false)` = the asset's own contract,
    /// `None` = the account's `products` rule.
    pub micro: Option<bool>,
}

/// The account a run trades through.
#[derive(Debug, Clone, PartialEq)]
pub struct Account {
    /// Starting balance, dollars.
    pub size: f64,
    /// Default risk budget of one trade, dollars.
    pub risk_usd: f64,
    /// Default sizing rule.
    pub products: Products,
    /// Tradable sizes per interned asset id. An asset absent here is not a
    /// contract: it is graded in R at any size, as without an account.
    pub contracts: HashMap<u16, AssetContracts>,
}

/// Why an order could not be sized.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Unsized {
    /// The stop is too far for one contract of the allowed size.
    TooWide,
    /// The strategy asked for the micro of an asset that has none.
    NoMicro,
}

impl Unsized {
    /// The skip reason recorded for the order.
    pub fn as_str(&self) -> &'static str {
        match self {
            Unsized::TooWide => "too_wide_for_one_contract",
            Unsized::NoMicro => "no_micro_contract",
        }
    }
}

impl Account {
    /// Whether `asset` trades as a contract in this account.
    pub fn has(&self, asset: u16) -> bool {
        self.contracts.contains_key(&asset)
    }

    /// The contract spec of one product of `asset`.
    pub fn spec(&self, asset: u16, micro: bool) -> Option<ContractSpec> {
        let c = self.contracts.get(&asset)?;
        if micro {
            c.micro
        } else {
            Some(c.full)
        }
    }

    /// Contracts of one product the risk budget buys for a stop `risk_points`
    /// away, rounded down. Zero when the product does not exist.
    pub fn budget_contracts(&self, asset: u16, risk_points: f64, micro: bool) -> u32 {
        let Some(spec) = self.spec(asset, micro) else {
            return 0;
        };
        let per_contract = risk_points * spec.point_value;
        if !(per_contract > 0.0) || !(self.risk_usd > 0.0) {
            return 0;
        }
        // The epsilon keeps a budget that is an exact multiple of the
        // per-contract risk from rounding down to one contract fewer.
        (self.risk_usd / per_contract + 1e-9).floor() as u32
    }

    /// Resolve an order's size: `(contracts, micro)`.
    ///
    /// A strategy's explicit contract count is taken as given: the budget is
    /// the default, not a cap, because how much to risk is the strategy's
    /// decision.
    pub fn size(&self, asset: u16, risk_points: f64, ask: OrderSize) -> Result<(u32, bool), Unsized> {
        let has_micro = self.spec(asset, true).is_some();
        if ask.micro == Some(true) && !has_micro {
            return Err(Unsized::NoMicro);
        }
        if let Some(n) = ask.contracts {
            let micro = ask.micro.unwrap_or(self.products == Products::Micro && has_micro);
            return if n > 0 { Ok((n, micro)) } else { Err(Unsized::TooWide) };
        }
        let sized = |micro: bool| self.budget_contracts(asset, risk_points, micro);
        let (n, micro) = match ask.micro {
            Some(m) => (sized(m), m),
            None => match self.products {
                Products::Full => (sized(false), false),
                Products::Micro => {
                    if !has_micro {
                        return Err(Unsized::NoMicro);
                    }
                    (sized(true), true)
                }
                Products::FullFirst => match sized(false) {
                    0 if has_micro => (sized(true), true),
                    n => (n, false),
                },
            },
        };
        if n > 0 {
            Ok((n, micro))
        } else {
            Err(Unsized::TooWide)
        }
    }

    /// The round-trip fee of one contract in R of a trade risking
    /// `risk_points`: the same for every contract of the trade.
    pub fn fee_r(&self, asset: u16, micro: bool, risk_points: f64) -> f64 {
        match self.spec(asset, micro) {
            Some(s) if risk_points > 0.0 => s.round_turn / (risk_points * s.point_value),
            _ => 0.0,
        }
    }

    /// Dollars of a closed trade: its net R over its planned risk, at its
    /// contract count. The fee is already inside `r_pnl`.
    pub fn dollars(&self, asset: u16, micro: bool, contracts: u32, risk_points: f64, r_pnl: f64) -> f64 {
        match self.spec(asset, micro) {
            Some(s) => r_pnl * risk_points * s.point_value * contracts as f64,
            None => 0.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn account(products: Products, micro: bool) -> Account {
        let mut contracts = HashMap::new();
        contracts.insert(
            7,
            AssetContracts {
                full: ContractSpec { point_value: 20.0, round_turn: 5.76 },
                micro: micro.then_some(ContractSpec { point_value: 2.0, round_turn: 1.90 }),
            },
        );
        Account { size: 50_000.0, risk_usd: 250.0, products, contracts }
    }

    #[test]
    fn the_budget_buys_whole_contracts_rounded_down() {
        let a = account(Products::Full, false);
        // 5 points * $20 = $100 a contract: 2 contracts, $50 of budget unused.
        assert_eq!(a.size(7, 5.0, OrderSize::default()), Ok((2, false)));
        // 12.5 points * $20 = $250: exactly one.
        assert_eq!(a.size(7, 12.5, OrderSize::default()), Ok((1, false)));
    }

    #[test]
    fn a_stop_too_wide_for_one_contract_is_not_an_order() {
        let a = account(Products::Full, false);
        assert_eq!(a.size(7, 13.0, OrderSize::default()), Err(Unsized::TooWide));
    }

    #[test]
    fn full_first_falls_back_to_the_micro_only_when_one_full_is_over_budget() {
        let a = account(Products::FullFirst, true);
        assert_eq!(a.size(7, 5.0, OrderSize::default()), Ok((2, false)));
        // 30 points: a full is $600, a micro $60, so 4 micros.
        assert_eq!(a.size(7, 30.0, OrderSize::default()), Ok((4, true)));
        // 200 points: a micro is $400.
        assert_eq!(a.size(7, 200.0, OrderSize::default()), Err(Unsized::TooWide));
    }

    #[test]
    fn the_strategy_can_choose_the_product_or_the_count() {
        let a = account(Products::FullFirst, true);
        let micro = OrderSize { contracts: None, micro: Some(true) };
        assert_eq!(a.size(7, 5.0, micro), Ok((25, true)));
        // An explicit count is taken as given, over the budget or not.
        let three = OrderSize { contracts: Some(3), micro: None };
        assert_eq!(a.size(7, 30.0, three), Ok((3, false)));
    }

    #[test]
    fn asking_for_a_micro_that_does_not_exist_is_refused() {
        let a = account(Products::Full, false);
        let micro = OrderSize { contracts: None, micro: Some(true) };
        assert_eq!(a.size(7, 5.0, micro), Err(Unsized::NoMicro));
    }

    #[test]
    fn dollars_are_the_net_r_at_the_contract_count() {
        let a = account(Products::Full, false);
        // 2 contracts, 5 points of risk: 1R gross is $200, the fee 2 * 5.76.
        let fee_r = a.fee_r(7, false, 5.0);
        assert!((fee_r - 5.76 / 100.0).abs() < 1e-12);
        let usd = a.dollars(7, false, 2, 5.0, 1.0 - fee_r);
        assert!((usd - (200.0 - 11.52)).abs() < 1e-9);
    }
}
