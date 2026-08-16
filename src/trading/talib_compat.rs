use rust_decimal::Decimal;

use crate::trading::indicators::{Bands, TechnicalIndicatorCalculator};

fn build_calculator(values: &[Decimal]) -> TechnicalIndicatorCalculator {
    let mut calculator = TechnicalIndicatorCalculator::default();
    for value in values {
        calculator.add_price_data(*value, *value, Decimal::ONE, *value, *value);
    }
    calculator
}

pub fn sma(values: &[Decimal], period: usize) -> Option<Decimal> {
    build_calculator(values).calculate_sma(period)
}

pub fn ema(values: &[Decimal], period: usize) -> Option<Decimal> {
    let mut calc = build_calculator(values);
    calc.calculate_ema_with_period(period)
}

pub fn wma(values: &[Decimal], period: usize) -> Option<Decimal> {
    build_calculator(values).calculate_wma(period)
}

pub fn rsi(values: &[Decimal], period: usize) -> Option<Decimal> {
    let mut calculator = build_calculator(values);
    calculator.calculate_rsi(period)
}

pub fn bbands(values: &[Decimal], period: usize, std_dev: f64) -> Option<Bands> {
    let calculator = build_calculator(values);
    let (upper, lower, middle) = calculator.calculate_bollinger_bands(period, std_dev)?;
    Some(Bands {
        upper,
        middle,
        lower,
    })
}

pub fn hurst(values: &[Decimal], period: usize) -> Option<Decimal> {
    build_calculator(values).calculate_hurst_exponent(period)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn talib_compat_exposes_common_indicators() {
        let series: Vec<Decimal> = (1..=64).map(Decimal::from).collect();
        assert!(sma(&series, 10).is_some());
        assert!(ema(&series, 10).is_some());
        assert!(wma(&series, 10).is_some());
        assert!(rsi(&series, 14).is_some());
        assert!(bbands(&series, 20, 2.0).is_some());
        assert!(hurst(&series, 32).is_some());
    }
}
