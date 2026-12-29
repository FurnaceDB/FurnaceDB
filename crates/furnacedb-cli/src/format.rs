//! Output helpers shared by CLI commands.

use std::io::Write;

use crate::CliError;

pub(crate) fn write_str(out: &mut dyn Write, s: &str) -> Result<(), CliError> {
    out.write_all(s.as_bytes())?;
    Ok(())
}

/// Format a float like Go's `fmt %g` (shortest round-trip, exponent outside
/// `[1e-4, 1e6)`), matching the reference CLI output.
pub(crate) fn format_g(v: f64) -> String {
    if v == 0.0 {
        return "0".to_string();
    }
    if v.is_nan() {
        return "NaN".to_string();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf" } else { "-Inf" }.to_string();
    }
    // Match Go's fmt %g thresholds and exponent spelling (e.g. "1e+06",
    // "1e-05"); Rust's Display for f64 already yields the shortest round-trip
    // decimal in the non-exponential range.
    let abs = v.abs();
    if abs != 0.0 && (abs < 1e-4 || abs >= 1e6) {
        let raw = format!("{v:e}");
        if let Some((mant, exp_s)) = raw.split_once('e') {
            if let Ok(exp) = exp_s.parse::<i32>() {
                return format!(
                    "{}e{}{:02}",
                    mant,
                    if exp >= 0 { '+' } else { '-' },
                    exp.unsigned_abs()
                );
            }
        }
        raw
    } else {
        format!("{v}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_g_common_values() {
        assert_eq!(format_g(0.0), "0");
        assert_eq!(format_g(1.0), "1");
        assert_eq!(format_g(9.5), "9.5");
        assert_eq!(format_g(-2.25), "-2.25");
        assert_eq!(format_g(0.0001), "0.0001");
        assert_eq!(format_g(0.00001), "1e-05");
        assert_eq!(format_g(999_999.0), "999999");
        assert_eq!(format_g(1_000_000.0), "1e+06");
        assert_eq!(format_g(1e20), "1e+20");
        assert!(format_g(f64::NAN).contains("NaN"));
    }
}
