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
