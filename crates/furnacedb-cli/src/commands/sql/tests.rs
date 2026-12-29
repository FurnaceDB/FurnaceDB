use super::*;

#[test]
fn query_fallback_classification() {
    assert!(is_query_fallback_error(&sql::Error::NotAQuery));
    assert!(is_query_fallback_error(&sql::Error::Parse("bad".into())));
    assert!(!is_query_fallback_error(&sql::Error::TableNotFound));
}
