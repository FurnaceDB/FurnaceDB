use crate::{eval_expr, parse, Error, Expr, Literal, Scope, UnOp};

#[test]
fn parser_rejects_deeply_nested_expressions() {
    let cases = [
        format!("SELECT {}1{};", "(".repeat(300), ")".repeat(300)),
        format!("SELECT {}1;", "- ".repeat(300)),
        format!("SELECT {}1;", "NOT ".repeat(300)),
        format!("SELECT {}1{};", "abs(".repeat(300), ")".repeat(300)),
    ];
    for src in cases {
        let err = parse(&src).expect_err("deeply nested SQL must be rejected");
        assert_eq!(err, Error::NestingTooDeep);
        assert!(err.is_bad_sql());
    }
}

#[test]
fn parser_accepts_moderately_nested_expressions() {
    let src = format!("SELECT {}1{};", "(".repeat(32), ")".repeat(32));
    parse(&src).expect("moderately nested SQL should parse");
    let src = format!("SELECT {}1;", "NOT ".repeat(32));
    parse(&src).expect("moderately nested boolean expression should parse");
}

#[test]
fn evaluator_rejects_deep_programmatic_expression() {
    let mut expr = Expr::Literal(Literal::Integer(1));
    for _ in 0..200 {
        expr = Expr::Unary {
            op: UnOp::Not,
            expr: Box::new(expr),
        };
    }
    let err = eval_expr(&expr, &Scope::new()).expect_err("deep AST must be rejected");
    assert_eq!(err, Error::NestingTooDeep);
    assert!(err.is_bad_sql());
}

#[test]
fn evaluator_accepts_moderately_nested_programmatic_expression() {
    let mut expr = Expr::Literal(Literal::Integer(1));
    for _ in 0..64 {
        expr = Expr::Unary {
            op: UnOp::Not,
            expr: Box::new(expr),
        };
    }
    let value = eval_expr(&expr, &Scope::new()).expect("moderately nested AST should evaluate");
    assert_eq!(value, crate::Value::Integer(1));
}

#[test]
fn alias_substitution_rejects_exponential_expansion() {
    use super::support::open_test_sql_db;
    use crate::SQL;

    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    let mut items = vec!["1 AS a0".to_string()];
    for i in 1..25 {
        items.push(format!("a{} + a{} AS a{}", i - 1, i - 1, i));
    }
    let sql = format!("SELECT {} ORDER BY a24;", items.join(", "));
    let err = s
        .query(&sql)
        .expect_err("branching alias expansion must be rejected");
    assert_eq!(err, Error::NestingTooDeep);
}

#[test]
fn alias_substitution_rejects_deep_alias_chains() {
    use super::support::open_test_sql_db;
    use crate::SQL;

    let t = open_test_sql_db();
    let mut s = SQL::new(t.db.clone());
    let mut items = vec!["1 AS a0".to_string()];
    for i in 1..200 {
        items.push(format!("a{} AS a{}", i - 1, i));
    }
    let sql = format!("SELECT {} ORDER BY a199;", items.join(", "));
    let err = s
        .query(&sql)
        .expect_err("deep alias chain must be rejected");
    assert_eq!(err, Error::NestingTooDeep);
}
