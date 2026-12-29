//! SQL verb: query rendering, script fallback and value formatting.

use std::io::Write;

use furnacedb_sql::{self as sql, SQL};

use crate::format::{format_g, write_str};
use crate::session::DbSession;
use crate::CliError;

pub(crate) fn run(dir: &str, statement: &str, out: &mut dyn Write) -> Result<(), CliError> {
    let session = DbSession::open(dir)?;
    let mut sqldb = SQL::new(session.db().clone());
    let rs = match sqldb.query(statement) {
        Ok(rs) => rs,
        Err(e) => {
            if is_query_fallback_error(&e) {
                let cnt = sqldb.exec_script(statement)?;
                drop(sqldb);
                session.finish()?;
                return write_str(out, &format!("ok: {cnt}\n"));
            }
            return Err(CliError::Sql(e));
        }
    };
    let text = render_result(&rs)?;
    drop(sqldb);
    session.finish()?;
    out.write_all(&text)?;
    Ok(())
}

fn render_result(rs: &sql::ResultSet) -> Result<Vec<u8>, CliError> {
    let mut text = Vec::new();
    for (i, c) in rs.cols.iter().enumerate() {
        if i > 0 {
            text.push(b'|');
        }
        text.extend_from_slice(c.name.as_bytes());
    }
    text.push(b'\n');
    for row in &rs.rows {
        for (i, v) in row.iter().enumerate() {
            if i > 0 {
                text.push(b'|');
            }
            match v {
                sql::Value::Null => text.extend_from_slice(b"NULL"),
                sql::Value::Integer(x) => text.extend_from_slice(x.to_string().as_bytes()),
                sql::Value::Real(x) => text.extend_from_slice(format_g(*x).as_bytes()),
                sql::Value::Text(b) => text.extend_from_slice(b),
                sql::Value::Blob(b) => {
                    for byte in b {
                        write!(text, "{byte:02X}").expect("write to Vec cannot fail");
                    }
                }
                sql::Value::Vec(b) => {
                    text.extend_from_slice(sql::render_vec(b)?.as_bytes());
                }
            }
        }
        text.push(b'\n');
    }
    Ok(text)
}

fn is_query_fallback_error(e: &sql::Error) -> bool {
    matches!(e, sql::Error::NotAQuery) || e.is_bad_sql()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn query_fallback_classification() {
        assert!(is_query_fallback_error(&sql::Error::NotAQuery));
        assert!(is_query_fallback_error(&sql::Error::Parse("bad".into())));
        assert!(!is_query_fallback_error(&sql::Error::TableNotFound));
    }
}
