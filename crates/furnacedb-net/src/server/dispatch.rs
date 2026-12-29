//! Per-connection state and protocol operation dispatch (auth gate, KV, SQL).

use furnacedb_kv::DB;
use furnacedb_sql::SQL;

use super::auth::{AuthOutcome, AuthState};
use super::response::Response;
use super::scan;
use crate::config::ServerConfig;
use crate::protocol::{
    decode_put_body, decode_utf8_body, encode_result_set, encode_u64_body, Op, Status,
};
use crate::wire::Frame;

pub(super) struct ConnectionState {
    db: DB,
    sql: SQL,
    auth: AuthState,
}

impl ConnectionState {
    pub(super) fn new(db: DB, auth_required: bool) -> Self {
        let sql = SQL::new(db.clone());
        ConnectionState {
            db,
            sql,
            auth: AuthState::new(auth_required),
        }
    }

    pub(super) fn should_close(&self) -> bool {
        self.auth.should_close()
    }

    pub(super) fn handle(&mut self, frame: &Frame, config: &ServerConfig) -> Response {
        let op = match Op::from_u8(frame.code) {
            Ok(op) => op,
            Err(_) => return Response::error(Status::InvalidRequest, "unknown operation code"),
        };
        if !self.auth.is_authenticated() && !matches!(op, Op::Ping | Op::Auth) {
            return Response::error(Status::AuthRequired, "authentication required");
        }
        match op {
            Op::Ping => self.ping(&frame.body),
            Op::Auth => self.auth_request(&frame.body, config),
            Op::KvGet => self.kv_get(&frame.body),
            Op::KvPut => self.kv_put(&frame.body),
            Op::KvDelete => self.kv_delete(&frame.body),
            Op::KvScan => scan::handle(&self.db, &frame.body, config.max_frame_bytes),
            Op::SqlExec => self.sql_exec(&frame.body),
            Op::SqlQuery => self.sql_query(&frame.body, config.max_frame_bytes),
            Op::SqlScript => self.sql_script(&frame.body),
        }
    }

    fn ping(&self, body: &[u8]) -> Response {
        if body.is_empty() {
            Response::empty()
        } else {
            Response::error(Status::InvalidRequest, "ping takes no payload")
        }
    }

    fn auth_request(&mut self, body: &[u8], config: &ServerConfig) -> Response {
        match self.auth.authenticate(config.auth_token.as_deref(), body) {
            AuthOutcome::Accepted => Response::empty(),
            AuthOutcome::Rejected => Response::error(Status::AuthFailed, "authentication failed"),
        }
    }

    fn kv_get(&mut self, key: &[u8]) -> Response {
        match self.db.get(key) {
            Ok(value) => Response::ok(value),
            Err(e) => Response::from_kv_error(e),
        }
    }

    fn kv_put(&mut self, body: &[u8]) -> Response {
        let (key, value) = match decode_put_body(body) {
            Ok(pair) => pair,
            Err(_) => return Response::error(Status::InvalidRequest, "invalid put payload"),
        };
        match self.db.set(&key, &value) {
            Ok(()) => Response::empty(),
            Err(e) => Response::from_kv_error(e),
        }
    }

    fn kv_delete(&mut self, key: &[u8]) -> Response {
        match self.db.delete(key) {
            Ok(()) => Response::empty(),
            Err(e) => Response::from_kv_error(e),
        }
    }

    fn sql_exec(&mut self, body: &[u8]) -> Response {
        let sql = match decode_sql(body) {
            Ok(sql) => sql,
            Err(resp) => return resp,
        };
        match self.sql.exec(&sql) {
            Ok(count) => Response::ok(encode_u64_body(count)),
            Err(e) => Response::error(Status::Sql, &e.to_string()),
        }
    }

    fn sql_script(&mut self, body: &[u8]) -> Response {
        let sql = match decode_sql(body) {
            Ok(sql) => sql,
            Err(resp) => return resp,
        };
        match self.sql.exec_script(&sql) {
            Ok(count) => Response::ok(encode_u64_body(count)),
            Err(e) => Response::error(Status::Sql, &e.to_string()),
        }
    }

    fn sql_query(&mut self, body: &[u8], max_frame_bytes: usize) -> Response {
        let sql = match decode_sql(body) {
            Ok(sql) => sql,
            Err(resp) => return resp,
        };
        match self.sql.query(&sql) {
            Ok(result_set) => Response::from_encode_result(
                encode_result_set(&result_set, max_frame_bytes),
                "query result exceeds max frame bytes",
                "failed to encode query result",
            ),
            Err(e) => Response::error(Status::Sql, &e.to_string()),
        }
    }
}

fn decode_sql(body: &[u8]) -> Result<String, Response> {
    decode_utf8_body(body)
        .map_err(|_| Response::error(Status::InvalidRequest, "invalid SQL payload"))
}
