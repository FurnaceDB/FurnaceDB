//! Operation and response-status enums and their wire mappings.

use crate::error::{Error, Result, ServerErrorKind};

/// Request operation code carried in a request frame header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Op {
    Ping = 0,
    Auth = 1,
    KvGet = 2,
    KvPut = 3,
    KvDelete = 4,
    KvScan = 5,
    SqlExec = 6,
    SqlQuery = 7,
    SqlScript = 8,
}

impl Op {
    pub(crate) fn from_u8(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Op::Ping),
            1 => Ok(Op::Auth),
            2 => Ok(Op::KvGet),
            3 => Ok(Op::KvPut),
            4 => Ok(Op::KvDelete),
            5 => Ok(Op::KvScan),
            6 => Ok(Op::SqlExec),
            7 => Ok(Op::SqlQuery),
            8 => Ok(Op::SqlScript),
            _ => Err(Error::Protocol(format!("unknown operation code {value}"))),
        }
    }

    pub(crate) fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Response status code carried in a response frame header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Status {
    Ok = 0,
    NotFound = 1,
    InvalidRequest = 2,
    Sql = 3,
    Kv = 4,
    AuthRequired = 5,
    AuthFailed = 6,
    TooLarge = 7,
    Unsupported = 8,
    Internal = 9,
}

impl Status {
    pub(crate) fn from_u8(value: u8) -> Result<Self> {
        match value {
            0 => Ok(Status::Ok),
            1 => Ok(Status::NotFound),
            2 => Ok(Status::InvalidRequest),
            3 => Ok(Status::Sql),
            4 => Ok(Status::Kv),
            5 => Ok(Status::AuthRequired),
            6 => Ok(Status::AuthFailed),
            7 => Ok(Status::TooLarge),
            8 => Ok(Status::Unsupported),
            9 => Ok(Status::Internal),
            _ => Err(Error::Protocol(format!("unknown status code {value}"))),
        }
    }

    pub(crate) fn as_u8(self) -> u8 {
        self as u8
    }

    pub(crate) fn kind(self) -> Option<ServerErrorKind> {
        match self {
            Status::Ok => None,
            Status::NotFound => Some(ServerErrorKind::NotFound),
            Status::InvalidRequest => Some(ServerErrorKind::InvalidRequest),
            Status::Sql => Some(ServerErrorKind::Sql),
            Status::Kv => Some(ServerErrorKind::Kv),
            Status::AuthRequired => Some(ServerErrorKind::AuthRequired),
            Status::AuthFailed => Some(ServerErrorKind::AuthFailed),
            Status::TooLarge => Some(ServerErrorKind::TooLarge),
            Status::Unsupported => Some(ServerErrorKind::Unsupported),
            Status::Internal => Some(ServerErrorKind::Internal),
        }
    }
}
