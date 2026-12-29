//! Lock-clause parser methods (`FOR UPDATE/SHARE`, `LOCK TABLE`).

use super::*;

impl Parser<'_> {
    pub(super) fn parse_lock_wait(&mut self) -> Result<SelectLockWait> {
        if self.eat_word("nowait") {
            Ok(SelectLockWait::NoWait)
        } else if self.eat_word("skip") {
            if !self.eat_word("locked") {
                return Err(Error::UnexpectedToken);
            }
            Ok(SelectLockWait::SkipLocked)
        } else if self.eat_word("wait") {
            if self.eat_word("forever") {
                Ok(SelectLockWait::Forever)
            } else {
                let t = self.expect(TokenKind::Integer)?;
                let ms = t.span.parse::<u64>().map_err(|_| Error::BadLiteral)?;
                Ok(SelectLockWait::TimeoutMillis(ms))
            }
        } else {
            Ok(SelectLockWait::NoWait)
        }
    }

    pub(super) fn parse_lock_table(&mut self) -> Result<Stmt> {
        self.next(); // LOCK
        if !self.eat(TokenKind::KwTable) {
            return Err(Error::UnexpectedToken);
        }
        let table = self.parse_ident()?;
        self.eat(TokenKind::KwIn);
        let mode = if self.eat_word("share") {
            TableLockMode::Share
        } else if self.eat_word("exclusive") {
            TableLockMode::Exclusive
        } else {
            return Err(Error::UnexpectedToken);
        };
        if !self.eat_word("mode") {
            return Err(Error::UnexpectedToken);
        }
        let wait = self.parse_lock_wait()?;
        Ok(Stmt::LockTable(LockTable { table, mode, wait }))
    }
}
