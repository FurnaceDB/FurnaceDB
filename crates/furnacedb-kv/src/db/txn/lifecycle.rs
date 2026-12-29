//! Transaction lifecycle registry and pending-unique facade.

use std::sync::Arc;

use crate::errors::Result;
use crate::keys::SequenceNum;
use crate::options::Snapshot;

use super::super::DB;

impl DB {
    // -- transaction lifecycle ---------------------------------------------

    /// Atomically pin the current snapshot, allocate a transaction id and
    /// register the transaction as active under one DB lock.
    ///
    /// Splitting these steps lets a concurrent commit apply and prune
    /// `recent_writes` in between: a transaction could then hold a stale
    /// snapshot without being counted by pruning and miss conflicts. All new
    /// transactions go through this entry point.
    pub fn begin_transaction(&self) -> Result<(Snapshot, u64, SequenceNum)> {
        let db = self.clone();
        self.run(move |g| {
            g.check_open()?;
            let seq = g.last_seq;
            let id = g.txns.next_id();
            g.txns.register(id, seq);
            g.snapshots.push(seq);
            let db2 = db.clone();
            let hook: Arc<dyn Fn(SequenceNum) + Send + Sync> = Arc::new(move |s| {
                db2.release_snapshot_seq(s);
            });
            Ok((Snapshot::with_release(seq, hook), id, seq))
        })
    }

    /// 分配新的唯一事务 id。
    pub fn next_txn_id(&self) -> u64 {
        self.run_plain(|g| {
            if g.closed {
                return 0;
            }
            g.txns.next_id()
        })
    }

    /// 登记活跃事务用于 first-committer-wins 跟踪。
    pub fn register_txn(&self, id: u64, begin_seq: SequenceNum) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.txns.register(id, begin_seq);
            Ok(())
        })
    }

    /// 移除事务，释放其行锁与 pending unique 登记并裁剪冲突索引。
    pub fn unregister_txn(&self, id: u64) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            let last_seq = g.last_seq;
            g.txns.unregister(id, last_seq);
        });
        self.lock_cv.notify_all();
    }
    // -- unique-index claims ------------------------------------------------

    /// 在相同唯一前缀被其他活跃事务占用时返回 `Error::LockConflict`。
    pub fn check_unique_pending(&self, prefix: &[u8], me: u64) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.txns.check_unique_pending(prefix, me)
        })
    }

    /// 为 owner 占用唯一前缀；重复占用保留最早 cursor。
    pub fn claim_unique(&self, prefix: &[u8], owner: u64, cursor: usize) -> Result<()> {
        self.run(|g| {
            g.check_open()?;
            g.txns.claim_unique(prefix, owner, cursor)
        })
    }

    /// 丢弃 owner 在 cursor 及之后登记的前缀（savepoint 回滚）。
    pub fn truncate_unique_pending(&self, owner: u64, cursor: usize) {
        self.run_plain(|g| {
            if g.closed {
                return;
            }
            g.txns.truncate_unique_pending(owner, cursor);
        });
    }
}
