//! Logical sessions and the multi-document transaction each one may have in progress.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bson::{Bson, Document};
use localmongo_engine::{Engine, MongoError, Result, Transaction, codes};
use parking_lot::Mutex;

/// MongoDB's default `transactionLifetimeLimitSeconds`.
pub const TRANSACTION_LIFETIME: Duration = Duration::from_secs(60);
const SESSION_IDLE_LIMIT: Duration = Duration::from_secs(30 * 60);

enum TxnState {
    None,
    Active(Arc<Transaction>),
    Committed,
    Aborted,
}

struct Session {
    txn_number: i64,
    state: TxnState,
    last_used: Instant,
}

/// The transaction fields of a command: `lsid`, `txnNumber`, `autocommit`, `startTransaction`.
pub(crate) struct TxnFields {
    pub lsid: Vec<u8>,
    pub txn_number: i64,
    pub start: bool,
}

impl TxnFields {
    /// `Some` when the command belongs to a multi-document transaction (`autocommit: false`).
    pub fn parse(cmd: &Document) -> Result<Option<TxnFields>> {
        if !matches!(cmd.get("autocommit"), Some(Bson::Boolean(false))) {
            return Ok(None);
        }
        let lsid = match cmd.get("lsid") {
            Some(Bson::Document(d)) => match d.get("id") {
                Some(Bson::Binary(b)) => b.bytes.clone(),
                _ => return Err(MongoError::failed_to_parse("lsid.id must be a UUID")),
            },
            _ => return Err(MongoError::new(codes::ILLEGAL_OPERATION, "a transaction needs a session (lsid)")),
        };
        let txn_number = match cmd.get("txnNumber") {
            Some(Bson::Int64(n)) => *n,
            Some(Bson::Int32(n)) => *n as i64,
            _ => return Err(MongoError::failed_to_parse("a transaction needs a txnNumber")),
        };
        let start = matches!(cmd.get("startTransaction"), Some(Bson::Boolean(true)));
        Ok(Some(TxnFields { lsid, txn_number, start }))
    }
}

fn transient(e: MongoError) -> MongoError {
    e.with_label("TransientTransactionError")
}

fn no_such_transaction(msg: String) -> MongoError {
    transient(MongoError::new(codes::NO_SUCH_TRANSACTION, msg))
}

#[derive(Default)]
pub(crate) struct Sessions {
    map: Mutex<HashMap<Vec<u8>, Session>>,
}

impl Sessions {
    /// The transaction a command runs in: starts it (`startTransaction: true`) or continues it.
    pub fn join(&self, engine: &Arc<Engine>, f: &TxnFields) -> Result<Arc<Transaction>> {
        let mut map = self.map.lock();
        let s = map.entry(f.lsid.clone()).or_insert(Session {
            txn_number: -1,
            state: TxnState::None,
            last_used: Instant::now(),
        });
        s.last_used = Instant::now();
        if f.start {
            if f.txn_number < s.txn_number {
                return Err(MongoError::new(
                    codes::TRANSACTION_TOO_OLD,
                    format!(
                        "Cannot start transaction {} on session because a newer transaction {} has already started.",
                        f.txn_number, s.txn_number
                    ),
                ));
            }
            if f.txn_number == s.txn_number && !matches!(s.state, TxnState::None) {
                return Err(MongoError::new(
                    codes::ILLEGAL_OPERATION,
                    format!("Transaction {} was already started on this session.", f.txn_number),
                ));
            }
            let tx = Arc::new(engine.begin_transaction());
            s.txn_number = f.txn_number;
            s.state = TxnState::Active(tx.clone());
            return Ok(tx);
        }
        if f.txn_number != s.txn_number {
            return Err(no_such_transaction(format!(
                "Given transaction number {} does not match any in-progress transactions. The active transaction number is {}",
                f.txn_number, s.txn_number
            )));
        }
        match &s.state {
            TxnState::Active(tx) if tx.started.elapsed() > TRANSACTION_LIFETIME => {
                s.state = TxnState::Aborted;
                Err(no_such_transaction(format!(
                    "Transaction {} has been aborted because it exceeded transactionLifetimeLimitSeconds (60).",
                    f.txn_number
                )))
            }
            TxnState::Active(tx) => Ok(tx.clone()),
            TxnState::Committed => {
                Err(no_such_transaction(format!("Transaction {} has been committed.", f.txn_number)))
            }
            _ => Err(no_such_transaction(format!("Transaction {} has been aborted.", f.txn_number))),
        }
    }

    /// Aborts the transaction after one of its commands failed (MongoDB does the same).
    pub fn fail(&self, f: &TxnFields) {
        if let Some(s) = self.map.lock().get_mut(&f.lsid)
            && s.txn_number == f.txn_number
            && matches!(s.state, TxnState::Active(_))
        {
            s.state = TxnState::Aborted;
        }
    }

    pub fn commit(&self, f: &TxnFields) -> Result<()> {
        let tx = {
            let mut map = self.map.lock();
            let Some(s) = map.get_mut(&f.lsid) else { return Ok(()) }; // an empty transaction
            if f.txn_number > s.txn_number {
                return Ok(());
            }
            if f.txn_number < s.txn_number {
                return Err(no_such_transaction(format!(
                    "Transaction {} is no longer the active transaction.",
                    f.txn_number
                )));
            }
            s.last_used = Instant::now();
            match &s.state {
                TxnState::Committed | TxnState::None => return Ok(()), // a retried commit is fine
                TxnState::Aborted => {
                    return Err(no_such_transaction(format!("Transaction {} has been aborted.", f.txn_number)));
                }
                TxnState::Active(tx) if tx.started.elapsed() > TRANSACTION_LIFETIME => {
                    s.state = TxnState::Aborted;
                    return Err(no_such_transaction(format!(
                        "Transaction {} has been aborted because it exceeded transactionLifetimeLimitSeconds (60).",
                        f.txn_number
                    )));
                }
                TxnState::Active(tx) => tx.clone(),
            }
        };
        let result = tx.commit();
        if let Some(s) = self.map.lock().get_mut(&f.lsid)
            && s.txn_number == f.txn_number
        {
            s.state = if result.is_ok() { TxnState::Committed } else { TxnState::Aborted };
        }
        result
    }

    pub fn abort(&self, f: &TxnFields) -> Result<()> {
        let mut map = self.map.lock();
        let Some(s) = map.get_mut(&f.lsid) else { return Ok(()) };
        if f.txn_number != s.txn_number {
            return Err(no_such_transaction(format!(
                "Transaction {} is no longer the active transaction.",
                f.txn_number
            )));
        }
        s.last_used = Instant::now();
        match s.state {
            TxnState::Active(_) | TxnState::None => {
                s.state = TxnState::Aborted;
                Ok(())
            }
            TxnState::Committed => Err(MongoError::new(
                codes::TRANSACTION_COMMITTED,
                format!("Transaction {} has been committed.", f.txn_number),
            )),
            TxnState::Aborted => Err(no_such_transaction(format!("Transaction {} has been aborted.", f.txn_number))),
        }
    }

    /// `endSessions`: forget these sessions (their open transactions are aborted).
    pub fn end(&self, ids: &[Vec<u8>]) {
        let mut map = self.map.lock();
        for id in ids {
            map.remove(id);
        }
    }

    /// Drops sessions nobody used for a while and aborts transactions that outlived their limit.
    pub fn reap(&self) {
        let mut map = self.map.lock();
        map.retain(|_, s| s.last_used.elapsed() < SESSION_IDLE_LIMIT);
        for s in map.values_mut() {
            if matches!(&s.state, TxnState::Active(tx) if tx.started.elapsed() > TRANSACTION_LIFETIME) {
                s.state = TxnState::Aborted;
            }
        }
    }
}
