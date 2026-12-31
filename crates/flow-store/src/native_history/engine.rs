//! History export of an execution-engine (v2) deployment: the outbox is the
//! v2 `event_outbox`, read and reserved through the shared reader
//! (`flow_store_api::read`), so SQLite and PostgreSQL run the same queries.
//! The batch, manifest and Parquet contract is the one of this module.

use super::{DurableBatch, HistoryOutbox};
use flow_model::native_history::OutcomeBatch;
use flow_store_api::read::{self, Sessions};
use flow_store_api::{Intent, StoreError};
use std::cell::RefCell;

/// [`HistoryOutbox`] over one v2 store connection.
pub struct EngineOutbox<'a, S: Sessions + ?Sized> {
    store: RefCell<&'a mut S>,
    /// Flows whose runs' outcomes are never reserved.
    excluded: Vec<String>,
}

impl<'a, S: Sessions + ?Sized> EngineOutbox<'a, S> {
    pub fn new(store: &'a mut S) -> Self {
        Self {
            store: RefCell::new(store),
            excluded: Vec::new(),
        }
    }

    /// Reserve no outcome of a run of the `excluded` flows (those whose
    /// `generate.history.export: false` override leaves them out).
    pub fn excluding(mut self, excluded: Vec<String>) -> Self {
        self.excluded = excluded;
        self
    }
}

impl<S: Sessions + ?Sized> HistoryOutbox for EngineOutbox<'_, S> {
    type Error = StoreError;

    fn reserve_history(&mut self, limit: u32) -> Result<Option<OutcomeBatch>, StoreError> {
        let excluded = &self.excluded;
        read::session(*self.store.get_mut(), Intent::Write, |session| {
            read::reserve_history(session, limit, excluded)
        })
    }

    fn history_batch(&self, id: &str) -> Result<Option<OutcomeBatch>, StoreError> {
        let mut store = self.store.borrow_mut();
        read::session(*store, Intent::Read, |session| {
            read::history_batch(session, id)
        })
    }

    fn acknowledge_history(&mut self, durable: &DurableBatch) -> Result<(), StoreError> {
        read::session(*self.store.get_mut(), Intent::Write, |session| {
            read::acknowledge_history(session, durable.batch())
        })
    }
}
