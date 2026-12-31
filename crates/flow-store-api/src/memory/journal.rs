//! Rollback without copying: the tables of the memory store that grow with
//! the work it holds record, while a transaction writes, the prior value of
//! every key they change, so dropping the transaction restores exactly
//! those keys. A copy of such a table per write transaction would make the
//! store's cost per command grow with every row it already holds.

use std::collections::BTreeMap;
use std::ops::Deref;

/// A `BTreeMap` that journals its changes while [`Table::begin`] is in
/// force. Reads go through `Deref`; every change goes through a method here.
/// A clone is a copy of the rows without the journal.
pub(super) struct Table<K, V> {
    rows: BTreeMap<K, V>,
    /// `(key, prior value)` per change, oldest first, while journaling.
    undo: Option<Vec<(K, Option<V>)>>,
}

impl<K, V> Default for Table<K, V> {
    fn default() -> Self {
        Self {
            rows: BTreeMap::new(),
            undo: None,
        }
    }
}

impl<K: Clone, V: Clone> Clone for Table<K, V> {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            undo: None,
        }
    }
}

impl<K, V> Deref for Table<K, V> {
    type Target = BTreeMap<K, V>;

    fn deref(&self) -> &BTreeMap<K, V> {
        &self.rows
    }
}

impl<K: Ord + Clone, V: Clone> Table<K, V> {
    fn note(&mut self, key: &K, prior: Option<V>) {
        if let Some(undo) = &mut self.undo {
            undo.push((key.clone(), prior));
        }
    }

    pub(super) fn insert(&mut self, key: K, value: V) -> Option<V> {
        let prior = self.rows.insert(key.clone(), value);
        self.note(&key, prior.clone());
        prior
    }

    pub(super) fn remove(&mut self, key: &K) -> Option<V> {
        let prior = self.rows.remove(key);
        if prior.is_some() {
            self.note(key, prior.clone());
        }
        prior
    }

    pub(super) fn get_mut(&mut self, key: &K) -> Option<&mut V> {
        let prior = self.rows.get(key).cloned();
        if prior.is_some() {
            self.note(key, prior);
        }
        self.rows.get_mut(key)
    }

    /// Removes the rows `keep` rejects.
    pub(super) fn retain(&mut self, mut keep: impl FnMut(&K, &V) -> bool) {
        let gone: Vec<K> = self
            .rows
            .iter()
            .filter(|(key, value)| !keep(key, value))
            .map(|(key, _)| key.clone())
            .collect();
        for key in gone {
            self.remove(&key);
        }
    }

    /// Start journaling, forgetting any earlier journal.
    pub(super) fn begin(&mut self) {
        self.undo = Some(Vec::new());
    }

    /// Undo every journaled change, newest first, and stop journaling.
    pub(super) fn rollback(&mut self) {
        for (key, prior) in self.undo.take().into_iter().flatten().rev() {
            match prior {
                Some(value) => self.rows.insert(key, value),
                None => self.rows.remove(&key),
            };
        }
    }

    /// Keep every change and stop journaling.
    pub(super) fn commit(&mut self) {
        self.undo = None;
    }
}

impl<K: Ord + Clone> Table<K, ()> {
    /// Set semantics: whether `key` was absent.
    pub(super) fn insert_key(&mut self, key: K) -> bool {
        self.insert(key, ()).is_none()
    }
}

/// An append-mostly `Vec` that journals its changes like [`Table`].
pub(super) struct Log<T> {
    rows: Vec<T>,
    undo: Option<Vec<LogUndo<T>>>,
}

enum LogUndo<T> {
    Pushed,
    Replaced(Vec<T>),
}

impl<T> Default for Log<T> {
    fn default() -> Self {
        Self {
            rows: Vec::new(),
            undo: None,
        }
    }
}

impl<T: Clone> Clone for Log<T> {
    fn clone(&self) -> Self {
        Self {
            rows: self.rows.clone(),
            undo: None,
        }
    }
}

impl<T> Deref for Log<T> {
    type Target = Vec<T>;

    fn deref(&self) -> &Vec<T> {
        &self.rows
    }
}

impl<T> Log<T> {
    pub(super) fn push(&mut self, row: T) {
        self.rows.push(row);
        if let Some(undo) = &mut self.undo {
            undo.push(LogUndo::Pushed);
        }
    }

    /// Replace every row; the old rows are kept for a rollback.
    pub(super) fn replace(&mut self, rows: Vec<T>) {
        let old = std::mem::replace(&mut self.rows, rows);
        if let Some(undo) = &mut self.undo {
            undo.push(LogUndo::Replaced(old));
        }
    }

    pub(super) fn begin(&mut self) {
        self.undo = Some(Vec::new());
    }

    pub(super) fn rollback(&mut self) {
        for change in self.undo.take().into_iter().flatten().rev() {
            match change {
                LogUndo::Pushed => {
                    self.rows.pop();
                }
                LogUndo::Replaced(old) => self.rows = old,
            }
        }
    }

    pub(super) fn commit(&mut self) {
        self.undo = None;
    }
}

/// A map rows can be removed from, journaled or not.
pub(super) trait Rows<K, V> {
    fn rows(&self) -> &BTreeMap<K, V>;
    fn remove_row(&mut self, key: &K) -> Option<V>;
}

impl<K: Ord, V> Rows<K, V> for BTreeMap<K, V> {
    fn rows(&self) -> &BTreeMap<K, V> {
        self
    }

    fn remove_row(&mut self, key: &K) -> Option<V> {
        self.remove(key)
    }
}

impl<K: Ord + Clone, V: Clone> Rows<K, V> for Table<K, V> {
    fn rows(&self) -> &BTreeMap<K, V> {
        &self.rows
    }

    fn remove_row(&mut self, key: &K) -> Option<V> {
        self.remove(key)
    }
}
