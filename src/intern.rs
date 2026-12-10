//! The bidirectional in-memory id tables kept in step with SQLite's lookup tables.
//!
//! A log row carries integer ids: a user is a `u32` (one UUID never repeats a row), a material a
//! `u16` and a world a `u8`. The tables are behind one `RwLock` each: reads take the read side,
//! allocation takes the write side once per new name.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{RwLock, RwLockReadGuard, RwLockWriteGuard};

use super::store::StoreError;
use super::types::{MaterialId, UserId, WorldId};

#[derive(Debug)]
struct Table<V> {
    by_name: HashMap<String, V>,
    by_id: HashMap<V, String>,
    next: u64,
}

impl<V> Table<V>
where
    V: Copy + Eq + Hash,
{
    fn new() -> Self {
        Self {
            by_name: HashMap::new(),
            by_id: HashMap::new(),
            next: 1,
        }
    }

    fn id(&self, name: &str) -> Option<V> {
        self.by_name.get(name).copied()
    }

    fn name(&self, id: V) -> Option<&str> {
        self.by_id.get(&id).map(String::as_str)
    }

    fn insert(&mut self, id: V, name: String) {
        self.by_id.insert(id, name.clone());
        self.by_name.insert(name, id);
    }

    fn set_next(&mut self, next: u64) {
        self.next = next.max(1);
    }

    fn len(&self) -> usize {
        self.by_name.len()
    }
}

fn read<T>(lock: &RwLock<T>) -> RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn write<T>(lock: &RwLock<T>) -> RwLockWriteGuard<'_, T> {
    lock.write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn assign<V>(
    table: &RwLock<Table<V>>,
    name: &str,
    max: u64,
    kind: &'static str,
) -> Result<V, StoreError>
where
    V: Copy + Eq + Hash + TryFrom<u64>,
{
    let mut guard = write(table);
    if let Some(id) = guard.id(name) {
        return Ok(id);
    }
    let raw = guard.next;
    if raw > max {
        return Err(StoreError::InternExhausted(kind));
    }
    let id = V::try_from(raw).map_err(|_| StoreError::InternExhausted(kind))?;
    guard.next = raw + 1;
    guard.insert(id, name.to_owned());
    Ok(id)
}

/// The three lookup tables, filled from SQLite when the store opens.
#[derive(Debug)]
pub struct Interner {
    users: RwLock<Table<UserId>>,
    materials: RwLock<Table<MaterialId>>,
    worlds: RwLock<Table<WorldId>>,
}

impl Interner {
    pub fn new() -> Self {
        Self {
            users: RwLock::new(Table::new()),
            materials: RwLock::new(Table::new()),
            worlds: RwLock::new(Table::new()),
        }
    }

    pub fn user(&self, name: &str) -> Option<UserId> {
        read(&self.users).id(name)
    }

    pub fn material(&self, name: &str) -> Option<MaterialId> {
        read(&self.materials).id(name)
    }

    pub fn world(&self, name: &str) -> Option<WorldId> {
        read(&self.worlds).id(name)
    }

    pub fn user_name(&self, id: UserId) -> Option<String> {
        read(&self.users).name(id).map(str::to_owned)
    }

    pub fn material_name(&self, id: MaterialId) -> Option<String> {
        read(&self.materials).name(id).map(str::to_owned)
    }

    pub fn world_name(&self, id: WorldId) -> Option<String> {
        read(&self.worlds).name(id).map(str::to_owned)
    }

    pub fn assign_user(&self, name: &str) -> Result<UserId, StoreError> {
        assign(&self.users, name, u64::from(u32::MAX), "user")
    }

    pub fn assign_material(&self, name: &str) -> Result<MaterialId, StoreError> {
        assign(&self.materials, name, u64::from(u16::MAX), "material")
    }

    pub fn assign_world(&self, name: &str) -> Result<WorldId, StoreError> {
        assign(&self.worlds, name, u64::from(u8::MAX), "world")
    }

    pub fn insert_user(&self, id: UserId, name: String) {
        write(&self.users).insert(id, name);
    }

    pub fn insert_material(&self, id: MaterialId, name: String) {
        write(&self.materials).insert(id, name);
    }

    pub fn insert_world(&self, id: WorldId, name: String) {
        write(&self.worlds).insert(id, name);
    }

    pub fn set_user_next(&self, next: u64) {
        write(&self.users).set_next(next);
    }

    pub fn set_material_next(&self, next: u64) {
        write(&self.materials).set_next(next);
    }

    pub fn set_world_next(&self, next: u64) {
        write(&self.worlds).set_next(next);
    }

    /// How many names each table holds.
    pub fn len(&self) -> (usize, usize, usize) {
        (
            read(&self.users).len(),
            read(&self.materials).len(),
            read(&self.worlds).len(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.len() == (0, 0, 0)
    }
}

impl Default for Interner {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_assigned_name_keeps_its_id_and_resolves_back() {
        let interner = Interner::new();
        let id = interner.assign_user("Alice").unwrap();
        assert_eq!(id, 1);
        assert_eq!(interner.user("Alice"), Some(1));
        assert_eq!(interner.user_name(id).as_deref(), Some("Alice"));
        assert_eq!(interner.assign_user("Alice").unwrap(), 1);
        assert_eq!(interner.len().0, 1);
    }

    #[test]
    fn the_three_tables_allocate_independently() {
        let interner = Interner::new();
        assert_eq!(interner.assign_user("x").unwrap(), 1);
        assert_eq!(interner.assign_material("minecraft:stone").unwrap(), 1);
        assert_eq!(interner.assign_world("minecraft:overworld").unwrap(), 1);
        assert_eq!(
            interner.len(),
            (1, 1, 1),
            "one name in each table, not one shared counter"
        );
    }

    #[test]
    fn a_table_full_refuses_a_new_name_instead_of_wrapping() {
        let interner = Interner::new();
        interner.set_world_next(u64::from(u8::MAX) + 1);
        assert!(matches!(
            interner.assign_world("minecraft:the_end"),
            Err(StoreError::InternExhausted("world"))
        ));
    }

    #[test]
    fn loading_rows_restarts_allocation_after_the_highest_id() {
        let interner = Interner::new();
        interner.insert_user(1, "Alice".to_owned());
        interner.insert_user(7, "Bob".to_owned());
        interner.set_user_next(8);
        assert_eq!(interner.assign_user("Carol").unwrap(), 8);
    }
}
