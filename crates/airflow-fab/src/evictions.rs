//! Users the Python api-server behind the front door must drop from FAB's cache
//! (`FabAuthManager.evict_cached_user`): the writes made here on which 3.4.1 evicts, which are the
//! user update and delete of the API and the login statistics. Role permission changes do not
//! evict there either. The front door delivers them before it proxies the next request.

use std::collections::BTreeMap;
use std::sync::Mutex;

#[derive(Default)]
pub struct Evictions(Mutex<Pending>);

#[derive(Default)]
struct Pending {
    sequence: u64,
    /// User id to the sequence of its last change and whether it must be delivered.
    users: BTreeMap<i32, (u64, bool)>,
}

/// What the writes of this process queue.
pub static PENDING: Evictions = Evictions(Mutex::new(Pending {
    sequence: 0,
    users: BTreeMap::new(),
}));

/// A pending user: id, sequence, required.
pub type Entry = (i32, u64, bool);

impl Evictions {
    fn lock(&self) -> std::sync::MutexGuard<'_, Pending> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `required`: a stale copy would keep access the change took away. A login only refreshes,
    /// so it may be dropped.
    pub fn add(&self, user: i32, required: bool) {
        let mut pending = self.lock();
        pending.sequence += 1;
        let sequence = pending.sequence;
        let entry = pending.users.entry(user).or_insert((sequence, required));
        *entry = (sequence, entry.1 || required);
    }

    pub fn is_empty(&self) -> bool {
        self.lock().users.is_empty()
    }

    pub fn snapshot(&self) -> Vec<Entry> {
        self.lock()
            .users
            .iter()
            .map(|(user, (sequence, required))| (*user, *sequence, *required))
            .collect()
    }

    /// Removes the entries, keeping a user that changed again after the snapshot.
    pub fn remove(&self, entries: impl IntoIterator<Item = Entry>) {
        let mut pending = self.lock();
        for (user, sequence, _) in entries {
            if pending
                .users
                .get(&user)
                .is_some_and(|entry| entry.0 == sequence)
            {
                pending.users.remove(&user);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_change_after_the_snapshot_stays_pending_and_required_sticks() {
        let evictions = Evictions::default();
        evictions.add(1, true);
        evictions.add(2, false);
        let sent = evictions.snapshot();
        evictions.add(1, false);
        evictions.remove(sent);
        assert!(matches!(evictions.snapshot()[..], [(1, _, true)]));
    }
}
