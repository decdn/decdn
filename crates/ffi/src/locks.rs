//! What one download uses at a time: a key that pays, and a place on disk.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::task::{Context, Poll, Waker};

use tokio::sync::{Mutex as AsyncMutex, OwnedMutexGuard};

/// Holds its thing until dropped.
pub(crate) type Guard = OwnedMutexGuard<()>;

/// One lock for each thing in use.
#[derive(Debug)]
pub(crate) struct Locks<T>(Mutex<HashMap<T, Weak<AsyncMutex<()>>>>);

impl<T> Default for Locks<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T: Eq + Hash> Locks<T> {
    /// A hold on `thing`, once every one before it has dropped. The order is
    /// that of the calls.
    pub(crate) fn hold(&self, thing: T) -> impl Future<Output = Guard> + use<T> {
        let mut wait = Box::pin(self.of(thing).lock_owned());
        // A wait takes its place in the queue when it is first polled.
        let first = wait.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        async move {
            match first {
                Poll::Ready(guard) => guard,
                Poll::Pending => wait.await,
            }
        }
    }

    /// A hold on `thing`, unless another has it or waits for it.
    pub(crate) fn try_hold(&self, thing: T) -> Option<Guard> {
        self.of(thing).try_lock_owned().ok()
    }

    fn of(&self, thing: T) -> Arc<AsyncMutex<()>> {
        let mut locks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(lock) = locks.get(&thing).and_then(Weak::upgrade) {
            return lock;
        }
        locks.retain(|_, lock| lock.strong_count() > 0);
        let lock = Arc::default();
        locks.insert(thing, Arc::downgrade(&lock));
        lock
    }
}
