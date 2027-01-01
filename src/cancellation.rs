//! Cancellation tokens.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Weak};
use std::task::{Context, Poll, Waker};

use crate::primitives::Mutex;
use crate::sync::{lock, wake_all};

/// A token that tasks watch to know when to stop. Clones share it; a child is cancelled with its parent, not the other way round.
#[derive(Clone)]
pub struct CancellationToken(Arc<Node>);

struct Node {
    state: Mutex<State>,
    /// Keeps the chain to the root in place while only a descendant is left.
    parent: Option<Arc<Node>>,
}

impl Drop for Node {
    fn drop(&mut self) {
        // One after the other. Left to the fields, a long line of tokens that each are the last owner of their parent is dropped one inside
        // the other, and uses up the stack.
        let mut next = self.parent.take();
        while let Some(node) = next {
            next = Arc::into_inner(node).and_then(|mut node| node.parent.take());
        }
    }
}

#[derive(Default)]
struct State {
    cancelled: bool,
    next_waiter: u64,
    waiters: HashMap<u64, Waker>,
    children: Vec<Weak<Node>>,
}

impl CancellationToken {
    /// A token that is not cancelled.
    pub fn new() -> Self {
        Self::with(State::default(), None)
    }

    fn with(state: State, parent: Option<Arc<Node>>) -> Self {
        Self(Arc::new(Node { state: Mutex::new(state), parent }))
    }

    /// Cancels this token, its clones and its children.
    pub fn cancel(&self) {
        let mut left = vec![self.0.clone()];
        while let Some(node) = left.pop() {
            let mut state = lock(&node.state);
            if state.cancelled {
                continue;
            }
            state.cancelled = true;
            let waiters = std::mem::take(&mut state.waiters);
            left.extend(std::mem::take(&mut state.children).iter().filter_map(Weak::upgrade));
            drop(state);
            wake_all(waiters.into_values());
        }
    }

    /// Whether the token was cancelled.
    pub fn is_cancelled(&self) -> bool {
        lock(&self.0.state).cancelled
    }

    /// Completes once the token is cancelled.
    pub fn cancelled(&self) -> Cancelled {
        Cancelled { token: self.clone(), waiter: None }
    }

    /// A token that is cancelled with this one.
    pub fn child_token(&self) -> Self {
        let mut state = lock(&self.0.state);
        let child = Self::with(State { cancelled: state.cancelled, ..State::default() }, Some(self.0.clone()));
        if !state.cancelled {
            // Forgets the children that are gone whenever the list would grow, so it stays in proportion to the living ones.
            if state.children.len() == state.children.capacity() {
                state.children.retain(|child| child.strong_count() > 0);
            }
            state.children.push(Arc::downgrade(&child.0));
        }
        child
    }
}

impl Default for CancellationToken {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for CancellationToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancellationToken").field("cancelled", &self.is_cancelled()).finish()
    }
}

/// Completes once its token is cancelled. From [`CancellationToken::cancelled`].
#[must_use = "futures do nothing unless polled"]
#[derive(Debug)]
pub struct Cancelled {
    token: CancellationToken,
    /// The key of this future's waker in the token.
    waiter: Option<u64>,
}

impl Future for Cancelled {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let token = self.token.clone();
        // Before the lock: a waker's `clone` is the caller's code (`src/sync.rs`).
        let waker = cx.waker().clone();
        let mut state = lock(&token.0.state);
        if state.cancelled {
            return Poll::Ready(());
        }
        let key = *self.waiter.get_or_insert_with(|| {
            state.next_waiter += 1;
            state.next_waiter
        });
        let old = state.waiters.insert(key, waker);
        drop(state);
        drop(old);
        Poll::Pending
    }
}

impl Drop for Cancelled {
    fn drop(&mut self) {
        if let Some(key) = self.waiter {
            let waker = lock(&self.token.0.state).waiters.remove(&key);
            drop(waker);
        }
    }
}

#[cfg(test)]
impl CancellationToken {
    /// How many children the token remembers.
    pub(crate) fn children(&self) -> usize {
        lock(&self.0.state).children.len()
    }
}
