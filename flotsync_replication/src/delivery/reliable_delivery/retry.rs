//! Retry scheduling for the reliable-delivery component.

#[allow(
    clippy::wildcard_imports,
    reason = "The private delivery helper shares its parent's local implementation vocabulary."
)]
use super::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(super) enum RetryKey {
    /// A plaintext submission that has not yet passed security admission and
    /// therefore has no stored encrypted envelope.
    Unpersisted(MessageId),
    /// A persisted outbound envelope waiting for retry or semantic ack timeout.
    Sender(MessageId),
    /// A sender row whose removal failed and must be retried without making the
    /// corresponding message transport-eligible again.
    SenderRemoval(MessageId),
    /// A receiver-generated semantic acknowledgement waiting for a route retry.
    InboundAck(MessageId),
    /// A completed message ID whose in-memory reservation must expire.
    ReservationExpiry(MessageId),
}

/// Monotonic scheduler shared by unpersisted admission, persisted sender,
/// stored-row cleanup, recipient-ack retries, and message ID reservation expiry.
///
/// This keeps per-message due times but only schedules one Kompact timer for the
/// earliest retry or expiry, which scales better than holding one timer per
/// outstanding reliable-delivery work item.
#[derive(Debug)]
pub(super) struct RetryQueue {
    /// Authoritative deadline for each key, including the outcome for reservation expiry.
    due_by_key: HashMap<RetryKey, Deadline>,
    /// Earliest-first candidates; rescheduling may leave stale entries that
    /// queue operations discard by comparing them with `due_by_key`.
    due_heap: BinaryHeap<Reverse<(Instant, RetryKey)>>,
}

impl RetryQueue {
    pub(super) fn new() -> Self {
        Self {
            due_by_key: HashMap::new(),
            due_heap: BinaryHeap::new(),
        }
    }

    /// Schedules a delivery retry or timeout. Reservation expiry must use `reserve`.
    pub(super) fn schedule(&mut self, key: RetryKey, due_at: Instant) {
        assert!(
            !matches!(key, RetryKey::ReservationExpiry(_)),
            "use reserve to schedule an ID reservation"
        );
        self.insert(
            key,
            Deadline {
                due_at,
                terminal_outcome: None,
            },
        );
    }

    /// Reserves a completed message ID and remembers its outcome until expiry.
    pub(super) fn reserve(&mut self, id: MessageId, outcome: TerminalOutcome, due_at: Instant) {
        self.insert(
            RetryKey::ReservationExpiry(id),
            Deadline {
                due_at,
                terminal_outcome: Some(outcome),
            },
        );
    }

    /// Returns the completed outcome and deadline, or `None` if no reservation remains.
    pub(super) fn reservation_status(
        &self,
        id: MessageId,
        now: Instant,
    ) -> Option<ReliableDeliveryDuplicateStatus> {
        let deadline = self.due_by_key.get(&RetryKey::ReservationExpiry(id))?;
        if now < deadline.due_at {
            deadline
                .terminal_outcome
                .map(|outcome| outcome.status(deadline.due_at))
        } else {
            None
        }
    }

    /// Adds an authoritative deadline and its heap candidate.
    fn insert(&mut self, key: RetryKey, deadline: Deadline) {
        self.due_heap.push(Reverse((deadline.due_at, key)));
        self.due_by_key.insert(key, deadline);
    }

    pub(super) fn cancel(&mut self, key: RetryKey) {
        self.due_by_key.remove(&key);
    }

    /// Returns the next live deadline and its key, or `None` when no deadlines remain.
    fn next_entry(&mut self) -> Option<(Instant, RetryKey)> {
        while let Some(Reverse((due_at, key))) = self.due_heap.peek().copied() {
            if self
                .due_by_key
                .get(&key)
                .is_some_and(|deadline| deadline.due_at == due_at)
            {
                return Some((due_at, key));
            }
            self.due_heap.pop();
        }
        None
    }

    pub(super) fn next_due_at(&mut self) -> Option<Instant> {
        self.next_entry().map(|(due_at, _key)| due_at)
    }

    pub(super) fn take_ready(&mut self, now: Instant) -> Vec<RetryKey> {
        let mut ready = Vec::new();
        while let Some((due_at, key)) = self.next_entry() {
            if due_at > now {
                break;
            }
            self.due_heap.pop();
            self.due_by_key.remove(&key);
            ready.push(key);
        }
        ready
    }

    /// Return whether one retry key currently has a live due time.
    #[cfg(test)]
    pub(super) fn contains(&self, key: RetryKey) -> bool {
        self.due_by_key.contains_key(&key)
    }
}

/// Stores the current expiry or retry time for a scheduled key.
#[derive(Debug)]
struct Deadline {
    /// Records when the queue should remove this deadline and process its key.
    due_at: Instant,
    /// Holds the terminal outcome for a message ID reservation. It is absent for delivery retries.
    terminal_outcome: Option<TerminalOutcome>,
}
