//! RAII ownership ticket ensuring `in_flight` DHT hashes are always released.

use std::fmt;
use std::sync::Arc;

use bt_protocol::id::DhtHash;

type Releaser = Arc<dyn Fn(DhtHash) + Send + Sync>;

/// Ownership-bearing RAII guard for a single in-flight info-hash.
///
/// Dropping an armed ticket invokes its `releaser` callback with `hash`, ensuring
/// transient errors, dropped channels, and aborted tasks never leak `in_flight` entries.
/// Call [`InFlightTicket::disarm`] only after the store has durably committed and
/// released the hash on `Ok`.
#[must_use]
pub struct InFlightTicket {
    hash: DhtHash,
    releaser: Option<Releaser>,
}

impl InFlightTicket {
    /// Creates a new armed ticket that releases `hash` via `releaser` on drop.
    pub fn new(hash: DhtHash, releaser: Arc<dyn Fn(DhtHash) + Send + Sync>) -> Self {
        Self {
            hash,
            releaser: Some(releaser),
        }
    }

    /// Returns the guarded info-hash.
    #[must_use]
    pub const fn hash(&self) -> DhtHash {
        self.hash
    }

    /// Disarms the ticket without invoking `releaser` and returns its hash.
    #[must_use]
    pub fn disarm(mut self) -> DhtHash {
        self.releaser = None;
        self.hash
    }
}

impl Drop for InFlightTicket {
    fn drop(&mut self) {
        if let Some(releaser) = self.releaser.take() {
            releaser(self.hash);
        }
    }
}

impl fmt::Debug for InFlightTicket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InFlightTicket")
            .field("hash", &self.hash)
            .field("armed", &self.releaser.is_some())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    #[test]
    fn dropping_armed_ticket_invokes_releaser_once_with_exact_hash() {
        let released = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&released);
        let hash = DhtHash::new([0xAB; 20]);

        let ticket = InFlightTicket::new(
            hash,
            Arc::new(move |h| {
                captured.lock().unwrap().push(h);
            }),
        );
        assert_eq!(ticket.hash(), hash);
        drop(ticket);

        assert_eq!(*released.lock().unwrap(), vec![hash]);
    }

    #[test]
    fn disarm_returns_hash_and_suppresses_releaser_on_drop() {
        let released = Arc::new(Mutex::new(Vec::new()));
        let captured = Arc::clone(&released);
        let hash = DhtHash::new([0xCD; 20]);

        let ticket = InFlightTicket::new(
            hash,
            Arc::new(move |h| {
                captured.lock().unwrap().push(h);
            }),
        );
        assert_eq!(ticket.disarm(), hash);

        assert!(released.lock().unwrap().is_empty());
    }
}
