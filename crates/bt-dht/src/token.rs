//! Rotating constant-time keyed-SHA-256 `announce_peer` token manager.

use std::net::IpAddr;
use std::time::{Duration, Instant};

use bt_protocol::id::DhtHash;
use rand::RngCore;
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::addr::{CanonicalAddr, IpFamily};

/// Default secret rotation period (`5 minutes`).
pub const DEFAULT_ROTATION_INTERVAL: Duration = Duration::from_mins(5);

/// Truncated byte length of issued KRPC announce tokens (`8 bytes`).
pub const ANNOUNCE_TOKEN_LEN: usize = 8;

/// Issues and verifies rotating keyed-SHA-256 `announce_peer` tokens in constant time.
///
/// Each token is bound to `(secret, ip_family_tag, canonical_ip_bytes, info_hash)` and
/// accepts both the current secret and the immediately preceding secret across one
/// rotation boundary. If idle for at least `2 * rotation_interval`, the previous secret
/// is cleared so stale tokens are rejected on the first call to [`Self::verify`].
#[derive(Debug)]
pub struct TokenManager {
    current_secret: [u8; 32],
    prev_secret: Option<[u8; 32]>,
    rotated_at: Instant,
    rotation_interval: Duration,
}

impl TokenManager {
    /// Creates a [`TokenManager`] with [`DEFAULT_ROTATION_INTERVAL`] (`5 minutes`).
    #[must_use]
    pub fn new(now: Instant, rng: &mut impl RngCore) -> Self {
        Self::new_inner(now, DEFAULT_ROTATION_INTERVAL, rng)
    }

    /// Creates a [`TokenManager`] with a custom `rotation_interval`.
    ///
    /// Returns `None` if `rotation_interval` is zero, because a zero interval would
    /// immediately invalidate every issued token on the first verification.
    #[must_use]
    pub fn with_rotation_interval(
        now: Instant,
        rotation_interval: Duration,
        rng: &mut impl RngCore,
    ) -> Option<Self> {
        if rotation_interval.is_zero() {
            return None;
        }
        Some(Self::new_inner(now, rotation_interval, rng))
    }

    fn new_inner(now: Instant, rotation_interval: Duration, rng: &mut impl RngCore) -> Self {
        let mut current_secret = [0u8; 32];
        rng.fill_bytes(&mut current_secret);
        Self {
            current_secret,
            prev_secret: None,
            rotated_at: now,
            rotation_interval,
        }
    }

    /// Returns the configured secret rotation interval.
    #[must_use]
    pub const fn rotation_interval(&self) -> Duration {
        self.rotation_interval
    }

    /// Advances the secret rotation schedule relative to `now`.
    ///
    /// - If `elapsed >= 2 * rotation_interval`: clears `prev_secret` and rotates `current_secret`.
    /// - Else if `elapsed >= rotation_interval`: promotes `current_secret` to `prev_secret` and
    ///   generates a fresh `current_secret`.
    /// - Backward clock jumps (`now < rotated_at`) are safely ignored.
    pub fn maybe_rotate(&mut self, now: Instant, rng: &mut impl RngCore) {
        let elapsed = now.saturating_duration_since(self.rotated_at);
        let double_interval = self.rotation_interval.saturating_mul(2);
        if elapsed >= double_interval {
            self.prev_secret = None;
            rng.fill_bytes(&mut self.current_secret);
            self.rotated_at = now;
        } else if elapsed >= self.rotation_interval {
            self.prev_secret = Some(self.current_secret);
            rng.fill_bytes(&mut self.current_secret);
            self.rotated_at = self
                .rotated_at
                .checked_add(self.rotation_interval)
                .unwrap_or(now);
        }
    }

    /// Issues an 8-byte announce token bound to `addr`'s canonical IP and `info_hash`.
    pub fn issue(
        &mut self,
        now: Instant,
        rng: &mut impl RngCore,
        addr: CanonicalAddr,
        info_hash: &DhtHash,
    ) -> [u8; ANNOUNCE_TOKEN_LEN] {
        self.maybe_rotate(now, rng);
        compute_token(&self.current_secret, addr, info_hash)
    }

    /// Verifies `token` in constant time against the current and previous secrets.
    ///
    /// Runs [`Self::maybe_rotate`] before checking so tokens from an expired window after an
    /// idle gap `>= 2 * rotation_interval` are rejected on the first verification attempt.
    pub fn verify(
        &mut self,
        now: Instant,
        rng: &mut impl RngCore,
        addr: CanonicalAddr,
        info_hash: &DhtHash,
        token: &[u8],
    ) -> bool {
        self.maybe_rotate(now, rng);
        if token.len() != ANNOUNCE_TOKEN_LEN {
            return false;
        }
        let expected_current = compute_token(&self.current_secret, addr, info_hash);
        let mut valid = expected_current.ct_eq(token);
        if let Some(prev) = &self.prev_secret {
            let expected_prev = compute_token(prev, addr, info_hash);
            valid |= expected_prev.ct_eq(token);
        }
        bool::from(valid)
    }
}

fn compute_token(
    secret: &[u8; 32],
    addr: CanonicalAddr,
    info_hash: &DhtHash,
) -> [u8; ANNOUNCE_TOKEN_LEN] {
    let mut hasher = Sha256::new();
    hasher.update(secret);
    match addr.ip() {
        IpAddr::V4(v4) => {
            hasher.update([IpFamily::V4.tag()]);
            hasher.update(v4.octets());
        }
        IpAddr::V6(v6) => {
            hasher.update([IpFamily::V6.tag()]);
            hasher.update(v6.octets());
        }
    }
    hasher.update(info_hash.as_bytes());
    let digest = hasher.finalize();
    let mut token = [0u8; ANNOUNCE_TOKEN_LEN];
    token.copy_from_slice(&digest[..ANNOUNCE_TOKEN_LEN]);
    token
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, SocketAddrV4, SocketAddrV6};

    use rand::SeedableRng;
    use rand::rngs::StdRng;

    use super::*;
    use crate::addr::canonicalize_socket_addr;

    fn addr_v4(ip: [u8; 4], port: u16) -> CanonicalAddr {
        CanonicalAddr::from_v4(SocketAddrV4::new(Ipv4Addr::from(ip), port))
    }

    fn addr_v6(ip: &str, port: u16) -> CanonicalAddr {
        canonicalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
            ip.parse::<Ipv6Addr>().expect("valid v6"),
            port,
            0,
            0,
        )))
    }

    #[test]
    fn zero_rotation_interval_is_rejected() {
        let mut rng = StdRng::seed_from_u64(1);
        let t0 = Instant::now();
        assert!(TokenManager::with_rotation_interval(t0, Duration::ZERO, &mut rng).is_none());
    }

    #[test]
    fn current_and_previous_window_acceptance_and_exact_boundaries() {
        let mut rng = StdRng::seed_from_u64(42);
        let t0 = Instant::now();
        let interval = Duration::from_mins(5);
        let mut mgr = TokenManager::with_rotation_interval(t0, interval, &mut rng)
            .expect("non-zero interval");

        let peer = addr_v4([198, 51, 100, 10], 6881);
        let peer_other_port = addr_v4([198, 51, 100, 10], 51413);
        let hash = DhtHash::new([0xab; 20]);

        let tok_t0 = mgr.issue(t0, &mut rng, peer, &hash);
        // 1ns before first rotation boundary: no premature rotation; issued token matches.
        let before_first = t0 + interval.saturating_sub(Duration::from_nanos(1));
        assert_eq!(mgr.issue(before_first, &mut rng, peer, &hash), tok_t0);
        assert!(mgr.verify(before_first, &mut rng, peer, &hash, &tok_t0));
        // Port-independent for the same IP.
        assert!(mgr.verify(
            t0 + Duration::from_secs(60),
            &mut rng,
            peer_other_port,
            &hash,
            &tok_t0
        ));

        // Rotate once at t0 + 300s: tok_t0 remains accepted via prev_secret.
        let t1 = t0 + interval;
        let tok_t1 = mgr.issue(t1, &mut rng, peer, &hash);
        assert_ne!(tok_t0, tok_t1);
        assert!(mgr.verify(t1 + Duration::from_secs(10), &mut rng, peer, &hash, &tok_t0));
        assert!(mgr.verify(t1 + Duration::from_secs(10), &mut rng, peer, &hash, &tok_t1));

        // 1ns before second rotation boundary: tok_t0 is still accepted via prev_secret.
        let before_second = t0 + (interval * 2).saturating_sub(Duration::from_nanos(1));
        assert!(mgr.verify(before_second, &mut rng, peer, &hash, &tok_t0));

        // At exact t0 + 2 * interval: second rotation expires tok_t0 while tok_t1 remains valid.
        let t2 = t0 + interval * 2;
        assert!(!mgr.verify(t2, &mut rng, peer, &hash, &tok_t0));
        assert!(mgr.verify(t2, &mut rng, peer, &hash, &tok_t1));
    }

    #[test]
    fn idle_skip_two_intervals_boundary_on_first_verify() {
        let mut rng_a = StdRng::seed_from_u64(99);
        let mut rng_b = StdRng::seed_from_u64(99);
        let t0 = Instant::now();
        let interval = Duration::from_mins(5);

        let peer = addr_v4([203, 0, 113, 5], 6881);
        let hash = DhtHash::new([0x11; 20]);

        // Idle jump to 2 * interval - 1ns: rotates once, so tok_t0 is still valid via prev_secret.
        let mut mgr_just_before = TokenManager::with_rotation_interval(t0, interval, &mut rng_a)
            .expect("non-zero interval");
        let tok_before = mgr_just_before.issue(t0, &mut rng_a, peer, &hash);
        assert!(mgr_just_before.verify(
            t0 + (interval * 2).saturating_sub(Duration::from_nanos(1)),
            &mut rng_a,
            peer,
            &hash,
            &tok_before
        ));

        // Idle jump to >= 2 * interval: clears prev_secret and rejects stale token on first verify().
        let mut mgr_at_two = TokenManager::with_rotation_interval(t0, interval, &mut rng_b)
            .expect("non-zero interval");
        let stale_tok = mgr_at_two.issue(t0, &mut rng_b, peer, &hash);
        assert!(
            !mgr_at_two.verify(t0 + interval * 2, &mut rng_b, peer, &hash, &stale_tok),
            "stale token must be rejected on first verify() after >= 2 * rotation_interval"
        );
    }

    #[test]
    fn binds_to_family_tag_ip_and_info_hash() {
        let mut rng = StdRng::seed_from_u64(7);
        let t0 = Instant::now();
        let mut mgr = TokenManager::new(t0, &mut rng);

        let v4_peer = addr_v4([198, 51, 100, 1], 6881);
        let other_v4 = addr_v4([198, 51, 100, 2], 6881);
        let v6_peer = addr_v6("2001:db8::1", 6881);
        let mapped_v4 = canonicalize_socket_addr(SocketAddr::V6(SocketAddrV6::new(
            Ipv4Addr::new(198, 51, 100, 1).to_ipv6_mapped(),
            6881,
            0,
            0,
        )));
        let hash_a = DhtHash::new([0x01; 20]);
        let hash_b = DhtHash::new([0x02; 20]);

        let tok = mgr.issue(t0, &mut rng, v4_peer, &hash_a);
        assert!(mgr.verify(t0, &mut rng, mapped_v4, &hash_a, &tok));
        assert!(!mgr.verify(t0, &mut rng, other_v4, &hash_a, &tok));
        assert!(!mgr.verify(t0, &mut rng, v6_peer, &hash_a, &tok));
        assert!(!mgr.verify(t0, &mut rng, v4_peer, &hash_b, &tok));

        // Length mismatch and bit flips fail verification.
        assert!(!mgr.verify(t0, &mut rng, v4_peer, &hash_a, &tok[..7]));
        let mut flipped = tok;
        flipped[0] ^= 0x01;
        assert!(!mgr.verify(t0, &mut rng, v4_peer, &hash_a, &flipped));

        // Direct family-tag separation.
        let tok_v6 = mgr.issue(t0, &mut rng, v6_peer, &hash_a);
        assert!(mgr.verify(t0, &mut rng, v6_peer, &hash_a, &tok_v6));
        assert!(!mgr.verify(t0, &mut rng, v4_peer, &hash_a, &tok_v6));
    }

    #[test]
    fn backward_clock_jump_is_safe() {
        let mut rng = StdRng::seed_from_u64(123);
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);
        let mut mgr = TokenManager::new(t1, &mut rng);

        let peer = addr_v4([192, 0, 2, 55], 6881);
        let hash = DhtHash::new([0x55; 20]);
        let tok = mgr.issue(t1, &mut rng, peer, &hash);

        // Regressed timestamp before `rotated_at` must not panic or rotate.
        assert!(mgr.verify(t0, &mut rng, peer, &hash, &tok));
    }
}
