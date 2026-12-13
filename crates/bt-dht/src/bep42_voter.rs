//! Anti-flapping prefix-bucketed BEP 42 external-IP consensus voter.

use std::cmp::Reverse;
use std::collections::HashMap;
use std::net::IpAddr;
use std::num::NonZeroUsize;
use std::time::{Duration, Instant};

use bt_protocol::bep42::is_bep42_exempt;

use crate::addr::{IpFamily, NetPrefix, canonicalize_ip};

/// Maximum number of distinct remote network prefixes retained per IP family.
pub const MAX_VOTER_PREFIXES: usize = 64;

/// Default time-to-live for each prefix's observed external-IP vote (`10 minutes`).
pub const DEFAULT_VOTE_TTL: Duration = Duration::from_mins(10);

/// Default minimum cooldown between subsequent external-IP rekey transitions (`10 minutes`).
pub const DEFAULT_REKEY_COOLDOWN: Duration = Duration::from_mins(10);

/// Minimum number of distinct voter network prefixes required to establish consensus.
pub const MIN_CONSENSUS_PREFIXES: usize = 3;

/// Reason a remote external-IP vote was ignored by [`ExternalIpVoter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VoteRejectReason {
    /// Voter or voted IP belongs to a different [`IpFamily`] than this voter instance.
    WrongFamily,
    /// Voted external IP falls in a BEP 42-exempt or broadcast address range.
    ExemptVotedIp,
}

/// Result of submitting a remote external-IP vote to [`ExternalIpVoter::record_vote`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VoteOutcome {
    /// Vote passed validation and updated prefix state.
    Recorded {
        /// `Some(new_ip)` when consensus transitioned `current_ip` to a new external IP.
        new_ip: Option<IpAddr>,
    },
    /// Vote was rejected and did not alter voter state.
    Rejected(VoteRejectReason),
}

#[derive(Debug, Clone, Copy)]
struct Vote {
    voted_ip: IpAddr,
    observed_at: Instant,
}

/// Prefix-bucketed external-IP consensus tracker for a single [`IpFamily`].
///
/// Aggregates one vote per remote network prefix (`/24` for IPv4, `/48` for IPv6) up to
/// `64` prefixes, requires at least `3` distinct prefixes with strictly more votes than
/// `current_ip`, and enforces a `10 minute` cooldown between rekeys after initial discovery.
#[derive(Debug)]
pub struct ExternalIpVoter {
    family: IpFamily,
    votes: HashMap<NetPrefix, Vote>,
    current_ip: Option<IpAddr>,
    last_rekey_at: Option<Instant>,
    max_prefixes: usize,
    vote_ttl: Duration,
    rekey_cooldown: Duration,
}

impl ExternalIpVoter {
    /// Creates an [`ExternalIpVoter`] for `family` using default policy constants.
    #[must_use]
    pub fn new(family: IpFamily) -> Self {
        Self::with_policy(
            family,
            const { NonZeroUsize::new(MAX_VOTER_PREFIXES).unwrap() },
            DEFAULT_VOTE_TTL,
            DEFAULT_REKEY_COOLDOWN,
        )
    }

    /// Creates an [`ExternalIpVoter`] with explicit capacity, vote TTL, and rekey cooldown.
    #[must_use]
    pub fn with_policy(
        family: IpFamily,
        max_prefixes: NonZeroUsize,
        vote_ttl: Duration,
        rekey_cooldown: Duration,
    ) -> Self {
        Self {
            family,
            votes: HashMap::with_capacity(max_prefixes.get()),
            current_ip: None,
            last_rekey_at: None,
            max_prefixes: max_prefixes.get(),
            vote_ttl,
            rekey_cooldown,
        }
    }

    /// Returns the [`IpFamily`] tracked by this voter.
    #[must_use]
    pub const fn family(&self) -> IpFamily {
        self.family
    }

    /// Returns the currently adopted external IP, if consensus has been reached.
    #[must_use]
    pub const fn current_ip(&self) -> Option<IpAddr> {
        self.current_ip
    }

    /// Returns the number of stored prefix entries (including any not yet pruned as expired).
    #[must_use]
    pub fn len(&self) -> usize {
        self.votes.len()
    }

    /// Returns `true` if no prefix votes are currently stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.votes.is_empty()
    }

    /// Records a remote peer's report (`voter_ip` reported that our external IP is `reported_ip`).
    pub fn record_vote(
        &mut self,
        voter_ip: IpAddr,
        reported_ip: IpAddr,
        now: Instant,
    ) -> VoteOutcome {
        let voter_ip = canonicalize_ip(voter_ip);
        let reported_ip = canonicalize_ip(reported_ip);

        if IpFamily::of_ip(voter_ip) != self.family || IpFamily::of_ip(reported_ip) != self.family {
            return VoteOutcome::Rejected(VoteRejectReason::WrongFamily);
        }

        if is_bep42_exempt(reported_ip)
            || matches!(reported_ip, IpAddr::V4(v4) if v4.is_broadcast())
        {
            return VoteOutcome::Rejected(VoteRejectReason::ExemptVotedIp);
        }

        let prefix = NetPrefix::from_ip(voter_ip);
        if !self.votes.contains_key(&prefix) && self.votes.len() >= self.max_prefixes {
            self.votes
                .retain(|_, vote| !is_expired(vote.observed_at, now, self.vote_ttl));
            if self.votes.len() >= self.max_prefixes
                && let Some(&oldest_prefix) = self
                    .votes
                    .iter()
                    .min_by_key(|&(pfx, vote)| (vote.observed_at, *pfx))
                    .map(|(pfx, _)| pfx)
            {
                self.votes.remove(&oldest_prefix);
            }
        }

        self.votes.insert(
            prefix,
            Vote {
                voted_ip: reported_ip,
                observed_at: now,
            },
        );

        self.evaluate_consensus(now)
    }

    fn evaluate_consensus(&mut self, now: Instant) -> VoteOutcome {
        let mut counts: HashMap<IpAddr, (usize, Instant)> = HashMap::new();
        for vote in self.votes.values() {
            if is_expired(vote.observed_at, now, self.vote_ttl) {
                continue;
            }
            counts
                .entry(vote.voted_ip)
                .and_modify(|(count, latest)| {
                    *count += 1;
                    if vote.observed_at > *latest {
                        *latest = vote.observed_at;
                    }
                })
                .or_insert((1, vote.observed_at));
        }

        let current_votes = self
            .current_ip
            .and_then(|ip| counts.get(&ip).map(|(count, _)| *count))
            .unwrap_or(0);

        let best = counts
            .into_iter()
            .max_by_key(|&(ip, (count, latest))| (count, latest, Reverse(ip)));

        let Some((candidate_ip, (candidate_votes, _))) = best else {
            return VoteOutcome::Recorded { new_ip: None };
        };

        if candidate_votes >= MIN_CONSENSUS_PREFIXES && candidate_votes > current_votes {
            let cooldown_elapsed = match (self.current_ip, self.last_rekey_at) {
                (None, _) | (_, None) => true,
                (Some(_), Some(last)) => now.saturating_duration_since(last) >= self.rekey_cooldown,
            };
            if cooldown_elapsed {
                self.current_ip = Some(candidate_ip);
                self.last_rekey_at = Some(now);
                return VoteOutcome::Recorded {
                    new_ip: Some(candidate_ip),
                };
            }
        }

        VoteOutcome::Recorded { new_ip: None }
    }
}

fn is_expired(observed_at: Instant, now: Instant, ttl: Duration) -> bool {
    now.saturating_duration_since(observed_at) > ttl
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, Ipv6Addr};

    use super::*;

    fn v4(a: u8, b: u8, c: u8, d: u8) -> IpAddr {
        IpAddr::V4(Ipv4Addr::new(a, b, c, d))
    }

    #[test]
    fn requires_three_distinct_prefixes_for_consensus() {
        let t0 = Instant::now();
        let mut voter = ExternalIpVoter::new(IpFamily::V4);
        let claimed = v4(198, 51, 100, 99);

        // Two distinct /24 prefixes are not enough.
        assert_eq!(
            voter.record_vote(v4(1, 1, 1, 1), claimed, t0),
            VoteOutcome::Recorded { new_ip: None }
        );
        assert_eq!(
            voter.record_vote(v4(2, 2, 2, 1), claimed, t0),
            VoteOutcome::Recorded { new_ip: None }
        );
        assert_eq!(voter.current_ip(), None);

        // Third distinct /24 prefix triggers immediate initial discovery (bypasses cooldown).
        assert_eq!(
            voter.record_vote(v4(3, 3, 3, 1), claimed, t0),
            VoteOutcome::Recorded {
                new_ip: Some(claimed)
            }
        );
        assert_eq!(voter.current_ip(), Some(claimed));
    }

    #[test]
    fn same_slash24_sybil_votes_collapse_to_one_prefix() {
        let t0 = Instant::now();
        let mut voter = ExternalIpVoter::new(IpFamily::V4);
        let claimed = v4(198, 51, 100, 42);

        for host in 1..=20 {
            assert_eq!(
                voter.record_vote(v4(45, 67, 89, host), claimed, t0),
                VoteOutcome::Recorded { new_ip: None }
            );
        }
        assert_eq!(voter.len(), 1);
        assert_eq!(voter.current_ip(), None);
    }

    #[test]
    fn tie_resistance_and_ten_minute_rekey_cooldown() {
        let t0 = Instant::now();
        let mut voter = ExternalIpVoter::new(IpFamily::V4);
        let ip_a = v4(198, 51, 100, 10);
        let ip_b = v4(203, 0, 113, 20);

        for pfx in 1..=3 {
            voter.record_vote(v4(10 + pfx, 0, 1, 1), ip_a, t0);
        }
        assert_eq!(voter.current_ip(), Some(ip_a));

        // Candidate B reaches 3 votes (tie) after cooldown -> must NOT switch on tie.
        let t_after_cooldown = t0 + DEFAULT_REKEY_COOLDOWN;
        for pfx in 1..=3 {
            assert_eq!(
                voter.record_vote(v4(20 + pfx, 0, 1, 1), ip_b, t_after_cooldown),
                VoteOutcome::Recorded { new_ip: None }
            );
        }
        assert_eq!(voter.current_ip(), Some(ip_a));

        // Even with 4 votes > 3, transition is blocked while inside cooldown.
        let mut voter2 = ExternalIpVoter::new(IpFamily::V4);
        for pfx in 1..=3 {
            voter2.record_vote(v4(10 + pfx, 0, 1, 1), ip_a, t0);
        }
        assert_eq!(voter2.current_ip(), Some(ip_a));

        let t_within_cooldown = t0 + Duration::from_secs(9 * 60 + 59);
        for pfx in 1..=4 {
            assert_eq!(
                voter2.record_vote(v4(30 + pfx, 0, 1, 1), ip_b, t_within_cooldown),
                VoteOutcome::Recorded { new_ip: None }
            );
        }
        assert_eq!(voter2.current_ip(), Some(ip_a));

        // Once 10m cooldown has elapsed, refreshing/adding a vote transitions to ip_b.
        assert_eq!(
            voter2.record_vote(v4(35, 0, 1, 1), ip_b, t0 + DEFAULT_REKEY_COOLDOWN),
            VoteOutcome::Recorded { new_ip: Some(ip_b) }
        );
        assert_eq!(voter2.current_ip(), Some(ip_b));
    }

    #[test]
    fn capacity_64_prunes_expired_first_then_evicts_oldest() {
        let t0 = Instant::now();
        let mut voter = ExternalIpVoter::new(IpFamily::V4);
        let claimed = v4(198, 51, 100, 77);

        // Fill all 64 prefix slots: first 10 at t0, remaining 54 at t0 + 5m.
        for i in 0..10u8 {
            voter.record_vote(v4(1, i, 1, 1), claimed, t0);
        }
        let t_mid = t0 + Duration::from_mins(5);
        for i in 10..64u8 {
            voter.record_vote(v4(1, i, 1, 1), claimed, t_mid);
        }
        assert_eq!(voter.len(), MAX_VOTER_PREFIXES);

        // At t0 + 10m + 1s, the 10 entries from t0 are expired while the 54 from t_mid are fresh.
        let t_expire_first10 = t0 + DEFAULT_VOTE_TTL + Duration::from_secs(1);
        voter.record_vote(v4(2, 0, 1, 1), claimed, t_expire_first10);
        // Pruning the 10 expired entries drops len from 64 to 54, plus 1 new = 55.
        assert_eq!(voter.len(), 55);

        // Re-fill to 64 with fresh entries at t_expire_first10 + 1s.
        let t_refill = t_expire_first10 + Duration::from_secs(1);
        for i in 1..=9u8 {
            voter.record_vote(v4(2, i, 1, 1), claimed, t_refill);
        }
        assert_eq!(voter.len(), MAX_VOTER_PREFIXES);

        // Adding a 65th fresh prefix evicts the oldest non-expired prefix (from t_mid)
        // and keeps len capped at 64.
        voter.record_vote(v4(3, 0, 1, 1), claimed, t_refill + Duration::from_secs(1));
        assert_eq!(voter.len(), MAX_VOTER_PREFIXES);

        // Verify via consensus behavior that the oldest non-expired entry is evicted rather
        // than a newer entry: place one `ip_target` vote at `t0`, 62 distinct-IP votes at
        // `t0 + 5s`, and a second `ip_target` vote at `t0 + 6s` (64 slots total). Inserting
        // a 65th prefix at `t0 + 10s` must evict the `t0` vote, dropping `ip_target` from 2
        // to 1 so it takes two more prefixes (evicting `t0 + 5s` entries) to reach 3.
        let mut eviction_voter = ExternalIpVoter::new(IpFamily::V4);
        let ip_target = v4(198, 51, 100, 200);
        eviction_voter.record_vote(v4(10, 0, 0, 1), ip_target, t0);
        for i in 0..62u8 {
            eviction_voter.record_vote(
                v4(20, i, 0, 1),
                v4(203, 0, 113, i + 1),
                t0 + Duration::from_secs(5),
            );
        }
        eviction_voter.record_vote(v4(10, 1, 0, 1), ip_target, t0 + Duration::from_secs(6));
        assert_eq!(eviction_voter.len(), MAX_VOTER_PREFIXES);
        assert_eq!(eviction_voter.current_ip(), None);

        // Insert 65th prefix at t0 + 10s voting for a distinct IP: evicts the t0 `ip_target`
        // entry, leaving only the `t0 + 6s` vote for `ip_target`.
        eviction_voter.record_vote(
            v4(30, 0, 0, 1),
            v4(203, 0, 113, 200),
            t0 + Duration::from_secs(10),
        );
        assert_eq!(eviction_voter.len(), MAX_VOTER_PREFIXES);

        // One more vote for `ip_target` evicts a `t0 + 5s` entry and brings `ip_target` to 2
        // (not 3, proving the oldest t0 vote was evicted).
        assert_eq!(
            eviction_voter.record_vote(v4(10, 2, 0, 1), ip_target, t0 + Duration::from_secs(11)),
            VoteOutcome::Recorded { new_ip: None }
        );
        // A second additional vote brings it to 3 and triggers consensus.
        assert_eq!(
            eviction_voter.record_vote(v4(10, 3, 0, 1), ip_target, t0 + Duration::from_secs(12)),
            VoteOutcome::Recorded {
                new_ip: Some(ip_target)
            }
        );
    }

    #[test]
    fn ipv6_slash48_consensus_and_same_slash48_sybil_collapse() {
        let t0 = Instant::now();
        let mut voter = ExternalIpVoter::new(IpFamily::V6);
        let claimed = IpAddr::V6("2001:db8:9999::1".parse::<Ipv6Addr>().expect("valid v6"));

        // Multiple hosts across different /64s within the same /48 collapse to 1 vote.
        for subnet in 1..=10u16 {
            let sybil = IpAddr::V6(
                format!("2001:db8:abcd:{subnet:x}::1")
                    .parse::<Ipv6Addr>()
                    .expect("valid v6"),
            );
            assert_eq!(
                voter.record_vote(sybil, claimed, t0),
                VoteOutcome::Recorded { new_ip: None }
            );
        }
        assert_eq!(voter.len(), 1);
        assert_eq!(voter.current_ip(), None);

        // Two more distinct /48 prefixes reach consensus (>= 3).
        let pfx2 = IpAddr::V6("2001:db8:abce::1".parse::<Ipv6Addr>().expect("valid v6"));
        let pfx3 = IpAddr::V6("2001:db8:abcf::1".parse::<Ipv6Addr>().expect("valid v6"));
        assert_eq!(
            voter.record_vote(pfx2, claimed, t0),
            VoteOutcome::Recorded { new_ip: None }
        );
        assert_eq!(
            voter.record_vote(pfx3, claimed, t0),
            VoteOutcome::Recorded {
                new_ip: Some(claimed)
            }
        );
        assert_eq!(voter.current_ip(), Some(claimed));
    }

    #[test]
    fn fourth_vote_for_adopted_current_ip_does_not_rekey_or_reset_cooldown() {
        let t0 = Instant::now();
        let mut voter = ExternalIpVoter::new(IpFamily::V4);
        let ip_a = v4(198, 51, 100, 10);
        let ip_b = v4(203, 0, 113, 20);

        for pfx in 1..=3 {
            voter.record_vote(v4(10 + pfx, 0, 1, 1), ip_a, t0);
        }
        assert_eq!(voter.current_ip(), Some(ip_a));

        // 4th vote for already-adopted ip_a at t0 + 5m returns new_ip: None and MUST NOT
        // reset last_rekey_at.
        let t_mid = t0 + Duration::from_mins(5);
        assert_eq!(
            voter.record_vote(v4(14, 0, 1, 1), ip_a, t_mid),
            VoteOutcome::Recorded { new_ip: None }
        );

        // 5 distinct prefixes vote for ip_b at t0 + 10m (cooldown elapsed from t0, not t0 + 5m).
        let t_cooldown = t0 + DEFAULT_REKEY_COOLDOWN;
        for pfx in 1..=4 {
            assert_eq!(
                voter.record_vote(v4(20 + pfx, 0, 1, 1), ip_b, t_cooldown),
                VoteOutcome::Recorded { new_ip: None }
            );
        }
        assert_eq!(
            voter.record_vote(v4(25, 0, 1, 1), ip_b, t_cooldown),
            VoteOutcome::Recorded { new_ip: Some(ip_b) }
        );
        assert_eq!(voter.current_ip(), Some(ip_b));
    }

    #[test]
    fn rejects_wrong_family_and_exempt_or_broadcast_voted_ips() {
        let t0 = Instant::now();
        let mut voter_v4 = ExternalIpVoter::new(IpFamily::V4);
        let mut voter_v6 = ExternalIpVoter::new(IpFamily::V6);

        let pub_v4 = v4(198, 51, 100, 1);
        let pub_v6 = IpAddr::V6("2001:db8:1234::1".parse::<Ipv6Addr>().expect("valid v6"));
        let mapped_v4 = IpAddr::V6(Ipv4Addr::new(198, 51, 100, 1).to_ipv6_mapped());

        // Wrong family rejections (including ::ffff: IPv4-mapped submitted to V6 voter).
        assert_eq!(
            voter_v4.record_vote(pub_v6, pub_v4, t0),
            VoteOutcome::Rejected(VoteRejectReason::WrongFamily)
        );
        assert_eq!(
            voter_v4.record_vote(pub_v4, pub_v6, t0),
            VoteOutcome::Rejected(VoteRejectReason::WrongFamily)
        );
        assert_eq!(
            voter_v6.record_vote(mapped_v4, pub_v6, t0),
            VoteOutcome::Rejected(VoteRejectReason::WrongFamily)
        );
        assert_eq!(
            voter_v6.record_vote(pub_v6, mapped_v4, t0),
            VoteOutcome::Rejected(VoteRejectReason::WrongFamily)
        );

        // Exempt and broadcast voted IPs are rejected.
        for exempt in [
            v4(10, 0, 0, 1),
            v4(127, 0, 0, 1),
            v4(192, 168, 1, 1),
            v4(169, 254, 1, 1),
            v4(0, 0, 0, 0),
            v4(224, 0, 0, 1),
            v4(255, 255, 255, 255),
        ] {
            assert_eq!(
                voter_v4.record_vote(pub_v4, exempt, t0),
                VoteOutcome::Rejected(VoteRejectReason::ExemptVotedIp),
                "expected {exempt} to be rejected"
            );
        }

        for exempt_v6 in ["::1", "::", "fe80::1", "fc00::1", "ff02::1"] {
            let ip = IpAddr::V6(exempt_v6.parse::<Ipv6Addr>().expect("valid v6"));
            assert_eq!(
                voter_v6.record_vote(pub_v6, ip, t0),
                VoteOutcome::Rejected(VoteRejectReason::ExemptVotedIp),
                "expected {exempt_v6} to be rejected"
            );
        }

        assert!(voter_v4.is_empty());
        assert!(voter_v6.is_empty());
    }

    #[test]
    fn expired_votes_do_not_count_and_backward_clock_is_safe() {
        let t0 = Instant::now();
        let t1 = t0 + Duration::from_secs(60);
        let mut voter = ExternalIpVoter::new(IpFamily::V4);
        let claimed = v4(198, 51, 100, 88);

        voter.record_vote(v4(1, 1, 1, 1), claimed, t1);
        voter.record_vote(v4(2, 2, 2, 1), claimed, t1);
        // Backward clock jump on third vote must not panic or expire earlier votes.
        assert_eq!(
            voter.record_vote(v4(3, 3, 3, 1), claimed, t0),
            VoteOutcome::Recorded {
                new_ip: Some(claimed)
            }
        );

        // After vote TTL elapses for all 3 prefixes, a new candidate needs only 3 prefixes
        // (expired votes for `claimed` no longer block with 3).
        let t_later = t1 + DEFAULT_VOTE_TTL + DEFAULT_REKEY_COOLDOWN + Duration::from_secs(1);
        let next_ip = v4(203, 0, 113, 88);
        voter.record_vote(v4(4, 4, 4, 1), next_ip, t_later);
        voter.record_vote(v4(5, 5, 5, 1), next_ip, t_later);
        assert_eq!(
            voter.record_vote(v4(6, 6, 6, 1), next_ip, t_later),
            VoteOutcome::Recorded {
                new_ip: Some(next_ip)
            }
        );
    }
}
