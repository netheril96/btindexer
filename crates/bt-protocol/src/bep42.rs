//! BEP 42 (DHT Security Extension) node ID generation, verification, and exemption checks.

use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use crate::id::NodeId;

/// Default 8-byte client suffix placed at `id[11..19]` when requested in [`generate_bep42_node_id`].
pub const DEFAULT_CLIENT_SUFFIX: [u8; 8] = *b"-BI0001-";

const V4_MASK: [u8; 4] = [0x03, 0x0f, 0x3f, 0xff];
const V6_MASK: [u8; 8] = [0x01, 0x03, 0x07, 0x0f, 0x1f, 0x3f, 0x7f, 0xff];

fn unmap_ip(ip: IpAddr) -> IpAddr {
    match ip {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(IpAddr::V6(v6), IpAddr::V4),
        v4 @ IpAddr::V4(_) => v4,
    }
}

/// Computes the BEP 42 CRC32C checksum for `ip` and `rand` (using only `rand & 0x07`).
///
/// IPv4-mapped IPv6 addresses (`::ffff:a.b.c.d`) are unmapped to IPv4 before masking.
#[must_use]
pub fn bep42_crc32c(ip: IpAddr, rand: u8) -> u32 {
    match unmap_ip(ip) {
        IpAddr::V4(v4) => {
            let mut buf = v4.octets();
            for (dst, mask) in buf.iter_mut().zip(V4_MASK) {
                *dst &= mask;
            }
            buf[0] |= (rand & 0x07) << 5;
            crc32c::crc32c(&buf)
        }
        IpAddr::V6(v6) => {
            let octets = v6.octets();
            let mut buf = [0u8; 8];
            for ((dst, &src), mask) in buf.iter_mut().zip(&octets[..8]).zip(V6_MASK) {
                *dst = src & mask;
            }
            buf[0] |= (rand & 0x07) << 5;
            crc32c::crc32c(&buf)
        }
    }
}

/// Generates a BEP 42-compliant [`NodeId`] for `ip` using explicit `rand` and `entropy`.
///
/// - Bits `0..21` are populated from the top 21 bits of [`bep42_crc32c`].
/// - Bits `21..24` (`id[2] & 0x07`) come from `entropy[0] & 0x07`.
/// - Bytes `3..19` come from `entropy[1..17]`, optionally overriding `id[11..19]` with
///   `client_suffix` (for example [`DEFAULT_CLIENT_SUFFIX`]) without touching the top 21 bits
///   or `id[19]`.
/// - Byte `19` preserves the full 8-bit `rand` value.
#[must_use]
pub fn generate_bep42_node_id(
    ip: IpAddr,
    rand: u8,
    entropy: [u8; 17],
    client_suffix: Option<[u8; 8]>,
) -> NodeId {
    let crc = bep42_crc32c(ip, rand).to_be_bytes();
    let mut id = [0u8; 20];
    id[0] = crc[0];
    id[1] = crc[1];
    id[2] = (crc[2] & 0xf8) | (entropy[0] & 0x07);
    id[3..19].copy_from_slice(&entropy[1..17]);
    if let Some(suffix) = client_suffix {
        id[11..19].copy_from_slice(&suffix);
    }
    id[19] = rand;
    NodeId::new(id)
}

/// Verifies that `id`'s top 21 bits match [`bep42_crc32c`] for `(ip, id[19])`.
///
/// This is a pure cryptographic check and does **not** auto-accept exempt addresses; callers
/// enforcing BEP 42 policy should check [`is_bep42_exempt`] separately.
#[must_use]
pub fn verify_bep42_node_id(ip: IpAddr, id: &NodeId) -> bool {
    let bytes = id.as_bytes();
    let expected = bep42_crc32c(ip, bytes[19]).to_be_bytes();
    bytes[0] == expected[0] && bytes[1] == expected[1] && (bytes[2] & 0xf8) == (expected[2] & 0xf8)
}

const fn is_bep42_exempt_v4(v4: Ipv4Addr) -> bool {
    v4.is_private()
        || v4.is_loopback()
        || v4.is_link_local()
        || v4.octets()[0] == 0
        || v4.is_multicast()
}

const fn is_bep42_exempt_v6(v6: Ipv6Addr) -> bool {
    let first_seg = v6.segments()[0];
    v6.is_loopback()
        || v6.is_unspecified()
        || v6.is_multicast()
        || (first_seg & 0xffc0) == 0xfe80
        || (first_seg & 0xfe00) == 0xfc00
}

/// Returns `true` if `ip` is exempt from BEP 42 node-ID enforcement (after IPv4-mapped unmapping).
///
/// Exempt ranges are RFC 1918 (`10/8`, `172.16/12`, `192.168/16`), loopback (`127/8`, `::1`),
/// link-local (`169.254/16`, `fe80::/10`), ULA (`fc00::/7`), unspecified (`0.0.0.0/8`, `::`),
/// and multicast (`224.0.0.0/4`, `ff00::/8`).
#[must_use]
pub fn is_bep42_exempt(ip: IpAddr) -> bool {
    match unmap_ip(ip) {
        IpAddr::V4(v4) => is_bep42_exempt_v4(v4),
        IpAddr::V6(v6) => is_bep42_exempt_v6(v6),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn top21(crc: u32) -> u32 {
        crc >> 11
    }

    #[test]
    fn official_bep42_ipv4_test_vectors() {
        // Official BEP 42 vectors: (ip, rand, expected top-21-bit prefix bytes)
        let vectors: &[(&str, u8, [u8; 3])] = &[
            ("124.31.75.21", 1, [0x5f, 0xbf, 0xb8]),
            ("21.75.31.124", 86, [0x5a, 0x3c, 0xe8]),
            ("65.23.51.170", 22, [0xa5, 0xd4, 0x30]),
            ("84.124.73.14", 65, [0x1b, 0x03, 0x20]),
            ("43.213.53.83", 90, [0xe5, 0x6f, 0x68]),
        ];

        for &(ip_str, rand, expected_prefix) in vectors {
            let ip: IpAddr = ip_str.parse().expect("valid IPv4");
            let crc = bep42_crc32c(ip, rand).to_be_bytes();
            assert_eq!(
                [crc[0], crc[1], crc[2] & 0xf8],
                expected_prefix,
                "mismatch for {ip_str} rand={rand}"
            );

            let id = generate_bep42_node_id(ip, rand, [0xaa; 17], None);
            assert!(verify_bep42_node_id(ip, &id));
            assert_eq!(id.as_bytes()[19], rand);
        }

        // Verify rand = 255 preserves all 8 bits in id[19] while CRC uses rand & 7 (= 7).
        let ip: IpAddr = "21.75.31.124".parse().expect("valid IPv4");
        assert_eq!(
            top21(bep42_crc32c(ip, 255)),
            top21(bep42_crc32c(ip, 7)),
            "CRC must depend only on rand & 7"
        );
        let id_255 = generate_bep42_node_id(ip, 255, [0x55; 17], Some(DEFAULT_CLIENT_SUFFIX));
        assert_eq!(id_255.as_bytes()[19], 255);
        assert!(verify_bep42_node_id(ip, &id_255));
    }

    /// Independent bitwise Castagnoli CRC32C oracle (polynomial 0x82f63b78 reflected).
    fn reference_crc32c(data: &[u8]) -> u32 {
        let mut crc = !0u32;
        for &byte in data {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                let lsb = crc & 1;
                crc >>= 1;
                if lsb != 0 {
                    crc ^= 0x82f6_3b78;
                }
            }
        }
        !crc
    }

    #[test]
    fn libtorrent_ipv6_bep42_vectors_and_prefix_masking() {
        // Verify BEP 42 / libtorrent IPv6 /64 masking against an independent CRC32C oracle,
        // and confirm host bits beyond /64 (bytes 8..16) do not alter the checksum.
        let cases: &[(&str, &str, u8, [u8; 8])] = &[
            (
                "2001:db8:1234:5678::1",
                "2001:db8:1234:5678:dead:beef:cafe:1234",
                0x56,
                [
                    0xc0, // (0x20 & 0x01) | ((0x56 & 0x07) << 5) = 0x00 | 0xc0
                    0x01, // 0x01 & 0x03
                    0x05, // 0x0d & 0x07
                    0x08, // 0xb8 & 0x0f
                    0x12, // 0x12 & 0x1f
                    0x34, // 0x34 & 0x3f
                    0x56, // 0x56 & 0x7f
                    0x78, // 0x78 & 0xff
                ],
            ),
            (
                "2606:4700:4700::1111",
                "2606:4700:4700:0000:ffff:ffff:ffff:ffff",
                255,
                [
                    0xe0, // (0x26 & 0x01) | (0x07 << 5) = 0x00 | 0xe0
                    0x02, // 0x06 & 0x03
                    0x07, // 0x47 & 0x07
                    0x00, // 0x00 & 0x0f
                    0x07, // 0x47 & 0x1f
                    0x00, // 0x00 & 0x3f
                    0x00, // 0x00 & 0x7f
                    0x00, // 0x00 & 0xff
                ],
            ),
            (
                "2001:db8::1",
                "2001:db8::9999",
                1,
                [
                    0x20, // (0x20 & 0x01) | (0x01 << 5) = 0x00 | 0x20
                    0x01, // 0x01 & 0x03
                    0x05, // 0x0d & 0x07
                    0x08, // 0xb8 & 0x0f
                    0x00, 0x00, 0x00, 0x00,
                ],
            ),
            (
                // Odd first octet (0x21) exercises bit-0 preservation alongside (rand & 0x07) << 5.
                "2101:db8::1",
                "2101:db8::abcd",
                0x56,
                [
                    0xc1, // (0x21 & 0x01) | ((0x56 & 0x07) << 5) = 0x01 | 0xc0
                    0x01, // 0x01 & 0x03
                    0x05, // 0x0d & 0x07
                    0x08, // 0xb8 & 0x0f
                    0x00, 0x00, 0x00, 0x00,
                ],
            ),
        ];

        for &(ip_a, ip_b, rand, masked_oracle) in cases {
            let a: IpAddr = ip_a.parse().expect("valid IPv6");
            let b: IpAddr = ip_b.parse().expect("valid IPv6");
            let expected_crc = reference_crc32c(&masked_oracle);
            let crc_a = bep42_crc32c(a, rand);
            let crc_b = bep42_crc32c(b, rand);
            assert_eq!(crc_a, expected_crc);
            assert_eq!(crc_b, expected_crc);

            let id = generate_bep42_node_id(a, rand, [0x33; 17], Some(DEFAULT_CLIENT_SUFFIX));
            assert!(verify_bep42_node_id(a, &id));
            assert!(verify_bep42_node_id(b, &id));
        }

        // Bit 0 of octet 0 must remain significant even with rand bits ORed into bits 5..7.
        let even_octet: IpAddr = "2001:db8::1".parse().expect("valid IPv6");
        let odd_octet: IpAddr = "2101:db8::1".parse().expect("valid IPv6");
        assert_ne!(
            bep42_crc32c(even_octet, 0x56),
            bep42_crc32c(odd_octet, 0x56)
        );
    }

    #[test]
    fn ipv4_mapped_ipv6_unmaps_identically_to_ipv4() {
        let v4: IpAddr = "124.31.75.21".parse().expect("valid IPv4");
        let v4_mapped: IpAddr = "::ffff:124.31.75.21".parse().expect("valid v4-mapped IPv6");

        assert_eq!(bep42_crc32c(v4, 1), bep42_crc32c(v4_mapped, 1));
        let id = generate_bep42_node_id(v4_mapped, 86, [0x77; 17], None);
        assert!(verify_bep42_node_id(v4, &id));
        assert!(verify_bep42_node_id(v4_mapped, &id));
    }

    #[test]
    fn client_suffix_and_verification_sensitivity() {
        let ip: IpAddr = "124.31.75.21".parse().expect("valid IPv4");
        let entropy = [
            0xab, 0x10, 0x11, 0x12, 0x13, 0x14, 0x15, 0x16, 0x17, 0x18, 0x19, 0x1a, 0x1b, 0x1c,
            0x1d, 0x1e, 0x1f,
        ];
        let id_no_suffix = generate_bep42_node_id(ip, 0x56, entropy, None);
        let id_with_suffix = generate_bep42_node_id(ip, 0x56, entropy, Some(DEFAULT_CLIENT_SUFFIX));

        assert_eq!(
            &id_with_suffix.as_bytes()[..3],
            &id_no_suffix.as_bytes()[..3]
        );
        assert_eq!(
            &id_with_suffix.as_bytes()[3..11],
            &id_no_suffix.as_bytes()[3..11]
        );
        assert_eq!(&id_with_suffix.as_bytes()[11..19], &DEFAULT_CLIENT_SUFFIX);
        assert_eq!(&id_no_suffix.as_bytes()[11..19], &entropy[9..17]);
        assert_eq!(id_with_suffix.as_bytes()[19], 0x56);
        assert!(verify_bep42_node_id(ip, &id_with_suffix));

        // Flipping any of the top 21 bits invalidates verification.
        for bit in 0..21 {
            let mut tampered = id_with_suffix.into_bytes();
            tampered[bit / 8] ^= 1u8 << (7 - (bit % 8));
            assert!(
                !verify_bep42_node_id(ip, &NodeId::new(tampered)),
                "top bit {bit} flip must fail verification"
            );
        }

        // Flipping bits 21..152 (entropy / suffix) keeps verification valid.
        let mut modified = id_with_suffix.into_bytes();
        modified[2] ^= 0x07;
        modified[11] ^= 0xff;
        assert!(verify_bep42_node_id(ip, &NodeId::new(modified)));

        // Upper 5 bits of id[19] do not affect CRC; lower 3 bits do.
        let mut upper_rand_changed = id_with_suffix.into_bytes();
        upper_rand_changed[19] ^= 0xf8;
        assert!(verify_bep42_node_id(ip, &NodeId::new(upper_rand_changed)));

        let mut lower_rand_changed = id_with_suffix.into_bytes();
        lower_rand_changed[19] ^= 0x01;
        assert!(!verify_bep42_node_id(ip, &NodeId::new(lower_rand_changed)));

        // verify_bep42_node_id does NOT auto-accept exempt IPs.
        let exempt_ip: IpAddr = "127.0.0.1".parse().expect("valid IPv4");
        assert!(!verify_bep42_node_id(exempt_ip, &NodeId::ZERO));
    }

    #[test]
    fn is_bep42_exempt_boundaries() {
        let exempt = [
            // Unspecified 0.0.0.0/8 and ::
            "0.0.0.0",
            "0.255.255.255",
            "::",
            "::ffff:0.0.0.1",
            // Loopback
            "127.0.0.0",
            "127.0.0.1",
            "127.255.255.255",
            "::1",
            "::ffff:127.0.0.1",
            // RFC 1918
            "10.0.0.0",
            "10.255.255.255",
            "172.16.0.0",
            "172.31.255.255",
            "192.168.0.0",
            "192.168.255.255",
            "::ffff:192.168.1.1",
            // Link-local
            "169.254.0.0",
            "169.254.255.255",
            "fe80::",
            "fe80::1",
            "febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            // ULA fc00::/7
            "fc00::",
            "fdff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            // Multicast
            "224.0.0.0",
            "239.255.255.255",
            "ff00::",
            "ff02::1",
        ];

        for ip_str in exempt {
            let ip: IpAddr = ip_str.parse().expect("valid IP");
            assert!(is_bep42_exempt(ip), "expected {ip_str} to be exempt");
        }

        let non_exempt = [
            "1.0.0.0",
            "8.8.8.8",
            "9.255.255.255",
            "11.0.0.0",
            "100.64.0.1",
            "126.255.255.255",
            "128.0.0.0",
            "169.253.255.255",
            "169.255.0.0",
            "172.15.255.255",
            "172.32.0.0",
            "192.167.255.255",
            "192.169.0.0",
            "223.255.255.255",
            "240.0.0.1",
            "::ffff:8.8.8.8",
            "2001:db8::1",
            "fbff:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            "fe00::",
            "fe7f:ffff:ffff:ffff:ffff:ffff:ffff:ffff",
            "fec0::",
        ];

        for ip_str in non_exempt {
            let ip: IpAddr = ip_str.parse().expect("valid IP");
            assert!(!is_bep42_exempt(ip), "expected {ip_str} NOT to be exempt");
        }
    }
}
