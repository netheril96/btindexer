use std::net::SocketAddr;
use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};
use std::time::Duration;

use crate::error::ConfigError;
use crate::hardware::{HostResources, StorageKind};
use crate::proto;

use super::types::MIB_BYTES;
use super::*;

fn hdd_host() -> HostResources {
    HostResources {
        total_ram_bytes: 2 * 1024 * MIB_BYTES,
        cpu_count: NonZeroUsize::new(4).unwrap(),
        metadata_storage: StorageKind::Hdd,
        derived_storage: StorageKind::Hdd,
        search_index_storage: StorageKind::Hdd,
        warnings: Vec::new(),
    }
}

fn ssd_host() -> HostResources {
    HostResources {
        total_ram_bytes: 16 * 1024 * MIB_BYTES,
        cpu_count: NonZeroUsize::new(16).unwrap(),
        metadata_storage: StorageKind::Ssd,
        derived_storage: StorageKind::Ssd,
        search_index_storage: StorageKind::Ssd,
        warnings: Vec::new(),
    }
}

#[test]
fn empty_config_resolves_defaults_and_disable_false_convention() {
    let host = hdd_host();
    let resolved = resolve_with_resources(&proto::Config::default(), &host)
        .expect("empty config must resolve cleanly");

    // All default-enabled features are ON by default
    assert!(resolved.dht.enable_bep42);
    assert!(resolved.dht.enable_incoming_announce_harvesting);
    assert!(resolved.crawler.filter.enable_bep47_padding_filter);
    assert!(!resolved.crawler.filter.reject_invalid_utf8);
    assert!(!resolved.crawler.filter.allow_private);
    assert!(!resolved.logging.json_format);

    assert_eq!(resolved.storage.data_dir, Path::new("./data"));
    assert_eq!(
        resolved.storage.metadata_db_path,
        Path::new("./data/metadata.db")
    );
    assert_eq!(resolved.storage.derived_dir, Path::new("./data/derived"));
    assert_eq!(
        resolved.storage.search_index_dir,
        Path::new("./data/search_index")
    );
    assert_eq!(resolved.storage.sqlite.page_size, SqlitePageSize::B32768);
    assert_eq!(resolved.storage.sqlite.synchronous, SqliteSynchronous::Full);
    assert_eq!(resolved.storage.sqlite.persist_batch_size.get(), 1000);
    assert_eq!(
        resolved.storage.sqlite.persist_batch_interval,
        Duration::from_secs(30)
    );
    assert_eq!(
        resolved.storage.sqlite.wal_checkpoint_interval,
        Duration::from_secs(300)
    );
    assert_eq!(resolved.storage.fjall.cache_size.as_mb(), 128);
    assert_eq!(resolved.storage.fjall.write_buffer_size.as_mb(), 64);
    assert_eq!(resolved.storage.fjall.compaction_workers.get(), 1);
    assert_eq!(resolved.storage.triage_cache.memory_size.as_mb(), 128);

    assert_eq!(DEFAULT_DHT_PORT, 33337);
    assert_eq!(
        Ipv4DhtEndpoint::default().addr(),
        "0.0.0.0:33337".parse().unwrap()
    );
    assert_eq!(
        Ipv6DhtEndpoint::default().addr(),
        "[::]:33337".parse().unwrap()
    );
    assert_eq!(
        resolved.dht.ip_families,
        IpFamilies::DualStack {
            v4: Ipv4DhtEndpoint::default(),
            v6: Ipv6DhtEndpoint::default(),
        }
    );
    assert_eq!(
        resolved
            .dht
            .bootstrap_nodes
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        DEFAULT_BOOTSTRAP_NODES
    );
    assert_eq!(
        DEFAULT_BOOTSTRAP_NODES,
        [
            "router.bittorrent.com:6881",
            "dht.transmissionbt.com:6881",
            "router.utorrent.com:6881",
            "dht.libtorrent.org:25401",
        ]
    );
    assert_eq!(
        resolved.metainfo.transports,
        PeerTransports::Both {
            tcp: TcpTransportConfig {
                connect_timeout: Duration::from_millis(3000)
            },
            utp: UtpTransportConfig {
                connect_timeout: Duration::from_millis(1500)
            },
        }
    );
    assert!(
        (resolved.metainfo.per_ip_limit.rps().get() - 1.0).abs() < f64::EPSILON,
        "expected default metainfo.per_ip_limit.rps == 1.0, got {}",
        resolved.metainfo.per_ip_limit.rps().get()
    );
    assert_eq!(resolved.metainfo.per_ip_limit.burst().get(), 2);
    assert_eq!(
        resolved.api,
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::TcpOnly("127.0.0.1:33336".parse().unwrap()),
            scan_chunk_size: DEFAULT_SCAN_CHUNK_SIZE,
            max_concurrent_searches: DEFAULT_MAX_CONCURRENT_SEARCHES,
            web_ui_dir: None,
        }
    );
    assert_eq!(resolved.logging.level, LogLevel::Info);

    // Idempotence and to_proto() round-trip across differing host resources
    let reparsed = resolve_with_resources(&resolved.to_proto(), &ssd_host())
        .expect("to_proto round-trip must succeed");
    assert_eq!(reparsed, resolved);
}

#[test]
fn search_config_defaults_and_auto_tuning_across_tiers_round_trip() {
    let resolved = resolve_with_resources(&proto::Config::default(), &hdd_host()).unwrap();
    assert_eq!(
        resolved.search,
        SearchConfigResolved::Enabled(SearchIndexConfigResolved {
            writer_memory_mb: MemorySizeMb::new(64, "search.writer_memory_mb").unwrap(),
            merge_threads: NonZeroUsize::new(1).unwrap(),
            commit_batch_size: NonZeroUsize::new(2_000).unwrap(),
            commit_interval: Duration::from_secs(60),
            rebuild_commit_batch_size: NonZeroUsize::new(250_000).unwrap(),
            max_indexed_name_tokens: NonZeroUsize::new(256).unwrap(),
            max_indexed_file_tokens: NonZeroUsize::new(2_048).unwrap(),
            max_token_bytes: NonZeroUsize::new(64).unwrap(),
            name_boost: PositiveF64::new(2.5, "search.name_boost").unwrap(),
            default_ranked_limit: NonZeroUsize::new(100).unwrap(),
            max_ranked_limit: NonZeroUsize::new(10_000).unwrap(),
            hydration_batch_size: NonZeroUsize::new(256).unwrap(),
        })
    );

    let ssd_resolved = resolve_with_resources(&proto::Config::default(), &ssd_host()).unwrap();
    match &ssd_resolved.search {
        SearchConfigResolved::Enabled(cfg) => {
            assert_eq!(cfg.writer_memory_mb.as_mb(), 256);
            assert_eq!(cfg.merge_threads.get(), 4);
        }
        SearchConfigResolved::Disabled => panic!("expected enabled search config"),
    }
    assert_eq!(
        resolve_with_resources(&ssd_resolved.to_proto(), &hdd_host()).unwrap(),
        ssd_resolved
    );
}

#[test]
fn explicit_overrides_take_precedence_over_auto_tuning_and_partial_submessages_preserve_sibling_defaults()
 {
    let raw = proto::Config {
        storage: Some(proto::StorageConfig {
            sqlite: Some(proto::SqliteConfig {
                page_size: Some(16_384),
                ..Default::default()
            }),
            fjall: Some(proto::FjallConfig {
                cache_mb: Some(256),
                ..Default::default()
            }),
            ..Default::default()
        }),
        crawler: Some(proto::CrawlerConfig {
            failed_hash_backoff: Some(proto::BackoffConfig {
                max_retries: Some(5),
                ..Default::default()
            }),
            ..Default::default()
        }),
        dht: Some(proto::DhtConfig {
            outbound_per_ip_limit: Some(proto::RateLimitConfig {
                rps: Some(3.5),
                burst: None,
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let resolved = resolve_with_resources(&raw, &hdd_host()).unwrap();
    // Explicit overrides applied
    assert_eq!(resolved.storage.sqlite.page_size, SqlitePageSize::B16384);
    assert_eq!(resolved.storage.fjall.cache_size.as_mb(), 256);
    assert_eq!(resolved.crawler.failed_hash_backoff.max_retries().get(), 5);
    assert_eq!(resolved.dht.outbound_per_ip_limit.rps().get(), 3.5);
    // Sibling defaults preserved
    assert_eq!(resolved.storage.sqlite.persist_batch_size.get(), 1000);
    assert_eq!(resolved.storage.fjall.compaction_workers.get(), 1);
    assert_eq!(
        resolved.crawler.failed_hash_backoff.initial_delay(),
        Duration::from_secs(3600)
    );
    assert_eq!(resolved.crawler.failed_hash_backoff.multiplier().get(), 4.0);
    assert_eq!(resolved.dht.outbound_per_ip_limit.burst().get(), 4);
}

#[test]
fn valid_some_zero_semantics_are_preserved_distinct_from_defaults() {
    let raw = proto::Config {
        crawler: Some(proto::CrawlerConfig {
            filter: Some(proto::FilterConfig {
                max_files_per_torrent: Some(0),
                min_name_length: Some(0),
                min_total_size_bytes: Some(0),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };

    let resolved = resolve_with_resources(&raw, &hdd_host()).unwrap();
    assert_eq!(resolved.crawler.filter.max_files_per_torrent, 0);
    assert_eq!(resolved.crawler.filter.min_name_length, 0);
    assert_eq!(resolved.crawler.filter.min_total_size_bytes, 0);

    let rt = resolve_with_resources(&resolved.to_proto(), &hdd_host()).unwrap();
    assert_eq!(rt.crawler.filter.max_files_per_torrent, 0);
    assert_eq!(rt.crawler.filter.min_name_length, 0);
}

#[test]
fn storage_paths_and_conflict_detection_handle_normalization_and_boundaries() {
    for bad in ["", "   ", "/tmp/bad\0dir"] {
        for (field, storage) in [
            (
                "storage.data_dir",
                proto::StorageConfig {
                    data_dir: Some(bad.to_owned()),
                    ..Default::default()
                },
            ),
            (
                "storage.metadata_db_path",
                proto::StorageConfig {
                    metadata_db_path: Some(bad.to_owned()),
                    ..Default::default()
                },
            ),
            (
                "storage.derived_dir",
                proto::StorageConfig {
                    derived_dir: Some(bad.to_owned()),
                    ..Default::default()
                },
            ),
            (
                "storage.search_index_dir",
                proto::StorageConfig {
                    search_index_dir: Some(bad.to_owned()),
                    ..Default::default()
                },
            ),
        ] {
            let raw = proto::Config {
                storage: Some(storage),
                ..Default::default()
            };
            assert!(
                matches!(
                    resolve_storage_paths(&raw),
                    Err(ConfigError::InvalidStoragePath { field: f, .. }) if f == field
                ),
                "expected InvalidStoragePath for {field}={bad:?}"
            );
        }
    }

    // Exact equality, nesting both ways, data_dir equality, traversal via .., "." derived_dir
    let conflicts = [
        ("./data", Some("./data/dir"), Some("./data/dir")),
        ("./data", Some("./data/sub/../dir"), Some("./data/dir")),
        ("./data", Some("./data"), Some("./data/derived")),
        (
            "./data",
            Some("./data/derived/meta.db"),
            Some("./data/derived"),
        ),
        ("./data", Some("./data/meta.db"), Some("./data/meta.db/sub")),
        ("./data", Some("./data/meta.db"), Some("./data/derived/..")),
        (".", Some("metadata.db"), Some(".")),
    ];
    for (data, meta, derived) in conflicts {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data.to_owned()),
                metadata_db_path: meta.map(str::to_owned),
                derived_dir: derived.map(str::to_owned),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_storage_paths(&raw),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected conflict for data={data}, meta={meta:?}, derived={derived:?}"
        );
    }

    // Disjoint sibling paths succeed
    let ok_raw = proto::Config {
        storage: Some(proto::StorageConfig {
            data_dir: Some("./data".to_owned()),
            metadata_db_path: Some("/mnt/hdd/bt/metadata.db".to_owned()),
            derived_dir: Some("/mnt/ssd/bt/derived".to_owned()),
            search_index_dir: Some("/mnt/ssd/bt/search_index".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let (meta_p, derived_p, search_p) = resolve_storage_paths(&ok_raw).unwrap();
    assert_eq!(meta_p, Path::new("/mnt/hdd/bt/metadata.db"));
    assert_eq!(derived_p, Path::new("/mnt/ssd/bt/derived"));
    assert_eq!(search_p, Path::new("/mnt/ssd/bt/search_index"));
}

#[test]
fn storage_page_size_and_enum_validation_fail_fast() {
    let host = hdd_host();

    for (ps, valid) in [
        (256, false),
        (512, true),
        (1000, false),
        (65_536, true),
        (131_072, false),
    ] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                sqlite: Some(proto::SqliteConfig {
                    page_size: Some(ps),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            resolve_with_resources(&raw, &host).is_ok(),
            valid,
            "page_size={ps}"
        );
    }

    let bad_sync = proto::Config {
        storage: Some(proto::StorageConfig {
            sqlite: Some(proto::SqliteConfig {
                synchronous: 99,
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(matches!(
        resolve_with_resources(&bad_sync, &host),
        Err(ConfigError::InvalidEnumValue {
            field: "storage.sqlite.synchronous",
            value: 99
        })
    ));

    let bad_lvl = proto::Config {
        logging: Some(proto::LoggingConfig {
            level: 99,
            json_format: false,
        }),
        ..Default::default()
    };
    assert!(matches!(
        resolve_with_resources(&bad_lvl, &host),
        Err(ConfigError::InvalidEnumValue {
            field: "logging.level",
            value: 99
        })
    ));
}

#[test]
fn storage_memory_bounds_and_zero_intervals_fail_fast() {
    let host = hdd_host();

    for (mb, valid) in [
        (0, false),
        (1, true),
        (MAX_MEMORY_MB, true),
        (MAX_MEMORY_MB + 1, false),
    ] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                fjall: Some(proto::FjallConfig {
                    cache_mb: Some(mb),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(
            resolve_with_resources(&raw, &host).is_ok(),
            valid,
            "cache_mb={mb}"
        );
    }
    let max_mem = MemorySizeMb::new(MAX_MEMORY_MB, "test").unwrap();
    assert_eq!(max_mem.as_bytes(), 1024 * 1024 * 1024 * 1024);

    for cfg in [
        proto::Config {
            storage: Some(proto::StorageConfig {
                sqlite: Some(proto::SqliteConfig {
                    persist_batch_size: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::Config {
            storage: Some(proto::StorageConfig {
                sqlite: Some(proto::SqliteConfig {
                    persist_batch_interval_secs: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::Config {
            storage: Some(proto::StorageConfig {
                sqlite: Some(proto::SqliteConfig {
                    wal_checkpoint_interval_secs: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::Config {
            storage: Some(proto::StorageConfig {
                fjall: Some(proto::FjallConfig {
                    write_buffer_mb: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::Config {
            storage: Some(proto::StorageConfig {
                fjall: Some(proto::FjallConfig {
                    compaction_workers: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::Config {
            storage: Some(proto::StorageConfig {
                fjall: Some(proto::FjallConfig {
                    stats_flush_interval_secs: Some(0),
                    ..Default::default()
                }),
                ..Default::default()
            }),
            ..Default::default()
        },
        proto::Config {
            storage: Some(proto::StorageConfig {
                triage_cache: Some(proto::TriageCacheConfig { memory_mb: Some(0) }),
                ..Default::default()
            }),
            ..Default::default()
        },
    ] {
        assert!(resolve_with_resources(&cfg, &host).is_err());
    }
}

#[test]
fn dht_ip_families_and_listen_endpoints_validate() {
    let host = hdd_host();

    let both_disabled = proto::Config {
        dht: Some(proto::DhtConfig {
            disable_ipv4: true,
            disable_ipv6: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(resolve_with_resources(&both_disabled, &host).is_err());

    let v4_only = resolve_with_resources(
        &proto::Config {
            dht: Some(proto::DhtConfig {
                disable_ipv6: true,
                listen_ipv4: Some("192.0.2.1:6882".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert!(matches!(v4_only.dht.ip_families, IpFamilies::V4Only(_)));
    assert_eq!(
        resolve_with_resources(&v4_only.to_proto(), &host).unwrap(),
        v4_only
    );

    let v6_only = resolve_with_resources(
        &proto::Config {
            dht: Some(proto::DhtConfig {
                disable_ipv4: true,
                listen_ipv6: Some("[2001:db8::1]:6883".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert!(matches!(v6_only.dht.ip_families, IpFamilies::V6Only(_)));
    assert_eq!(
        resolve_with_resources(&v6_only.to_proto(), &host).unwrap(),
        v6_only
    );

    for bad_v4 in ["", "0.0.0.0:0", "not-an-ip:6881", "[::]:6881"] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                listen_ipv4: Some(bad_v4.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            resolve_with_resources(&raw, &host).is_err(),
            "bad_v4={bad_v4}"
        );
    }
    for bad_v6 in [
        "",
        "[::]:0",
        "[::ffff:1.2.3.4]:6881",
        "127.0.0.1:6881",
        ":::6881",
    ] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                listen_ipv6: Some(bad_v6.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            resolve_with_resources(&raw, &host).is_err(),
            "bad_v6={bad_v6}"
        );
    }
}

#[test]
fn dht_limits_and_rate_limits_validate() {
    let host = hdd_host();

    for (vn, ok) in [(0, false), (1, true), (256, true), (257, false)] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                virtual_nodes_per_family: Some(vn),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert_eq!(resolve_with_resources(&raw, &host).is_ok(), ok);
    }

    assert!(
        resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    k_bucket_size: Some(64),
                    max_nodes_per_family: Some(64),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_ok()
    );
    assert!(
        resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    k_bucket_size: Some(65),
                    max_nodes_per_family: Some(64),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );

    for bad_rps in [0.0, -0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                inbound_global_limit: Some(proto::RateLimitConfig {
                    rps: Some(bad_rps),
                    burst: Some(10),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(resolve_with_resources(&raw, &host).is_err());
    }
    assert!(
        resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    inbound_per_ip_limit: Some(proto::RateLimitConfig {
                        rps: Some(1.0),
                        burst: Some(0),
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );
}

#[test]
fn bootstrap_node_parsing_and_default_disable_validate() {
    let host = hdd_host();

    assert!(
        resolve_with_resources(
            &proto::Config {
                dht: Some(proto::DhtConfig {
                    disable_default_bootstrap_nodes: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );

    assert!(matches!(
        BootstrapNode::parse("1.2.3.4:6881").unwrap().kind(),
        BootstrapNodeKind::SocketAddr(_)
    ));
    assert!(matches!(
        BootstrapNode::parse("[2001:db8::1]:6881").unwrap().kind(),
        BootstrapNodeKind::SocketAddr(_)
    ));
    assert!(matches!(
        BootstrapNode::parse("router.bittorrent.com:6881")
            .unwrap()
            .kind(),
        BootstrapNodeKind::Domain {
            host: "router.bittorrent.com",
            ..
        }
    ));
    for bad_boot in [
        "",
        ":6881",
        "router.bittorrent.com",
        "router.bittorrent.com:0",
        "router.bittorrent.com:65536",
        "router.bittorrent.com:+6881",
        "1.2.3.4:0",
        "999.999.999.999:6881",
        "[2001:db8::1:6881",
        "2001:db8::1:6881",
        "[router.bittorrent.com]:6881",
        "router.bittorrent.com:6881 ",
        "bad\nhost:6881",
    ] {
        assert!(
            BootstrapNode::parse(bad_boot).is_err(),
            "expected invalid bootstrap node: {bad_boot:?}"
        );
    }
}

#[test]
fn metainfo_transports_size_and_hedging_validate() {
    let host = hdd_host();

    assert!(
        resolve_with_resources(
            &proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    disable_tcp: true,
                    disable_utp: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );

    for (sz, ok) in [
        (0, false),
        (16_383, false),
        (16_384, true),
        (DEFAULT_METADATA_SIZE_BYTES, true),
        (67_108_864, true),
        (67_108_865, false),
    ] {
        if ok {
            let limit = MetadataSizeLimit::new(sz).expect("valid MetadataSizeLimit");
            assert_eq!(limit.get(), sz);
            assert_eq!(limit.get_nonzero().get(), sz);
        } else {
            assert!(MetadataSizeLimit::new(sz).is_err());
        }
        if let Ok(sz_u32) = u32::try_from(sz) {
            let raw = proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    max_metadata_size_bytes: Some(sz_u32),
                    ..Default::default()
                }),
                ..Default::default()
            };
            assert_eq!(resolve_with_resources(&raw, &host).is_ok(), ok);
        }
    }

    assert!(
        resolve_with_resources(
            &proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    hedged_peers_in_flight: Some(6),
                    max_peers_per_torrent: Some(6),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_ok()
    );
    assert!(
        resolve_with_resources(
            &proto::Config {
                metainfo: Some(proto::MetainfoConfig {
                    hedged_peers_in_flight: Some(7),
                    max_peers_per_torrent: Some(6),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );
}

#[test]
fn crawler_backoff_and_filter_bounds_validate() {
    let host = hdd_host();

    for bad_backoff in [
        proto::BackoffConfig {
            initial_delay_secs: Some(0),
            ..Default::default()
        },
        proto::BackoffConfig {
            initial_delay_secs: Some(100),
            max_delay_secs: Some(99),
            ..Default::default()
        },
        proto::BackoffConfig {
            multiplier: Some(0.99),
            ..Default::default()
        },
        proto::BackoffConfig {
            multiplier: Some(f64::NAN),
            ..Default::default()
        },
        proto::BackoffConfig {
            multiplier: Some(f64::INFINITY),
            ..Default::default()
        },
        proto::BackoffConfig {
            multiplier: Some(f64::NEG_INFINITY),
            ..Default::default()
        },
        proto::BackoffConfig {
            max_retries: Some(0),
            ..Default::default()
        },
    ] {
        let raw = proto::Config {
            crawler: Some(proto::CrawlerConfig {
                failed_hash_backoff: Some(bad_backoff),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(resolve_with_resources(&raw, &host).is_err());
    }

    assert!(
        resolve_with_resources(
            &proto::Config {
                crawler: Some(proto::CrawlerConfig {
                    filter: Some(proto::FilterConfig {
                        max_files_per_torrent: Some(10_000),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_ok()
    );
    assert!(
        resolve_with_resources(
            &proto::Config {
                crawler: Some(proto::CrawlerConfig {
                    filter: Some(proto::FilterConfig {
                        max_files_per_torrent: Some(10_001),
                        ..Default::default()
                    }),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );
}

#[test]
fn api_listener_truth_table_covers_all_combinations() {
    let host = hdd_host();

    let default_api = resolve_with_resources(&proto::Config::default(), &host).unwrap();
    assert!(matches!(
        default_api.api,
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::TcpOnly(addr),
            ..
        } if addr == "127.0.0.1:33336".parse::<SocketAddr>().unwrap()
    ));

    let unix_only = resolve_with_resources(
        &proto::Config {
            api: Some(proto::ApiConfig {
                listen_unix: Some("/run/btindexer/api.sock".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert!(matches!(
        unix_only.api,
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::UnixOnly(ref u),
            ..
        } if u.path.as_str() == "/run/btindexer/api.sock" && u.mode.get() == 0o600
    ));
    assert_eq!(
        resolve_with_resources(&unix_only.to_proto(), &host).unwrap(),
        unix_only
    );

    let tcp_only = resolve_with_resources(
        &proto::Config {
            api: Some(proto::ApiConfig {
                listen_addr: Some("127.0.0.1:9090".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert!(matches!(
        tcp_only.api,
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::TcpOnly(addr),
            ..
        } if addr == "127.0.0.1:9090".parse::<SocketAddr>().unwrap()
    ));

    let both = resolve_with_resources(
        &proto::Config {
            api: Some(proto::ApiConfig {
                listen_addr: Some("127.0.0.1:9090".to_owned()),
                listen_unix: Some("/run/btindexer/api.sock".to_owned()),
                unix_socket_mode: Some(0o660),
                scan_chunk_size: Some(8192),
                max_concurrent_searches: Some(16),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert!(matches!(
        both.api,
        ApiConfigResolved::Enabled {
            listeners: ApiListeners::Both { .. },
            ..
        }
    ));
    assert_eq!(
        resolve_with_resources(&both.to_proto(), &host).unwrap(),
        both
    );
}

#[test]
fn api_disable_contradictions_and_uds_boundaries_fail_fast() {
    let host = hdd_host();

    let disabled_ok = resolve_with_resources(
        &proto::Config {
            api: Some(proto::ApiConfig {
                disable_api: true,
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(disabled_ok.api, ApiConfigResolved::Disabled);
    assert_eq!(
        resolve_with_resources(&disabled_ok.to_proto(), &host).unwrap(),
        disabled_ok
    );

    for bad_disabled in [
        proto::ApiConfig {
            disable_api: true,
            listen_addr: Some("127.0.0.1:33336".to_owned()),
            ..Default::default()
        },
        proto::ApiConfig {
            disable_api: true,
            listen_unix: Some("/tmp/api.sock".to_owned()),
            ..Default::default()
        },
        proto::ApiConfig {
            disable_api: true,
            unix_socket_mode: Some(0o600),
            ..Default::default()
        },
        proto::ApiConfig {
            disable_api: true,
            scan_chunk_size: Some(4096),
            ..Default::default()
        },
        proto::ApiConfig {
            disable_api: true,
            max_concurrent_searches: Some(8),
            ..Default::default()
        },
        proto::ApiConfig {
            disable_api: true,
            web_ui_dir: Some("/var/www/btindexer".to_owned()),
            ..Default::default()
        },
    ] {
        assert!(matches!(
            resolve_with_resources(
                &proto::Config {
                    api: Some(bad_disabled),
                    ..Default::default()
                },
                &host
            ),
            Err(ConfigError::InvalidConstraint(_))
        ));
    }

    let len_107 = format!("/{}", "a".repeat(106));
    let len_108 = format!("/{}", "a".repeat(107));
    assert!(UnixSocketPath::parse(&len_107).is_ok());
    assert!(UnixSocketPath::parse(&len_108).is_err());
    assert!(UnixSocketPath::parse("/tmp/dir/").is_err());
    assert!(UnixSocketPath::parse("\0abstract").is_err());
    assert!(UnixSocketPath::parse("/tmp/a\0b").is_err());
    assert!(UnixSocketPath::parse("").is_err());

    assert!(UnixSocketMode::new(0).is_err());
    assert!(UnixSocketMode::new(0o001).is_ok());
    assert!(UnixSocketMode::new(0o600).is_ok());
    assert!(UnixSocketMode::new(0o777).is_ok());
    assert!(UnixSocketMode::new(0o1000).is_err());

    assert!(
        resolve_with_resources(
            &proto::Config {
                api: Some(proto::ApiConfig {
                    unix_socket_mode: Some(0o600),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host
        )
        .is_err()
    );
}

#[test]
fn peer_transports_single_protocol_variants_and_round_trip() {
    let host = hdd_host();

    let tcp_only = resolve_with_resources(
        &proto::Config {
            metainfo: Some(proto::MetainfoConfig {
                disable_utp: true,
                tcp_connect_timeout_ms: Some(4500),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(
        tcp_only.metainfo.transports,
        PeerTransports::TcpOnly(TcpTransportConfig {
            connect_timeout: Duration::from_millis(4500),
        })
    );
    assert_eq!(
        resolve_with_resources(&tcp_only.to_proto(), &host).unwrap(),
        tcp_only
    );

    let utp_only = resolve_with_resources(
        &proto::Config {
            metainfo: Some(proto::MetainfoConfig {
                disable_tcp: true,
                utp_connect_timeout_ms: Some(5500),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(
        utp_only.metainfo.transports,
        PeerTransports::UtpOnly(UtpTransportConfig {
            connect_timeout: Duration::from_millis(5500),
        })
    );
    assert_eq!(
        resolve_with_resources(&utp_only.to_proto(), &host).unwrap(),
        utp_only
    );
}

#[test]
fn api_listen_addr_and_tuning_zero_values_fail_fast() {
    let host = hdd_host();

    let cases = [
        (
            "empty listen_addr",
            proto::ApiConfig {
                listen_addr: Some(String::new()),
                ..Default::default()
            },
        ),
        (
            "whitespace listen_addr",
            proto::ApiConfig {
                listen_addr: Some("   ".to_owned()),
                ..Default::default()
            },
        ),
        (
            "malformed listen_addr",
            proto::ApiConfig {
                listen_addr: Some("not-an-ip:8080".to_owned()),
                ..Default::default()
            },
        ),
        (
            "scan_chunk_size == 0",
            proto::ApiConfig {
                scan_chunk_size: Some(0),
                ..Default::default()
            },
        ),
        (
            "max_concurrent_searches == 0",
            proto::ApiConfig {
                max_concurrent_searches: Some(0),
                ..Default::default()
            },
        ),
    ];

    for (label, api) in cases {
        let raw = proto::Config {
            api: Some(api),
            ..Default::default()
        };
        assert!(
            resolve_with_resources(&raw, &host).is_err(),
            "expected error for {label}"
        );
    }
}

#[test]
fn dht_zero_numeric_fields_fail_fast() {
    let host = hdd_host();

    let cases = [
        (
            "dht.k_bucket_size",
            proto::DhtConfig {
                k_bucket_size: Some(0),
                ..Default::default()
            },
        ),
        (
            "dht.max_nodes_per_family",
            proto::DhtConfig {
                max_nodes_per_family: Some(0),
                ..Default::default()
            },
        ),
        (
            "dht.query_timeout_ms",
            proto::DhtConfig {
                query_timeout_ms: Some(0),
                ..Default::default()
            },
        ),
        (
            "dht.bep51_interval_clamp_secs",
            proto::DhtConfig {
                bep51_interval_clamp_secs: Some(0),
                ..Default::default()
            },
        ),
        (
            "dht.bep51_zero_yield_backoff_secs",
            proto::DhtConfig {
                bep51_zero_yield_backoff_secs: Some(0),
                ..Default::default()
            },
        ),
        (
            "dht.find_node_target_rotate_secs",
            proto::DhtConfig {
                find_node_target_rotate_secs: Some(0),
                ..Default::default()
            },
        ),
    ];

    for (field, dht) in cases {
        let raw = proto::Config {
            dht: Some(dht),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidIntegerField { field: f, .. }) if f == field
            ),
            "expected InvalidIntegerField for {field}"
        );
    }
}

#[test]
fn metainfo_zero_numeric_fields_fail_fast() {
    let host = hdd_host();

    let metainfo_cases = [
        (
            "metainfo.tcp_connect_timeout_ms",
            proto::MetainfoConfig {
                tcp_connect_timeout_ms: Some(0),
                ..Default::default()
            },
        ),
        (
            "metainfo.utp_connect_timeout_ms",
            proto::MetainfoConfig {
                utp_connect_timeout_ms: Some(0),
                ..Default::default()
            },
        ),
        (
            "metainfo.fetch_timeout_ms",
            proto::MetainfoConfig {
                fetch_timeout_ms: Some(0),
                ..Default::default()
            },
        ),
        (
            "metainfo.hedged_peers_in_flight",
            proto::MetainfoConfig {
                hedged_peers_in_flight: Some(0),
                ..Default::default()
            },
        ),
        (
            "metainfo.max_peers_per_torrent",
            proto::MetainfoConfig {
                max_peers_per_torrent: Some(0),
                ..Default::default()
            },
        ),
    ];
    for (field, metainfo) in metainfo_cases {
        let raw = proto::Config {
            metainfo: Some(metainfo),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidIntegerField { field: f, .. }) if f == field
            ),
            "expected InvalidIntegerField for {field}"
        );
    }
}

#[test]
fn crawler_zero_numeric_fields_fail_fast() {
    let host = hdd_host();

    let crawler_cases = [
        (
            "crawler.find_node_concurrency",
            proto::CrawlerConfig {
                find_node_concurrency: Some(0),
                ..Default::default()
            },
        ),
        (
            "crawler.sample_concurrency",
            proto::CrawlerConfig {
                sample_concurrency: Some(0),
                ..Default::default()
            },
        ),
        (
            "crawler.get_peers_concurrency",
            proto::CrawlerConfig {
                get_peers_concurrency: Some(0),
                ..Default::default()
            },
        ),
        (
            "crawler.metadata_fetch_concurrency",
            proto::CrawlerConfig {
                metadata_fetch_concurrency: Some(0),
                ..Default::default()
            },
        ),
        (
            "crawler.channel_capacity",
            proto::CrawlerConfig {
                channel_capacity: Some(0),
                ..Default::default()
            },
        ),
        (
            "crawler.triage_batch_size",
            proto::CrawlerConfig {
                triage_batch_size: Some(0),
                ..Default::default()
            },
        ),
        (
            "crawler.triage_batch_wait_ms",
            proto::CrawlerConfig {
                triage_batch_wait_ms: Some(0),
                ..Default::default()
            },
        ),
    ];
    for (field, crawler) in crawler_cases {
        let raw = proto::Config {
            crawler: Some(crawler),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidIntegerField { field: f, .. }) if f == field
            ),
            "expected InvalidIntegerField for {field}"
        );
    }
}

#[test]
fn dht_node_persistence_defaults_and_disable_validate() {
    let host = hdd_host();

    // Default config enables persistence inside data_dir with cap min(4000, 2000) = 2000
    let default_resolved = resolve_with_resources(&proto::Config::default(), &host).unwrap();
    assert_eq!(
        default_resolved.dht.node_persistence,
        NodePersistenceConfig::Enabled {
            path: PathBuf::from("./data/dht_nodes.pb"),
            max_nodes_per_family: NonZeroUsize::new(DEFAULT_MAX_PERSISTED_NODES_CAP).unwrap(),
        }
    );

    // Custom data_dir and smaller max_nodes_per_family cap default persistence cap
    let capped = resolve_with_resources(
        &proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some("/var/lib/bt".to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                max_nodes_per_family: Some(500),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(
        capped.dht.node_persistence,
        NodePersistenceConfig::Enabled {
            path: PathBuf::from("/var/lib/bt/dht_nodes.pb"),
            max_nodes_per_family: NonZeroUsize::new(500).unwrap(),
        }
    );
    assert_eq!(
        resolve_with_resources(&capped.to_proto(), &host).unwrap(),
        capped
    );

    // Larger max_nodes_per_family still defaults persistence cap to 2000
    let uncapped = resolve_with_resources(
        &proto::Config {
            dht: Some(proto::DhtConfig {
                max_nodes_per_family: Some(5000),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(
        uncapped.dht.node_persistence,
        NodePersistenceConfig::Enabled {
            path: PathBuf::from("./data/dht_nodes.pb"),
            max_nodes_per_family: NonZeroUsize::new(DEFAULT_MAX_PERSISTED_NODES_CAP).unwrap(),
        }
    );

    // disable_node_persistence: true resolves to Disabled and round-trips
    let disabled = resolve_with_resources(
        &proto::Config {
            dht: Some(proto::DhtConfig {
                disable_node_persistence: true,
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(
        disabled.dht.node_persistence,
        NodePersistenceConfig::Disabled
    );
    assert_eq!(
        resolve_with_resources(&disabled.to_proto(), &host).unwrap(),
        disabled
    );
}

#[test]
fn dht_node_persistence_disable_contradictions_and_cap_bounds_validate() {
    let host = hdd_host();

    // disable_node_persistence: true with explicit path or cap -> InvalidConstraint
    for bad_disabled in [
        proto::DhtConfig {
            disable_node_persistence: true,
            persisted_nodes_path: Some("/tmp/dht_nodes.pb".to_owned()),
            ..Default::default()
        },
        proto::DhtConfig {
            disable_node_persistence: true,
            max_persisted_nodes_per_family: Some(100),
            ..Default::default()
        },
        proto::DhtConfig {
            disable_node_persistence: true,
            persisted_nodes_path: Some("/tmp/dht_nodes.pb".to_owned()),
            max_persisted_nodes_per_family: Some(100),
            ..Default::default()
        },
    ] {
        let raw = proto::Config {
            dht: Some(bad_disabled),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidConstraint(_))
            ),
            "expected InvalidConstraint for disabled persistence with explicit overrides"
        );
    }

    // max_persisted_nodes_per_family bounds [1, 65_536]
    for (cap, valid) in [
        (0, false),
        (1, true),
        (u32::try_from(MAX_PERSISTED_NODES_PER_FAMILY).unwrap(), true),
        (
            u32::try_from(MAX_PERSISTED_NODES_PER_FAMILY + 1).unwrap(),
            false,
        ),
    ] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                max_persisted_nodes_per_family: Some(cap),
                ..Default::default()
            }),
            ..Default::default()
        };
        let res = resolve_with_resources(&raw, &host);
        if valid {
            let cfg = res.unwrap_or_else(|e| panic!("expected ok for cap={cap}: {e}"));
            assert_eq!(
                cfg.dht.node_persistence,
                NodePersistenceConfig::Enabled {
                    path: PathBuf::from("./data/dht_nodes.pb"),
                    max_nodes_per_family: NonZeroUsize::new(usize::try_from(cap).unwrap()).unwrap(),
                }
            );
            assert_eq!(resolve_with_resources(&cfg.to_proto(), &host).unwrap(), cfg);
        } else {
            assert!(
                matches!(
                    res,
                    Err(ConfigError::InvalidIntegerField {
                        field: "dht.max_persisted_nodes_per_family",
                        ..
                    })
                ),
                "expected InvalidIntegerField for cap={cap}"
            );
        }
    }
}

#[test]
fn dht_persisted_nodes_path_syntax_rejects_invalid_and_directory_paths() {
    let host = hdd_host();

    for bad in [
        "",
        "   ",
        "/tmp/bad\0nodes.pb",
        "/tmp/dir/",
        "foo\\",
        ".",
        "..",
        "foo/.",
        "foo\\.",
        "foo/..",
        "a/b/../..",
        "/",
        "\\",
    ] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: Some(bad.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidStoragePath {
                    field: "dht.persisted_nodes_path",
                    ..
                })
            ),
            "expected InvalidStoragePath for persisted_nodes_path={bad:?}"
        );
    }

    for good in [
        "dht_nodes.pb",
        ".hidden.pb",
        "foo/file.",
        "./data/custom nodes 日本語.pb",
        "a/../b.pb",
    ] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: Some(good.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let cfg = resolve_with_resources(&raw, &host)
            .unwrap_or_else(|e| panic!("expected ok for persisted_nodes_path={good:?}: {e}"));
        assert_eq!(resolve_with_resources(&cfg.to_proto(), &host).unwrap(), cfg);
    }
}

fn assert_storage_path_conflicts(
    cases: &[(&str, Option<&str>, Option<&str>, &str)],
    host: &HostResources,
) {
    for &(data_dir, meta, derived, persisted) in cases {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data_dir.to_owned()),
                metadata_db_path: meta.map(str::to_owned),
                derived_dir: derived.map(str::to_owned),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: Some(persisted.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for data={data_dir}, meta={meta:?}, derived={derived:?}, persisted={persisted}"
        );
    }
}

#[test]
fn dht_persisted_nodes_path_data_dir_and_metadata_conflicts_fail_fast() {
    let host = hdd_host();

    // Valid baseline: persisted_nodes_path inside data_dir (including "." data_dir)
    for (data_dir, persisted) in [
        ("./data", Some("./data/dht_nodes.pb")),
        ("./data", Some("./data/sub/dht_nodes.pb")),
        (".", Some("dht_nodes.pb")),
    ] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data_dir.to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: persisted.map(str::to_owned),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            resolve_with_resources(&raw, &host).is_ok(),
            "expected ok for data_dir={data_dir}, persisted={persisted:?}"
        );
    }

    assert_storage_path_conflicts(
        &[
            ("./data", None, None, "./data"),
            ("./data/sub", None, None, "./data"),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db/nodes.pb",
            ),
            ("./data", Some("./data/sub/metadata.db"), None, "./data/sub"),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-wal",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-shm",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-journal",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-wal/nodes.pb",
            ),
        ],
        &host,
    );
}

#[test]
fn dht_persisted_nodes_path_derived_and_relative_conflicts_fail_fast() {
    let host = hdd_host();

    assert_storage_path_conflicts(
        &[
            ("./data", None, Some("./data/derived"), "./data/derived"),
            (
                "./data",
                None,
                Some("./data/derived"),
                "./data/derived/dht_nodes.pb",
            ),
            ("./data", None, Some("./data/derived/sub"), "./data/derived"),
            (
                "./data",
                None,
                Some("./data/derived"),
                "./data/derived.lock",
            ),
            (
                "./data",
                None,
                Some("./data/derived"),
                "./data/derived.lock/nodes.pb",
            ),
            (".", Some("meta.db"), Some("derived"), "derived/nodes.pb"),
            (".", Some("meta.db"), Some("derived"), "derived.lock"),
            (".", Some("meta.db"), Some("derived"), "meta.db-wal"),
        ],
        &host,
    );
}

#[test]
fn dht_persisted_nodes_path_api_unix_conflicts_fail_fast() {
    let host = hdd_host();

    // Conflicts with api.listen_unix for both default and explicit paths, UnixOnly & Both
    let api_conflicts = [
        // Default <data_dir>/dht_nodes.pb vs api.listen_unix (UnixOnly)
        ("./data", None, None, "./data/dht_nodes.pb"),
        (".", None, None, "dht_nodes.pb"),
        // Default <data_dir>/dht_nodes.pb vs api.listen_unix (Both)
        (
            "./data",
            None,
            Some("127.0.0.1:33336"),
            "./data/dht_nodes.pb/api.sock",
        ),
        // Explicit persisted_nodes_path vs api.listen_unix (bidirectional)
        ("./data", Some("/run/bt/nodes.pb"), None, "/run/bt/nodes.pb"),
        ("./data", Some("/run/bt/dir/nodes.pb"), None, "/run/bt/dir"),
        (
            "./data",
            Some("/run/bt/dir"),
            Some("127.0.0.1:33336"),
            "/run/bt/dir/api.sock",
        ),
    ];
    for (data_dir, persisted, listen_addr, listen_unix) in api_conflicts {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data_dir.to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: persisted.map(str::to_owned),
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_addr: listen_addr.map(str::to_owned),
                listen_unix: Some(listen_unix.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for data={data_dir}, persisted={persisted:?}, listen_addr={listen_addr:?}, listen_unix={listen_unix}"
        );
    }

    // Disabled node persistence does not conflict with default path
    let disabled_no_conflict = proto::Config {
        dht: Some(proto::DhtConfig {
            disable_node_persistence: true,
            ..Default::default()
        }),
        api: Some(proto::ApiConfig {
            listen_unix: Some("./data/dht_nodes.pb".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(resolve_with_resources(&disabled_no_conflict, &host).is_ok());
}

struct SearchIntBoundaryCase {
    label: &'static str,
    values: &'static [(u32, bool)],
    make_cfg: fn(u32) -> proto::SearchConfig,
}

#[test]
fn search_config_disable_contradictions_fail_fast() {
    let host = hdd_host();

    let disabled = resolve_with_resources(
        &proto::Config {
            search: Some(proto::SearchConfig {
                disable_search_index: true,
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    assert_eq!(disabled.search, SearchConfigResolved::Disabled);
    assert_eq!(
        resolve_with_resources(&disabled.to_proto(), &ssd_host()).unwrap(),
        disabled
    );

    let disabled_contradictions = [
        proto::SearchConfig {
            disable_search_index: true,
            writer_memory_mb: Some(64),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            merge_threads: Some(1),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            commit_batch_size: Some(2_000),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            commit_interval_secs: Some(60),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            rebuild_commit_batch_size: Some(250_000),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            max_indexed_name_tokens: Some(256),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            max_indexed_file_tokens: Some(2_048),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            max_token_bytes: Some(64),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            name_boost: Some(2.5),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            default_ranked_limit: Some(100),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            max_ranked_limit: Some(10_000),
            ..Default::default()
        },
        proto::SearchConfig {
            disable_search_index: true,
            hydration_batch_size: Some(256),
            ..Default::default()
        },
    ];
    for bad_disabled in disabled_contradictions {
        assert!(
            matches!(
                resolve_with_resources(
                    &proto::Config {
                        search: Some(bad_disabled),
                        ..Default::default()
                    },
                    &host
                ),
                Err(ConfigError::InvalidConstraint(_))
            ),
            "expected InvalidConstraint when tuning field set with disable_search_index: true"
        );
    }
}

fn assert_search_int_boundaries(cases: &[SearchIntBoundaryCase], host: &HostResources) {
    for case in cases {
        for &(v, ok) in case.values {
            let res = resolve_with_resources(
                &proto::Config {
                    search: Some((case.make_cfg)(v)),
                    ..Default::default()
                },
                host,
            );
            assert_eq!(res.is_ok(), ok, "{}={v} -> {res:?}", case.label);
        }
    }
}

#[test]
fn search_config_indexing_integer_boundaries_validate() {
    let host = hdd_host();
    let cases = [
        SearchIntBoundaryCase {
            label: "search.writer_memory_mb",
            values: &[(15, false), (16, true), (4_096, true), (4_097, false)],
            make_cfg: |v| proto::SearchConfig {
                writer_memory_mb: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.merge_threads",
            values: &[(0, false), (1, true), (16, true), (17, false)],
            make_cfg: |v| proto::SearchConfig {
                merge_threads: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.commit_batch_size",
            values: &[(0, false), (1, true), (1_000_000, true), (1_000_001, false)],
            make_cfg: |v| proto::SearchConfig {
                commit_batch_size: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.commit_interval_secs",
            values: &[(0, false), (1, true), (86_400, true), (86_401, false)],
            make_cfg: |v| proto::SearchConfig {
                commit_interval_secs: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.rebuild_commit_batch_size",
            values: &[
                (999, false),
                (1_000, true),
                (5_000_000, true),
                (5_000_001, false),
            ],
            make_cfg: |v| proto::SearchConfig {
                rebuild_commit_batch_size: Some(v),
                ..Default::default()
            },
        },
    ];
    assert_search_int_boundaries(&cases, &host);
}

#[test]
fn search_config_token_and_limit_integer_boundaries_validate() {
    let host = hdd_host();
    let cases = [
        SearchIntBoundaryCase {
            label: "search.max_indexed_name_tokens",
            values: &[(0, false), (1, true), (65_536, true), (65_537, false)],
            make_cfg: |v| proto::SearchConfig {
                max_indexed_name_tokens: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.max_indexed_file_tokens",
            values: &[(0, false), (1, true), (65_536, true), (65_537, false)],
            make_cfg: |v| proto::SearchConfig {
                max_indexed_file_tokens: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.max_token_bytes",
            values: &[(7, false), (8, true), (1_024, true), (1_025, false)],
            make_cfg: |v| proto::SearchConfig {
                max_token_bytes: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.default_ranked_limit",
            values: &[(0, false), (1, true), (10_000, true), (10_001, false)],
            make_cfg: |v| proto::SearchConfig {
                default_ranked_limit: Some(v),
                max_ranked_limit: Some(10_000),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.max_ranked_limit",
            values: &[(0, false), (100, true), (100_000, true), (100_001, false)],
            make_cfg: |v| proto::SearchConfig {
                default_ranked_limit: Some(1),
                max_ranked_limit: Some(v),
                ..Default::default()
            },
        },
        SearchIntBoundaryCase {
            label: "search.hydration_batch_size",
            values: &[(0, false), (1, true), (10_000, true), (10_001, false)],
            make_cfg: |v| proto::SearchConfig {
                hydration_batch_size: Some(v),
                ..Default::default()
            },
        },
    ];
    assert_search_int_boundaries(&cases, &host);
}

#[test]
fn search_config_ranked_limit_ordering_and_name_boost_validate() {
    let host = hdd_host();

    assert!(
        resolve_with_resources(
            &proto::Config {
                search: Some(proto::SearchConfig {
                    default_ranked_limit: Some(100_000),
                    max_ranked_limit: Some(100_000),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        )
        .is_ok()
    );

    assert!(matches!(
        resolve_with_resources(
            &proto::Config {
                search: Some(proto::SearchConfig {
                    default_ranked_limit: Some(101),
                    max_ranked_limit: Some(100),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        ),
        Err(ConfigError::InvalidConstraint(_))
    ));

    for (boost, ok) in [
        (0.0, false),
        (-0.0, false),
        (-1.0, false),
        (f64::NAN, false),
        (f64::INFINITY, false),
        (f64::NEG_INFINITY, false),
        (0.001, true),
        (100.0, true),
        (100.01, false),
    ] {
        let res = resolve_with_resources(
            &proto::Config {
                search: Some(proto::SearchConfig {
                    name_boost: Some(boost),
                    ..Default::default()
                }),
                ..Default::default()
            },
            &host,
        );
        assert_eq!(res.is_ok(), ok, "name_boost={boost} -> {res:?}");
    }
}

fn assert_search_storage_conflicts(
    cases: &[(&str, Option<&str>, Option<&str>, &str)],
    host: &HostResources,
) {
    for &(data_dir, meta, derived, search) in cases {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data_dir.to_owned()),
                metadata_db_path: meta.map(str::to_owned),
                derived_dir: derived.map(str::to_owned),
                search_index_dir: Some(search.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_storage_paths(&raw),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for data={data_dir}, meta={meta:?}, derived={derived:?}, search={search}"
        );
        assert!(matches!(
            resolve_with_resources(&raw, host),
            Err(ConfigError::StoragePathConflict { .. })
        ));
    }
}

#[test]
fn search_index_dir_and_lock_data_and_meta_conflicts_fail_fast() {
    let host = hdd_host();
    assert_search_storage_conflicts(
        &[
            ("./data", None, None, "./data"),
            ("./data/sub", None, None, "./data"),
            ("./data", None, None, "."),
            ("./data.lock", None, None, "./data"),
            ("./data.lock/sub", None, None, "./data"),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db/sub",
            ),
            (
                "./data",
                Some("./data/search/meta.db"),
                None,
                "./data/search",
            ),
            ("./data", Some("./data/search"), None, "./data/search-wal"),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-wal",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-shm",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-journal",
            ),
            ("./data", Some("./data/search.lock"), None, "./data/search"),
            (
                "./data",
                Some("./data/search.lock/meta.db"),
                None,
                "./data/search",
            ),
            (
                "./data",
                Some("./data/metadata.db"),
                None,
                "./data/metadata.db-wal/search",
            ),
        ],
        &host,
    );
}

#[test]
fn search_index_dir_and_lock_derived_conflicts_fail_fast() {
    let host = hdd_host();
    assert_search_storage_conflicts(
        &[
            ("./data", None, Some("./data/derived"), "./data/derived"),
            ("./data", None, Some("./data/derived"), "./data/derived/sub"),
            (
                "./data",
                None,
                Some("./data/search/derived"),
                "./data/search",
            ),
            (
                "./data",
                None,
                Some("./data/derived"),
                "./data/derived.lock",
            ),
            (
                "./data",
                None,
                Some("./data/derived"),
                "./data/derived.lock/sub",
            ),
            ("./data", None, Some("./data/search.lock"), "./data/search"),
            (
                "./data",
                None,
                Some("./data/search.lock/derived"),
                "./data/search",
            ),
            (
                "./data",
                None,
                Some("./data/search.lock"),
                "./data/search.lock",
            ),
        ],
        &host,
    );
}

#[test]
fn search_index_dir_and_lock_cross_subsystem_conflicts_fail_fast() {
    let host = hdd_host();

    for (search, persisted) in [
        ("./data/search_index", "./data/search_index"),
        ("./data/search_index", "./data/search_index/nodes.pb"),
        ("./data/search_index/sub", "./data/search_index"),
        ("./data/search_index", "./data/search_index.lock"),
        ("./data/search_index", "./data/search_index.lock/nodes.pb"),
        ("./data/search_index.lock/sub", "./data/search_index.lock"),
    ] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some("./data".to_owned()),
                search_index_dir: Some(search.to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: Some(persisted.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for search={search}, persisted={persisted}"
        );
    }

    for (disable_persist, search, listen_unix) in [
        (false, "./data/search_index", "./data/search_index"),
        (true, "./data/search_index", "./data/search_index"),
        (true, "./data/search_index", "./data/search_index/api.sock"),
        (true, "./data/search_index/sub", "./data/search_index"),
        (true, "./data/search_index", "./data/search_index.lock"),
        (
            true,
            "./data/search_index",
            "./data/search_index.lock/api.sock",
        ),
    ] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some("./data".to_owned()),
                search_index_dir: Some(search.to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                disable_node_persistence: disable_persist,
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_unix: Some(listen_unix.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for disable_persist={disable_persist}, search={search}, listen_unix={listen_unix}"
        );
    }
}

#[test]
fn web_ui_dir_parse_and_from_cli_path_validate_boundaries_and_preserve_verbatim() {
    let host = hdd_host();

    for bad in ["", " ", "   ", "\t\n", "/tmp/bad\0ui", "\0", " \0 "] {
        assert!(
            matches!(
                WebUiDir::parse(bad),
                Err(ConfigError::InvalidWebUiDir { .. })
            ),
            "WebUiDir::parse({bad:?}) must fail"
        );
        assert!(
            matches!(
                WebUiDir::from_cli_path(Path::new(bad)),
                Err(ConfigError::InvalidWebUiDir { .. })
            ),
            "WebUiDir::from_cli_path({bad:?}) must fail"
        );

        let raw = proto::Config {
            api: Some(proto::ApiConfig {
                web_ui_dir: Some(bad.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidWebUiDir { .. })
            ),
            "resolve_with_resources must propagate InvalidWebUiDir for {bad:?}"
        );
    }

    for good in [
        "webui",
        "./webui",
        "/var/www/btindexer",
        "/srv/web ui/dist",
        "/srv/webui-日本語",
        "../relative/dist",
        " /srv/ui ",
    ] {
        let parsed = WebUiDir::parse(good).expect("valid config path");
        assert_eq!(parsed.as_path(), Path::new(good));

        let from_cli = WebUiDir::from_cli_path(Path::new(good)).expect("valid CLI path");
        assert_eq!(from_cli, parsed);
        assert_eq!(from_cli.into_path_buf(), PathBuf::from(good));
    }

    #[cfg(unix)]
    {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let non_utf8 = Path::new(OsStr::from_bytes(b"/srv/ui-\xff"));
        let ok = WebUiDir::from_cli_path(non_utf8).expect("non-UTF-8 CLI path allowed");
        assert_eq!(ok.as_path(), non_utf8);

        let non_utf8_nul = Path::new(OsStr::from_bytes(b"/srv/ui-\xff\0"));
        assert!(matches!(
            WebUiDir::from_cli_path(non_utf8_nul),
            Err(ConfigError::InvalidWebUiDir { .. })
        ));
    }
}

#[test]
fn is_same_or_descendant_handles_normalization_roots_parents_and_boundaries() {
    let cases = [
        // Equality & descendants
        ("/a/b", "/a/b", true),
        ("data", "data", true),
        (".", ".", true),
        ("/", "/", true),
        ("..", "..", true),
        ("/a/b/c", "/a/b", true),
        ("data/sub", "data", true),
        // Sibling prefix non-collisions
        ("/mnt/data2", "/mnt/data", false),
        ("/mnt/hdd/metadata.db-wal", "/mnt/hdd/metadata.db", false),
        ("../webui2", "../webui", false),
        // Unnormalized . / ..
        ("./data/webui", "data", true),
        ("/a/b/../c", "/a/b", false),
        ("/a/b/../c", "/a", true),
        ("./../outside", ".", false),
        // Relative . / .. / ../.. ancestors
        ("data", ".", true),
        ("../other", ".", false),
        ("data", "..", true),
        ("../other", "..", true),
        ("../../other", "..", false),
        ("data", "../..", true),
        ("../other", "../..", true),
        ("../../other", "../..", true),
        ("../../../other", "../..", false),
        // Relative ancestor with normal component does not match unrelated relative paths
        ("./data", "../webui", false),
        ("../webui/dist", "../webui", true),
        // POSIX root / contains both relative and absolute non-prefix paths
        ("/foo", "/", true),
        ("data", "/", true),
        (".", "/", true),
        ("..", "/", true),
        // Empty paths & absolute-vs-relative non-root
        ("", "/", false),
        ("/", "", false),
        ("", "", false),
        ("/var/data", "var", false),
        ("data", "/data", false),
    ];

    for (candidate, ancestor, expected) in cases {
        assert_eq!(
            is_same_or_descendant(Path::new(candidate), Path::new(ancestor)),
            expected,
            "is_same_or_descendant({candidate:?}, {ancestor:?}) expected {expected}"
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn collect_protected_runtime_paths_tracks_all_enabled_subsystems_and_omits_disabled() {
    let host = hdd_host();
    let all_enabled = resolve_with_resources(
        &proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some("/srv/data".to_owned()),
                metadata_db_path: Some("/mnt/hdd/metadata.db".to_owned()),
                derived_dir: Some("/mnt/ssd/derived".to_owned()),
                search_index_dir: Some("/mnt/ssd/search_index".to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: Some("/var/lib/bt/nodes.pb".to_owned()),
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_addr: Some("127.0.0.1:33336".to_owned()),
                listen_unix: Some("/run/bt/api.sock".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();

    let collected =
        collect_protected_runtime_paths(&all_enabled.storage, &all_enabled.dht, &all_enabled.api);
    let expected = vec![
        ("storage.data_dir", PathBuf::from("/srv/data")),
        (
            "storage.metadata_db_path",
            PathBuf::from("/mnt/hdd/metadata.db"),
        ),
        (
            "SQLite sidecar path",
            PathBuf::from("/mnt/hdd/metadata.db-wal"),
        ),
        (
            "SQLite sidecar path",
            PathBuf::from("/mnt/hdd/metadata.db-shm"),
        ),
        (
            "SQLite sidecar path",
            PathBuf::from("/mnt/hdd/metadata.db-journal"),
        ),
        ("storage.derived_dir", PathBuf::from("/mnt/ssd/derived")),
        (
            "derived_dir lock path",
            PathBuf::from("/mnt/ssd/derived.lock"),
        ),
        (
            "storage.search_index_dir",
            PathBuf::from("/mnt/ssd/search_index"),
        ),
        (
            "search_index_dir lock path",
            PathBuf::from("/mnt/ssd/search_index.lock"),
        ),
        ("api.listen_unix", PathBuf::from("/run/bt/api.sock")),
        (
            "dht.persisted_nodes_path",
            PathBuf::from("/var/lib/bt/nodes.pb"),
        ),
    ];
    assert_eq!(collected, expected);
    assert!(
        !collected.iter().any(|(_, p)| p == Path::new("/mnt/hdd")),
        "metadata_db_path.parent() must not be included"
    );

    // NodePersistenceConfig::Disabled omits dht.persisted_nodes_path;
    // ApiConfigResolved::Disabled and TcpOnly omit api.listen_unix.
    let mut disabled_opts = all_enabled.clone();
    disabled_opts.dht.node_persistence = NodePersistenceConfig::Disabled;
    disabled_opts.api = ApiConfigResolved::Disabled;
    let disabled_paths = collect_protected_runtime_paths(
        &disabled_opts.storage,
        &disabled_opts.dht,
        &disabled_opts.api,
    );
    assert!(
        !disabled_paths
            .iter()
            .any(|(l, _)| *l == "dht.persisted_nodes_path")
    );
    assert!(!disabled_paths.iter().any(|(l, _)| *l == "api.listen_unix"));

    let tcp_only = resolve_with_resources(&proto::Config::default(), &host).unwrap();
    let tcp_paths =
        collect_protected_runtime_paths(&tcp_only.storage, &tcp_only.dht, &tcp_only.api);
    assert!(!tcp_paths.iter().any(|(l, _)| *l == "api.listen_unix"));
    assert!(
        tcp_paths
            .iter()
            .any(|(l, _)| *l == "dht.persisted_nodes_path")
    );

    let unix_only = resolve_with_resources(
        &proto::Config {
            api: Some(proto::ApiConfig {
                listen_unix: Some("/run/bt/only.sock".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .unwrap();
    let unix_paths =
        collect_protected_runtime_paths(&unix_only.storage, &unix_only.dht, &unix_only.api);
    assert!(unix_paths.contains(&("api.listen_unix", PathBuf::from("/run/bt/only.sock"))));
}

struct WebUiOverlapCase<'a> {
    data_dir: &'a str,
    meta: Option<&'a str>,
    derived: Option<&'a str>,
    search: Option<&'a str>,
    persisted: Option<&'a str>,
    listen_unix: Option<&'a str>,
    web_ui_dir: &'a str,
}

impl<'a> WebUiOverlapCase<'a> {
    const fn new(
        data_dir: &'a str,
        meta: Option<&'a str>,
        derived: Option<&'a str>,
        search: Option<&'a str>,
        persisted: Option<&'a str>,
        listen_unix: Option<&'a str>,
        web_ui_dir: &'a str,
    ) -> Self {
        Self {
            data_dir,
            meta,
            derived,
            search,
            persisted,
            listen_unix,
            web_ui_dir,
        }
    }
}

fn assert_web_ui_overlap_cases(cases: &[WebUiOverlapCase<'_>], host: &HostResources) {
    for c in cases {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(c.data_dir.to_owned()),
                metadata_db_path: c.meta.map(str::to_owned),
                derived_dir: c.derived.map(str::to_owned),
                search_index_dir: c.search.map(str::to_owned),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                persisted_nodes_path: c.persisted.map(str::to_owned),
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_unix: c.listen_unix.map(str::to_owned),
                web_ui_dir: Some(c.web_ui_dir.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for web_ui_dir={} (data={}, meta={:?}, derived={:?}, search={:?}, persisted={:?}, unix={:?})",
            c.web_ui_dir,
            c.data_dir,
            c.meta,
            c.derived,
            c.search,
            c.persisted,
            c.listen_unix,
        );
    }
}

#[test]
#[allow(clippy::too_many_lines)]
fn web_ui_dir_rejects_storage_and_sidecar_overlaps() {
    let host = hdd_host();
    let m = Some("/mnt/hdd/metadata.db");
    let d = Some("/mnt/ssd/derived");
    let s = Some("/mnt/ssd/search_index");
    let c = WebUiOverlapCase::new;

    assert_web_ui_overlap_cases(
        &[
            c("./data", None, None, None, None, None, "./data"),
            c("./data", None, None, None, None, None, "./data/webui"),
            c("./data", None, None, None, None, None, "."),
            c("./data", None, None, None, None, None, ".."),
            c("./data", None, None, None, None, None, "../.."),
            c("./data", None, None, None, None, None, "./sub/../.."),
            c("./data", None, None, None, None, None, "/"),
            c(
                "./data",
                None,
                None,
                None,
                None,
                None,
                "./other/../data/webui",
            ),
            c("./data", m, None, None, None, None, "/mnt/hdd/metadata.db"),
            c(
                "./data",
                m,
                None,
                None,
                None,
                None,
                "/mnt/hdd/metadata.db/sub",
            ),
            c("./data", m, None, None, None, None, "/mnt/hdd"),
            c(
                "./data",
                m,
                None,
                None,
                None,
                None,
                "/mnt/hdd/metadata.db-wal",
            ),
            c(
                "./data",
                m,
                None,
                None,
                None,
                None,
                "/mnt/hdd/metadata.db-wal/assets",
            ),
            c(
                "./data",
                m,
                None,
                None,
                None,
                None,
                "/mnt/hdd/metadata.db-shm",
            ),
            c(
                "./data",
                m,
                None,
                None,
                None,
                None,
                "/mnt/hdd/metadata.db-journal",
            ),
            c("./data", None, d, None, None, None, "/mnt/ssd/derived"),
            c("./data", None, d, None, None, None, "/mnt/ssd/derived/sub"),
            c("./data", None, d, None, None, None, "/mnt/ssd"),
            c("./data", None, d, None, None, None, "/mnt/ssd/derived.lock"),
            c(
                "./data",
                None,
                d,
                None,
                None,
                None,
                "/mnt/ssd/derived.lock/sub",
            ),
            c("./data", None, None, s, None, None, "/mnt/ssd/search_index"),
            c(
                "./data",
                None,
                None,
                s,
                None,
                None,
                "/mnt/ssd/search_index/sub",
            ),
            c("./data", None, None, s, None, None, "/mnt/ssd"),
            c(
                "./data",
                None,
                None,
                s,
                None,
                None,
                "/mnt/ssd/search_index.lock",
            ),
            c(
                "./data",
                None,
                None,
                s,
                None,
                None,
                "/mnt/ssd/search_index.lock/sub",
            ),
        ],
        &host,
    );

    for allowed in ["./data2", "../relative/dist"] {
        let raw = proto::Config {
            api: Some(proto::ApiConfig {
                web_ui_dir: Some(allowed.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            resolve_with_resources(&raw, &host).is_ok(),
            "expected {allowed} to be allowed beside default ./data"
        );
    }
}

#[test]
fn web_ui_dir_rejects_cross_subsystem_overlaps_and_allows_sibling_db() {
    let host = hdd_host();
    let p = Some("/var/lib/bt/nodes.pb");
    let u = Some("/run/bt/api.sock");
    let c = WebUiOverlapCase::new;

    assert_web_ui_overlap_cases(
        &[
            c("./data", None, None, None, p, None, "/var/lib/bt/nodes.pb"),
            c(
                "./data",
                None,
                None,
                None,
                p,
                None,
                "/var/lib/bt/nodes.pb/sub",
            ),
            c("./data", None, None, None, p, None, "/var/lib/bt"),
            c("./data", None, None, None, None, u, "/run/bt/api.sock"),
            c("./data", None, None, None, None, u, "/run/bt/api.sock/sub"),
            c("./data", None, None, None, None, u, "/run/bt"),
        ],
        &host,
    );

    // ApiListeners::Both overlap rejection
    let both_overlap = proto::Config {
        api: Some(proto::ApiConfig {
            listen_addr: Some("127.0.0.1:33336".to_owned()),
            listen_unix: Some("/run/bt/api.sock".to_owned()),
            web_ui_dir: Some("/run/bt".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(matches!(
        resolve_with_resources(&both_overlap, &host),
        Err(ConfigError::StoragePathConflict { .. })
    ));

    // Sibling of metadata_db_path (do NOT include metadata_db_path.parent()) is allowed.
    let sibling_ok = proto::Config {
        storage: Some(proto::StorageConfig {
            metadata_db_path: Some("/mnt/hdd/metadata.db".to_owned()),
            ..Default::default()
        }),
        api: Some(proto::ApiConfig {
            web_ui_dir: Some("/mnt/hdd/webui".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    let resolved = resolve_with_resources(&sibling_ok, &host)
        .expect("sibling web_ui_dir beside metadata_db_path must be allowed");
    assert!(matches!(
        resolved.api,
        ApiConfigResolved::Enabled {
            web_ui_dir: Some(ref dir),
            ..
        } if dir.as_path() == Path::new("/mnt/hdd/webui")
    ));
    assert_eq!(
        resolve_with_resources(&resolved.to_proto(), &ssd_host()).unwrap(),
        resolved
    );

    // Enabled vs Disabled node persistence: Enabled blocks custom path; Disabled omits it.
    let persisted_enabled = proto::Config {
        dht: Some(proto::DhtConfig {
            persisted_nodes_path: Some("/var/lib/bt/custom_nodes.pb".to_owned()),
            ..Default::default()
        }),
        api: Some(proto::ApiConfig {
            web_ui_dir: Some("/var/lib/bt/custom_nodes.pb".to_owned()),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(matches!(
        resolve_with_resources(&persisted_enabled, &host),
        Err(ConfigError::StoragePathConflict { .. })
    ));

    let persisted_disabled = resolve_with_resources(
        &proto::Config {
            dht: Some(proto::DhtConfig {
                disable_node_persistence: true,
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                web_ui_dir: Some("/var/lib/bt/custom_nodes.pb".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        },
        &host,
    )
    .expect("disabled node persistence allows custom path");
    assert!(
        !collect_protected_runtime_paths(
            &persisted_disabled.storage,
            &persisted_disabled.dht,
            &persisted_disabled.api,
        )
        .iter()
        .any(|(label, _)| *label == "dht.persisted_nodes_path")
    );
}

#[test]
fn pairwise_conflict_matrix_accepts_unix_socket_in_data_dir_and_rejects_data_and_lock_overlaps() {
    let host = hdd_host();

    // 1. Strict descendant `api.listen_unix` inside default `./data` is accepted.
    for listen_addr in [None, Some("127.0.0.1:33336")] {
        let ok_raw = proto::Config {
            api: Some(proto::ApiConfig {
                listen_addr: listen_addr.map(str::to_owned),
                listen_unix: Some("./data/api.sock".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            resolve_with_resources(&ok_raw, &host).is_ok(),
            "expected ./data/api.sock under ./data to be accepted (listen_addr={listen_addr:?})"
        );
    }

    // 2. `api.listen_unix == data_dir` and `data_dir` inside `api.listen_unix` are rejected.
    for (data_dir, listen_unix) in [("./data", "./data"), ("./data/sub", "./data")] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data_dir.to_owned()),
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_unix: Some(listen_unix.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for data_dir={data_dir}, listen_unix={listen_unix}"
        );
    }

    // 3. `derived_dir == data_dir` (and inverted nesting) fail even when meta & search are elsewhere.
    for (data_dir, derived_dir) in [("./data", "./data"), ("./data/sub", "./data")] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some(data_dir.to_owned()),
                metadata_db_path: Some("/mnt/hdd/metadata.db".to_owned()),
                derived_dir: Some(derived_dir.to_owned()),
                search_index_dir: Some("/mnt/idx/search".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(matches!(
            resolve_storage_paths(&raw),
            Err(ConfigError::StoragePathConflict { .. })
        ));
        assert!(matches!(
            resolve_with_resources(&raw, &host),
            Err(ConfigError::StoragePathConflict { .. })
        ));
    }

    // 4. `metadata_db_path` (and `-wal` sidecar) colliding with `derived_dir` or `<derived_dir>.lock`.
    for (meta, derived) in [
        ("./data/derived.lock", "./data/derived"),
        ("./data/derived.lock/metadata.db", "./data/derived"),
        ("./data/foo", "./data/foo-wal"),
        ("./data/foo", "./data/foo-wal/derived"),
        ("./data/foo-wal.lock", "./data/foo-wal"),
    ] {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                metadata_db_path: Some(meta.to_owned()),
                derived_dir: Some(derived.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_storage_paths(&raw),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected conflict in resolve_storage_paths for meta={meta}, derived={derived}"
        );
        assert!(matches!(
            resolve_with_resources(&raw, &host),
            Err(ConfigError::StoragePathConflict { .. })
        ));
    }
}

#[test]
fn pairwise_conflict_matrix_rejects_all_api_unix_socket_cross_subsystem_overlaps() {
    let host = hdd_host();

    let cases = [
        // `derived_dir` equal, descendant, ancestor
        ("/mnt/ssd/derived", "/mnt/ssd/derived/api.sock", true),
        ("/mnt/ssd/derived", "/mnt/ssd/derived", true),
        ("/mnt/ssd/wrap/derived", "/mnt/ssd/wrap", true),
        // `derived_dir.lock` equal, descendant, ancestor
        ("/mnt/ssd/derived", "/mnt/ssd/derived.lock", true),
        ("/mnt/ssd/derived", "/mnt/ssd/derived.lock/api.sock", true),
        ("/mnt/ssd/lockwrap/derived", "/mnt/ssd/lockwrap", true),
        // `metadata_db_path` equal, descendant, ancestor
        ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db", true),
        (
            "/mnt/ssd/derived",
            "/mnt/hdd/sub/metadata.db/api.sock",
            true,
        ),
        ("/mnt/ssd/derived", "/mnt/hdd/sub", true),
        // SQLite sidecars `-wal`, `-shm`, `-journal` equal, descendant
        ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-wal", true),
        (
            "/mnt/ssd/derived",
            "/mnt/hdd/sub/metadata.db-wal/api.sock",
            true,
        ),
        ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-shm", true),
        ("/mnt/ssd/derived", "/mnt/hdd/sub/metadata.db-journal", true),
        // `search_index_dir` & `.lock` equal, descendant, ancestor
        ("/mnt/ssd/derived", "/mnt/idx/sub/search", true),
        ("/mnt/ssd/derived", "/mnt/idx/sub/search/api.sock", true),
        ("/mnt/ssd/derived", "/mnt/idx/sub", true),
        ("/mnt/ssd/derived", "/mnt/idx/sub/search.lock", true),
        (
            "/mnt/ssd/derived",
            "/mnt/idx/sub/search.lock/api.sock",
            true,
        ),
        // `dht.persisted_nodes_path` equal, descendant, ancestor
        ("/mnt/ssd/derived", "/var/lib/bt/nodes.pb", false),
        ("/mnt/ssd/derived", "/var/lib/bt/nodes.pb/api.sock", false),
        ("/mnt/ssd/derived", "/var/lib/bt", false),
    ];

    for (derived_dir, listen_unix, disable_persist) in cases {
        let raw = proto::Config {
            storage: Some(proto::StorageConfig {
                data_dir: Some("./data".to_owned()),
                metadata_db_path: Some("/mnt/hdd/sub/metadata.db".to_owned()),
                derived_dir: Some(derived_dir.to_owned()),
                search_index_dir: Some("/mnt/idx/sub/search".to_owned()),
                ..Default::default()
            }),
            dht: Some(proto::DhtConfig {
                disable_node_persistence: disable_persist,
                persisted_nodes_path: if disable_persist {
                    None
                } else {
                    Some("/var/lib/bt/nodes.pb".to_owned())
                },
                ..Default::default()
            }),
            api: Some(proto::ApiConfig {
                listen_unix: Some(listen_unix.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::StoragePathConflict { .. })
            ),
            "expected StoragePathConflict for derived={derived_dir}, listen_unix={listen_unix}, disable_persist={disable_persist}"
        );
    }
}

#[test]
fn disabled_dht_ip_families_reject_listen_overrides_and_round_trip() {
    let host = hdd_host();

    for bad_v4 in ["0.0.0.0:6881", "", "   ", "not-an-endpoint"] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                disable_ipv4: true,
                listen_ipv4: Some(bad_v4.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidConstraint(_))
            ),
            "expected InvalidConstraint for disable_ipv4=true with listen_ipv4={bad_v4:?}"
        );
    }

    for bad_v6 in ["[::]:6881", "", "   ", "not-an-endpoint"] {
        let raw = proto::Config {
            dht: Some(proto::DhtConfig {
                disable_ipv6: true,
                listen_ipv6: Some(bad_v6.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw, &host),
                Err(ConfigError::InvalidConstraint(_))
            ),
            "expected InvalidConstraint for disable_ipv6=true with listen_ipv6={bad_v6:?}"
        );
    }

    for dht in [
        proto::DhtConfig {
            disable_ipv4: true,
            ..Default::default()
        },
        proto::DhtConfig {
            disable_ipv6: true,
            ..Default::default()
        },
    ] {
        let raw = proto::Config {
            dht: Some(dht),
            ..Default::default()
        };
        let resolved = resolve_with_resources(&raw, &host).expect("valid single-family config");
        assert_eq!(
            resolve_with_resources(&resolved.to_proto(), &host).expect("round-trip"),
            resolved
        );
    }
}

#[test]
fn disabled_metainfo_transports_reject_timeout_overrides_and_round_trip() {
    let host = hdd_host();

    for bad_ms in [5_000_u32, 0] {
        let raw_tcp = proto::Config {
            metainfo: Some(proto::MetainfoConfig {
                disable_tcp: true,
                tcp_connect_timeout_ms: Some(bad_ms),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw_tcp, &host),
                Err(ConfigError::InvalidConstraint(_))
            ),
            "expected InvalidConstraint for disable_tcp=true with tcp_connect_timeout_ms={bad_ms}"
        );

        let raw_utp = proto::Config {
            metainfo: Some(proto::MetainfoConfig {
                disable_utp: true,
                utp_connect_timeout_ms: Some(bad_ms),
                ..Default::default()
            }),
            ..Default::default()
        };
        assert!(
            matches!(
                resolve_with_resources(&raw_utp, &host),
                Err(ConfigError::InvalidConstraint(_))
            ),
            "expected InvalidConstraint for disable_utp=true with utp_connect_timeout_ms={bad_ms}"
        );
    }

    for metainfo in [
        proto::MetainfoConfig {
            disable_tcp: true,
            ..Default::default()
        },
        proto::MetainfoConfig {
            disable_utp: true,
            ..Default::default()
        },
    ] {
        let raw = proto::Config {
            metainfo: Some(metainfo),
            ..Default::default()
        };
        let resolved = resolve_with_resources(&raw, &host).expect("valid single-transport config");
        assert_eq!(
            resolve_with_resources(&resolved.to_proto(), &host).expect("round-trip"),
            resolved
        );
    }
}

#[test]
fn filter_config_evaluate_admission_boundaries_unicode_and_precedence() {
    let mut cfg = FilterConfigResolved {
        max_files_per_torrent: 50,
        min_name_length: 2,
        min_total_size_bytes: 1024,
        reject_invalid_utf8: false,
        enable_bep47_padding_filter: true,
        allow_private: false,
    };

    // Precedence: Private beats NameTooShort and TotalSizeTooSmall.
    assert_eq!(
        cfg.evaluate_admission(true, "", 0),
        AdmissionDecision::Reject(AdmissionRejection::Private)
    );
    // Precedence: NameTooShort beats TotalSizeTooSmall.
    assert_eq!(
        cfg.evaluate_admission(false, "a", 0),
        AdmissionDecision::Reject(AdmissionRejection::NameTooShort)
    );
    // Exact min_total_size_bytes boundary.
    assert_eq!(
        cfg.evaluate_admission(false, "ab", 1023),
        AdmissionDecision::Reject(AdmissionRejection::TotalSizeTooSmall)
    );
    assert_eq!(
        cfg.evaluate_admission(false, "ab", 1024),
        AdmissionDecision::Admit
    );

    // Multi-byte Unicode scalar counting + trimming ("  电影  " is 6 bytes, 2 chars).
    assert_eq!(
        cfg.evaluate_admission(false, "  电影  ", 1024),
        AdmissionDecision::Admit
    );
    assert_eq!(
        cfg.evaluate_admission(false, "  电  ", 1024),
        AdmissionDecision::Reject(AdmissionRejection::NameTooShort)
    );

    // allow_private = true admits private torrents.
    cfg.allow_private = true;
    assert_eq!(
        cfg.evaluate_admission(true, "ok", 1024),
        AdmissionDecision::Admit
    );

    // Zero thresholds disable name and size checks.
    cfg.min_name_length = 0;
    cfg.min_total_size_bytes = 0;
    assert_eq!(
        cfg.evaluate_admission(false, "   ", 0),
        AdmissionDecision::Admit
    );
}
