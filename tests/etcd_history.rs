//! Pingap's config history for controller writes (`[etcd] record_history`), against a
//! real etcd. Skipped unless `PINGAP_K8S_TEST_ETCD` is set to an endpoint such as
//! `http://127.0.0.1:23790` (see scripts/test-etcd.sh).

use std::collections::BTreeMap;
use std::time::{SystemTime, UNIX_EPOCH};

use etcd_client::{Client, GetOptions, PutOptions, SortOrder, SortTarget};
use pingap_k8s::etcd::{EtcdWriter, entry_key, parse_etcd_url};
use pingap_k8s::gateway::model::{ApplyOutcome, Expect, Op, PingapStore, Plan, Step};
use pingap_k8s::gateway::writer::{GatewayWriter, StoreConflict, TxnLimits};
use pingap_k8s::history::{HISTORY_KEEP, history_path};
use pingap_k8s::leader::{FenceKey, LeaderFence, NotLeader};
use pingap_k8s::types::{AddrsWriter, WriteOutcome};

fn host() -> Option<String> {
    let endpoint = std::env::var("PINGAP_K8S_TEST_ETCD").ok()?;
    Some(
        endpoint
            .trim_start_matches("http://")
            .trim_end_matches('/')
            .to_string(),
    )
}

/// A writer under a prefix of its own (with a trailing slash, as Pingap's URLs usually
/// have it), recording history when `record`.
async fn writer(test: &str, record: bool) -> Option<EtcdWriter> {
    let Some(host) = host() else {
        eprintln!("PINGAP_K8S_TEST_ETCD not set; skipping {test}");
        return None;
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let target = parse_etcd_url(&format!("etcd://{host}/pingap-k8s-test-{test}-{nanos}/")).unwrap();
    Some(
        EtcdWriter::connect(&target)
            .await
            .unwrap()
            .with_history(record),
    )
}

async fn put(client: &Client, key: &str, value: &str) -> i64 {
    let resp = client.kv_client().put(key, value, None).await.unwrap();
    resp.header().unwrap().revision()
}

async fn mod_revision(client: &Client, key: &str) -> i64 {
    let resp = client.kv_client().get(key, None).await.unwrap();
    resp.kvs().first().unwrap().mod_revision()
}

/// The recorded versions of `key` (as `prefix/<category>/<name>.toml`), newest first, the
/// way Pingap's `fetch_history` reads them: `(version key, value)`.
async fn versions(client: &Client, prefix: &str, relative: &str) -> Vec<(String, String)> {
    let dir = format!("{}/{relative}/", history_path(prefix));
    let resp = client
        .kv_client()
        .get(
            dir.as_str(),
            Some(
                GetOptions::new()
                    .with_prefix()
                    .with_sort(SortTarget::Create, SortOrder::Descend),
            ),
        )
        .await
        .unwrap();
    resp.kvs()
        .iter()
        .map(|kv| {
            (
                kv.key_str().unwrap().to_string(),
                kv.value_str().unwrap().to_string(),
            )
        })
        .collect()
}

/// `<mod revision>-<seconds>` of a version key, as numbers.
fn version_name(key: &str) -> (i64, u64) {
    let name = key.rsplit('/').next().unwrap();
    let (revision, seconds) = name.split_once('-').unwrap();
    (revision.parse().unwrap(), seconds.parse().unwrap())
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn s(v: &[&str]) -> Vec<String> {
    v.iter().map(|x| x.to_string()).collect()
}

const ENTRY: &str = "# edited in the admin\n[upstreams.api]\naddrs = [\"10.9.9.9:80\"]\n";

#[tokio::test]
async fn update_records_the_previous_value_like_pingap() {
    let Some(w) = writer("history-update", true).await else {
        return;
    };
    let client = w.client();
    let key = w.upstream_key("api");
    let before = put(&client, &key, ENTRY).await;
    let start = now();

    let outcome = w.write_addrs("api", &s(&["10.0.0.1:80"])).await.unwrap();
    let WriteOutcome::Updated { revision } = outcome else {
        panic!("expected Updated, got {outcome:?}")
    };

    let recorded = versions(&client, w.prefix(), "upstreams/api.toml").await;
    assert_eq!(recorded.len(), 1, "{recorded:?}");
    let (version, value) = &recorded[0];
    assert_eq!(value, ENTRY);
    assert!(
        version.starts_with(&format!("{}/upstreams/api.toml/", history_path(w.prefix()))),
        "{version}"
    );
    let (recorded_revision, seconds) = version_name(version);
    assert_eq!(recorded_revision, before);
    assert!(seconds >= start && seconds <= now(), "{seconds}");
    // In the same Txn as the write.
    assert_eq!(mod_revision(&client, version).await, revision);

    // An unchanged list writes nothing, so records nothing.
    assert_eq!(
        w.write_addrs("api", &s(&["10.0.0.1:80"])).await.unwrap(),
        WriteOutcome::Unchanged
    );
    let next = w.write_addrs("api", &s(&["10.0.0.2:80"])).await.unwrap();
    assert!(matches!(next, WriteOutcome::Updated { .. }));
    let recorded = versions(&client, w.prefix(), "upstreams/api.toml").await;
    assert_eq!(recorded.len(), 2);
    assert_eq!(version_name(&recorded[0].0).0, revision);
    assert!(recorded[0].1.contains("10.0.0.1:80"), "{}", recorded[0].1);
}

#[tokio::test]
async fn create_records_nothing() {
    let Some(w) = writer("history-create", true).await else {
        return;
    };
    let outcome = w.write_addrs("new", &s(&["10.0.0.1:80"])).await.unwrap();
    assert!(
        matches!(outcome, WriteOutcome::Created { .. }),
        "{outcome:?}"
    );
    assert!(
        versions(&w.client(), w.prefix(), "upstreams/new.toml")
            .await
            .is_empty()
    );
}

#[tokio::test]
async fn off_records_nothing() {
    let Some(w) = writer("history-off", false).await else {
        return;
    };
    let client = w.client();
    put(&client, &w.upstream_key("api"), ENTRY).await;
    w.write_addrs("api", &s(&["10.0.0.1:80"])).await.unwrap();
    let resp = client
        .kv_client()
        .get(
            history_path(w.prefix()),
            Some(GetOptions::new().with_prefix().with_count_only()),
        )
        .await
        .unwrap();
    assert_eq!(resp.count(), 0);

    // The gateway writer neither.
    let gateway = GatewayWriter::new(&w, TxnLimits::default());
    let key = entry_key(w.prefix(), "locations", "a");
    let revision = put(&client, &key, "[locations.a]\n").await;
    gateway
        .apply(&plan(vec![Op::Put {
            key,
            value: "[locations.a]\npath = \"/\"\n".into(),
            expect: Expect::ModRevision(revision),
        }]))
        .await
        .unwrap();
    let resp = client
        .kv_client()
        .get(
            history_path(w.prefix()),
            Some(GetOptions::new().with_prefix().with_count_only()),
        )
        .await
        .unwrap();
    assert_eq!(resp.count(), 0);
}

#[tokio::test]
async fn trim_keeps_the_newest_hundred() {
    let Some(w) = writer("history-trim", true).await else {
        return;
    };
    let client = w.client();
    put(&client, &w.upstream_key("api"), ENTRY).await;
    let writes = HISTORY_KEEP + 6;
    for i in 0..writes {
        let addr = format!("10.0.{}.{}:80", i / 200, i % 200 + 1);
        let outcome = w.write_addrs("api", &[addr]).await.unwrap();
        assert!(matches!(outcome, WriteOutcome::Updated { .. }), "{i}");
    }
    let recorded = versions(&client, w.prefix(), "upstreams/api.toml").await;
    assert_eq!(recorded.len(), HISTORY_KEEP);
    // The newest is the value before the last write; the oldest ones are gone.
    let last = writes - 2;
    assert!(
        recorded[0]
            .1
            .contains(&format!("\"10.0.{}.{}:80\"", last / 200, last % 200 + 1)),
        "{}",
        recorded[0].1
    );
    assert!(!recorded.iter().any(|(_, v)| v == ENTRY));
}

fn plan(ops: Vec<Op>) -> Plan {
    Plan {
        steps: vec![Step { what: "test", ops }],
        deferred: BTreeMap::new(),
        programmed: Default::default(),
    }
}

#[tokio::test]
async fn gateway_writer_records_updates_in_the_same_txn() {
    let Some(w) = writer("history-gateway", true).await else {
        return;
    };
    let client = w.client();
    // Two ops per Txn: the put with its history, then the rest in further Txns.
    let gateway = GatewayWriter::new(
        &w,
        TxnLimits {
            max_ops: 2,
            max_bytes: 1 << 20,
        },
    );
    let prefix = w.prefix().to_string();
    let location = entry_key(&prefix, "locations", "a");
    let server = entry_key(&prefix, "servers", "http");
    let gone = entry_key(&prefix, "plugins", "gone");
    let created = entry_key(&prefix, "locations", "b");
    let location_rev = put(&client, &location, "[locations.a]\n# old a\n").await;
    let server_rev = put(&client, &server, "[servers.http]\n# old server\n").await;
    let gone_rev = put(&client, &gone, "[plugins.gone]\n").await;

    let outcome = gateway
        .apply(&plan(vec![
            Op::Put {
                key: location.clone(),
                value: "[locations.a]\n# new a\n".into(),
                expect: Expect::ModRevision(location_rev),
            },
            Op::Put {
                key: server.clone(),
                value: "[servers.http]\n# new server\n".into(),
                expect: Expect::ModRevision(server_rev),
            },
            Op::Put {
                key: created.clone(),
                value: "[locations.b]\n".into(),
                expect: Expect::Absent,
            },
            Op::Delete {
                key: gone.clone(),
                expect: Expect::ModRevision(gone_rev),
            },
        ]))
        .await
        .unwrap();
    assert!(matches!(
        outcome,
        ApplyOutcome::Applied {
            puts: 3,
            deletes: 1,
            ..
        }
    ));

    for (relative, key, old, revision) in [
        (
            "locations/a.toml",
            &location,
            "[locations.a]\n# old a\n",
            location_rev,
        ),
        (
            "servers/http.toml",
            &server,
            "[servers.http]\n# old server\n",
            server_rev,
        ),
    ] {
        let recorded = versions(&client, &prefix, relative).await;
        assert_eq!(recorded.len(), 1, "{relative}: {recorded:?}");
        assert_eq!(recorded[0].1, old);
        assert_eq!(version_name(&recorded[0].0).0, revision);
        // Written in the Txn that replaced the entry.
        assert_eq!(
            mod_revision(&client, &recorded[0].0).await,
            mod_revision(&client, key).await
        );
    }
    // A created entry and a deleted one record nothing (as in Pingap).
    assert!(
        versions(&client, &prefix, "locations/b.toml")
            .await
            .is_empty()
    );
    assert!(
        versions(&client, &prefix, "plugins/gone.toml")
            .await
            .is_empty()
    );

    // A failed compare writes neither the entry nor its history.
    let stale = gateway
        .apply(&plan(vec![Op::Put {
            key: location.clone(),
            value: "[locations.a]\n# stale\n".into(),
            expect: Expect::ModRevision(location_rev),
        }]))
        .await
        .unwrap_err();
    assert!(stale.is::<StoreConflict>(), "{stale:#}");
    assert_eq!(
        versions(&client, &prefix, "locations/a.toml").await.len(),
        1
    );
}

#[tokio::test]
async fn a_lost_leader_records_nothing() {
    let Some(w) = writer("history-fence", true).await else {
        return;
    };
    let client = w.client();
    let key = w.upstream_key("api");
    put(&client, &key, ENTRY).await;
    // A fence on a key that is not there: etcd refuses every Txn.
    let fence = LeaderFence::default();
    let lease = client.lease_client().grant(30, None).await.unwrap().id();
    let fence_key = format!("{}-election/{lease:x}", w.prefix().trim_end_matches('/'));
    let resp = client
        .kv_client()
        .put(
            fence_key.as_str(),
            "pod-a",
            Some(PutOptions::new().with_lease(lease)),
        )
        .await
        .unwrap();
    fence.set(Some(FenceKey {
        key: fence_key.into_bytes(),
        revision: resp.header().unwrap().revision(),
    }));
    client.lease_client().revoke(lease).await.unwrap();
    let w = w.with_fence(fence);

    let err = w
        .write_addrs("api", &s(&["10.0.0.1:80"]))
        .await
        .unwrap_err();
    assert!(err.chain().any(|e| e.is::<NotLeader>()), "{err:#}");
    let gateway = GatewayWriter::new(&w, TxnLimits::default());
    let revision = mod_revision(&client, &key).await;
    let err = gateway
        .apply(&plan(vec![Op::Put {
            key: key.clone(),
            value: "[upstreams.api]\naddrs = []\n".into(),
            expect: Expect::ModRevision(revision),
        }]))
        .await
        .unwrap_err();
    assert!(err.chain().any(|e| e.is::<NotLeader>()), "{err:#}");
    assert!(
        versions(&client, w.prefix(), "upstreams/api.toml")
            .await
            .is_empty()
    );
}
