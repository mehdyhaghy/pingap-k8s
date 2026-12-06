//! Pingap's config history, written the way Pingap's own admin saves write it
//! (`pingap-config/src/etcd_storage.rs`, `save_history` and `trim_history`).
//!
//! The history of a storage path `<path>` lives under `<path without trailing slash>-history`
//! (`/pingap/` keeps it in `/pingap-history`). Before an entry `<path>/<key>` is
//! replaced, its stored value is put at `<history path>/<key>/<mod revision>-<unix seconds>`;
//! then everything beyond the newest [`HISTORY_KEEP`] versions of that entry is removed.
//! A new entry has no previous value and gets no history; a delete records nothing.
//!
//! The history path is outside `<path>/`, so neither Pingap's watch nor the controller's
//! watches see these keys.

use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context as _;
use etcd_client::{Client, GetOptions, SortOrder, SortTarget, TxnOp};
use tracing::{debug, warn};

use crate::etcd::{fenced_txn, path_join};
use crate::leader::FenceKey;

/// How many versions of an entry are kept (Pingap `HISTORY_KEEP`).
pub const HISTORY_KEEP: usize = 100;
/// How many versions beyond [`HISTORY_KEEP`] one trim removes at most (Pingap
/// `HISTORY_REMOVE_AT_ONCE`).
pub const HISTORY_REMOVE_AT_ONCE: usize = 64;

/// Pingap's history path for a storage path: `/pingap/` and `/pingap` give `/pingap-history`.
pub fn history_path(prefix: &str) -> String {
    format!("{}-history", prefix.trim_end_matches('/'))
}

/// Seconds since the Unix epoch (Pingap `now_sec`).
pub fn now_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

/// Where the history of the entries under one storage path goes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct History {
    prefix: String,
    path: String,
}

impl History {
    /// For the storage path `prefix` (`"/" + <url path>`, as Pingap keeps it).
    pub fn new(prefix: &str) -> Self {
        History {
            prefix: prefix.to_string(),
            path: history_path(prefix),
        }
    }

    /// The key of `full_key` relative to the storage path (`upstreams/api.toml`), or
    /// `None` for a key outside it.
    fn relative<'a>(&self, full_key: &'a str) -> Option<&'a str> {
        let rest = full_key.strip_prefix(self.prefix.as_str())?;
        let rest = if self.prefix.ends_with('/') {
            rest
        } else {
            rest.strip_prefix('/')?
        };
        (!rest.is_empty()).then_some(rest)
    }

    /// `<history path>/<key>`: the versions of `full_key` are the keys below it.
    pub fn dir(&self, full_key: &str) -> Option<String> {
        self.relative(full_key)
            .map(|key| path_join(&self.path, key))
    }

    /// `<history path>/<key>/<mod_revision>-<now>`, Pingap's name for a version.
    pub fn version_key(&self, full_key: &str, mod_revision: i64, now: u64) -> Option<String> {
        self.dir(full_key)
            .map(|dir| path_join(&dir, &format!("{mod_revision}-{now}")))
    }

    /// The put that records `previous` (stored at `mod_revision`) as a version of
    /// `full_key`, for the Txn that replaces it.
    pub fn record(
        &self,
        full_key: &str,
        mod_revision: i64,
        previous: impl Into<Vec<u8>>,
    ) -> Option<TxnOp> {
        let key = self.version_key(full_key, mod_revision, now_sec())?;
        debug!(key = full_key, history = key, "recording config history");
        Some(TxnOp::put(key, previous, None))
    }

    /// Removes the versions of `full_key` beyond the newest [`HISTORY_KEEP`], as Pingap
    /// does after each save: one keys-only read, and a delete only when there are more.
    /// Fenced like the write it follows. A failure is only logged: what is written stays.
    pub async fn trim(&self, client: &Client, full_key: &str, fence: Option<&FenceKey>) {
        if let Err(e) = self.try_trim(client, full_key, fence).await {
            warn!(error = %e, key = full_key, "trim config history failed");
        }
    }

    async fn try_trim(
        &self,
        client: &Client,
        full_key: &str,
        fence: Option<&FenceKey>,
    ) -> anyhow::Result<()> {
        let Some(dir) = self.dir(full_key) else {
            return Ok(());
        };
        let prefix = format!("{}/", dir.trim_end_matches('/'));
        let opts = GetOptions::new()
            .with_prefix()
            .with_keys_only()
            .with_sort(SortTarget::Create, SortOrder::Descend)
            .with_limit((HISTORY_KEEP + HISTORY_REMOVE_AT_ONCE) as i64);
        let resp = client
            .kv_client()
            .get(prefix.as_str(), Some(opts))
            .await
            .with_context(|| format!("etcd get {prefix}"))?;
        let deletes: Vec<TxnOp> = resp
            .kvs()
            .iter()
            .skip(HISTORY_KEEP)
            .map(|kv| TxnOp::delete(kv.key().to_vec(), None))
            .collect();
        if deletes.is_empty() {
            return Ok(());
        }
        let removed = deletes.len();
        client
            .kv_client()
            .txn(fenced_txn(vec![], deletes, fence))
            .await
            .with_context(|| format!("etcd txn trimming {prefix}"))?;
        debug!(key = full_key, removed, "trimmed config history");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_path_like_pingap() {
        assert_eq!(history_path("/pingap/"), "/pingap-history");
        assert_eq!(history_path("/pingap"), "/pingap-history");
        assert_eq!(history_path("/a/b/"), "/a/b-history");
        assert_eq!(history_path("/"), "-history");
    }

    #[test]
    fn version_key_like_pingap() {
        for prefix in ["/pingap", "/pingap/"] {
            let h = History::new(prefix);
            let key = path_join(prefix, "upstreams/api.toml");
            assert_eq!(
                h.version_key(&key, 42, 1_700_000_000).unwrap(),
                "/pingap-history/upstreams/api.toml/42-1700000000"
            );
            assert_eq!(h.dir(&key).unwrap(), "/pingap-history/upstreams/api.toml");
        }
        let h = History::new("/");
        assert_eq!(
            h.version_key("/locations/a.toml", 7, 9).unwrap(),
            "-history/locations/a.toml/7-9"
        );
    }

    #[test]
    fn keys_outside_the_prefix_get_no_history() {
        let h = History::new("/pingap");
        assert_eq!(h.dir("/pingapx/upstreams/a.toml"), None);
        assert_eq!(h.dir("/other/upstreams/a.toml"), None);
        assert_eq!(h.dir("/pingap/"), None);
        assert!(h.record("/pingap-history/a", 1, "x").is_none());
    }

    #[test]
    fn history_is_outside_the_watched_ranges() {
        for prefix in ["/pingap", "/pingap/", "/"] {
            let h = History::new(prefix);
            let dir = h.dir(&path_join(prefix, "upstreams/a.toml")).unwrap();
            assert!(!dir.starts_with(&path_join(prefix, "")), "{prefix} {dir}");
        }
    }
}
