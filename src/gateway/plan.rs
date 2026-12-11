//! The ordered etcd steps that turn the stored Pingap entries into the desired ones.
//!
//! Pingap validates its whole config on every etcd event and rejects the reload when a
//! location names a missing upstream or plugin, or a server lists a missing location. The
//! steps are ordered so the stored config is valid after each of them:
//!
//! 1. put new or changed `ExternalName` upstreams, certificates and generated plugins;
//!    delete stale owned certificates (nothing refers to a certificate by name), except
//!    those of Secrets a listener still names but that are missing or invalid (fail
//!    static: a bad Secret update does not take TLS away from its hosts);
//! 2. put new or changed locations. A location whose upstream is not stored yet is
//!    deferred: a stored version keeps serving through its old upstream until the new one
//!    is stored, a new location is written without it (Pingap answers 503, as the Gateway
//!    API asks for a backend without endpoints). One that names a missing hand-made
//!    plugin is deferred too (a stored version is kept, a new one waits);
//! 3. set the owned part of every stored server's `locations`: each server lists its live
//!    generated locations, highest weight first; other servers lose every owned name.
//!    Each server gets the client certificate validation its HTTPS listeners ask for
//!    (`tls_client_ca`, `tls_client_auth`), or loses the provider's; one set by hand is
//!    kept ([`render::replace_owned_client_auth`]). Generated servers (`k8s-`) are written whole when new or when their settings
//!    changed, with their locations, and deleted when no longer wanted. Streams the
//!    same way: the provider's `sni_routes` entries and `upstream` of every stored
//!    stream are set ([`render::replace_owned_stream_targets`]), generated streams are
//!    written whole or deleted. A target whose upstream is not stored yet is deferred
//!    (a stored target for the same name is kept). A stream left without a target
//!    forwards to [`REJECT_UPSTREAM`], written in step 1 when a stream needs it;
//! 4. delete stale owned locations;
//! 5. delete stale owned plugins that no remaining location names;
//! 6. delete stale owned upstreams that no remaining location or plugin names.
//!
//! Every put and delete compares against the revision it was read at (new keys must be
//! absent), so a concurrent change makes the apply fail and the caller plans again.

use std::collections::{BTreeMap, BTreeSet};

use k8s_openapi::jiff::Timestamp;
use tracing::warn;

use crate::etcd::{SERVICE_UPDATE_FREQUENCY, check_name, entry_key};
use crate::gateway::model::{
    Deferred, Desired, Expect, Op, Plan, SecretKey, Step, Stored, StoredEntry, StreamTargets,
    is_owned,
};
use crate::gateway::names::REJECT_UPSTREAM;
use crate::gateway::render;

/// Plugins Pingap provides without a stored entry.
pub const BUILTIN_PLUGINS: &[&str] = &[
    "pingap:compression",
    "pingap:compressionUpstream",
    "pingap:ping",
    "pingap:stats",
    "pingap:requestId",
    "pingap:acceptEncodingAdjustment",
];

pub struct PlanInput<'a> {
    /// `"/" + <url path>` of the etcd URL, for the keys of new entries.
    pub prefix: &'a str,
    pub desired: &'a Desired,
    pub stored: &'a Stored,
    /// Owned upstreams that must not be deleted (those the endpoint writer manages).
    pub keep_upstreams: &'a BTreeSet<String>,
    /// The time written into a generated server that is (re)written, rounded up to
    /// the second (pod start times have seconds).
    pub now: Timestamp,
}

/// Collects the ops of one step; RequireExists compares are kept once per key.
#[derive(Default)]
struct StepOps {
    ops: Vec<Op>,
    required: BTreeSet<String>,
}

impl StepOps {
    fn push(&mut self, op: Op) {
        self.ops.push(op);
    }

    fn require(&mut self, key: String) {
        if self.required.insert(key.clone()) {
            self.ops.push(Op::RequireExists { key });
        }
    }

    fn finish(self, what: &'static str, steps: &mut Vec<Step>) {
        if !self.ops.is_empty() {
            steps.push(Step {
                what,
                ops: self.ops,
            });
        }
    }
}

struct Keys<'a> {
    prefix: &'a str,
}

impl Keys<'_> {
    fn of(
        &self,
        stored: &BTreeMap<String, StoredEntry>,
        category: &'static str,
        name: &str,
    ) -> String {
        stored
            .get(name)
            .map(|e| e.key.clone())
            .unwrap_or_else(|| entry_key(self.prefix, category, name))
    }
}

/// A put of `value` over the stored entry (compare its revision) or a new key.
fn put(
    keys: &Keys<'_>,
    stored: &BTreeMap<String, StoredEntry>,
    category: &'static str,
    name: &str,
    value: String,
) -> Op {
    match stored.get(name) {
        Some(entry) => Op::Put {
            key: entry.key.clone(),
            value,
            expect: Expect::ModRevision(entry.mod_revision),
        },
        None => Op::Put {
            key: keys.of(stored, category, name),
            value,
            expect: Expect::Absent,
        },
    }
}

fn delete(entry: &StoredEntry) -> Op {
    Op::Delete {
        key: entry.key.clone(),
        expect: Expect::ModRevision(entry.mod_revision),
    }
}

pub fn plan(input: &PlanInput<'_>) -> Plan {
    let PlanInput {
        prefix,
        desired,
        stored,
        keep_upstreams,
        now,
    } = *input;
    let written = Timestamp::from_second(now.as_second() + i64::from(now.subsec_nanosecond() > 0))
        .unwrap_or(now);
    let keys = Keys { prefix };
    let mut out = Plan::default();

    // 1. External upstreams, certificates and generated plugins.
    let mut step = StepOps::default();
    let mut written_upstreams = BTreeSet::new();
    for (name, external) in &desired.external {
        if check_name(name).is_err() {
            warn!(upstream = name, "skipping an upstream with an invalid name");
            continue;
        }
        let rendered =
            match render::render_external_upstream(name, external, SERVICE_UPDATE_FREQUENCY) {
                Ok(rendered) => rendered,
                Err(e) => {
                    warn!(error = %e, "not writing ExternalName upstream");
                    continue;
                }
            };
        if let Some(entry) = stored.upstreams.get(name)
            && render::same_entry(&entry.value, &rendered)
        {
            continue;
        }
        step.push(put(&keys, &stored.upstreams, "upstreams", name, rendered));
        written_upstreams.insert(name.as_str());
    }
    for (name, certificate) in &desired.certificates {
        if check_name(name).is_err() {
            warn!(
                certificate = name,
                "skipping a certificate with an invalid name"
            );
            continue;
        }
        let rendered = render::render_certificate(name, certificate);
        if let Some(entry) = stored.certificates.get(name)
            && render::same_entry(&entry.value, &rendered)
        {
            continue;
        }
        step.push(put(
            &keys,
            &stored.certificates,
            "certificates",
            name,
            rendered,
        ));
    }
    let mut written_plugins = BTreeSet::new();
    for (name, plugin) in &desired.plugins {
        if !is_owned(name) || check_name(name).is_err() {
            warn!(plugin = name, "skipping a plugin with an invalid name");
            continue;
        }
        written_plugins.insert(name.as_str());
        let rendered = render::render_plugin(name, plugin);
        if let Some(entry) = stored.plugins.get(name)
            && render::same_entry(&entry.value, &rendered)
        {
            continue;
        }
        step.push(put(&keys, &stored.plugins, "plugins", name, rendered));
    }
    // A Secret still named by a listener keeps its stored certificates while it is
    // missing or invalid (no desired certificate comes from it). Once it is usable, its
    // desired certificates replace the stored ones. A stored entry's Secret is read from
    // its remark.
    let usable: BTreeSet<&SecretKey> = desired.certificates.values().map(|c| &c.secret).collect();
    let broken: BTreeSet<String> = desired
        .referenced
        .secrets
        .iter()
        .filter(|s| !usable.contains(s))
        .map(render::secret_remark)
        .collect();
    for (name, entry) in &stored.certificates {
        if !is_owned(name) || desired.certificates.contains_key(name) {
            continue;
        }
        let remark = render::certificate_remark(&entry.value, name);
        if !remark.is_some_and(|r| broken.contains(&r)) {
            step.push(delete(entry));
        }
    }
    // Streams are written in step 3; what they name decides whether the reject
    // upstream is written here.
    let streams = plan_streams(
        &keys,
        desired,
        stored,
        &written_upstreams,
        written,
        &mut out.deferred,
    );
    if streams.refs.contains(REJECT_UPSTREAM) {
        let rendered = render::render_reject_upstream();
        let same = stored
            .upstreams
            .get(REJECT_UPSTREAM)
            .is_some_and(|e| render::same_entry(&e.value, &rendered));
        if !same {
            step.push(put(
                &keys,
                &stored.upstreams,
                "upstreams",
                REJECT_UPSTREAM,
                rendered,
            ));
            written_upstreams.insert(REJECT_UPSTREAM);
        }
    }
    step.finish("upstreams, certificates and plugins", &mut out.steps);

    // 2. Locations.
    let upstream_exists =
        |u: &str| stored.upstreams.contains_key(u) || written_upstreams.contains(u);
    let plugin_exists = |p: &str| {
        BUILTIN_PLUGINS.contains(&p)
            || stored.plugins.contains_key(p)
            || written_plugins.contains(p)
    };
    // Owned locations stored or written after this plan, with the upstream and plugins
    // they name.
    let mut live: BTreeMap<&str, (Option<String>, Vec<String>)> = BTreeMap::new();
    // Deferred locations whose stored version stays as it is.
    let mut kept_stored: BTreeSet<&str> = BTreeSet::new();
    let mut step = StepOps::default();
    for (name, location) in &desired.locations {
        if !is_owned(name) || check_name(name).is_err() {
            warn!(location = name, "skipping a location with an invalid name");
            continue;
        }
        if let Some(plugin) = location.plugins.iter().find(|p| !plugin_exists(p)) {
            out.deferred
                .insert(name.clone(), Deferred::MissingPlugin(plugin.clone()));
            if let Some(entry) = stored.locations.get(name) {
                live.insert(name, stored_refs(&entry.value, name));
                kept_stored.insert(name.as_str());
            }
            continue;
        }
        let mut location = location.clone();
        if let Some(upstream) = &location.upstream
            && !upstream_exists(upstream)
        {
            out.deferred
                .insert(name.clone(), Deferred::MissingUpstream(upstream.clone()));
            if let Some(entry) = stored.locations.get(name) {
                live.insert(name, stored_refs(&entry.value, name));
                kept_stored.insert(name.as_str());
                continue;
            }
            location.upstream = None;
        }
        let rendered = render::render_location(name, &location);
        live.insert(name, (location.upstream.clone(), location.plugins.clone()));
        if let Some(entry) = stored.locations.get(name)
            && render::same_entry(&entry.value, &rendered)
        {
            continue;
        }
        step.push(put(&keys, &stored.locations, "locations", name, rendered));
        if let Some(upstream) = &location.upstream
            && !written_upstreams.contains(upstream.as_str())
        {
            step.require(keys.of(&stored.upstreams, "upstreams", upstream));
        }
        for plugin in &location.plugins {
            if stored.plugins.contains_key(plugin) && !written_plugins.contains(plugin.as_str()) {
                step.require(keys.of(&stored.plugins, "plugins", plugin));
            }
        }
    }
    step.finish("locations", &mut out.steps);

    // 3. Server location lists, and generated servers.
    let mut step = StepOps::default();
    // Owned names listed by some server once the plan is applied; `None` when a server
    // could not be read.
    let mut listed: Option<BTreeSet<String>> = Some(BTreeSet::new());
    let wanted_of = |server: &str| -> Vec<String> {
        desired
            .server_locations
            .get(server)
            .map(|names| {
                names
                    .iter()
                    .filter(|n| live.contains_key(n.as_str()))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default()
    };
    for (name, server) in &desired.servers {
        if !is_owned(name) || check_name(name).is_err() {
            warn!(server = name, "skipping a server with an invalid name");
            continue;
        }
        let stored_entry = stored.servers.get(name);
        if stored_entry.is_some_and(|e| render::same_server_settings(&e.value, name, server)) {
            continue;
        }
        let wanted = wanted_of(name);
        for location in &wanted {
            step.require(keys.of(&stored.locations, "locations", location));
        }
        step.push(put(
            &keys,
            &stored.servers,
            "servers",
            name,
            render::render_server(name, server, &wanted, written),
        ));
        if let Some(listed) = &mut listed {
            listed.extend(wanted);
        }
    }
    for (server, entry) in &stored.servers {
        if is_owned(server) {
            match desired.servers.get(server) {
                // Stale: deleted; its locations go in step 4.
                None => {
                    step.push(delete(entry));
                    continue;
                }
                // Rewritten whole above.
                Some(generated)
                    if !render::same_server_settings(&entry.value, server, generated) =>
                {
                    continue;
                }
                Some(_) => {}
            }
        }
        let current = match render::server_locations(&entry.value, server) {
            Ok(current) => current,
            Err(e) => {
                warn!(server, error = %e, "can not read the locations of a server");
                listed = None;
                continue;
            }
        };
        let wanted = wanted_of(server);
        let updated = match render::replace_owned_locations(&entry.value, server, &wanted) {
            Ok(updated) => updated,
            Err(e) => {
                warn!(server, error = %e, "can not update the locations of a server");
                listed = None;
                continue;
            }
        };
        if updated.is_some() {
            for name in wanted.iter().filter(|n| !current.contains(n)) {
                step.require(keys.of(&stored.locations, "locations", name));
            }
        }
        // The client certificate validation of its HTTPS listeners (generated servers
        // that are not rewritten have it already).
        let value = updated.as_deref().unwrap_or(&entry.value);
        let client_auth = desired.server_client_auth.get(server);
        let updated = match render::replace_owned_client_auth(value, server, client_auth, written) {
            Ok(Some(with_auth)) => Some(with_auth),
            Ok(None) => updated,
            Err(e) => {
                warn!(server, error = %e, "can not update the client certificate validation of a server");
                updated
            }
        };
        if let Some(updated) = updated {
            step.push(Op::Put {
                key: entry.key.clone(),
                value: updated,
                expect: Expect::ModRevision(entry.mod_revision),
            });
        }
        if let Some(listed) = &mut listed {
            listed.extend(wanted);
        }
    }
    for op in streams.ops {
        step.push(op);
    }
    for upstream in &streams.required {
        if !written_upstreams.contains(upstream.as_str()) {
            step.require(keys.of(&stored.upstreams, "upstreams", upstream));
        }
    }
    step.finish("servers", &mut out.steps);
    out.programmed = listed.clone().unwrap_or_default();

    // 4. Stale owned locations. Nothing is deleted while a server could not be read: it
    // may still list them.
    let mut step = StepOps::default();
    let mut deleted_locations = BTreeSet::new();
    if let Some(listed) = &listed {
        for (name, entry) in &stored.locations {
            if is_owned(name) && !live.contains_key(name.as_str()) && !listed.contains(name) {
                step.push(delete(entry));
                deleted_locations.insert(name.as_str());
            }
        }
    }
    step.finish("stale locations", &mut out.steps);

    // What the remaining locations name: live ones as written (a deferred one by its kept
    // stored version too), others as stored.
    let mut referenced_upstreams: BTreeSet<String> = BTreeSet::new();
    let mut referenced_plugins: BTreeSet<String> = BTreeSet::new();
    let mut readable = true;
    for (name, entry) in &stored.locations {
        if deleted_locations.contains(name.as_str()) {
            continue;
        }
        if live.contains_key(name.as_str()) && !kept_stored.contains(name.as_str()) {
            continue;
        }
        match toml::from_str::<toml::Table>(&entry.value) {
            Ok(_) => {
                let (upstream, plugins) = stored_refs(&entry.value, name);
                referenced_upstreams.extend(upstream);
                referenced_plugins.extend(plugins);
            }
            Err(_) => readable = false,
        }
    }
    for (upstream, plugins) in live.values() {
        referenced_upstreams.extend(upstream.iter().cloned());
        referenced_plugins.extend(plugins.iter().cloned());
    }
    // Deferred locations will name theirs once they can be written.
    for location in desired.locations.values() {
        referenced_upstreams.extend(location.upstream.iter().cloned());
        referenced_plugins.extend(location.plugins.iter().cloned());
    }

    // 5. Stale owned plugins.
    let mut step = StepOps::default();
    if readable {
        for (name, entry) in &stored.plugins {
            if is_owned(name)
                && !desired.plugins.contains_key(name)
                && !referenced_plugins.contains(name)
            {
                step.push(delete(entry));
            }
        }
    }
    step.finish("stale plugins", &mut out.steps);

    // 6. Stale owned upstreams, unless a remaining location, a plugin or a stream names
    // them.
    referenced_upstreams.extend(streams.refs.iter().cloned());
    if !streams.readable {
        readable = false;
    }
    for (name, entry) in &stored.plugins {
        match render::plugin_upstream(&entry.value, name) {
            Ok(Some(upstream)) => {
                referenced_upstreams.insert(upstream);
            }
            Ok(None) => {}
            Err(_) => readable = false,
        }
    }
    let mut step = StepOps::default();
    if readable {
        for (name, entry) in &stored.upstreams {
            if is_owned(name)
                && !desired.external.contains_key(name)
                && !desired.upstreams.contains_key(name)
                && !keep_upstreams.contains(name)
                && !referenced_upstreams.contains(name)
            {
                step.push(delete(entry));
            }
        }
    } else {
        warn!(
            "a stored location, plugin or stream can not be parsed; not deleting any upstream \
             or plugin"
        );
    }
    step.finish("stale upstreams", &mut out.steps);
    out
}

/// The stream writes of step 3 and what the streams name once they are applied.
struct StreamPlan {
    /// Puts and deletes of streams.
    ops: Vec<Op>,
    /// Upstreams the written streams name that they did not name before: they must exist.
    required: BTreeSet<String>,
    /// Every upstream a remaining stream names.
    refs: BTreeSet<String>,
    /// Every stored stream could be read; otherwise no upstream is deleted.
    readable: bool,
}

/// See step 3 in the module documentation. `written_upstreams` are those step 1 writes;
/// [`REJECT_UPSTREAM`] counts as existing (step 1 writes it when a stream names it).
fn plan_streams(
    keys: &Keys<'_>,
    desired: &Desired,
    stored: &Stored,
    written_upstreams: &BTreeSet<&str>,
    written: Timestamp,
    deferred: &mut BTreeMap<String, Deferred>,
) -> StreamPlan {
    let mut out = StreamPlan {
        ops: Vec::new(),
        required: BTreeSet::new(),
        refs: BTreeSet::new(),
        readable: true,
    };
    let exists = |u: &str| {
        u == REJECT_UPSTREAM || stored.upstreams.contains_key(u) || written_upstreams.contains(u)
    };
    // The wanted targets whose upstream exists; a deferred one keeps the stored target
    // of the same name, when it is the provider's.
    let mut ready = |name: &str,
                     want: &StreamTargets,
                     upstream: Option<&str>,
                     sni_routes: &BTreeMap<String, String>|
     -> StreamTargets {
        let mut targets = StreamTargets {
            tcp: want.tcp,
            ..StreamTargets::default()
        };
        for (host, up) in &want.sni_routes {
            if exists(up) {
                targets.sni_routes.insert(host.clone(), up.clone());
                continue;
            }
            deferred.insert(
                format!("{name}/{host}"),
                Deferred::MissingUpstream(up.clone()),
            );
            if let Some(current) = sni_routes.get(host).filter(|u| is_owned(u)) {
                targets.sni_routes.insert(host.clone(), current.clone());
            }
        }
        if let Some(up) = &want.upstream {
            if exists(up) {
                targets.upstream = Some(up.clone());
            } else {
                deferred.insert(name.to_string(), Deferred::MissingUpstream(up.clone()));
                targets.upstream = upstream
                    .filter(|u| is_owned(u) && *u != REJECT_UPSTREAM)
                    .map(str::to_string);
            }
        }
        targets
    };
    let no_targets = StreamTargets::default();

    for (name, generated) in &desired.streams {
        if !is_owned(name) || check_name(name).is_err() {
            warn!(stream = name, "skipping a stream with an invalid name");
            continue;
        }
        let entry = stored.streams.get(name);
        if entry.is_some_and(|e| render::same_stream_settings(&e.value, name, generated)) {
            continue;
        }
        let want = desired.stream_targets.get(name).unwrap_or(&no_targets);
        let (upstream, sni_routes) = entry
            .and_then(|e| render::stream_targets(&e.value, name).ok())
            .unwrap_or_default();
        let targets = ready(name, want, upstream.as_deref(), &sni_routes);
        let rendered = render::render_stream(name, generated, &targets, written);
        let refs = render::stream_upstreams(&rendered, name).unwrap_or_default();
        out.required.extend(refs.iter().cloned());
        out.refs.extend(refs);
        out.ops
            .push(put(keys, &stored.streams, "streams", name, rendered));
    }
    for (name, entry) in &stored.streams {
        if is_owned(name) {
            match desired.streams.get(name) {
                None => {
                    out.ops.push(delete(entry));
                    continue;
                }
                Some(generated) if !render::same_stream_settings(&entry.value, name, generated) => {
                    continue;
                }
                Some(_) => {}
            }
        }
        let (upstream, sni_routes) = match render::stream_targets(&entry.value, name) {
            Ok(current) => current,
            Err(e) => {
                warn!(stream = name, error = %e, "can not read the targets of a stream");
                out.readable = false;
                continue;
            }
        };
        let current: BTreeSet<String> = upstream
            .iter()
            .cloned()
            .chain(sni_routes.values().cloned())
            .collect();
        let want = desired.stream_targets.get(name).unwrap_or(&no_targets);
        let targets = ready(name, want, upstream.as_deref(), &sni_routes);
        match render::replace_owned_stream_targets(&entry.value, name, &targets) {
            Ok(Some(updated)) => {
                let refs = render::stream_upstreams(&updated, name).unwrap_or_default();
                out.required
                    .extend(refs.iter().filter(|u| !current.contains(*u)).cloned());
                out.refs.extend(refs);
                out.ops.push(Op::Put {
                    key: entry.key.clone(),
                    value: updated,
                    expect: Expect::ModRevision(entry.mod_revision),
                });
            }
            Ok(None) => out.refs.extend(current),
            Err(e) => {
                warn!(stream = name, error = %e, "can not update the targets of a stream");
                out.readable = false;
                out.refs.extend(current);
            }
        }
    }
    out
}

/// The upstream and plugins a stored location names (empty when it does not parse).
fn stored_refs(toml: &str, name: &str) -> (Option<String>, Vec<String>) {
    let upstream = render::location_upstream(toml, name).ok().flatten();
    let plugins = render::location_plugins(toml, name);
    (upstream, plugins)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gateway::model::{
        CertificateEntry, ExternalUpstream, LocationEntry, PluginEntry, RouteKey, SecretKey,
    };
    use crate::gateway::names;
    use crate::gateway::render::{render_location, server_locations};
    use crate::types::ServiceKey;

    const PREFIX: &str = "/pingap";

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    fn route(name: &str) -> RouteKey {
        RouteKey::new("shop", name)
    }

    fn loc(owner: &str, upstream: &str) -> LocationEntry {
        LocationEntry {
            owner: route(owner),
            owner_kind: Default::default(),
            server: "http".into(),
            host: Some("shop.example.com".into()),
            path: String::new(),
            match_headers: vec![],
            match_query: vec![],
            upstream: Some(upstream.into()),
            weight: 60000,
            rewrite: None,
            proxy_set_headers: vec![],
            plugins: vec![],
            options: Default::default(),
        }
    }

    fn mock_plugin() -> PluginEntry {
        let mut fields = toml::Table::new();
        fields.insert("status".into(), toml::Value::Integer(500));
        PluginEntry {
            category: "mock".into(),
            fields,
        }
    }

    /// An in-memory etcd: keys -> (value, mod_revision), with a revision counter.
    #[derive(Clone)]
    struct Fake {
        revision: i64,
        kv: BTreeMap<String, (String, i64)>,
    }

    impl Fake {
        fn new() -> Self {
            Fake {
                revision: 1,
                kv: BTreeMap::new(),
            }
        }

        fn put(&mut self, category: &str, name: &str, value: &str) {
            self.revision += 1;
            self.kv.insert(
                entry_key(PREFIX, category, name),
                (value.to_string(), self.revision),
            );
        }

        fn upstream(&mut self, name: &str) {
            self.put(
                "upstreams",
                name,
                &format!("[upstreams.{name}]\naddrs = [\"10.0.0.1:80\"]\n"),
            );
        }

        fn server(&mut self, name: &str, locations: &[&str]) {
            let list: Vec<String> = locations.iter().map(|l| format!("{l:?}")).collect();
            self.put(
                "servers",
                name,
                &format!(
                    "[servers.{name}]\naddr = \"0.0.0.0:80\"\nlocations = [{}]\n",
                    list.join(", ")
                ),
            );
        }

        fn get(&self, category: &str, name: &str) -> Option<&String> {
            self.kv
                .get(&entry_key(PREFIX, category, name))
                .map(|(v, _)| v)
        }

        fn has(&self, category: &str, name: &str) -> bool {
            self.get(category, name).is_some()
        }

        fn stored(&self) -> Stored {
            let mut stored = Stored {
                revision: self.revision,
                ..Stored::default()
            };
            for (key, (value, rev)) in &self.kv {
                let rest = key.strip_prefix("/pingap/").unwrap();
                let (category, file) = rest.split_once('/').unwrap();
                let name = file.strip_suffix(".toml").unwrap().to_string();
                let entry = StoredEntry {
                    key: key.clone(),
                    value: value.clone(),
                    mod_revision: *rev,
                };
                let map = match category {
                    "servers" => &mut stored.servers,
                    "streams" => &mut stored.streams,
                    "locations" => &mut stored.locations,
                    "upstreams" => &mut stored.upstreams,
                    "certificates" => &mut stored.certificates,
                    "plugins" => &mut stored.plugins,
                    other => panic!("{other}"),
                };
                map.insert(name, entry);
            }
            stored
        }

        /// Applies a plan step by step, checking every compare and that the config is
        /// valid for Pingap after each step.
        fn apply(&mut self, plan: &Plan) {
            for step in &plan.steps {
                self.revision += 1;
                for op in &step.ops {
                    match op {
                        Op::RequireExists { key } => {
                            assert!(self.kv.contains_key(key), "{}: {key} missing", step.what)
                        }
                        Op::Put { key, expect, .. } | Op::Delete { key, expect } => {
                            let current = self.kv.get(key).map(|(_, r)| *r);
                            match expect {
                                Expect::Absent => assert_eq!(current, None, "{key}"),
                                Expect::ModRevision(r) => assert_eq!(current, Some(*r), "{key}"),
                            }
                        }
                    }
                }
                for op in &step.ops {
                    match op {
                        Op::Put { key, value, .. } => {
                            self.kv.insert(key.clone(), (value.clone(), self.revision));
                        }
                        Op::Delete { key, .. } => {
                            self.kv.remove(key);
                        }
                        Op::RequireExists { .. } => {}
                    }
                }
                self.validate(step.what);
            }
        }

        fn validate(&self, after: &str) {
            let stored = self.stored();
            for (server, entry) in &stored.servers {
                for name in server_locations(&entry.value, server).unwrap() {
                    assert!(
                        stored.locations.contains_key(&name),
                        "after {after}: server {server} lists missing location {name}"
                    );
                }
            }
            for (name, entry) in &stored.locations {
                if let Some(upstream) = render::location_upstream(&entry.value, name).unwrap() {
                    assert!(
                        stored.upstreams.contains_key(&upstream),
                        "after {after}: location {name} names missing upstream {upstream}"
                    );
                }
            }
            // Pingap: a stream needs `upstream` or `sni_routes`, all of them stored.
            for (name, entry) in &stored.streams {
                let targets = render::stream_upstreams(&entry.value, name).unwrap();
                assert!(
                    !targets.is_empty(),
                    "after {after}: stream {name} has no target"
                );
                for upstream in targets {
                    assert!(
                        stored.upstreams.contains_key(&upstream),
                        "after {after}: stream {name} names missing upstream {upstream}"
                    );
                }
            }
        }
    }

    struct Case {
        desired: Desired,
        keep: BTreeSet<String>,
    }

    impl Case {
        fn new() -> Self {
            Case {
                desired: Desired::default(),
                keep: BTreeSet::new(),
            }
        }

        fn location(&mut self, name: &str, entry: LocationEntry) -> &mut Self {
            self.desired
                .server_locations
                .entry(entry.server.clone())
                .or_default()
                .push(name.to_string());
            self.desired.locations.insert(name.to_string(), entry);
            self
        }

        fn plan(&self, fake: &Fake) -> Plan {
            let stored = fake.stored();
            plan(&PlanInput {
                prefix: PREFIX,
                desired: &self.desired,
                stored: &stored,
                keep_upstreams: &self.keep,
                now: k8s_openapi::jiff::Timestamp::UNIX_EPOCH,
            })
        }

        /// Plans, applies, and checks that planning again gives no steps.
        fn converge(&self, fake: &mut Fake) -> Plan {
            let plan = self.plan(fake);
            fake.apply(&plan);
            let again = self.plan(fake);
            assert_eq!(again.steps, vec![], "second plan not empty");
            plan
        }
    }

    fn whats(plan: &Plan) -> Vec<&'static str> {
        plan.steps.iter().map(|s| s.what).collect()
    }

    #[test]
    fn new_route_writes_locations_then_servers() {
        let mut fake = Fake::new();
        fake.upstream("k8s-shop-api-80-aaaa");
        fake.server("http", &["hand"]);
        fake.put(
            "locations",
            "hand",
            "[locations.hand]\nupstream = \"manual\"\n",
        );
        fake.upstream("manual");
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-shop-api-80-aaaa"));

        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["locations", "servers"]);
        assert_eq!(
            plan.steps[0].ops[0],
            Op::Put {
                key: "/pingap/locations/k8s-shop-web-1.toml".into(),
                value: render_location("k8s-shop-web-1", &loc("web", "k8s-shop-api-80-aaaa")),
                expect: Expect::Absent,
            }
        );
        assert!(plan.steps[0].ops.contains(&Op::RequireExists {
            key: "/pingap/upstreams/k8s-shop-api-80-aaaa.toml".into()
        }));
        assert!(plan.steps[1].ops.contains(&Op::RequireExists {
            key: "/pingap/locations/k8s-shop-web-1.toml".into()
        }));
        assert_eq!(
            server_locations(fake.get("servers", "http").unwrap(), "http").unwrap(),
            s(&["hand", "k8s-shop-web-1"])
        );
        assert_eq!(
            plan.programmed,
            BTreeSet::from(["k8s-shop-web-1".to_string()])
        );
        assert!(plan.deferred.is_empty());
    }

    #[test]
    fn external_upstream_and_certificate_come_first() {
        let mut fake = Fake::new();
        fake.server("http", &[]);
        let mut case = Case::new();
        let ext = ExternalUpstream {
            service: ServiceKey {
                namespace: "shop".into(),
                name: "legacy".into(),
            },
            addr: "legacy.example.com:80".into(),
            health_check: None,
            h2c: false,
            tls: None,
            algo: None,
        };
        case.desired
            .external
            .insert("k8s-shop-legacy-80-ext-bbbb".into(), ext);
        case.desired.certificates.insert(
            "k8s-shop-tls-cccc".into(),
            CertificateEntry {
                secret: SecretKey {
                    namespace: "shop".into(),
                    name: "tls".into(),
                },
                domains: s(&["shop.example.com"]),
                is_default: false,
                tls_cert: "cert".into(),
                tls_key: "key".into(),
                client_auth: None,
            },
        );
        case.location("k8s-shop-web-1", loc("web", "k8s-shop-legacy-80-ext-bbbb"));
        let plan = case.converge(&mut fake);
        assert_eq!(
            whats(&plan),
            vec![
                "upstreams, certificates and plugins",
                "locations",
                "servers"
            ]
        );
        assert_eq!(plan.steps[0].ops.len(), 2);
        // The upstream is written in step 1: no RequireExists for it in step 2.
        assert_eq!(plan.steps[1].ops.len(), 1);
        assert!(fake.has("upstreams", "k8s-shop-legacy-80-ext-bbbb"));
        assert!(fake.has("certificates", "k8s-shop-tls-cccc"));

        // Removing them: certificate deleted in step 1, upstream after the location.
        let case = Case::new();
        let plan = case.converge(&mut fake);
        assert_eq!(
            whats(&plan),
            vec![
                "upstreams, certificates and plugins",
                "servers",
                "stale locations",
                "stale upstreams"
            ]
        );
        assert!(!fake.has("certificates", "k8s-shop-tls-cccc"));
        assert!(!fake.has("upstreams", "k8s-shop-legacy-80-ext-bbbb"));
    }

    #[test]
    fn certificate_of_a_broken_secret_is_kept() {
        let secret = SecretKey {
            namespace: "shop".into(),
            name: "tls".into(),
        };
        let name = names::certificate_name(&secret, Some("shop.example.com"));
        let mut fake = Fake::new();
        fake.server("http", &[]);
        let mut case = Case::new();
        case.desired.certificates.insert(
            name.clone(),
            CertificateEntry {
                secret: secret.clone(),
                domains: s(&["shop.example.com"]),
                is_default: false,
                tls_cert: "cert".into(),
                tls_key: "key".into(),
                client_auth: None,
            },
        );
        case.converge(&mut fake);
        assert!(fake.has("certificates", &name));

        // The Secret becomes invalid or goes away while a listener names it: kept.
        let mut case = Case::new();
        case.desired.referenced.secrets.insert(secret.clone());
        let plan = case.converge(&mut fake);
        assert_eq!(plan.steps, vec![]);
        assert!(fake.has("certificates", &name));

        // No listener names it any more: deleted.
        Case::new().converge(&mut fake);
        assert!(!fake.has("certificates", &name));
    }

    /// A usable Secret's desired certificates replace its stored ones: an entry left
    /// from another hostname (or the one-per-Secret names of earlier releases) goes.
    #[test]
    fn stale_certificate_of_a_usable_secret_is_deleted() {
        let secret = SecretKey {
            namespace: "shop".into(),
            name: "tls".into(),
        };
        let entry = |host: &str| CertificateEntry {
            secret: secret.clone(),
            domains: s(&[host]),
            is_default: false,
            tls_cert: "cert".into(),
            tls_key: "key".into(),
            client_auth: None,
        };
        let old = names::certificate_name(&secret, None);
        let new = names::certificate_name(&secret, Some("b.example.com"));
        let mut fake = Fake::new();
        fake.server("http", &[]);
        let mut case = Case::new();
        case.desired
            .certificates
            .insert(old.clone(), entry("a.example.com"));
        case.converge(&mut fake);
        assert!(fake.has("certificates", &old));

        let mut case = Case::new();
        case.desired.referenced.secrets.insert(secret.clone());
        case.desired
            .certificates
            .insert(new.clone(), entry("b.example.com"));
        case.converge(&mut fake);
        assert!(fake.has("certificates", &new));
        assert!(!fake.has("certificates", &old));
    }

    #[test]
    fn deleted_route_strips_servers_then_deletes() {
        let mut fake = Fake::new();
        fake.upstream("k8s-shop-api-80-aaaa");
        fake.server("http", &[]);
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-shop-api-80-aaaa"));
        case.converge(&mut fake);

        let case = Case::new();
        let plan = case.converge(&mut fake);
        assert_eq!(
            whats(&plan),
            vec!["servers", "stale locations", "stale upstreams"]
        );
        assert!(!fake.has("locations", "k8s-shop-web-1"));
        assert!(!fake.has("upstreams", "k8s-shop-api-80-aaaa"));
        assert!(plan.programmed.is_empty());
    }

    #[test]
    fn backend_switch_writes_new_upstream_before_deleting_old() {
        let mut fake = Fake::new();
        fake.upstream("k8s-old");
        fake.server("http", &[]);
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-old"));
        case.converge(&mut fake);

        fake.upstream("k8s-new");
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-new"));
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["locations", "stale upstreams"]);
        assert!(fake.has("upstreams", "k8s-new"));
        assert!(!fake.has("upstreams", "k8s-old"));
    }

    #[test]
    fn missing_upstream_keeps_a_stored_location_and_writes_a_new_one_without_it() {
        let mut fake = Fake::new();
        fake.upstream("k8s-old");
        fake.server("http", &[]);
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-old"));
        case.converge(&mut fake);
        let before = fake.get("locations", "k8s-shop-web-1").cloned();

        // The new upstream is not stored yet: the stored location keeps serving through
        // the old one, and a new location answers 503 until the upstream is there.
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-new"));
        case.location("k8s-shop-web-2", loc("web", "k8s-new"));
        let plan = case.plan(&fake);
        fake.apply(&plan);
        assert_eq!(
            plan.deferred,
            BTreeMap::from([
                (
                    "k8s-shop-web-1".to_string(),
                    Deferred::MissingUpstream("k8s-new".into())
                ),
                (
                    "k8s-shop-web-2".to_string(),
                    Deferred::MissingUpstream("k8s-new".into())
                ),
            ])
        );
        assert_eq!(fake.get("locations", "k8s-shop-web-1").cloned(), before);
        assert!(fake.has("upstreams", "k8s-old"));
        let new = fake.get("locations", "k8s-shop-web-2").unwrap();
        assert_eq!(
            render::location_upstream(new, "k8s-shop-web-2").unwrap(),
            None
        );
        assert_eq!(
            plan.programmed,
            set_of(&["k8s-shop-web-1", "k8s-shop-web-2"])
        );

        // Once the endpoint writer stores it, both name it and the old one goes.
        fake.upstream("k8s-new");
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["locations", "stale upstreams"]);
        assert!(plan.deferred.is_empty());
        assert!(!fake.has("upstreams", "k8s-old"));
    }

    fn set_of(items: &[&str]) -> BTreeSet<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn generated_plugins_come_first_and_go_last() {
        let mut fake = Fake::new();
        fake.server("http", &[]);
        let mut case = Case::new();
        case.desired
            .plugins
            .insert("k8s-mock-1".into(), mock_plugin());
        let mut entry = loc("web", "unused");
        entry.upstream = None;
        entry.plugins = s(&["k8s-mock-1"]);
        case.location("k8s-shop-web-1", entry);
        let plan = case.converge(&mut fake);
        assert_eq!(
            whats(&plan),
            vec![
                "upstreams, certificates and plugins",
                "locations",
                "servers"
            ]
        );
        assert!(fake.has("plugins", "k8s-mock-1"));

        let plan = Case::new().converge(&mut fake);
        assert_eq!(
            whats(&plan),
            vec!["servers", "stale locations", "stale plugins"]
        );
        assert!(!fake.has("plugins", "k8s-mock-1"));
        assert!(!fake.has("locations", "k8s-shop-web-1"));
    }

    #[test]
    fn missing_plugin_defers() {
        let mut fake = Fake::new();
        fake.upstream("k8s-u");
        fake.server("http", &[]);
        let mut case = Case::new();
        let mut entry = loc("web", "k8s-u");
        entry.plugins = s(&["pingap:requestId", "auth"]);
        case.location("k8s-shop-web-1", entry);
        let plan = case.converge(&mut fake);
        assert_eq!(plan.steps, vec![]);
        assert_eq!(
            plan.deferred.get("k8s-shop-web-1"),
            Some(&Deferred::MissingPlugin("auth".into()))
        );
        fake.put(
            "plugins",
            "auth",
            "[plugins.auth]\ncategory = \"basic_auth\"\n",
        );
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["locations", "servers"]);
    }

    #[test]
    fn server_without_generated_locations_loses_owned_names() {
        let mut fake = Fake::new();
        fake.upstream("k8s-u");
        fake.server("http", &[]);
        fake.server("admin", &["k8s-shop-web-1"]);
        let mut case = Case::new();
        case.location("k8s-shop-web-1", loc("web", "k8s-u"));
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["locations", "servers"]);
        assert_eq!(
            server_locations(fake.get("servers", "admin").unwrap(), "admin").unwrap(),
            Vec::<String>::new()
        );
        assert_eq!(
            server_locations(fake.get("servers", "http").unwrap(), "http").unwrap(),
            s(&["k8s-shop-web-1"])
        );
    }

    #[test]
    fn upstream_named_by_hand_made_location_or_plugin_stays() {
        let mut fake = Fake::new();
        fake.upstream("k8s-by-location");
        fake.upstream("k8s-by-plugin");
        fake.upstream("k8s-kept");
        fake.upstream("k8s-orphan");
        fake.upstream("hand-made");
        fake.put(
            "locations",
            "manual",
            "[locations.manual]\nupstream = \"k8s-by-location\"\n",
        );
        fake.put(
            "plugins",
            "split",
            "[plugins.split]\ncategory = \"traffic_splitting\"\nupstream = \"k8s-by-plugin\"\n",
        );
        let mut case = Case::new();
        case.keep.insert("k8s-kept".into());
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["stale upstreams"]);
        assert_eq!(plan.steps[0].ops.len(), 1);
        assert!(!fake.has("upstreams", "k8s-orphan"));
        for name in ["k8s-by-location", "k8s-by-plugin", "k8s-kept", "hand-made"] {
            assert!(fake.has("upstreams", name), "{name}");
        }
    }

    #[test]
    fn unparsable_location_blocks_upstream_gc() {
        let mut fake = Fake::new();
        fake.upstream("k8s-orphan");
        fake.put("locations", "broken", "[locations.broken\n");
        let plan = Case::new().plan(&fake);
        assert_eq!(plan.steps, vec![]);
    }

    #[test]
    fn many_routes_converge_in_one_plan() {
        let mut fake = Fake::new();
        fake.server("http", &["a"]);
        fake.server("https", &[]);
        fake.put("locations", "a", "[locations.a]\nupstream = \"x\"\n");
        fake.upstream("x");
        let mut case = Case::new();
        for i in 0..20 {
            let upstream = format!("k8s-u{}", i % 3);
            fake.upstream(&upstream);
            let mut entry = loc(&format!("i{i}"), &upstream);
            if i % 2 == 1 {
                entry.server = "https".into();
            }
            case.location(&format!("k8s-l{i}"), entry);
        }
        let plan = case.converge(&mut fake);
        assert_eq!(plan.programmed.len(), 20);
        // One RequireExists per upstream, not per location.
        let requires = plan.steps[0]
            .ops
            .iter()
            .filter(|op| matches!(op, Op::RequireExists { .. }))
            .count();
        assert_eq!(requires, 3);
        assert_eq!(
            server_locations(fake.get("servers", "http").unwrap(), "http")
                .unwrap()
                .first()
                .map(String::as_str),
            Some("a")
        );
    }

    // ---- streams ----

    fn sni(entries: &[(&str, &str)]) -> StreamTargets {
        StreamTargets {
            sni_routes: entries
                .iter()
                .map(|(h, u)| (h.to_string(), u.to_string()))
                .collect(),
            ..StreamTargets::default()
        }
    }

    fn stream_of(fake: &Fake, name: &str) -> (Option<String>, BTreeMap<String, String>) {
        render::stream_targets(fake.get("streams", name).unwrap(), name).unwrap()
    }

    #[test]
    fn hand_made_stream_gets_and_loses_owned_sni_routes() {
        let mut fake = Fake::new();
        fake.upstream("manual");
        fake.upstream("k8s-shop-web-443-aaaa");
        fake.put(
            "streams",
            "tls",
            "[streams.tls]\naddr = \"0.0.0.0:8443\"\n# keep me\nupstream = \"manual\"\n\
             [streams.tls.sni_routes]\n\"hand.example.com\" = \"manual\"\n",
        );
        let mut case = Case::new();
        case.desired.stream_targets.insert(
            "tls".into(),
            sni(&[
                ("a.example.com", "k8s-shop-web-443-aaaa"),
                // A hand-made entry has the name: it stays.
                ("hand.example.com", "k8s-shop-web-443-aaaa"),
            ]),
        );
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["servers"]);
        let stored = fake.get("streams", "tls").unwrap().clone();
        assert!(stored.contains("# keep me"), "{stored}");
        let (upstream, routes) = stream_of(&fake, "tls");
        assert_eq!(upstream.as_deref(), Some("manual"));
        assert_eq!(routes["a.example.com"], "k8s-shop-web-443-aaaa");
        assert_eq!(routes["hand.example.com"], "manual");

        // Route gone: the owned entry goes, the hand-made ones stay; the now unused
        // owned upstream is deleted after the stream no longer names it.
        let case = Case::new();
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["servers", "stale upstreams"]);
        let (upstream, routes) = stream_of(&fake, "tls");
        assert_eq!(upstream.as_deref(), Some("manual"));
        assert_eq!(routes.keys().collect::<Vec<_>>(), vec!["hand.example.com"]);
        assert!(!fake.has("upstreams", "k8s-shop-web-443-aaaa"));
    }

    #[test]
    fn stream_target_waits_for_its_upstream() {
        let mut fake = Fake::new();
        fake.put(
            "streams",
            "db",
            "[streams.db]\naddr = \"0.0.0.0:5432\"\nupstream = \"k8s-shop-pg-5432-old\"\n",
        );
        fake.upstream("k8s-shop-pg-5432-old");
        let mut case = Case::new();
        case.desired.stream_targets.insert(
            "db".into(),
            StreamTargets {
                upstream: Some("k8s-shop-pg-5432-new".into()),
                tcp: true,
                ..StreamTargets::default()
            },
        );
        // Not stored yet: the stream keeps its old upstream, which is kept too.
        let plan = case.plan(&fake);
        assert_eq!(
            plan.deferred.get("db"),
            Some(&Deferred::MissingUpstream("k8s-shop-pg-5432-new".into()))
        );
        fake.apply(&plan);
        assert_eq!(
            stream_of(&fake, "db").0.as_deref(),
            Some("k8s-shop-pg-5432-old")
        );
        assert!(fake.has("upstreams", "k8s-shop-pg-5432-old"));

        // Once the endpoint writer stored it, the stream switches.
        fake.upstream("k8s-shop-pg-5432-new");
        let plan = case.converge(&mut fake);
        assert!(plan.deferred.is_empty());
        assert_eq!(
            stream_of(&fake, "db").0.as_deref(),
            Some("k8s-shop-pg-5432-new")
        );
        assert!(!fake.has("upstreams", "k8s-shop-pg-5432-old"));
    }

    #[test]
    fn generated_stream_without_route_forwards_to_the_reject_upstream() {
        let mut fake = Fake::new();
        let mut case = Case::new();
        let generated = crate::gateway::model::GeneratedStream {
            port: 6432,
            terminate: false,
            tcp: true,
            listen: "[::]".into(),
        };
        case.desired
            .streams
            .insert("k8s-tcp-6432".into(), generated.clone());
        case.desired.stream_targets.insert(
            "k8s-tcp-6432".into(),
            StreamTargets {
                tcp: true,
                ..StreamTargets::default()
            },
        );
        let plan = case.converge(&mut fake);
        assert_eq!(
            whats(&plan),
            vec!["upstreams, certificates and plugins", "servers"]
        );
        assert!(fake.has("upstreams", REJECT_UPSTREAM));
        let stored = fake.get("streams", "k8s-tcp-6432").unwrap().clone();
        assert!(stored.contains("addr = \"[::]:6432\""), "{stored}");
        assert!(render::stream_written_at(&stored, "k8s-tcp-6432").is_some());
        assert_eq!(
            stream_of(&fake, "k8s-tcp-6432").0.as_deref(),
            Some(REJECT_UPSTREAM)
        );

        // A TCPRoute: the stream forwards to it, the reject upstream goes.
        fake.upstream("k8s-shop-pg-5432-aaaa");
        case.desired
            .stream_targets
            .get_mut("k8s-tcp-6432")
            .unwrap()
            .upstream = Some("k8s-shop-pg-5432-aaaa".into());
        case.converge(&mut fake);
        assert_eq!(
            stream_of(&fake, "k8s-tcp-6432").0.as_deref(),
            Some("k8s-shop-pg-5432-aaaa")
        );
        assert!(!fake.has("upstreams", REJECT_UPSTREAM));

        // No longer wanted: deleted, then its upstream.
        let case = Case::new();
        case.converge(&mut fake);
        assert!(!fake.has("streams", "k8s-tcp-6432"));
        assert!(!fake.has("upstreams", "k8s-shop-pg-5432-aaaa"));
    }

    #[test]
    fn hand_made_tcp_stream_upstream_is_replaced_and_rejected_without_route() {
        let mut fake = Fake::new();
        fake.upstream("manual");
        fake.upstream("k8s-shop-pg-5432-aaaa");
        fake.put(
            "streams",
            "db",
            "[streams.db]\naddr = \"0.0.0.0:5432\"\nupstream = \"manual\"\n",
        );
        let mut case = Case::new();
        case.desired.stream_targets.insert(
            "db".into(),
            StreamTargets {
                upstream: Some("k8s-shop-pg-5432-aaaa".into()),
                tcp: true,
                ..StreamTargets::default()
            },
        );
        case.converge(&mut fake);
        assert_eq!(
            stream_of(&fake, "db").0.as_deref(),
            Some("k8s-shop-pg-5432-aaaa")
        );
        // The TCPRoute is gone: an owned upstream is not kept.
        case.desired.stream_targets.insert(
            "db".into(),
            StreamTargets {
                tcp: true,
                ..StreamTargets::default()
            },
        );
        case.converge(&mut fake);
        assert_eq!(stream_of(&fake, "db").0.as_deref(), Some(REJECT_UPSTREAM));
    }

    #[test]
    fn unreadable_stream_blocks_upstream_deletes() {
        let mut fake = Fake::new();
        fake.upstream("k8s-shop-web-80-aaaa");
        fake.put(
            "streams",
            "bad",
            "[streams.bad]\naddr = \"0.0.0.0:1\"\nupstream = 7\n",
        );
        let plan = Case::new().plan(&fake);
        assert!(
            plan.steps.iter().all(|s| s.what != "stale upstreams"),
            "{:?}",
            whats(&plan)
        );
    }

    fn generated(port: u16, tls: bool) -> crate::gateway::model::GeneratedServer {
        crate::gateway::model::GeneratedServer {
            port,
            tls,
            listen: "[::]".into(),
            client_auth: None,
        }
    }

    #[test]
    fn generated_server_is_written_with_its_locations_then_deleted() {
        let mut fake = Fake::new();
        fake.upstream("k8s-shop-api-80-aaaa");
        let mut case = Case::new();
        let mut entry = loc("r", "k8s-shop-api-80-aaaa");
        entry.server = "k8s-http-8081".into();
        case.location("k8s-loc-1", entry);
        case.desired
            .servers
            .insert("k8s-http-8081".into(), generated(8081, false));
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["locations", "servers"]);
        let server = fake.get("servers", "k8s-http-8081").unwrap().clone();
        assert_eq!(
            server_locations(&server, "k8s-http-8081").unwrap(),
            s(&["k8s-loc-1"])
        );
        assert!(server.contains("addr = \"[::]:8081\""), "{server}");
        assert_eq!(
            render::server_written_at(&server, "k8s-http-8081"),
            Some(k8s_openapi::jiff::Timestamp::UNIX_EPOCH)
        );

        // A new location only changes the list, not the rest (nor the time written).
        let mut more = loc("r2", "k8s-shop-api-80-aaaa");
        more.server = "k8s-http-8081".into();
        more.weight = 50000;
        case.location("k8s-loc-2", more);
        case.converge(&mut fake);
        let server = fake.get("servers", "k8s-http-8081").unwrap().clone();
        assert_eq!(
            server_locations(&server, "k8s-http-8081").unwrap(),
            s(&["k8s-loc-1", "k8s-loc-2"])
        );

        // No longer wanted: the server goes, then its locations.
        let mut gone = Case::new();
        gone.keep = BTreeSet::new();
        let plan = gone.converge(&mut fake);
        assert_eq!(whats(&plan)[..2], ["servers", "stale locations"]);
        assert!(!fake.has("servers", "k8s-http-8081"));
        assert!(!fake.has("locations", "k8s-loc-1"));
    }

    #[test]
    fn changed_generated_server_settings_rewrite_it() {
        let mut fake = Fake::new();
        let mut case = Case::new();
        case.desired
            .servers
            .insert("k8s-https-8443".into(), generated(8443, true));
        case.converge(&mut fake);
        let server = fake.get("servers", "k8s-https-8443").unwrap().clone();
        assert!(server.contains("global_certificates = true"), "{server}");
        assert!(server.contains("strict_sni = true"), "{server}");
        case.desired
            .servers
            .get_mut("k8s-https-8443")
            .unwrap()
            .listen = "0.0.0.0".into();
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["servers"]);
        let server = fake.get("servers", "k8s-https-8443").unwrap();
        assert!(server.contains("addr = \"0.0.0.0:8443\""), "{server}");
    }

    #[test]
    fn written_time_is_rounded_up_to_the_second() {
        let fake = Fake::new();
        let mut case = Case::new();
        case.desired
            .servers
            .insert("k8s-http-8081".into(), generated(8081, false));
        let stored = fake.stored();
        let now: k8s_openapi::jiff::Timestamp = "2026-11-15T10:00:00.4Z".parse().unwrap();
        let plan = plan(&PlanInput {
            prefix: PREFIX,
            desired: &case.desired,
            stored: &stored,
            keep_upstreams: &case.keep,
            now,
        });
        let Op::Put { value, .. } = &plan.steps[0].ops[0] else {
            panic!("{plan:?}");
        };
        assert_eq!(
            render::server_written_at(value, "k8s-http-8081").map(|t| t.to_string()),
            Some("2026-11-15T10:00:01Z".to_string())
        );
    }

    fn client_auth(ca: &str) -> crate::gateway::model::ClientAuth {
        crate::gateway::model::ClientAuth {
            ca: ca.into(),
            optional: false,
        }
    }

    #[test]
    fn hand_made_server_gets_and_loses_the_client_ca() {
        let mut fake = Fake::new();
        fake.put(
            "servers",
            "https",
            "# hand-made\n[servers.https]\naddr = \"0.0.0.0:443\"\nglobal_certificates = true\n",
        );
        let mut case = Case::new();
        case.desired
            .server_client_auth
            .insert("https".into(), client_auth("PEM-A\n"));
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["servers"]);
        let server = fake.get("servers", "https").unwrap().clone();
        assert!(server.starts_with("# hand-made\n"), "{server}");
        assert!(server.contains("tls_client_auth = \"require\""), "{server}");
        assert!(
            render::client_auth_written_at(&server, "https").is_some(),
            "{server}"
        );

        // Another CA: rewritten.
        case.desired
            .server_client_auth
            .insert("https".into(), client_auth("PEM-B\n"));
        case.converge(&mut fake);
        let server = fake.get("servers", "https").unwrap().clone();
        assert!(server.contains("PEM-B"), "{server}");

        // No longer wanted: removed, the rest kept.
        Case::new().converge(&mut fake);
        let server = fake.get("servers", "https").unwrap().clone();
        assert!(!server.contains("tls_client"), "{server}");
        assert!(server.contains("global_certificates = true"), "{server}");
    }

    #[test]
    fn client_ca_set_by_hand_is_kept() {
        let mut fake = Fake::new();
        let hand = "[servers.https]\naddr = \"0.0.0.0:443\"\nglobal_certificates = true\n\
                    tls_client_ca = \"/etc/ca.pem\"\n";
        fake.put("servers", "https", hand);
        let plan = Case::new().converge(&mut fake);
        assert!(plan.steps.is_empty(), "{plan:?}");
        let mut case = Case::new();
        case.desired
            .server_client_auth
            .insert("https".into(), client_auth("PEM-A\n"));
        case.converge(&mut fake);
        assert_eq!(fake.get("servers", "https").unwrap(), hand);
    }

    #[test]
    fn generated_server_client_ca_change_rewrites_it() {
        let mut fake = Fake::new();
        let mut case = Case::new();
        let mut server = generated(8443, true);
        server.client_auth = Some(client_auth("PEM-A\n"));
        case.desired.servers.insert("k8s-https-8443".into(), server);
        case.desired
            .server_client_auth
            .insert("k8s-https-8443".into(), client_auth("PEM-A\n"));
        case.converge(&mut fake);
        let stored = fake.get("servers", "k8s-https-8443").unwrap().clone();
        assert!(stored.contains("PEM-A"), "{stored}");
        case.desired
            .servers
            .get_mut("k8s-https-8443")
            .unwrap()
            .client_auth = None;
        case.desired.server_client_auth.clear();
        let plan = case.converge(&mut fake);
        assert_eq!(whats(&plan), vec!["servers"]);
        let stored = fake.get("servers", "k8s-https-8443").unwrap();
        assert!(!stored.contains("tls_client"), "{stored}");
    }
}
