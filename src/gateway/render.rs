//! TOML of the entries the Gateway API provider writes, and the reads the planner and
//! the translation need from stored entries.
//!
//! Generated entries (`render_*`) are whole documents holding one `[<category>.<name>]`
//! table, with the field names of Pingap 0.16 (`LocationConf`, `CertificateConf`,
//! `UpstreamConf`, `PluginConf`). Stored entries are compared by value ([`same_entry`]), so a
//! reformatted entry is not rewritten. Hand-made servers are never rewritten: only their
//! `locations` list is edited ([`replace_owned_locations`]), with `toml_edit` so comments
//! and the hand-made part of the list stay as they are. Generated servers
//! ([`render_server`]) are written whole once, then only their `locations` change.

use std::collections::{BTreeMap, BTreeSet};
use std::net::IpAddr;

use toml_edit::{Array, DocumentMut, Item, Table, TableLike, Value};

use k8s_openapi::jiff::Timestamp;

use crate::gateway::model::{
    CertificateEntry, ClientAuth, ExternalUpstream, GeneratedServer, GeneratedStream,
    LocationEntry, PluginEntry, REMARK_PREFIX, RouteKey, RouteKind, SecretKey, ServerInfo,
    StoredClientAuth, StreamInfo, StreamTargets, is_owned,
};
use crate::gateway::names::REJECT_UPSTREAM;
use crate::types::ServiceKey;

#[derive(Debug, thiserror::Error)]
pub enum RenderError {
    #[error("TOML could not be parsed: {0}")]
    Toml(String),
    #[error("no [{category}.{name}] table")]
    MissingTable {
        category: &'static str,
        name: String,
    },
    #[error("servers.{0}.locations is not a list of strings")]
    InvalidLocations(String),
    #[error("streams.{0}: upstream is not a string or sni_routes is not a table of strings")]
    InvalidStreamTargets(String),
    #[error("upstream {name}: address {addr:?} {reason}")]
    InvalidAddress {
        name: String,
        addr: String,
        reason: String,
    },
}

/// `remark` of the locations of an HTTPRoute: "pingap-k8s httproute <ns>/<name>".
pub fn route_remark(key: &RouteKey) -> String {
    format!("{REMARK_PREFIX} httproute {key}")
}

/// `remark` of the locations of a route of any kind: [`route_remark`] for an HTTPRoute,
/// "pingap-k8s grpcroute <ns>/<name>" for a GRPCRoute.
pub fn kind_route_remark(kind: RouteKind, key: &RouteKey) -> String {
    match kind {
        RouteKind::Http => route_remark(key),
        RouteKind::Grpc => format!("{REMARK_PREFIX} grpcroute {key}"),
        RouteKind::Tls => format!("{REMARK_PREFIX} tlsroute {key}"),
        RouteKind::Tcp => format!("{REMARK_PREFIX} tcproute {key}"),
    }
}

/// Pingap `alpn` of an upstream that speaks HTTP/2 with prior knowledge: without `sni`
/// (no TLS) Pingap connects in h2c.
pub const H2C_ALPN: &str = "H2";

/// `remark` of the generated plugins: "pingap-k8s plugin" (shared by every route that
/// needs the same plugin, so it names no owner).
pub fn plugin_remark() -> String {
    format!("{REMARK_PREFIX} plugin")
}

/// `remark` of the certificate of a Secret: "pingap-k8s secret <ns>/<name>".
pub fn secret_remark(key: &SecretKey) -> String {
    format!("{REMARK_PREFIX} secret {key}")
}

/// `remark` of the upstream of an `ExternalName` Service: "pingap-k8s service <ns>/<name>".
pub fn service_remark(key: &ServiceKey) -> String {
    format!("{REMARK_PREFIX} service {key}")
}

/// `remark` of a generated server: "pingap-k8s server for Gateway listeners on port
/// <port>, written <RFC 3339 time>". The time tells when Pingap pods that started
/// later listen with it ([`server_written_at`]).
pub fn server_remark(port: u16, written: Timestamp) -> String {
    format!(
        "{REMARK_PREFIX} server for Gateway listeners on port {port}, written {}",
        written.strftime("%Y-%m-%dT%H:%M:%SZ")
    )
}

/// `[servers.<name>]` of a generated server: `addr` on its port, `enabled_h2`, with TLS
/// `global_certificates`, `strict_sni` and the client certificate validation,
/// `locations` and the remark with `written`.
pub fn render_server(
    name: &str,
    server: &GeneratedServer,
    locations: &[String],
    written: Timestamp,
) -> String {
    let mut entry = Table::new();
    entry.insert(
        "addr",
        toml_edit::value(format!("{}:{}", server.listen, server.port)),
    );
    entry.insert("enabled_h2", toml_edit::value(true));
    if server.tls {
        entry.insert("global_certificates", toml_edit::value(true));
        entry.insert("strict_sni", toml_edit::value(true));
        if let Some(auth) = &server.client_auth {
            insert_client_auth(&mut entry, auth, written);
        }
    }
    if !locations.is_empty() {
        entry.insert("locations", toml_edit::value(strings(locations)));
    }
    entry.insert(
        "remark",
        toml_edit::value(server_remark(server.port, written).as_str()),
    );
    document("servers", name, entry)
}

/// Whether a stored generated server has the settings of `server`: everything
/// [`render_server`] writes but `locations` and `remark` (and the time in
/// `tls_client_ca`).
pub fn same_server_settings(toml: &str, name: &str, server: &GeneratedServer) -> bool {
    let Ok(Some(mut stored)) = entry_table(toml, "servers", name) else {
        return false;
    };
    let wanted = match (&server.client_auth, server.tls) {
        (Some(auth), true) => StoredClientAuth::Owned {
            auth: auth.clone(),
            live: true,
        },
        _ => StoredClientAuth::None,
    };
    if client_auth_of(&stored).0 != wanted {
        return false;
    }
    let Ok(Some(mut rendered)) = entry_table(
        &render_server(name, server, &[], Timestamp::UNIX_EPOCH),
        "servers",
        name,
    ) else {
        return false;
    };
    for table in [&mut stored, &mut rendered] {
        table.remove("locations");
        table.remove("remark");
        table.remove("tls_client_ca");
        table.remove("tls_client_auth");
    }
    stored == rendered
}

/// Start of the `tls_client_ca` the provider writes: "# pingap-k8s client CA, written
/// <RFC 3339 time>" on a line of its own, then the PEM bundle. Pingap reads the
/// certificates of the PEM text and skips the line. It tells the provider's value from
/// one set by hand, and when it was written (Pingap applies it when it starts).
pub fn client_ca_mark(written: Timestamp) -> String {
    format!("{CLIENT_CA_MARK}{}", written.strftime("%Y-%m-%dT%H:%M:%SZ"))
}

const CLIENT_CA_MARK: &str = "# pingap-k8s client CA, written ";

fn insert_client_auth(table: &mut dyn TableLike, auth: &ClientAuth, written: Timestamp) {
    table.insert(
        "tls_client_ca",
        toml_edit::value(format!("{}\n{}", client_ca_mark(written), auth.ca)),
    );
    table.insert(
        "tls_client_auth",
        toml_edit::value(if auth.optional { "optional" } else { "require" }),
    );
}

/// The client certificate validation of a server table (`live` true), and when the
/// provider wrote it.
fn client_auth_of(table: &toml::Table) -> (StoredClientAuth, Option<Timestamp>) {
    let Some(ca) = table
        .get("tls_client_ca")
        .and_then(toml::Value::as_str)
        .filter(|ca| !ca.trim().is_empty())
    else {
        return (StoredClientAuth::None, None);
    };
    let Some((time, pem)) = ca
        .strip_prefix(CLIENT_CA_MARK)
        .and_then(|rest| rest.split_once('\n'))
    else {
        return (StoredClientAuth::ByHand, None);
    };
    let optional = table.get("tls_client_auth").and_then(toml::Value::as_str) == Some("optional");
    (
        StoredClientAuth::Owned {
            auth: ClientAuth {
                ca: pem.to_string(),
                optional,
            },
            live: true,
        },
        time.trim().parse().ok(),
    )
}

/// When the provider wrote the `tls_client_ca` of a stored server ([`client_ca_mark`]);
/// `None` when it did not, or the mark has no readable time.
pub fn client_auth_written_at(toml: &str, name: &str) -> Option<Timestamp> {
    let table = entry_table(toml, "servers", name).ok()??;
    client_auth_of(&table).1
}

/// The stored server `toml` with the provider's client certificate validation set to
/// `wanted`: written (with the time `written`) when it differs from the stored one,
/// removed when `wanted` is `None`. A `tls_client_ca` set by hand is kept as it is.
/// `None` when nothing changes.
pub fn replace_owned_client_auth(
    toml: &str,
    server: &str,
    wanted: Option<&ClientAuth>,
    written: Timestamp,
) -> Result<Option<String>, RenderError> {
    let missing = || RenderError::MissingTable {
        category: "servers",
        name: server.to_string(),
    };
    let stored = entry_table(toml, "servers", server)?.ok_or_else(missing)?;
    let current = match client_auth_of(&stored).0 {
        StoredClientAuth::ByHand => return Ok(None),
        StoredClientAuth::None => None,
        StoredClientAuth::Owned { auth, .. } => Some(auth),
    };
    if current.as_ref() == wanted {
        return Ok(None);
    }
    let mut doc = toml
        .parse::<DocumentMut>()
        .map_err(|e| RenderError::Toml(e.to_string()))?;
    let table: &mut dyn TableLike = doc
        .get_mut("servers")
        .and_then(Item::as_table_like_mut)
        .and_then(|t| t.get_mut(server))
        .and_then(Item::as_table_like_mut)
        .ok_or_else(missing)?;
    match wanted {
        Some(auth) => insert_client_auth(table, auth, written),
        None => {
            table.remove("tls_client_ca");
            table.remove("tls_client_auth");
        }
    }
    Ok(Some(doc.to_string()))
}

/// When a stored generated server was written, from its remark ([`server_remark`]);
/// `None` when the remark is not one (edited by hand).
pub fn server_written_at(toml: &str, name: &str) -> Option<Timestamp> {
    written_at(toml, "servers", name)
}

/// When a stored generated stream was written ([`stream_remark`]), as
/// [`server_written_at`].
pub fn stream_written_at(toml: &str, name: &str) -> Option<Timestamp> {
    written_at(toml, "streams", name)
}

fn written_at(toml: &str, category: &str, name: &str) -> Option<Timestamp> {
    let remark = entry_string(toml, category, name, "remark").ok()??;
    let (_, time) = remark.rsplit_once(", written ")?;
    time.parse().ok()
}

/// `remark` of a generated stream: "pingap-k8s stream for Gateway listeners on port
/// <port>, written <RFC 3339 time>" (see [`server_remark`]).
pub fn stream_remark(port: u16, written: Timestamp) -> String {
    format!(
        "{REMARK_PREFIX} stream for Gateway listeners on port {port}, written {}",
        written.strftime("%Y-%m-%dT%H:%M:%SZ")
    )
}

/// `[streams.<name>]` of a generated stream: `addr` on its port, `global_certificates`
/// for TLS termination, the targets (see [`stream_targets_after`]) and the remark with
/// `written`.
pub fn render_stream(
    name: &str,
    stream: &GeneratedStream,
    targets: &StreamTargets,
    written: Timestamp,
) -> String {
    let mut entry = Table::new();
    entry.insert(
        "addr",
        toml_edit::value(format!("{}:{}", stream.listen, stream.port)),
    );
    if stream.terminate {
        entry.insert("global_certificates", toml_edit::value(true));
    }
    let (upstream, sni_routes) = stream_targets_after(None, &BTreeMap::new(), targets);
    if let Some(upstream) = &upstream {
        entry.insert("upstream", toml_edit::value(upstream.as_str()));
    }
    entry.insert(
        "remark",
        toml_edit::value(stream_remark(stream.port, written).as_str()),
    );
    if !sni_routes.is_empty() {
        entry.insert("sni_routes", Item::Table(sni_table(&sni_routes)));
    }
    document("streams", name, entry)
}

fn sni_table(routes: &BTreeMap<String, String>) -> Table {
    let mut table = Table::new();
    for (host, upstream) in routes {
        table.insert(host, toml_edit::value(upstream.as_str()));
    }
    table
}

/// Whether a stored generated stream has the settings of `stream`: everything
/// [`render_stream`] writes but the targets and `remark`.
pub fn same_stream_settings(toml: &str, name: &str, stream: &GeneratedStream) -> bool {
    let Ok(Some(mut stored)) = entry_table(toml, "streams", name) else {
        return false;
    };
    let Ok(Some(mut rendered)) = entry_table(
        &render_stream(
            name,
            stream,
            &StreamTargets::default(),
            Timestamp::UNIX_EPOCH,
        ),
        "streams",
        name,
    ) else {
        return false;
    };
    for table in [&mut stored, &mut rendered] {
        table.remove("upstream");
        table.remove("sni_routes");
        table.remove("remark");
    }
    stored == rendered
}

/// What the translation needs to know of a stored stream: the ports of its `addr` list
/// and whether it terminates TLS (`global_certificates`). `None` when the entry does
/// not parse or has no TCP address.
pub fn stream_info(toml: &str, name: &str) -> Option<StreamInfo> {
    let table = entry_table(toml, "streams", name).ok()??;
    let addr = table.get("addr")?.as_str()?;
    let ports: BTreeSet<u16> = addr
        .split(',')
        .filter(|a| !a.trim().starts_with("unix:"))
        .filter_map(|a| a.trim().rsplit_once(':'))
        .filter_map(|(_, port)| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .collect();
    if ports.is_empty() {
        return None;
    }
    Some(StreamInfo {
        name: name.to_string(),
        ports,
        terminate: table
            .get("global_certificates")
            .and_then(toml::Value::as_bool)
            .unwrap_or(false),
        live: true,
    })
}

/// `upstream` and `sni_routes` of a stored stream. A missing stream table is an error.
pub fn stream_targets(
    toml: &str,
    name: &str,
) -> Result<(Option<String>, BTreeMap<String, String>), RenderError> {
    let table = entry_table(toml, "streams", name)?.ok_or_else(|| RenderError::MissingTable {
        category: "streams",
        name: name.to_string(),
    })?;
    let invalid = || RenderError::InvalidStreamTargets(name.to_string());
    let upstream = match table.get("upstream") {
        None => None,
        Some(toml::Value::String(s)) => Some(s.clone()),
        Some(_) => return Err(invalid()),
    };
    let mut routes = BTreeMap::new();
    match table.get("sni_routes") {
        None => {}
        Some(toml::Value::Table(t)) => {
            for (host, value) in t {
                let value = value.as_str().ok_or_else(invalid)?;
                routes.insert(host.clone(), value.to_string());
            }
        }
        Some(_) => return Err(invalid()),
    }
    Ok((upstream, routes))
}

/// The upstreams a stored stream names (`upstream` and the values of `sni_routes`).
pub fn stream_upstreams(toml: &str, name: &str) -> Result<BTreeSet<String>, RenderError> {
    let (upstream, routes) = stream_targets(toml, name)?;
    Ok(upstream.into_iter().chain(routes.into_values()).collect())
}

/// The `upstream` and `sni_routes` of a stream after the provider's part is set:
///
/// - `sni_routes` entries whose upstream is owned (`k8s-`) are dropped, then `targets`
///   are added for names no hand-made entry has;
/// - with a TCP listener on the stream (`targets.tcp`), the TCPRoute upstream replaces
///   `upstream`; otherwise, or without a TCPRoute, an owned `upstream` is dropped and a
///   hand-made one kept;
/// - Pingap needs `upstream` or `sni_routes`: without either, `upstream` is the
///   [`REJECT_UPSTREAM`]. It is dropped again once `sni_routes` has entries.
pub fn stream_targets_after(
    upstream: Option<&str>,
    sni_routes: &BTreeMap<String, String>,
    targets: &StreamTargets,
) -> (Option<String>, BTreeMap<String, String>) {
    let mut routes: BTreeMap<String, String> = sni_routes
        .iter()
        .filter(|(_, u)| !is_owned(u))
        .map(|(h, u)| (h.clone(), u.clone()))
        .collect();
    for (host, up) in &targets.sni_routes {
        routes.entry(host.clone()).or_insert_with(|| up.clone());
    }
    let hand_made = upstream.filter(|u| !is_owned(u)).map(str::to_string);
    let mut upstream = match (&targets.upstream, targets.tcp) {
        (Some(up), true) => Some(up.clone()),
        _ => hand_made,
    };
    if upstream.is_none() && routes.is_empty() {
        upstream = Some(REJECT_UPSTREAM.to_string());
    }
    if upstream.as_deref() == Some(REJECT_UPSTREAM) && !routes.is_empty() {
        upstream = None;
    }
    (upstream, routes)
}

/// Sets the provider's part of `streams.<name>` ([`stream_targets_after`]). Returns the
/// new document, or `None` when nothing changes. Every other byte of the document is
/// kept, including comments and the hand-made `sni_routes` entries.
pub fn replace_owned_stream_targets(
    toml: &str,
    name: &str,
    targets: &StreamTargets,
) -> Result<Option<String>, RenderError> {
    let (upstream, routes) = stream_targets(toml, name)?;
    let (new_upstream, new_routes) = stream_targets_after(upstream.as_deref(), &routes, targets);
    if new_upstream == upstream && new_routes == routes {
        return Ok(None);
    }
    let mut doc = toml
        .parse::<DocumentMut>()
        .map_err(|e| RenderError::Toml(e.to_string()))?;
    let table: &mut dyn TableLike = doc
        .get_mut("streams")
        .and_then(Item::as_table_like_mut)
        .and_then(|t| t.get_mut(name))
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| RenderError::MissingTable {
            category: "streams",
            name: name.to_string(),
        })?;
    match &new_upstream {
        Some(up) if upstream.as_ref() != Some(up) => {
            table.insert("upstream", toml_edit::value(up.as_str()));
        }
        Some(_) => {}
        None => {
            table.remove("upstream");
        }
    }
    if new_routes != routes {
        if new_routes.is_empty() {
            table.remove("sni_routes");
        } else if let Some(existing) = table
            .get_mut("sni_routes")
            .and_then(Item::as_table_like_mut)
        {
            let stale: Vec<String> = existing
                .iter()
                .filter(|(host, value)| {
                    value
                        .as_str()
                        .is_none_or(|v| new_routes.get(*host).map(String::as_str) != Some(v))
                })
                .map(|(host, _)| host.to_string())
                .collect();
            for host in stale {
                existing.remove(&host);
            }
            for (host, up) in &new_routes {
                if existing.get(host).is_none() {
                    existing.insert(host, toml_edit::value(up.as_str()));
                }
            }
        } else {
            table.insert("sni_routes", Item::Table(sni_table(&new_routes)));
        }
    }
    Ok(Some(doc.to_string()))
}

/// `[upstreams.k8s-stream-reject]` ([`REJECT_UPSTREAM`]): a loopback port nothing listens
/// on, so Pingap's health check marks it down and a connection forwarded to it is
/// closed at once.
pub fn render_reject_upstream() -> String {
    let mut entry = Table::new();
    entry.insert(
        "addrs",
        toml_edit::value(strings([&"127.0.0.1:1".to_string()])),
    );
    entry.insert(
        "remark",
        toml_edit::value(format!(
            "{REMARK_PREFIX} upstream that refuses connections: the target of streams \
             without a route"
        )),
    );
    document("upstreams", REJECT_UPSTREAM, entry)
}

/// A document holding only `[<category>.<name>]` = `entry`.
fn document(category: &str, name: &str, entry: Table) -> String {
    let mut outer = Table::new();
    outer.set_implicit(true);
    outer.insert(name, Item::Table(entry));
    let mut doc = DocumentMut::new();
    doc.insert(category, Item::Table(outer));
    doc.to_string()
}

fn strings<'a>(values: impl IntoIterator<Item = &'a String>) -> Array {
    values.into_iter().map(String::as_str).collect()
}

/// `[locations.<name>]`. An empty `path`, an absent host and an absent upstream are left
/// out: Pingap then matches every path and host, and answers 503 unless a plugin answers.
pub fn render_location(name: &str, location: &LocationEntry) -> String {
    let mut entry = Table::new();
    if let Some(host) = &location.host {
        entry.insert("host", toml_edit::value(host.as_str()));
    }
    if !location.path.is_empty() {
        entry.insert("path", toml_edit::value(location.path.as_str()));
    }
    if !location.match_headers.is_empty() {
        entry.insert(
            "match_headers",
            toml_edit::value(strings(&location.match_headers)),
        );
    }
    if !location.match_query.is_empty() {
        entry.insert(
            "match_query",
            toml_edit::value(strings(&location.match_query)),
        );
    }
    if let Some(upstream) = &location.upstream {
        entry.insert("upstream", toml_edit::value(upstream.as_str()));
    }
    entry.insert("weight", toml_edit::value(i64::from(location.weight)));
    if let Some(rewrite) = &location.rewrite {
        entry.insert("rewrite", toml_edit::value(rewrite.as_str()));
    }
    if !location.proxy_set_headers.is_empty() {
        entry.insert(
            "proxy_set_headers",
            toml_edit::value(strings(&location.proxy_set_headers)),
        );
    }
    if !location.plugins.is_empty() {
        entry.insert("plugins", toml_edit::value(strings(&location.plugins)));
    }
    let options = &location.options;
    if let Some(retries) = options.max_retries {
        entry.insert("max_retries", toml_edit::value(i64::from(retries)));
    }
    if !options.retry_status_codes.is_empty() {
        let codes: Vec<String> = options
            .retry_status_codes
            .iter()
            .map(u16::to_string)
            .collect();
        entry.insert("retry_status_codes", toml_edit::value(codes.join(",")));
    }
    for (key, millis) in [
        ("max_retry_window", options.max_retry_window),
        ("connection_timeout", options.connection_timeout),
        ("read_timeout", options.read_timeout),
        ("write_timeout", options.write_timeout),
    ] {
        if let Some(millis) = millis {
            entry.insert(key, toml_edit::value(format!("{millis}ms")));
        }
    }
    entry.insert(
        "remark",
        toml_edit::value(kind_route_remark(location.owner_kind, &location.owner).as_str()),
    );
    document("locations", name, entry)
}

/// `[plugins.<name>]`: `category`, the plugin's fields and the generated remark.
pub fn render_plugin(name: &str, plugin: &PluginEntry) -> String {
    let mut fields = plugin.fields.clone();
    fields.insert(
        "category".to_string(),
        toml::Value::String(plugin.category.clone()),
    );
    fields.insert("remark".to_string(), toml::Value::String(plugin_remark()));
    let mut outer = toml::Table::new();
    outer.insert(name.to_string(), toml::Value::Table(fields));
    let mut doc = toml::Table::new();
    doc.insert("plugins".to_string(), toml::Value::Table(outer));
    toml::to_string(&doc).expect("a TOML table always serializes")
}

/// What the translation needs to know of a stored server: the ports of its `addr` list
/// (`"0.0.0.0:80,[::]:80"`), whether it serves TLS (`global_certificates`) and HTTP/2
/// (`enabled_h2`). `None` when the entry does not parse or has no usable address.
pub fn server_info(toml: &str, name: &str) -> Option<ServerInfo> {
    let table = entry_table(toml, "servers", name).ok()??;
    let addr = table.get("addr")?.as_str()?;
    let ports: BTreeSet<u16> = addr
        .split(',')
        .filter_map(|a| a.trim().rsplit_once(':'))
        .filter_map(|(_, port)| port.parse::<u16>().ok())
        .filter(|port| *port != 0)
        .collect();
    if ports.is_empty() {
        return None;
    }
    let flag = |key: &str| {
        table
            .get(key)
            .and_then(toml::Value::as_bool)
            .unwrap_or(false)
    };
    let client_auth = client_auth_of(&table).0;
    Some(ServerInfo {
        name: name.to_string(),
        ports,
        tls: flag("global_certificates"),
        h2: flag("enabled_h2"),
        live: true,
        client_auth,
    })
}

/// The `remark` of a stored `[certificates.<name>]`; `None` when it does not parse or
/// has none.
pub fn certificate_remark(toml: &str, name: &str) -> Option<String> {
    entry_string(toml, "certificates", name, "remark")
        .ok()
        .flatten()
}

/// `[certificates.<name>]`; `domains` is a comma-separated string, as Pingap reads it,
/// and always written: without it Pingap would serve the certificate for every name in
/// it, also those that belong to a listener with a hostname (the entry whose name sorts
/// first wins a name two entries claim). An empty string serves it for no name. The
/// default certificate (listeners without hostname) also has `is_default = true`, so it
/// is served for any other or no SNI. A client certificate validation of its own is
/// written as `tls_client_ca` and `tls_client_auth`, which Pingap applies in place of
/// the server's.
pub fn render_certificate(name: &str, certificate: &CertificateEntry) -> String {
    let mut entry = Table::new();
    entry.insert(
        "domains",
        toml_edit::value(certificate.domains.join(",").as_str()),
    );
    if certificate.is_default {
        entry.insert("is_default", toml_edit::value(true));
    }
    entry.insert("tls_cert", toml_edit::value(certificate.tls_cert.as_str()));
    entry.insert("tls_key", toml_edit::value(certificate.tls_key.as_str()));
    if let Some(auth) = &certificate.client_auth {
        entry.insert("tls_client_ca", toml_edit::value(auth.ca.as_str()));
        entry.insert(
            "tls_client_auth",
            toml_edit::value(if auth.optional { "optional" } else { "require" }),
        );
    }
    entry.insert(
        "remark",
        toml_edit::value(secret_remark(&certificate.secret).as_str()),
    );
    document("certificates", name, entry)
}

/// `[upstreams.<name>]` for an `ExternalName` backend: `addrs = ["host:port"]` with
/// `discovery = "dns"` and `update_frequency`, and `alpn = "H2"` for an HTTP/2 backend. An
/// IP literal is written as a static address, and only when it passes the same filter as
/// the pod addresses of phase 1 (no loopback, link-local, broadcast, multicast or
/// unspecified address). With TLS (a BackendTLSPolicy): `sni`, `verify_cert = true`,
/// `ca`, `client_cert` and `client_key`.
pub fn render_external_upstream(
    name: &str,
    upstream: &ExternalUpstream,
    update_frequency: &str,
) -> Result<String, RenderError> {
    let addr = &upstream.addr;
    let invalid = |reason: &str| RenderError::InvalidAddress {
        name: name.to_string(),
        addr: addr.clone(),
        reason: reason.to_string(),
    };
    let (host, port) = match addr.strip_prefix('[') {
        Some(rest) => {
            let (host, port) = rest
                .split_once("]:")
                .ok_or_else(|| invalid("is not [ipv6]:port"))?;
            let ip: IpAddr = host.parse().map_err(|_| invalid("is not [ipv6]:port"))?;
            (Some(ip), port)
        }
        None => {
            let (host, port) = addr
                .rsplit_once(':')
                .ok_or_else(|| invalid("is not host:port"))?;
            if host.is_empty() || host.contains(':') || host.contains(char::is_whitespace) {
                return Err(invalid("is not host:port"));
            }
            (host.parse::<IpAddr>().ok(), port)
        }
    };
    if !matches!(port.parse::<u16>(), Ok(p) if p != 0) {
        return Err(invalid("has no valid port"));
    }

    let mut entry = Table::new();
    entry.insert("addrs", toml_edit::value(strings([addr])));
    match host {
        Some(ip) if !is_allowed_ip(&ip) => {
            return Err(invalid(
                "is a loopback, link-local, multicast or unspecified address",
            ));
        }
        Some(_) => {}
        None => {
            entry.insert("discovery", toml_edit::value("dns"));
            entry.insert("update_frequency", toml_edit::value(update_frequency));
        }
    }
    if let Some(health_check) = &upstream.health_check {
        entry.insert("health_check", toml_edit::value(health_check.as_str()));
    }
    if let Some(algo) = &upstream.algo {
        entry.insert("algo", toml_edit::value(algo.as_str()));
    }
    if upstream.h2c {
        entry.insert("alpn", toml_edit::value(H2C_ALPN));
    }
    if let Some(tls) = &upstream.tls {
        entry.insert("sni", toml_edit::value(tls.sni.as_str()));
        entry.insert("verify_cert", toml_edit::value(true));
        if let Some(ca) = &tls.ca {
            entry.insert("ca", toml_edit::value(ca.as_str()));
        }
        if let Some((cert, key)) = &tls.client_cert {
            entry.insert("client_cert", toml_edit::value(cert.as_str()));
            entry.insert("client_key", toml_edit::value(key.as_str()));
        }
    }
    entry.insert(
        "remark",
        toml_edit::value(service_remark(&upstream.service).as_str()),
    );
    Ok(document("upstreams", name, entry))
}

/// The address filter of phase 1 (`resolve.rs`): Kubernetes rejects these for pod
/// addresses, and an upstream pointing at one reaches the node itself or cloud metadata.
fn is_allowed_ip(ip: &IpAddr) -> bool {
    let ip = ip.to_canonical();
    let special = match ip {
        IpAddr::V4(v4) => v4.is_link_local() || v4.is_broadcast(),
        IpAddr::V6(v6) => v6.is_unicast_link_local(),
    };
    !(special || ip.is_loopback() || ip.is_unspecified() || ip.is_multicast())
}

/// Whether a stored entry holds the same values as a rendered one (formatting, comments
/// and key order ignored). A stored entry that does not parse is never the same.
pub fn same_entry(stored: &str, rendered: &str) -> bool {
    match (
        toml::from_str::<toml::Table>(stored),
        toml::from_str::<toml::Table>(rendered),
    ) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

/// The `[<category>.<name>]` table of a stored entry; `Ok(None)` when it is absent.
fn entry_table(toml: &str, category: &str, name: &str) -> Result<Option<toml::Table>, RenderError> {
    let mut doc: toml::Table =
        toml::from_str(toml).map_err(|e| RenderError::Toml(e.to_string()))?;
    let Some(toml::Value::Table(mut outer)) = doc.remove(category) else {
        return Ok(None);
    };
    match outer.remove(name) {
        Some(toml::Value::Table(table)) => Ok(Some(table)),
        _ => Ok(None),
    }
}

fn entry_string(
    toml: &str,
    category: &str,
    name: &str,
    field: &str,
) -> Result<Option<String>, RenderError> {
    Ok(entry_table(toml, category, name)?
        .and_then(|t| t.get(field).and_then(|v| v.as_str()).map(str::to_string)))
}

/// `servers.<server>.locations` in order; empty when the key is absent. A missing server
/// table is an error.
pub fn server_locations(toml: &str, server: &str) -> Result<Vec<String>, RenderError> {
    let table = entry_table(toml, "servers", server)?.ok_or_else(|| RenderError::MissingTable {
        category: "servers",
        name: server.to_string(),
    })?;
    match table.get("locations") {
        None => Ok(Vec::new()),
        Some(toml::Value::Array(values)) => values
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_string)
                    .ok_or_else(|| RenderError::InvalidLocations(server.to_string()))
            })
            .collect(),
        Some(_) => Err(RenderError::InvalidLocations(server.to_string())),
    }
}

/// Sets the owned part of `servers.<server>.locations`: hand-made names stay where they
/// are, owned names (`k8s-`) are dropped, and `desired_owned` is appended in its order.
/// Returns the new document, or `None` when the list does not change. Every other byte
/// of the document is kept, including comments and a one-name-per-line layout. An
/// absent `locations` key is added when there is something to list.
pub fn replace_owned_locations(
    toml: &str,
    server: &str,
    desired_owned: &[String],
) -> Result<Option<String>, RenderError> {
    let current = server_locations(toml, server)?;
    let mut wanted: Vec<String> = current.iter().filter(|n| !is_owned(n)).cloned().collect();
    let kept = wanted.len();
    for name in desired_owned {
        if is_owned(name) && !wanted[kept..].contains(name) {
            wanted.push(name.clone());
        }
    }
    if wanted == current {
        return Ok(None);
    }

    let mut doc = toml
        .parse::<DocumentMut>()
        .map_err(|e| RenderError::Toml(e.to_string()))?;
    let table: &mut dyn TableLike = doc
        .get_mut("servers")
        .and_then(Item::as_table_like_mut)
        .and_then(|t| t.get_mut(server))
        .and_then(Item::as_table_like_mut)
        .ok_or_else(|| RenderError::MissingTable {
            category: "servers",
            name: server.to_string(),
        })?;
    let added = &wanted[kept..];
    match table.get_mut("locations") {
        None => {
            table.insert("locations", toml_edit::value(strings(added)));
        }
        Some(item) => {
            let array = item
                .as_array_mut()
                .ok_or_else(|| RenderError::InvalidLocations(server.to_string()))?;
            replace_owned_in_array(array, added);
        }
    }
    Ok(Some(doc.to_string()))
}

/// Drops the owned names of `array` and appends `added`, keeping the hand-made elements
/// with their decor and whether the array is laid out one element per line. A comment
/// stored in front of a dropped element (TOML keeps `"a", # note` as part of the next
/// element) moves to the element that follows it.
fn replace_owned_in_array(array: &mut Array, added: &[String]) {
    let prefix_of = |v: &Value| {
        v.decor()
            .prefix()
            .and_then(|p| p.as_str())
            .unwrap_or("")
            .to_string()
    };
    let line_prefix = array
        .iter()
        .map(prefix_of)
        .find(|p| p.contains('\n'))
        .map(|p| format!("\n{}", p.rsplit('\n').next().unwrap_or("")));
    let Some(line_prefix) = line_prefix else {
        // A single-line array holds no comments: normal formatting loses nothing.
        array.retain(|v| v.as_str().is_none_or(|name| !is_owned(name)));
        for name in added {
            array.push(name.as_str());
        }
        array.fmt();
        return;
    };

    // Comment lines of dropped elements, waiting for the next element.
    let mut pending = String::new();
    let mut kept: Vec<Value> = Vec::new();
    for value in array.iter() {
        let prefix = prefix_of(value);
        if value.as_str().is_some_and(is_owned) {
            if prefix.contains('#') {
                pending.push_str(prefix.rsplit_once('\n').map_or("", |(c, _)| c));
            }
            continue;
        }
        let mut value = value.clone();
        if !pending.is_empty() {
            // The comment runs to the end of its line: an element that was on the line of
            // the dropped one gets a line of its own, or the comment would swallow it.
            let rest = if prefix.contains('\n') {
                prefix
            } else {
                line_prefix.clone()
            };
            value
                .decor_mut()
                .set_prefix(format!("{}{rest}", std::mem::take(&mut pending)));
        }
        kept.push(value);
    }
    for name in added {
        let mut value = Value::from(name.as_str());
        value
            .decor_mut()
            .set_prefix(format!("{}{line_prefix}", std::mem::take(&mut pending)));
        kept.push(value);
    }
    let trailing = array.trailing().as_str().unwrap_or("").to_string();
    array.clear();
    for value in kept {
        array.push_formatted(value);
    }
    // A line break after the comments of dropped names, or `]` would end up in one.
    array.set_trailing(if trailing.contains('\n') {
        format!("{pending}{trailing}")
    } else {
        format!("{pending}\n")
    });
    array.set_trailing_comma(!array.is_empty());
}

/// `locations.<name>.upstream` of a stored location.
pub fn location_upstream(toml: &str, name: &str) -> Result<Option<String>, RenderError> {
    entry_string(toml, "locations", name, "upstream")
}

/// `locations.<name>.plugins` of a stored location; empty when absent or unreadable.
pub fn location_plugins(toml: &str, name: &str) -> Vec<String> {
    entry_table(toml, "locations", name)
        .ok()
        .flatten()
        .and_then(|t| t.get("plugins").and_then(|v| v.as_array()).cloned())
        .map(|values| {
            values
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

/// The HTTPRoute a stored location was generated for, from its `remark`; `None` for a
/// location without a generated remark.
pub fn location_owner(toml: &str, name: &str) -> Option<RouteKey> {
    let remark = entry_string(toml, "locations", name, "remark").ok()??;
    let rest = remark
        .strip_prefix(REMARK_PREFIX)?
        .strip_prefix(" httproute ")?;
    let (namespace, name) = rest.split_once('/')?;
    if namespace.is_empty() || name.is_empty() || name.contains(char::is_whitespace) {
        return None;
    }
    Some(RouteKey::new(namespace, name))
}

/// The upstream a stored plugin names (`plugins.<name>.upstream`, as `traffic_splitting`
/// plugins do). Read for any plugin category, so an upstream a plugin needs is never
/// deleted.
pub fn plugin_upstream(toml: &str, name: &str) -> Result<Option<String>, RenderError> {
    entry_string(toml, "plugins", name, "upstream")
}

/// `upstreams.<name>` without its `addrs`, for telling an addrs-only update apart.
pub(crate) fn upstream_without_addrs(toml: &str, name: &str) -> Option<toml::Table> {
    let mut table = entry_table(toml, "upstreams", name).ok()??;
    table.remove("addrs");
    Some(table)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Deserialize;
    use std::collections::BTreeMap;
    use std::time::Duration;

    use crate::gateway::model::LocationOptions;

    fn s(v: &[&str]) -> Vec<String> {
        v.iter().map(|x| x.to_string()).collect()
    }

    fn owner() -> RouteKey {
        RouteKey::new("shop", "web")
    }

    // Mirrors of the Pingap structs, with their field names.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LocationConf {
        host: Option<String>,
        path: Option<String>,
        match_headers: Option<Vec<String>>,
        match_query: Option<Vec<String>>,
        upstream: Option<String>,
        weight: Option<u16>,
        rewrite: Option<String>,
        proxy_set_headers: Option<Vec<String>>,
        plugins: Option<Vec<String>>,
        max_retries: Option<u8>,
        #[serde(default, with = "crate::duration::serde::option")]
        max_retry_window: Option<Duration>,
        retry_status_codes: Option<String>,
        #[serde(default, with = "crate::duration::serde::option")]
        connection_timeout: Option<Duration>,
        #[serde(default, with = "crate::duration::serde::option")]
        read_timeout: Option<Duration>,
        #[serde(default, with = "crate::duration::serde::option")]
        write_timeout: Option<Duration>,
        remark: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CertificateConf {
        domains: Option<String>,
        is_default: Option<bool>,
        tls_cert: Option<String>,
        tls_key: Option<String>,
        tls_client_ca: Option<String>,
        tls_client_auth: Option<String>,
        remark: Option<String>,
    }

    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct UpstreamConf {
        addrs: Vec<String>,
        discovery: Option<String>,
        update_frequency: Option<String>,
        health_check: Option<String>,
        alpn: Option<String>,
        sni: Option<String>,
        verify_cert: Option<bool>,
        ca: Option<String>,
        client_cert: Option<String>,
        client_key: Option<String>,
        remark: Option<String>,
    }

    fn parse<T: for<'de> Deserialize<'de>>(toml: &str, category: &str) -> BTreeMap<String, T> {
        let mut doc: BTreeMap<String, BTreeMap<String, T>> = toml::from_str(toml).unwrap();
        assert_eq!(doc.len(), 1, "{toml}");
        doc.remove(category).unwrap()
    }

    fn location() -> LocationEntry {
        LocationEntry {
            owner: owner(),
            owner_kind: RouteKind::Http,
            server: "http".into(),
            host: Some("shop.example.com".into()),
            path: "~^/api(/|$)".into(),
            match_headers: s(&["x-env:canary"]),
            match_query: s(&["debug:1"]),
            upstream: Some("k8s-shop-api-80-1234abcd".into()),
            weight: 60000,
            rewrite: Some("^/api/(.*) /$1".into()),
            proxy_set_headers: s(&["host:api.internal"]),
            plugins: s(&["pingap:requestId", "auth"]),
            options: LocationOptions {
                max_retries: Some(3),
                max_retry_window: Some(15_000),
                retry_status_codes: vec![500, 503],
                connection_timeout: Some(500),
                read_timeout: Some(500),
                write_timeout: Some(500),
            },
        }
    }

    #[test]
    fn location_parses_as_pingap_location() {
        let out = render_location("k8s-shop-web-1", &location());
        let mut map: BTreeMap<String, LocationConf> = parse(&out, "locations");
        let conf = map.remove("k8s-shop-web-1").unwrap();
        assert_eq!(conf.host.as_deref(), Some("shop.example.com"));
        assert_eq!(conf.path.as_deref(), Some("~^/api(/|$)"));
        assert_eq!(conf.upstream.as_deref(), Some("k8s-shop-api-80-1234abcd"));
        assert_eq!(conf.weight, Some(60000));
        assert_eq!(conf.match_headers, Some(s(&["x-env:canary"])));
        assert_eq!(conf.match_query, Some(s(&["debug:1"])));
        assert_eq!(conf.rewrite.as_deref(), Some("^/api/(.*) /$1"));
        assert_eq!(conf.proxy_set_headers, Some(s(&["host:api.internal"])));
        assert_eq!(conf.plugins, Some(s(&["pingap:requestId", "auth"])));
        assert_eq!(conf.max_retries, Some(3));
        assert_eq!(conf.max_retry_window, Some(Duration::from_secs(15)));
        assert_eq!(conf.retry_status_codes.as_deref(), Some("500,503"));
        assert_eq!(conf.connection_timeout, Some(Duration::from_millis(500)));
        assert_eq!(conf.read_timeout, Some(Duration::from_millis(500)));
        assert_eq!(conf.write_timeout, Some(Duration::from_millis(500)));
        assert_eq!(
            conf.remark.as_deref(),
            Some("pingap-k8s httproute shop/web")
        );
        assert_eq!(location_owner(&out, "k8s-shop-web-1"), Some(owner()));
        assert_eq!(
            location_upstream(&out, "k8s-shop-web-1")
                .unwrap()
                .as_deref(),
            Some("k8s-shop-api-80-1234abcd")
        );
    }

    #[test]
    fn bare_location_leaves_out_host_path_upstream_and_options() {
        let entry = LocationEntry {
            owner: owner(),
            owner_kind: RouteKind::Http,
            server: "http".into(),
            host: None,
            path: String::new(),
            match_headers: vec![],
            match_query: vec![],
            upstream: None,
            weight: 0,
            rewrite: None,
            proxy_set_headers: vec![],
            plugins: vec![],
            options: LocationOptions::default(),
        };
        let out = render_location("k8s-shop-web-default", &entry);
        let conf = parse::<LocationConf>(&out, "locations")
            .remove("k8s-shop-web-default")
            .unwrap();
        assert_eq!(conf.host, None);
        assert_eq!(conf.path, None);
        assert_eq!(conf.upstream, None);
        assert_eq!(conf.match_headers, None);
        assert_eq!(conf.weight, Some(0));
        assert_eq!(conf.plugins, None);
        assert_eq!(conf.rewrite, None);
        assert_eq!(conf.max_retries, None);
        assert_eq!(conf.retry_status_codes, None);
        assert_eq!(conf.read_timeout, None);
    }

    #[test]
    fn longest_timeout_parses_as_a_pingap_duration() {
        let mut entry = location();
        let longest = crate::gateway::extended::LONGEST_TIMEOUT_MS;
        entry.options.read_timeout = Some(longest);
        let out = render_location("k8s-a", &entry);
        let conf = parse::<LocationConf>(&out, "locations")
            .remove("k8s-a")
            .unwrap();
        assert_eq!(conf.read_timeout, Some(Duration::from_millis(longest)));
    }

    #[test]
    fn certificate_parses_as_pingap_certificate() {
        let cert = CertificateEntry {
            secret: SecretKey {
                namespace: "shop".into(),
                name: "tls".into(),
            },
            domains: s(&["shop.example.com", "*.shop.example.com"]),
            is_default: false,
            tls_cert: "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----\n".into(),
            tls_key: format!(
                "-----BEGIN {k}-----\nBBB\n-----END {k}-----\n",
                k = "PRIVATE KEY"
            ),
            client_auth: None,
        };
        let out = render_certificate("k8s-shop-tls-1", &cert);
        let conf = parse::<CertificateConf>(&out, "certificates")
            .remove("k8s-shop-tls-1")
            .unwrap();
        assert_eq!(
            conf.domains.as_deref(),
            Some("shop.example.com,*.shop.example.com")
        );
        assert_eq!(conf.tls_cert.as_deref(), Some(cert.tls_cert.as_str()));
        assert_eq!(conf.tls_key.as_deref(), Some(cert.tls_key.as_str()));
        assert_eq!(conf.remark.as_deref(), Some("pingap-k8s secret shop/tls"));
        assert_eq!(conf.is_default, None);
        assert_eq!(conf.tls_client_ca, None);
        assert_eq!(conf.tls_client_auth, None);

        // A client certificate validation of its own.
        for (optional, mode) in [(false, "require"), (true, "optional")] {
            let ca = "-----BEGIN CERTIFICATE-----\nCCC\n-----END CERTIFICATE-----\n";
            let cert = CertificateEntry {
                client_auth: Some(ClientAuth {
                    ca: ca.into(),
                    optional,
                }),
                ..cert.clone()
            };
            let out = render_certificate("k8s-shop-tls-1", &cert);
            let conf = parse::<CertificateConf>(&out, "certificates")
                .remove("k8s-shop-tls-1")
                .unwrap();
            assert_eq!(conf.tls_client_ca.as_deref(), Some(ca));
            assert_eq!(conf.tls_client_auth.as_deref(), Some(mode));
        }
    }

    #[test]
    fn default_certificate_has_explicit_domains() {
        let cert = CertificateEntry {
            secret: SecretKey {
                namespace: "shop".into(),
                name: "tls".into(),
            },
            domains: Vec::new(),
            is_default: true,
            tls_cert: "-----BEGIN CERTIFICATE-----\nAAA\n-----END CERTIFICATE-----\n".into(),
            tls_key: format!(
                "-----BEGIN {k}-----\nBBB\n-----END {k}-----\n",
                k = "PRIVATE KEY"
            ),
            client_auth: None,
        };
        let out = render_certificate("k8s-shop-tls-1", &cert);
        let conf = parse::<CertificateConf>(&out, "certificates")
            .remove("k8s-shop-tls-1")
            .unwrap();
        // An empty string, not an absent key: Pingap serves it for no name of its own.
        assert_eq!(conf.domains.as_deref(), Some(""));
        assert_eq!(conf.is_default, Some(true));

        let cert = CertificateEntry {
            domains: s(&["*", "*.org"]),
            ..cert
        };
        let out = render_certificate("k8s-shop-tls-1", &cert);
        let conf = parse::<CertificateConf>(&out, "certificates")
            .remove("k8s-shop-tls-1")
            .unwrap();
        assert_eq!(conf.domains.as_deref(), Some("*,*.org"));
        assert_eq!(conf.is_default, Some(true));
    }

    fn external(addr: &str) -> ExternalUpstream {
        ExternalUpstream {
            service: ServiceKey {
                namespace: "shop".into(),
                name: "legacy".into(),
            },
            addr: addr.into(),
            health_check: None,
            h2c: false,
            tls: None,
            algo: None,
        }
    }

    #[test]
    fn external_upstream_with_algo() {
        let mut upstream = external("shop.example.com:443");
        upstream.algo = Some("sticky:s".into());
        let out = render_external_upstream("k8s-x", &upstream, "5s").unwrap();
        let value: toml::Table = toml::from_str(&out).unwrap();
        assert_eq!(
            value["upstreams"]["k8s-x"]["algo"].as_str(),
            Some("sticky:s")
        );
    }

    #[test]
    fn external_upstream_uses_dns_discovery() {
        let out =
            render_external_upstream("k8s-x", &external("db.example.com:5432"), "5s").unwrap();
        let conf = parse::<UpstreamConf>(&out, "upstreams")
            .remove("k8s-x")
            .unwrap();
        assert_eq!(conf.addrs, s(&["db.example.com:5432"]));
        assert_eq!(conf.discovery.as_deref(), Some("dns"));
        assert_eq!(conf.update_frequency.as_deref(), Some("5s"));
        assert_eq!(
            conf.remark.as_deref(),
            Some("pingap-k8s service shop/legacy")
        );
        assert_eq!(conf.health_check, None);

        let mut with_check = external("db.example.com:5432");
        with_check.health_check = Some("tcp://db?check_frequency=5s".into());
        let out = render_external_upstream("k8s-x", &with_check, "5s").unwrap();
        let conf = parse::<UpstreamConf>(&out, "upstreams")
            .remove("k8s-x")
            .unwrap();
        assert_eq!(
            conf.health_check.as_deref(),
            Some("tcp://db?check_frequency=5s")
        );
        assert_eq!(conf.alpn, None);

        let mut h2c = external("grpc.example.com:9000");
        h2c.h2c = true;
        let out = render_external_upstream("k8s-x", &h2c, "5s").unwrap();
        let conf = parse::<UpstreamConf>(&out, "upstreams")
            .remove("k8s-x")
            .unwrap();
        assert_eq!(conf.alpn.as_deref(), Some("H2"));
        // No `max_h2_streams`: Pingap's default (100 streams per connection) applies.
        let value: toml::Table = toml::from_str(&out).unwrap();
        assert!(
            !value["upstreams"]["k8s-x"]
                .as_table()
                .unwrap()
                .contains_key("max_h2_streams")
        );
    }

    #[test]
    fn grpc_location_remark_names_the_grpcroute() {
        let mut entry = location();
        entry.owner_kind = RouteKind::Grpc;
        entry.path = "=/pkg.Svc/Get".into();
        let out = render_location("k8s-shop-web-2", &entry);
        let conf = parse::<LocationConf>(&out, "locations")
            .remove("k8s-shop-web-2")
            .unwrap();
        assert_eq!(conf.path.as_deref(), Some("=/pkg.Svc/Get"));
        assert_eq!(
            conf.remark.as_deref(),
            Some("pingap-k8s grpcroute shop/web")
        );
        // Not taken for an HTTPRoute location.
        assert_eq!(location_owner(&out, "k8s-shop-web-2"), None);
    }

    #[test]
    fn external_upstream_with_tls() {
        let mut upstream = external("db.example.com:443");
        upstream.tls = Some(crate::types::UpstreamTls {
            sni: "db.example.com".into(),
            ca: Some("CA PEM".into()),
            client_cert: Some(("CERT PEM".into(), "KEY PEM".into())),
        });
        let out = render_external_upstream("k8s-x", &upstream, "5s").unwrap();
        let conf = parse::<UpstreamConf>(&out, "upstreams")
            .remove("k8s-x")
            .unwrap();
        assert_eq!(conf.sni.as_deref(), Some("db.example.com"));
        assert_eq!(conf.verify_cert, Some(true));
        assert_eq!(conf.ca.as_deref(), Some("CA PEM"));
        assert_eq!(conf.client_cert.as_deref(), Some("CERT PEM"));
        assert_eq!(conf.client_key.as_deref(), Some("KEY PEM"));

        let plain =
            render_external_upstream("k8s-x", &external("db.example.com:443"), "5s").unwrap();
        let conf = parse::<UpstreamConf>(&plain, "upstreams")
            .remove("k8s-x")
            .unwrap();
        assert_eq!((conf.sni, conf.verify_cert, conf.ca), (None, None, None));
    }

    #[test]
    fn external_ip_literal_is_static_and_filtered() {
        for addr in ["10.1.2.3:80", "[2001:db8::1]:443"] {
            let out = render_external_upstream("k8s-x", &external(addr), "5s").unwrap();
            let conf = parse::<UpstreamConf>(&out, "upstreams")
                .remove("k8s-x")
                .unwrap();
            assert_eq!(conf.addrs, s(&[addr]));
            assert_eq!(conf.discovery, None);
            assert_eq!(conf.update_frequency, None);
        }
        for addr in [
            "127.0.0.1:80",
            "169.254.169.254:80",
            "0.0.0.0:80",
            "[::1]:80",
            "[fe80::1]:80",
            "224.0.0.1:80",
            "[::ffff:127.0.0.1]:80",
            "db.example.com",
            "db.example.com:0",
            "db.example.com:http",
            ":80",
            "a b:80",
            "fd00::1:80",
        ] {
            assert!(
                render_external_upstream("k8s-x", &external(addr), "5s").is_err(),
                "{addr}"
            );
        }
    }

    #[test]
    fn same_entry_ignores_formatting() {
        let rendered = render_location("k8s-a", &location());
        let reformatted = format!(
            "# edited\nlocations.k8s-a = {{ weight = {}, upstream = \"k8s-shop-api-80-1234abcd\", \
             remark = 'pingap-k8s httproute shop/web', host = \"shop.example.com\", \
             path = '~^/api(/|$)', rewrite = '^/api/(.*) /$1', match_headers = ['x-env:canary'], \
             match_query = ['debug:1'], proxy_set_headers = ['host:api.internal'], \
             plugins = [\n \"pingap:requestId\",\n \"auth\",\n], max_retries = 3, \
             max_retry_window = '15000ms', retry_status_codes = '500,503', connection_timeout = \"500ms\", \
             read_timeout = \"500ms\", write_timeout = \"500ms\" }}\n",
            60000
        );
        assert!(same_entry(&reformatted, &rendered));
        let mut changed = location();
        changed.weight -= 1;
        assert!(!same_entry(&rendered, &render_location("k8s-a", &changed)));
        assert!(!same_entry("not toml [", &rendered));
    }

    const SERVER: &str = r#"# the public server
[servers.http]
addr = "0.0.0.0:80"
locations = [
    "static", # hand-made, first
    "k8s-shop-web-old",
    "admin",
]
global_certificates = true
"#;

    #[test]
    fn replace_keeps_comments_and_hand_made_order() {
        let out = replace_owned_locations(SERVER, "http", &s(&["k8s-b", "k8s-a"]))
            .unwrap()
            .unwrap();
        assert_eq!(
            out,
            SERVER.replace(
                "    \"k8s-shop-web-old\",\n    \"admin\",\n",
                "    \"admin\",\n    \"k8s-b\",\n    \"k8s-a\",\n"
            )
        );
        assert_eq!(
            server_locations(&out, "http").unwrap(),
            s(&["static", "admin", "k8s-b", "k8s-a"])
        );
        // Unchanged: None. Hand-made names are never added from desired_owned.
        assert_eq!(
            replace_owned_locations(&out, "http", &s(&["k8s-b", "k8s-a", "static"])).unwrap(),
            None
        );
        // Stripping all owned names.
        let out = replace_owned_locations(SERVER, "http", &[])
            .unwrap()
            .unwrap();
        assert_eq!(
            server_locations(&out, "http").unwrap(),
            s(&["static", "admin"])
        );
        assert!(out.contains("# hand-made, first"));
        assert!(out.starts_with("# the public server\n"));

        // A comment line in front of a dropped name moves to the next element.
        let doc =
            "[servers.http]\nlocations = [\n    # owned below\n    \"k8s-x\",\n    \"a\",\n]\n";
        let out = replace_owned_locations(doc, "http", &s(&["k8s-y"]))
            .unwrap()
            .unwrap();
        assert_eq!(
            out,
            "[servers.http]\nlocations = [\n    # owned below\n    \"a\",\n    \"k8s-y\",\n]\n"
        );
    }

    #[test]
    fn a_moved_comment_does_not_swallow_the_next_name() {
        // Found by fuzzing: the comment of a dropped name moved in front of a name on the
        // same line, where it ran over that name to the end of the line.
        for (doc, kept) in [
            (
                "[servers.http]\nlocations = [\"s6gb\",\n    # note\n    \"k8s-x\",\"a\"]\n",
                &["s6gb", "a"][..],
            ),
            (
                "[servers.http]\nlocations = [\n    \"m\", # note\n    \"k8s-x\",'''b''']\n",
                &["m", "b"][..],
            ),
            (
                "servers.http = {locations = [\"s\",\n    # note\n    \"k8s-x\",\"a\"] }\n",
                &["s", "a"][..],
            ),
            // The last name dropped: its comment goes in front of `]`.
            (
                "[servers.http]\nlocations = [\n    \"a\",\n    # note\n    \"k8s-x\" ]\n",
                &["a"][..],
            ),
            (
                "[servers.http]\nlocations = [\n    \"a\", # note\n    \"k8s-x\"]\n",
                &["a"][..],
            ),
        ] {
            for desired in [&[][..], &["k8s-y"][..]] {
                let out = replace_owned_locations(doc, "http", &s(desired))
                    .unwrap()
                    .unwrap();
                let mut want = s(kept);
                want.extend(s(desired));
                assert_eq!(server_locations(&out, "http").unwrap(), want, "{out}");
                assert!(out.contains("# note"), "{out}");
                assert_eq!(
                    replace_owned_locations(&out, "http", &s(desired)).unwrap(),
                    None,
                    "{out}"
                );
            }
        }
    }

    #[test]
    fn replace_single_line_and_missing_key() {
        let doc = "[servers.http]\naddr = \"0.0.0.0:80\"\nlocations = [\"k8s-old\", \"a\"]\n";
        let out = replace_owned_locations(doc, "http", &s(&["k8s-new"]))
            .unwrap()
            .unwrap();
        assert_eq!(
            out,
            "[servers.http]\naddr = \"0.0.0.0:80\"\nlocations = [\"a\", \"k8s-new\"]\n"
        );

        let doc = "[servers.http]\naddr = \"0.0.0.0:80\" # keep\n";
        assert_eq!(replace_owned_locations(doc, "http", &[]).unwrap(), None);
        let out = replace_owned_locations(doc, "http", &s(&["k8s-a"]))
            .unwrap()
            .unwrap();
        assert_eq!(server_locations(&out, "http").unwrap(), s(&["k8s-a"]));
        assert!(out.contains("# keep"));
    }

    #[test]
    fn replace_errors() {
        assert!(matches!(
            replace_owned_locations("[servers.other]\n", "http", &[]),
            Err(RenderError::MissingTable { .. })
        ));
        assert!(matches!(
            replace_owned_locations("[servers.http]\nlocations = \"a\"\n", "http", &[]),
            Err(RenderError::InvalidLocations(_))
        ));
        assert!(matches!(
            replace_owned_locations("[servers.http\n", "http", &[]),
            Err(RenderError::Toml(_))
        ));
    }

    #[test]
    fn owner_and_plugin_reads() {
        let hand = "[locations.x]\nupstream = \"u\"\nremark = \"made by hand\"\n";
        assert_eq!(location_owner(hand, "x"), None);
        assert_eq!(location_owner("[locations.x]\n", "x"), None);
        assert_eq!(location_owner("not toml [", "x"), None);
        assert_eq!(
            location_owner(
                "[locations.x]\nremark = \"pingap-k8s httproute a/b\"\n",
                "x"
            ),
            Some(RouteKey::new("a", "b"))
        );
        let plugin = "[plugins.split]\ncategory = \"traffic_splitting\"\nupstream = \"k8s-canary\"\nweight = 10\n";
        assert_eq!(
            plugin_upstream(plugin, "split").unwrap().as_deref(),
            Some("k8s-canary")
        );
        assert_eq!(
            plugin_upstream("[plugins.p]\ncategory = \"stats\"\n", "p").unwrap(),
            None
        );
        assert!(plugin_upstream("x = [", "p").is_err());
    }

    #[test]
    fn plugin_parses_with_category_and_remark() {
        let mut fields = toml::Table::new();
        fields.insert("status".into(), toml::Value::Integer(500));
        fields.insert("percentage".into(), toml::Value::Integer(50));
        let plugin = PluginEntry {
            category: "mock".into(),
            fields,
        };
        let out = render_plugin("k8s-mock-1", &plugin);
        let doc: toml::Table = toml::from_str(&out).unwrap();
        let entry = doc["plugins"]["k8s-mock-1"].as_table().unwrap();
        assert_eq!(entry["category"].as_str(), Some("mock"));
        assert_eq!(entry["status"].as_integer(), Some(500));
        assert_eq!(entry["percentage"].as_integer(), Some(50));
        assert_eq!(entry["remark"].as_str(), Some("pingap-k8s plugin"));
        assert!(same_entry(&out, &render_plugin("k8s-mock-1", &plugin)));
    }

    /// The fields of Pingap's `cors` plugin, with the types it reads them as.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CorsConf {
        category: String,
        allow_origins: Vec<String>,
        allow_methods: String,
        allow_headers: Option<String>,
        expose_headers: Option<String>,
        allow_credentials: Option<bool>,
        #[serde(with = "crate::duration::serde")]
        max_age: Duration,
        remark: String,
    }

    /// The fields of Pingap's `mirror` plugin, with the types it reads them as.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct MirrorConf {
        category: String,
        target: String,
        percentage: Option<u8>,
        methods: Vec<String>,
        max_body_size: String,
        remark: String,
    }

    #[test]
    fn cors_and_mirror_plugins_parse_as_pingap_plugins() {
        use crate::gateway::api::httproutes::HttpRouteRulesFiltersCors;
        use crate::gateway::extended::{cors_plugin, mirror_plugin};

        let cors: HttpRouteRulesFiltersCors = serde_json::from_value(serde_json::json!({
            "allowOrigins": ["https://*.bar.com"], "allowMethods": ["GET"],
            "allowHeaders": ["x-a"], "exposeHeaders": ["x-b"], "allowCredentials": true,
            "maxAge": 3600,
        }))
        .unwrap();
        let (name, plugin) = cors_plugin(&cors).unwrap().unwrap().plugin;
        let out = render_plugin(&name, &plugin);
        let conf = parse::<CorsConf>(&out, "plugins").remove(&name).unwrap();
        assert_eq!(conf.category, "cors");
        assert_eq!(conf.max_age, Duration::from_secs(3600));
        assert_eq!(conf.allow_methods, "GET");
        assert_eq!(conf.allow_headers.as_deref(), Some("x-a"));
        assert_eq!(conf.expose_headers.as_deref(), Some("x-b"));
        assert_eq!(conf.allow_credentials, Some(true));
        assert_eq!(conf.remark, "pingap-k8s plugin");
        // Pingap compiles a `~` entry as an anchored pattern.
        for origin in &conf.allow_origins {
            let pattern = origin.strip_prefix('~').unwrap();
            regex::Regex::new(&format!("^(?:{pattern})$")).unwrap();
        }

        let (name, plugin) = mirror_plugin("http://v2.ns.svc.cluster.local:8080", 20);
        let out = render_plugin(&name, &plugin);
        let conf = parse::<MirrorConf>(&out, "plugins").remove(&name).unwrap();
        assert_eq!(conf.category, "mirror");
        assert_eq!(conf.percentage, Some(20));
        assert_eq!(conf.max_body_size, "1MiB");
        assert!(conf.methods.contains(&"POST".to_string()));
        assert_eq!(conf.remark, "pingap-k8s plugin");
        // Pingap parses the target as a URL without a query.
        let url = url::Url::parse(&conf.target).unwrap();
        assert_eq!(url.scheme(), "http");
        assert_eq!(url.host_str(), Some("v2.ns.svc.cluster.local"));
        assert_eq!(url.port(), Some(8080));
        assert_eq!(url.query(), None);
    }

    #[test]
    fn server_info_reads_ports_and_tls() {
        assert_eq!(
            server_info(SERVER, "http"),
            Some(ServerInfo {
                name: "http".into(),
                ports: BTreeSet::from([80]),
                tls: true,
                h2: false,
                live: true,
                client_auth: StoredClientAuth::None,
            })
        );
        let doc = "[servers.web]\naddr = \"0.0.0.0:8080,[::]:8080, 127.0.0.1:9000\"\n";
        assert_eq!(
            server_info(doc, "web").map(|s| (s.ports, s.tls)),
            Some((BTreeSet::from([8080, 9000]), false))
        );
        assert_eq!(
            server_info(
                "[servers.web]\naddr = \"0.0.0.0:80\"\nenabled_h2 = true\n",
                "web"
            )
            .map(|s| (s.tls, s.h2)),
            Some((false, true))
        );
        assert_eq!(server_info("[servers.web]\n", "web"), None);
        assert_eq!(server_info("[servers.web]\naddr = \"x\"\n", "web"), None);
        assert_eq!(server_info("[servers.web\n", "web"), None);
    }

    #[test]
    fn upstream_without_addrs_drops_only_addrs() {
        let a = "[upstreams.u]\naddrs = [\"1.1.1.1:1\"]\nhealth_check = \"tcp://x\"\n";
        let b = "[upstreams.u]\naddrs = [\"2.2.2.2:2\"]\nhealth_check = \"tcp://x\"\n";
        let c = "[upstreams.u]\naddrs = [\"2.2.2.2:2\"]\nhealth_check = \"tcp://y\"\n";
        assert_eq!(
            upstream_without_addrs(a, "u"),
            upstream_without_addrs(b, "u")
        );
        assert_ne!(
            upstream_without_addrs(a, "u"),
            upstream_without_addrs(c, "u")
        );
    }

    // Mirror of Pingap's `StreamConf` (0.17), with the fields the provider writes.
    #[derive(Debug, Deserialize)]
    #[serde(deny_unknown_fields)]
    struct StreamConf {
        addr: String,
        upstream: Option<String>,
        sni_routes: Option<BTreeMap<String, String>>,
        global_certificates: Option<bool>,
        remark: Option<String>,
    }

    fn stream_conf(toml: &str, name: &str) -> StreamConf {
        let mut doc: BTreeMap<String, BTreeMap<String, StreamConf>> = toml::from_str(toml).unwrap();
        doc.get_mut("streams").unwrap().remove(name).unwrap()
    }

    fn targets(sni: &[(&str, &str)], upstream: Option<&str>, tcp: bool) -> StreamTargets {
        StreamTargets {
            sni_routes: sni
                .iter()
                .map(|(h, u)| (h.to_string(), u.to_string()))
                .collect(),
            upstream: upstream.map(str::to_string),
            tcp,
        }
    }

    #[test]
    fn generated_stream_renders_pingap_fields() {
        let stream = GeneratedStream {
            port: 9443,
            terminate: true,
            tcp: false,
            listen: "[::]".into(),
        };
        let written = Timestamp::from_second(1_700_000_000).unwrap();
        let toml = render_stream(
            "k8s-tls-9443",
            &stream,
            &targets(
                &[("*.example.com", "k8s-a"), ("b.example.com", "k8s-b")],
                None,
                false,
            ),
            written,
        );
        let conf = stream_conf(&toml, "k8s-tls-9443");
        assert_eq!(conf.addr, "[::]:9443");
        assert_eq!(conf.global_certificates, Some(true));
        assert_eq!(conf.upstream, None);
        let routes = conf.sni_routes.unwrap();
        assert_eq!(routes["*.example.com"], "k8s-a");
        assert_eq!(routes["b.example.com"], "k8s-b");
        assert_eq!(stream_written_at(&toml, "k8s-tls-9443"), Some(written));
        assert!(conf.remark.unwrap().contains("port 9443"));
        assert!(same_stream_settings(&toml, "k8s-tls-9443", &stream));
        let passthrough = GeneratedStream {
            terminate: false,
            ..stream.clone()
        };
        assert!(!same_stream_settings(&toml, "k8s-tls-9443", &passthrough));

        // Without a route: the reject upstream, which Pingap needs as a target.
        let empty = render_stream(
            "k8s-tcp-5432",
            &GeneratedStream {
                port: 5432,
                terminate: false,
                tcp: true,
                listen: "0.0.0.0".into(),
            },
            &targets(&[], None, true),
            written,
        );
        let conf = stream_conf(&empty, "k8s-tcp-5432");
        assert_eq!(conf.upstream.as_deref(), Some(REJECT_UPSTREAM));
        assert_eq!(conf.sni_routes, None);
        assert_eq!(conf.global_certificates, None);
    }

    #[test]
    fn stream_info_reads_ports_and_termination() {
        let toml = "[streams.s]\naddr = \"0.0.0.0:443,[::]:443,unix:/tmp/s.sock\"\n\
                    global_certificates = true\nupstream = \"u\"\n";
        let info = stream_info(toml, "s").unwrap();
        assert_eq!(info.ports, BTreeSet::from([443]));
        assert!(info.terminate && info.live);
        assert_eq!(
            stream_info("[streams.s]\naddr = \"unix:/tmp/s.sock\"\n", "s"),
            None
        );
    }

    #[test]
    fn stream_targets_keep_hand_made_entries() {
        let hand = BTreeMap::from([
            ("hand.example.com".to_string(), "manual".to_string()),
            ("old.example.com".to_string(), "k8s-old".to_string()),
        ]);
        // TLS targets: owned entries replaced, hand-made kept and winning; a hand-made
        // upstream stays as the fallback.
        let (upstream, routes) = stream_targets_after(
            Some("manual"),
            &hand,
            &targets(
                &[("a.example.com", "k8s-a"), ("hand.example.com", "k8s-a")],
                None,
                false,
            ),
        );
        assert_eq!(upstream.as_deref(), Some("manual"));
        assert_eq!(
            routes,
            BTreeMap::from([
                ("a.example.com".to_string(), "k8s-a".to_string()),
                ("hand.example.com".to_string(), "manual".to_string()),
            ])
        );
        // A TCPRoute replaces the upstream; without one an owned upstream goes.
        let tcp = targets(&[], Some("k8s-db"), true);
        assert_eq!(
            stream_targets_after(Some("manual"), &BTreeMap::new(), &tcp).0,
            Some("k8s-db".into())
        );
        assert_eq!(
            stream_targets_after(Some("k8s-db"), &hand, &targets(&[], None, true)).0,
            None
        );
        assert_eq!(
            stream_targets_after(Some("k8s-db"), &BTreeMap::new(), &StreamTargets::default()).0,
            Some(REJECT_UPSTREAM.into())
        );
        // Without a TCP listener, a TCPRoute upstream is not set.
        assert_eq!(
            stream_targets_after(None, &hand, &targets(&[], Some("k8s-db"), false)).0,
            None
        );
    }

    #[test]
    fn replace_owned_stream_targets_edits_in_place() {
        let toml = "# hand-made\n[streams.tls]\naddr = \"0.0.0.0:8443\" # port\n\
                    sni_routes = { \"hand.example.com\" = \"manual\", \"x.example.com\" = \"k8s-x\" }\n";
        let updated = replace_owned_stream_targets(
            toml,
            "tls",
            &targets(&[("a.example.com", "k8s-a")], None, false),
        )
        .unwrap()
        .unwrap();
        assert!(updated.starts_with("# hand-made\n"), "{updated}");
        assert!(updated.contains("# port"), "{updated}");
        let conf = stream_conf(&updated, "tls");
        assert_eq!(
            conf.sni_routes.unwrap(),
            BTreeMap::from([
                ("a.example.com".to_string(), "k8s-a".to_string()),
                ("hand.example.com".to_string(), "manual".to_string()),
            ])
        );
        assert_eq!(conf.upstream, None);
        // Applied again: nothing to change.
        assert_eq!(
            replace_owned_stream_targets(
                &updated,
                "tls",
                &targets(&[("a.example.com", "k8s-a")], None, false)
            )
            .unwrap(),
            None
        );
        // Everything owned gone, nothing hand-made left in sni_routes: the hand-made
        // entry stays, so no reject upstream.
        let cleared = replace_owned_stream_targets(&updated, "tls", &StreamTargets::default())
            .unwrap()
            .unwrap();
        let conf = stream_conf(&cleared, "tls");
        assert_eq!(conf.sni_routes.unwrap().len(), 1);
        assert_eq!(conf.upstream, None);

        // A stream with only owned targets gets the reject upstream.
        let owned = "[streams.db]\naddr = \"0.0.0.0:5432\"\nupstream = \"k8s-db\"\n";
        let cleared = replace_owned_stream_targets(owned, "db", &StreamTargets::default())
            .unwrap()
            .unwrap();
        assert_eq!(
            stream_conf(&cleared, "db").upstream.as_deref(),
            Some(REJECT_UPSTREAM)
        );
        assert!(matches!(
            replace_owned_stream_targets(owned, "missing", &StreamTargets::default()),
            Err(RenderError::MissingTable { .. })
        ));
        assert!(matches!(
            replace_owned_stream_targets(
                "[streams.db]\naddr = \"0.0.0.0:1\"\nupstream = 1\n",
                "db",
                &StreamTargets::default()
            ),
            Err(RenderError::InvalidStreamTargets(_))
        ));
    }

    #[test]
    fn reject_upstream_is_a_closed_loopback_port() {
        let toml = render_reject_upstream();
        let doc: toml::Table = toml::from_str(&toml).unwrap();
        let entry = doc["upstreams"][REJECT_UPSTREAM].as_table().unwrap();
        assert_eq!(
            entry["addrs"].as_array().unwrap()[0].as_str(),
            Some("127.0.0.1:1")
        );
    }

    fn mtls_server(optional: bool) -> GeneratedServer {
        GeneratedServer {
            port: 8443,
            tls: true,
            listen: "[::]".into(),
            client_auth: Some(ClientAuth {
                ca: crate::gateway::tls::tests::cert_pem().to_string(),
                optional,
            }),
        }
    }

    #[test]
    fn generated_server_with_client_auth() {
        let written: Timestamp = "2026-12-05T10:00:00Z".parse().unwrap();
        let rendered = render_server("k8s-https-8443", &mtls_server(false), &[], written);
        let info = server_info(&rendered, "k8s-https-8443").unwrap();
        assert_eq!(
            info.client_auth,
            StoredClientAuth::Owned {
                auth: mtls_server(false).client_auth.unwrap(),
                live: true,
            }
        );
        assert_eq!(
            client_auth_written_at(&rendered, "k8s-https-8443"),
            Some(written)
        );
        assert!(
            rendered.contains("tls_client_auth = \"require\""),
            "{rendered}"
        );
        // The time in the CA does not count; the mode and the CA do.
        assert!(same_server_settings(
            &rendered,
            "k8s-https-8443",
            &mtls_server(false)
        ));
        assert!(!same_server_settings(
            &rendered,
            "k8s-https-8443",
            &mtls_server(true)
        ));
        let mut plain = mtls_server(false);
        plain.client_auth = None;
        assert!(!same_server_settings(&rendered, "k8s-https-8443", &plain));
        let optional = render_server("k8s-https-8443", &mtls_server(true), &[], written);
        assert!(
            optional.contains("tls_client_auth = \"optional\""),
            "{optional}"
        );
    }

    #[test]
    fn client_ca_set_by_hand_is_by_hand() {
        let doc = "[servers.web]\naddr = \"0.0.0.0:443\"\nglobal_certificates = true\n\
                   tls_client_ca = \"/etc/ca.pem\"\n";
        assert_eq!(
            server_info(doc, "web").unwrap().client_auth,
            StoredClientAuth::ByHand
        );
        let auth = mtls_server(false).client_auth.unwrap();
        assert_eq!(
            replace_owned_client_auth(doc, "web", Some(&auth), Timestamp::UNIX_EPOCH).unwrap(),
            None
        );
        assert_eq!(
            replace_owned_client_auth(doc, "web", None, Timestamp::UNIX_EPOCH).unwrap(),
            None
        );
        let none = "[servers.web]\naddr = \"0.0.0.0:443\"\n";
        assert_eq!(
            server_info(none, "web").unwrap().client_auth,
            StoredClientAuth::None
        );
    }
}
