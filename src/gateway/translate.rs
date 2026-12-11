//! Gateways, ListenerSets, HTTPRoutes and GRPCRoutes into the Pingap entries they want
//! and the statuses they get (pure, no I/O).
//!
//! **GRPCRoutes** are converted to HTTPRoutes first ([`grpc`]: a method match is a path
//! match on `/<service>/<method>`) and translated like them, ordered together by age.
//! Their backends become HTTP/2 upstreams (`alpn = "H2"`: h2c, or ALPN h2 with a
//! BackendTLSPolicy; with their own names, so a Service used by both kinds gets two
//! entries). Their invalid backends get 503 (`UNAVAILABLE` for gRPC clients) where
//! HTTPRoutes get 500. A listener takes GRPCRoutes when every Pingap server it is
//! programmed on sets `enabled_h2` (HTTP/2 by ALPN on TLS, h2c with prior knowledge on
//! plain text); otherwise GRPCRoute is left out of its `supportedKinds` (and is an
//! invalid route kind when listed in `allowedRoutes.kinds`).
//! An HTTPRoute and a GRPCRoute attached to the same listener with intersecting
//! hostnames are never mixed: the older one is accepted there, the newer one gets
//! `Accepted: False` (`NotAllowedByListeners`), as `GRPCRouteSpec.hostnames` allows.
//! HTTPRoute backends whose Service port has the `appProtocol` `kubernetes.io/h2c` (or
//! `grpc`) also get an h2c upstream.
//!
//! **Servers.** Pingap servers cannot be created without a restart, so a listener is
//! programmed on the stored servers of its Gateway's server group whose ports contain
//! the listener port (mapped by the group's `ports`) and whose TLS mode matches its
//! protocol (HTTPS on `global_certificates` servers, HTTP on the others). Each
//! configured group goes to one Gateway (see [`assign_groups`]), whose status addresses
//! are the group's; the other Gateways share the shared group (`servers` of the options,
//! every stored server in no group when empty). Gateways sharing servers are merged
//! onto them, so listeners of different Gateways with the same port and hostname are
//! all programmed and their routes served side by side (precedence across them as
//! across routes of one Gateway). Inside one Gateway, listeners that are not distinct
//! are all conflicted. HTTPS listeners of different Gateways with the same hostname and
//! different certificates leave the choice of the certificate to Pingap.
//!
//! **Client certificate validation.** `spec.tls.frontend` of a Gateway (the `perPort`
//! entry of a listener's port, else `default`) applies to its HTTPS listeners and those
//! of its ListenerSets: the PEM bundles of the `ca.crt` of every valid ConfigMap
//! reference become the `tls_client_ca` of the Pingap servers the listener is programmed
//! on, `AllowValidOnly` `tls_client_auth = "require"` and `AllowInsecureFallback`
//! `"optional"` (a client without a certificate is let in; Pingap still refuses one
//! whose certificate does not verify). The setting is per server, so the HTTPS listeners
//! on one server must all ask for the same validation (or none): the first listener in
//! Gateway order (oldest Gateway first, its own listeners before its ListenerSets) sets
//! it, a listener that asks for another one is not accepted
//! ([`REASON_CLIENT_VALIDATION_CONFLICT`]), nor one that asks for validation on a server
//! whose `tls_client_ca` was set by hand. With `client_auth_per_certificate`, a listener
//! that does not get its validation on a server sets it on the certificates of its
//! hostname instead (Pingap's `[certificates.*]` `tls_client_ca` and `tls_client_auth`,
//! applied by SNI on every port), when no listener with another validation has an
//! overlapping hostname ([`can_set_on_certificates`]); one that gets it sets it on its
//! certificates as well. Pingap 0.17.0 applies a server's TLS settings when it starts:
//! until every Ready Pingap pod started after the provider wrote them, the HTTPS
//! listeners on that server are `Programmed: False` (`Pending`), unless
//! `client_auth_hot_reload`.
//!
//! **ListenerSets.** A ListenerSet whose parent Gateway allows it (`allowedListeners`,
//! none by default) adds its listeners to that Gateway's servers: the Gateway's own
//! listeners first, then the ListenerSets oldest first; a listener that is not distinct
//! from an earlier one in use is conflicted (the earlier one keeps working). Routes
//! attach to a ListenerSet's listeners only through a ListenerSet parentRef, and to a
//! Gateway's own listeners only through a Gateway parentRef. A ListenerSet is accepted
//! when at least one of its listeners is valid (accepted, not conflicted, references
//! resolved); its ReferenceGrants are its own (`from` kind ListenerSet), and
//! `allowedRoutes` namespace `Same` is the ListenerSet's namespace.
//!
//! **Locations.** Every (server, host, route match) becomes one location with one host.
//! Gateway API matching maps onto Pingap's matchers:
//!
//! - `PathPrefix /` -> no path; `PathPrefix /foo` and `/foo/` -> `~^/foo(/|$)` (Pingap's
//!   plain prefix is not segment aware); `Exact /a` -> `=/a`; `RegularExpression re` ->
//!   `~^(?:re)$` (the `regex` crate dialect, anchored here).
//! - Exact header and query matches -> `match_headers` / `match_query`. Regular
//!   expression header and query matches and method matches are not supported.
//!
//! Pingap tries the locations of a server by weight, highest first, and the first full
//! match is final. Every generated location gets an explicit weight from the Gateway
//! API precedence: hostname (longer exact host, then longer host, so exact > longer
//! wildcard > shorter wildcard > any host), then Exact path > longer prefix > regular
//! expression (longer first), then more header matches, then more query matches, then
//! the older route, then `namespace/name`, then rule and match order. The locations of
//! one server get [`WEIGHT_TOP`], `WEIGHT_TOP - 1`, ... in that order, never below
//! [`WEIGHT_FLOOR`]. Pingap's own weights of hand-made locations stay far below (at most
//! 1216 without regular expression hosts), so generated locations are always tried
//! first.
//!
//! **Invalid rules.** A rule that uses something not supported (a filter, a match type,
//! a value Pingap cannot express) is dropped and the route gets `PartiallyInvalid` with
//! a message starting with "Dropped Rule"; when every rule is dropped the route is not
//! accepted (`UnsupportedValue`). Invalid backends get a 500 for their share of the
//! traffic: a location without upstream and a `mock` plugin with status 500 when all
//! of them are invalid, or a `mock` plugin with `percentage` = the invalid share in
//! front of the valid ones (requests it does not pick go on to the upstream).
//!
//! **Filters.** RequestHeaderModifier and ResponseHeaderModifier -> the
//! `request_headers` / `response_headers` plugins (a Host header set or added goes to
//! the location's `proxy_set_headers`, as the plugin refuses Host); RequestRedirect ->
//! the `redirect` plugin; URLRewrite -> the location's `rewrite` and a Host in
//! `proxy_set_headers`; CORS -> the `cors` plugin (and, for a `*` that has to echo the
//! request with `allowCredentials`, location variants, see [`cors_locations`]);
//! RequestMirror -> one `mirror` plugin each. Those two and a rule's `retry` and `timeouts` are in [`extended`] (a route
//! with `retry.backoff` is not accepted). Filters on backendRefs (RequestHeaderModifier,
//! ResponseHeaderModifier and URLRewrite) are supported when every backendRef of the rule with
//! a weight above zero has the same ones; they run after the filters of the rule, for
//! the requests forwarded to a backend (see [`backend_filters`]). Header values that start with `$` or `:` are
//! refused, because Pingap replaces them with variables (`$NAME` with environment variables of the Pingap
//! process). A redirect keeps the query, except one that needs a whole URL as target
//! (from HTTPS to HTTP, or to a port other than the one Pingap would pick for the
//! target host), where Pingap leaves the query out. A whole URL to the host of the
//! request on an HTTPS listener takes the request authority as the client sent it, so
//! on a listener port other than 443 it may carry that port.
//!
//! **Backend TLS.** A BackendTLSPolicy that applies to a backend Service port (see
//! [`super::backendtls`]) makes its upstream a TLS one (`sni`, `verify_cert`, `ca`): the
//! TLS variant of the upstream name ([`names::tls_upstream_name`]), never shared with
//! the plain upstream of the same port. Service `appProtocol` `https`, `wss` and
//! `kubernetes.io/wss` are accepted when a policy applies, `UnsupportedProtocol`
//! otherwise. The backends of a rule share one upstream, so they share its TLS
//! settings: backends whose settings differ from those of the largest weight are
//! invalid (`UnsupportedProtocol`). A backend whose policy is not accepted gets a 500
//! without a route condition (the policy status says why). The Gateway's
//! `spec.tls.backend.clientCertificateRef` (a `kubernetes.io/tls` Secret, cross-namespace
//! with a ReferenceGrant) is presented to TLS backends (`client_cert`, `client_key`):
//! upstreams of routes of that Gateway get their own variant. When one location (same
//! server, host and match) is reached through Gateways with different client
//! certificates, the Gateway of the first such parentRef of the route applies.
//!
//! **Listener isolation.** A request goes to the listener of a Gateway and port with
//! the most specific hostname that matches it, and only that listener's routes serve it.
//! A location of a less specific listener whose host a more specific listener of the
//! same Gateway and port fully takes (`abc.example.com` of a listener without hostname,
//! next to an `abc.example.com` listener) is left out; for every more specific listener
//! hostname inside its host, the location gets a 404 copy (a `mock` plugin) on that
//! hostname, tried after the locations of that hostname. Gateways that share a server
//! are not isolated from each other.

use std::collections::{BTreeMap, BTreeSet};
use std::net::{IpAddr, Ipv6Addr};
use std::sync::Arc;

use k8s_openapi::api::core::v1::{Service, ServicePort};
use k8s_openapi::apimachinery::pkg::apis::meta::v1::{Condition, Time};
use k8s_openapi::jiff::Timestamp;
use regex::Regex;

use crate::config::UpstreamConfig;
use crate::types::{PortRef, ServiceKey, ServiceRef, UpstreamTarget, UpstreamTls};

use super::api::gatewayclasses::{
    GatewayClass, GatewayClassStatus, GatewayClassStatusSupportedFeatures,
};
use super::api::gateways::{
    Gateway, GatewayAllowedListenersNamespacesFrom, GatewayListeners,
    GatewayListenersAllowedRoutesNamespacesFrom, GatewayListenersTlsMode, GatewayStatus,
    GatewayStatusAddresses, GatewayStatusListeners, GatewayStatusListenersSupportedKinds,
    GatewayTlsBackendClientCertificateRef, GatewayTlsFrontendDefaultValidationMode,
    GatewayTlsFrontendPerPortTlsValidationMode,
};
use super::api::httproutes::{
    HttpRoute, HttpRouteParentRefs, HttpRouteRules, HttpRouteRulesFilters,
    HttpRouteRulesFiltersRequestRedirectPathType, HttpRouteRulesFiltersRequestRedirectScheme,
    HttpRouteRulesFiltersType, HttpRouteRulesFiltersUrlRewritePathType,
    HttpRouteRulesMatchesHeadersType, HttpRouteRulesMatchesPathType,
    HttpRouteRulesMatchesQueryParamsType, HttpRouteStatus, HttpRouteStatusParents,
    HttpRouteStatusParentsParentRef,
};
use super::api::listenersets::{
    ListenerSet, ListenerSetListeners, ListenerSetStatus, ListenerSetStatusListeners,
    ListenerSetStatusListenersSupportedKinds,
};
use super::api::referencegrants::ReferenceGrant;
use super::backendtls::{
    BackendTlsPolicies, CA_CERT_KEY, KIND_CONFIG_MAP, PortTls, Target, referenced_config_maps,
};
use super::extended;
use super::grpc;
use super::l4;
use super::model::{
    BackendKind, CertificateEntry, ClientAuth, ConfigMapKey, Desired, ExternalUpstream,
    GATEWAY_GROUP, GatewayKey, GeneratedServer, GeneratedStream, ListenerSetKey, LocationEntry,
    LocationOptions, ObjectKey, PluginEntry, Referenced, RouteKey, RouteKind, SecretKey,
    ServerGeneration, ServerInfo, StoredClientAuth, StreamInfo, TranslateInput, TranslateOptions,
    is_owned,
};
use super::names;
use super::tls;

/// Weight of the first generated location of a server.
pub const WEIGHT_TOP: u16 = 65000;
/// No generated location gets less (more than 62952 locations on one server share it).
pub const WEIGHT_FLOOR: u16 = 2048;

pub const KIND_GATEWAY: &str = "Gateway";
pub const KIND_LISTENER_SET: &str = "ListenerSet";
pub const KIND_HTTP_ROUTE: &str = "HTTPRoute";
pub const KIND_GRPC_ROUTE: &str = "GRPCRoute";
pub const KIND_TLS_ROUTE: &str = "TLSRoute";
pub const KIND_TCP_ROUTE: &str = "TCPRoute";
pub const KIND_SERVICE: &str = "Service";
pub const KIND_SECRET: &str = "Secret";

/// `Accepted: False` reason of an HTTPS listener whose client certificate validation
/// differs from the one already set on a Pingap server it shares.
pub const REASON_CLIENT_VALIDATION_CONFLICT: &str = "ClientCertificateValidationConflict";

/// The features of the Gateway API conformance suite this provider implements, sorted
/// as `status.supportedFeatures` must be.
pub const SUPPORTED_FEATURES: [&str; 35] = [
    "BackendTLSPolicy",
    "GRPCRoute",
    "GRPCRouteNamedRouteRule",
    "GRPCRouteRequestHeaderModifier",
    "Gateway",
    "GatewayBackendClientCertificate",
    "GatewayHTTPListenerIsolation",
    "GatewayHTTPSListenerDetectMisdirectedRequests",
    "GatewayPort8080",
    "GatewayStaticAddresses",
    "HTTPRoute",
    "HTTPRoute303RedirectStatusCode",
    "HTTPRoute307RedirectStatusCode",
    "HTTPRoute308RedirectStatusCode",
    "HTTPRouteBackendProtocolH2C",
    "HTTPRouteBackendProtocolWebSocket",
    "HTTPRouteBackendTimeout",
    "HTTPRouteBackendURLRewrite",
    "HTTPRouteCORS",
    "HTTPRouteHostRewrite",
    "HTTPRouteNamedRouteRule",
    "HTTPRouteParentRefPort",
    "HTTPRoutePathRedirect",
    "HTTPRoutePathRewrite",
    "HTTPRoutePortRedirect",
    "HTTPRouteQueryParamMatching",
    "HTTPRouteRequestMirror",
    "HTTPRouteRequestMultipleMirrors",
    "HTTPRouteRequestPercentageMirror",
    "HTTPRouteRequestTimeout",
    "HTTPRouteResponseHeaderModification",
    "HTTPRouteRetryConnectionError",
    "HTTPRouteSchemeRedirect",
    "ListenerSet",
    "ReferenceGrant",
];

/// The features added by `l4_routes` (TLS and TCP listeners on Pingap streams).
pub const L4_FEATURES: [&str; 3] = ["TCPRoute", "TLSRoute", "TLSRouteModeTerminate"];

/// Service `appProtocol` values the generated (HTTP/1.1, plain text) upstreams can
/// speak; anything else is `UnsupportedProtocol`.
pub(super) const APP_PROTOCOLS: [&str; 4] =
    ["http", "kubernetes.io/http", "ws", "kubernetes.io/ws"];
/// Service `appProtocol` values of HTTP/1.1 over TLS: accepted on a port a
/// BackendTLSPolicy applies to.
const TLS_APP_PROTOCOLS: [&str; 3] = ["https", "wss", "kubernetes.io/wss"];

/// A lowercase DNS name, optionally with a leading `*.` label: labels of 1 to 63
/// `[a-z0-9-]` not starting or ending with `-`, at most 253 characters.
pub fn valid_host(host: &str) -> Result<(), String> {
    let name = host.strip_prefix("*.").unwrap_or(host);
    if name.is_empty() {
        return Err("must not be empty".into());
    }
    if name.len() > 253 {
        return Err("must be at most 253 characters".into());
    }
    for label in name.split('.') {
        if label.is_empty() || label.len() > 63 {
            return Err("every label must be 1 to 63 characters".into());
        }
        if !label
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        {
            return Err("must contain only a-z, 0-9, '-' and '.' (and a leading '*.')".into());
        }
        if label.starts_with('-') || label.ends_with('-') {
            return Err("labels must not start or end with '-'".into());
        }
    }
    Ok(())
}

/// The Services named by the backendRefs of every route with a parent of ours (allowed
/// or not), the Secrets named by the HTTPS listeners and the backend client certificates
/// of our Gateways, the CA ConfigMaps of the BackendTLSPolicies of those Services and
/// those of the client certificate validation of our Gateways.
pub fn referenced(input: &TranslateInput<'_>) -> Referenced {
    let mut out = Referenced::default();
    let gateways = our_gateways(input);
    let keys: BTreeSet<GatewayKey> = gateways.iter().map(|g| object_key(&g.metadata)).collect();
    let sets = our_listener_sets(input, &keys);
    let set_keys: BTreeSet<ListenerSetKey> = sets.iter().map(|s| object_key(&s.metadata)).collect();
    let l4_routes = input.options.l4_routes;
    let add_secrets =
        |secrets: &mut BTreeSet<SecretKey>, namespace: &str, listener: &GatewayListeners| {
            if !terminates_tls(listener, l4_routes) {
                return;
            }
            let refs = listener
                .tls
                .as_ref()
                .and_then(|t| t.certificate_refs.as_ref());
            for r in refs.into_iter().flatten() {
                if r.group.as_deref().unwrap_or("").is_empty()
                    && r.kind.as_deref().unwrap_or(KIND_SECRET) == KIND_SECRET
                {
                    secrets.insert(SecretKey::new(
                        r.namespace.clone().unwrap_or_else(|| namespace.to_string()),
                        r.name.clone(),
                    ));
                }
            }
        };
    for gateway in &gateways {
        let namespace = gateway.metadata.namespace.clone().unwrap_or_default();
        if let Some(r) = client_certificate_ref(gateway)
            && r.group.as_deref().unwrap_or("").is_empty()
            && r.kind.as_deref().unwrap_or(KIND_SECRET) == KIND_SECRET
        {
            out.secrets.insert(SecretKey::new(
                r.namespace.clone().unwrap_or_else(|| namespace.clone()),
                r.name.clone(),
            ));
        }
        for listener in &gateway.spec.listeners {
            add_secrets(&mut out.secrets, &namespace, listener);
        }
    }
    // Only the ListenerSets their Gateway allows.
    for set in &sets {
        let namespace = set.metadata.namespace.clone().unwrap_or_default();
        let parent = parent_gateway_key(set);
        let allowed = gateways
            .iter()
            .find(|g| object_key(&g.metadata) == parent)
            .is_some_and(|g| listener_sets_allowed(input, g, &namespace));
        if !allowed {
            continue;
        }
        for listener in &set.spec.listeners {
            add_secrets(&mut out.secrets, &namespace, &gateway_listener(listener));
        }
    }
    let mut converted: Vec<HttpRoute> = input
        .grpc_routes
        .iter()
        .map(|r| grpc::to_http_route(r).route)
        .collect();
    if l4_routes {
        converted.extend(l4_http_routes(input).into_iter().map(|(_, r)| r));
    }
    for route in input.routes.iter().map(Arc::as_ref).chain(&converted) {
        let namespace = route.metadata.namespace.clone().unwrap_or_default();
        let ours = parent_refs(route)
            .iter()
            .any(|p| match parent_target(p, &namespace) {
                Some(ParentTarget::Gateway(k)) => keys.contains(&k),
                Some(ParentTarget::ListenerSet(k)) => set_keys.contains(&k),
                None => false,
            });
        if !ours {
            continue;
        }
        for rule in route.spec.rules.iter().flatten() {
            for b in rule.backend_refs.iter().flatten() {
                if b.group.as_deref().unwrap_or("").is_empty()
                    && b.kind.as_deref().unwrap_or(KIND_SERVICE) == KIND_SERVICE
                {
                    out.services.insert(ServiceKey {
                        namespace: b.namespace.clone().unwrap_or_else(|| namespace.clone()),
                        name: b.name.clone(),
                    });
                }
            }
            // RequestMirror backends.
            for f in rule.filters.iter().flatten() {
                let Some(b) = f.request_mirror.as_ref().map(|m| &m.backend_ref) else {
                    continue;
                };
                if b.group.as_deref().unwrap_or("").is_empty()
                    && b.kind.as_deref().unwrap_or(KIND_SERVICE) == KIND_SERVICE
                {
                    out.services.insert(ServiceKey {
                        namespace: b.namespace.clone().unwrap_or_else(|| namespace.clone()),
                        name: b.name.clone(),
                    });
                }
            }
        }
    }
    out.config_maps = referenced_config_maps(input.policies, &out.services);
    for gateway in &gateways {
        let namespace = gateway.metadata.namespace.clone().unwrap_or_default();
        for validation in frontend_validations(gateway) {
            for r in validation.refs {
                if r.group.is_empty() && r.kind == KIND_CONFIG_MAP {
                    out.config_maps
                        .insert(ConfigMapKey::new(r.namespace.unwrap_or(&namespace), r.name));
                }
            }
        }
    }
    out
}

/// Everything the Gateways and routes of our classes want stored, their statuses and
/// what they refer to.
pub fn translate(input: &TranslateInput<'_>) -> Desired {
    // Stored generated servers and streams that are no longer wanted take no listener;
    // wanted ones that are not stored yet are planned like stored ones, and not live.
    let (wanted, wanted_streams) = match &input.options.generate_servers {
        Some(generation) => wanted_listeners(input, generation),
        None => (BTreeMap::new(), BTreeMap::new()),
    };
    let mut servers: Vec<ServerInfo> = input
        .servers
        .iter()
        .filter(|s| !is_owned(&s.name) || wanted.contains_key(&s.name))
        .cloned()
        .collect();
    for (name, server) in &wanted {
        if !servers.iter().any(|s| &s.name == name) {
            servers.push(ServerInfo {
                name: name.clone(),
                ports: BTreeSet::from([server.port]),
                tls: server.tls,
                h2: true,
                live: false,
                client_auth: StoredClientAuth::None,
            });
        }
    }
    let mut streams: Vec<StreamInfo> = input
        .streams
        .iter()
        .filter(|s| !is_owned(&s.name) || wanted_streams.contains_key(&s.name))
        .cloned()
        .collect();
    for (name, stream) in &wanted_streams {
        if !streams.iter().any(|s| &s.name == name) {
            streams.push(StreamInfo {
                name: name.clone(),
                ports: BTreeSet::from([stream.port]),
                terminate: stream.terminate,
                live: false,
            });
        }
    }
    let input = TranslateInput {
        servers: &servers,
        streams: &streams,
        ..*input
    };
    let mut desired = translate_on(&input);
    desired.servers = wanted;
    for (name, server) in &mut desired.servers {
        server.client_auth = desired.server_client_auth.get(name).cloned();
    }
    desired.streams = wanted_streams;
    desired
}

/// What a listener port of the shared group wants generated.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PortUse {
    Server { tls: bool },
    Stream { terminate: bool, tcp: bool },
}

/// The servers and streams to generate: one per port of a listener of the shared group
/// (Gateway or accepted ListenerSet; HTTP or HTTPS for a server, with `l4_routes` TLS or
/// TCP for a stream) that no hand-made server or stream listens on, in any group and
/// whatever its kind, and that is not excluded. When listeners want different kinds on
/// one port, the oldest Gateway's listener decides.
#[allow(clippy::type_complexity)]
fn wanted_listeners(
    input: &TranslateInput<'_>,
    generation: &ServerGeneration,
) -> (
    BTreeMap<String, GeneratedServer>,
    BTreeMap<String, GeneratedStream>,
) {
    let options = input.options;
    let taken: BTreeSet<u16> = input
        .servers
        .iter()
        .filter(|s| !is_owned(&s.name))
        .flat_map(|s| s.ports.iter().copied())
        .chain(
            input
                .streams
                .iter()
                .filter(|s| !is_owned(&s.name))
                .flat_map(|s| s.ports.iter().copied()),
        )
        .collect();
    let mut gateways = our_gateways(input);
    gateways.sort_by_cached_key(|g| age_key(&g.metadata));
    let assigned = assign_groups(options, input.servers, input.streams, &gateways);
    let keys: BTreeSet<GatewayKey> = gateways.iter().map(|g| object_key(&g.metadata)).collect();
    let sets = our_listener_sets(input, &keys);
    let mut ports: BTreeMap<u16, PortUse> = BTreeMap::new();
    for (gateway, assigned) in gateways.iter().zip(&assigned) {
        if assigned.placement != Placement::Shared {
            continue;
        }
        let key = object_key(&gateway.metadata);
        let from_sets: Vec<GatewayListeners> = sets
            .iter()
            .filter(|s| parent_gateway_key(s) == key)
            .filter(|s| {
                let namespace = s.metadata.namespace.as_deref().unwrap_or_default();
                listener_sets_allowed(input, gateway, namespace)
            })
            .flat_map(|s| s.spec.listeners.iter().map(gateway_listener))
            .collect();
        for spec in gateway.spec.listeners.iter().chain(&from_sets) {
            let wants = match (spec.protocol.as_str(), options.l4_routes) {
                ("HTTPS", _) => PortUse::Server { tls: true },
                ("HTTP", _) => PortUse::Server { tls: false },
                ("TLS", true) => PortUse::Stream {
                    terminate: !is_passthrough(spec),
                    tcp: false,
                },
                ("TCP", true) => PortUse::Stream {
                    terminate: false,
                    tcp: true,
                },
                _ => continue,
            };
            let Ok(port) = u16::try_from(spec.port) else {
                continue;
            };
            if port == 0 || taken.contains(&port) || generation.exclude_ports.contains(&port) {
                continue;
            }
            ports.entry(port).or_insert(wants);
        }
    }
    let mut servers = BTreeMap::new();
    let mut streams = BTreeMap::new();
    for (port, wants) in ports {
        match wants {
            PortUse::Server { tls } => {
                servers.insert(
                    names::generated_server_name(port, tls),
                    GeneratedServer {
                        port,
                        tls,
                        listen: generation.listen.clone(),
                        client_auth: None,
                    },
                );
            }
            PortUse::Stream { terminate, tcp } => {
                streams.insert(
                    names::generated_stream_name(port, tcp),
                    GeneratedStream {
                        port,
                        terminate,
                        tcp,
                        listen: generation.listen.clone(),
                    },
                );
            }
        }
    }
    (servers, streams)
}

/// A TLS listener in `Passthrough` mode (the default mode is `Terminate`).
fn is_passthrough(spec: &GatewayListeners) -> bool {
    spec.tls.as_ref().and_then(|t| t.mode.as_ref()) == Some(&GatewayListenersTlsMode::Passthrough)
}

/// A listener whose `certificateRefs` Pingap serves: HTTPS, and with `l4_routes` TLS in
/// `Terminate` mode.
fn terminates_tls(spec: &GatewayListeners, l4_routes: bool) -> bool {
    spec.protocol == "HTTPS" || (l4_routes && spec.protocol == "TLS" && !is_passthrough(spec))
}

/// The TLSRoutes and TCPRoutes as HTTPRoutes ([`l4`]), with their kind.
fn l4_http_routes(input: &TranslateInput<'_>) -> Vec<(RouteKind, HttpRoute)> {
    input
        .tls_routes
        .iter()
        .map(|r| (RouteKind::Tls, l4::tls_to_http_route(r)))
        .chain(
            input
                .tcp_routes
                .iter()
                .map(|r| (RouteKind::Tcp, l4::tcp_to_http_route(r))),
        )
        .collect()
}

/// [`translate`] on servers that include the generated ones.
fn translate_on(input: &TranslateInput<'_>) -> Desired {
    let options = input.options;
    let mut desired = Desired {
        referenced: referenced(input),
        ..Default::default()
    };

    // ---- GatewayClasses ----
    for class in input.classes.iter() {
        if class.spec.controller_name != options.controller_name {
            continue;
        }
        let name = class.metadata.name.clone().unwrap_or_default();
        desired
            .status
            .classes
            .insert(name, class_status(class, options.l4_routes));
    }

    // ---- Gateways, their server groups, listeners and ListenerSets ----
    let mut gateways = our_gateways(input);
    gateways.sort_by_cached_key(|g| age_key(&g.metadata));
    let assigned = assign_groups(options, input.servers, input.streams, &gateways);
    let policies = BackendTlsPolicies::new(input.policies, input.config_maps);
    // Gateway -> its backend client certificate, or why it is not usable.
    let client_certs: BTreeMap<GatewayKey, ClientCertificate> = gateways
        .iter()
        .map(|g| {
            (
                object_key(&g.metadata),
                backend_client_certificate(input, g),
            )
        })
        .collect();
    for server in input.servers.iter() {
        if shared_server(options, &server.name)
            || options
                .groups
                .iter()
                .any(|g| g.servers.contains(&server.name))
        {
            desired
                .server_locations
                .entry(server.name.clone())
                .or_default();
        }
    }
    let gateway_index: BTreeMap<GatewayKey, usize> = gateways
        .iter()
        .enumerate()
        .map(|(i, g)| (object_key(&g.metadata), i))
        .collect();
    let keys: BTreeSet<GatewayKey> = gateway_index.keys().cloned().collect();
    let sets = our_listener_sets(input, &keys);
    let set_index: BTreeMap<ListenerSetKey, usize> = sets
        .iter()
        .enumerate()
        .map(|(i, s)| (object_key(&s.metadata), i))
        .collect();
    // The listeners of each ListenerSet as Gateway listeners (the same fields).
    let set_specs: Vec<Vec<GatewayListeners>> = sets
        .iter()
        .map(|s| s.spec.listeners.iter().map(gateway_listener).collect())
        .collect();

    let mut listeners: Vec<Listener<'_>> = Vec::new();
    let mut gateway_listeners: Vec<Vec<usize>> = Vec::new();
    let mut attached_sets: Vec<usize> = vec![0; gateways.len()];
    let mut set_states: Vec<SetState> = vec![SetState::NotAllowed; sets.len()];
    for (gi, gateway) in gateways.iter().enumerate() {
        let place = placement_servers(input, &assigned[gi].placement);
        let gateway_key = object_key(&gateway.metadata);
        let owner = Owner {
            gateway: gateway_key.clone(),
            namespace: gateway_key.namespace.clone(),
            kind: KIND_GATEWAY,
        };
        let mut indices = Vec::new();
        for spec in &gateway.spec.listeners {
            indices.push(listeners.len());
            listeners.push(evaluate_listener(
                input,
                owner.clone(),
                gateway,
                spec,
                place.as_ref(),
            ));
        }
        mark_conflicts(&mut listeners, &indices);
        let accepted = gateway_accepts(&assigned[gi].placement, &indices, &listeners);

        // Its ListenerSets, oldest first, after its own listeners: a listener that is
        // not distinct from an earlier valid one is conflicted.
        let mut earlier = indices.clone();
        for (si, set) in sets.iter().enumerate() {
            if parent_gateway_key(set) != gateway_key {
                continue;
            }
            let namespace = set.metadata.namespace.clone().unwrap_or_default();
            if !listener_sets_allowed(input, gateway, &namespace) {
                set_states[si] = SetState::NotAllowed;
                continue;
            }
            if !accepted {
                set_states[si] = SetState::ParentNotAccepted;
                continue;
            }
            let owner = Owner {
                gateway: gateway_key.clone(),
                namespace,
                kind: KIND_LISTENER_SET,
            };
            let mut set_indices = Vec::new();
            for spec in &set_specs[si] {
                set_indices.push(listeners.len());
                listeners.push(evaluate_listener(
                    input,
                    owner.clone(),
                    gateway,
                    spec,
                    place.as_ref(),
                ));
            }
            // Listeners that lose to the Gateway's or an older set's first, so they
            // do not conflict the rest of this set too.
            mark_precedence_conflicts(&mut listeners, &earlier, &set_indices);
            mark_conflicts(&mut listeners, &set_indices);
            let valid = set_indices
                .iter()
                .filter(|&&i| listeners[i].valid())
                .count();
            if valid == 0 {
                for &i in &set_indices {
                    listeners[i].active = false;
                }
            } else {
                attached_sets[gi] += 1;
                earlier.extend(set_indices.iter().copied());
            }
            set_states[si] = SetState::Evaluated {
                indices: set_indices,
                valid,
            };
        }
        gateway_listeners.push(indices);
    }
    // Client certificate validation is set per Pingap server, over all listeners at
    // once: a newer listener that asks for none can take a server from an older one.
    let claims = claim_client_auth(
        input.servers,
        &mut listeners,
        input.options.client_auth_per_certificate,
    );
    for (si, state) in set_states.iter_mut().enumerate() {
        if let SetState::Evaluated { indices, valid } = state {
            let before = *valid;
            *valid = indices.iter().filter(|&&i| listeners[i].valid()).count();
            if *valid == 0 && before > 0 {
                for &i in indices.iter() {
                    listeners[i].active = false;
                }
                if let Some(&gi) = gateway_index.get(&parent_gateway_key(sets[si])) {
                    attached_sets[gi] -= 1;
                }
            }
        }
    }
    mark_pending_client_auth(input.servers, &mut listeners, &claims);
    desired.server_client_auth = claims
        .into_iter()
        .filter_map(|(server, (auth, _))| Some((server, auth?)))
        .collect();

    // ---- Routes ----
    // HTTPRoutes and GRPCRoutes (converted) in one list, oldest first.
    let converted: Vec<grpc::Converted> = input
        .grpc_routes
        .iter()
        .map(|r| grpc::to_http_route(r))
        .collect();
    let mut routes: Vec<(RouteKind, &HttpRoute, &[Option<String>])> = input
        .routes
        .iter()
        .map(|r| (RouteKind::Http, r.as_ref(), &[][..]))
        .chain(
            converted
                .iter()
                .map(|c| (RouteKind::Grpc, &c.route, c.rule_errors.as_slice())),
        )
        .collect();
    routes.sort_by_cached_key(|(kind, r, _)| (age_key(&r.metadata), *kind));

    // Upstream name -> what it is, for every location that has one.
    let mut upstreams: BTreeMap<String, UpstreamKind> = BTreeMap::new();
    // BackendTLSPolicy target -> the Gateways whose attached routes use it.
    let mut policy_uses: BTreeMap<Target, BTreeSet<GatewayKey>> = BTreeMap::new();
    // Server -> location candidates, before weights.
    let mut candidates: BTreeMap<String, Vec<Candidate>> = BTreeMap::new();
    for (age, &(kind, route, rule_errors)) in routes.iter().enumerate() {
        let key = object_key(&route.metadata);
        let generation = route.metadata.generation;
        let hostnames = route_hostnames(route);
        let mut parents: Vec<(HttpRouteStatusParentsParentRef, Attached)> = Vec::new();
        for parent in parent_refs(route) {
            let outcome = match parent_target(parent, &key.namespace) {
                Some(ParentTarget::Gateway(gw_key)) => {
                    let Some(&gi) = gateway_index.get(&gw_key) else {
                        continue;
                    };
                    attach(
                        input,
                        route,
                        kind,
                        parent,
                        &gateway_listeners[gi],
                        &listeners,
                    )
                }
                Some(ParentTarget::ListenerSet(set_key)) => {
                    let Some(&si) = set_index.get(&set_key) else {
                        continue;
                    };
                    match &set_states[si] {
                        SetState::Evaluated { indices, valid } if *valid > 0 => {
                            attach(input, route, kind, parent, indices, &listeners)
                        }
                        _ => Err((
                            "NotAllowedByListeners",
                            format!("ListenerSet {set_key} is not accepted by its Gateway"),
                        )),
                    }
                }
                None => continue,
            };
            let outcome = exclude_other_kind(outcome, kind, &hostnames, &listeners);
            parents.push((status_parent_ref(parent), outcome));
        }
        if parents.is_empty() {
            continue;
        }

        let compiled: Vec<Result<Rule, String>> = route
            .spec
            .rules
            .iter()
            .flatten()
            .enumerate()
            .map(|(i, rule)| match rule_errors.get(i).cloned().flatten() {
                Some(error) => Err(error),
                None => compile_rule(input, &policies, kind, &key, i, rule),
            })
            .collect();
        let mut issues: Vec<(&'static str, String)> = Vec::new();
        for rule in compiled.iter().flatten() {
            issues.extend(rule.backend_issues.iter().cloned());
        }
        // A rule that is dropped still has its backends reported.
        for (i, rule) in route.spec.rules.iter().flatten().enumerate() {
            if compiled[i].is_err() {
                issues.extend(resolve_backends(input, &policies, kind, &key, rule).issues);
            }
        }
        let dropped: Vec<String> = compiled
            .iter()
            .enumerate()
            .filter_map(|(i, r)| r.as_ref().err().map(|e| format!("rule {i}: {e}")))
            .collect();
        let all_dropped = !compiled.is_empty() && dropped.len() == compiled.len();
        let rejected = extended::route_rejection(route);

        let mut status_parents = Vec::new();
        for (parent_ref, outcome) in &parents {
            let accepted = match outcome {
                Err((reason, message)) => cond("Accepted", false, reason, message, generation),
                Ok(_) if rejected.is_some() => cond(
                    "Accepted",
                    false,
                    "UnsupportedValue",
                    rejected.as_deref().unwrap_or_default(),
                    generation,
                ),
                Ok(_) if all_dropped => cond(
                    "Accepted",
                    false,
                    "UnsupportedValue",
                    &format!("Every rule is invalid: {}", dropped.join("; ")),
                    generation,
                ),
                Ok(_) => cond(
                    "Accepted",
                    true,
                    "Accepted",
                    "Route is accepted",
                    generation,
                ),
            };
            let resolved = match issues.first() {
                None => cond(
                    "ResolvedRefs",
                    true,
                    "ResolvedRefs",
                    "All references are resolved",
                    generation,
                ),
                Some((reason, _)) => cond(
                    "ResolvedRefs",
                    false,
                    reason,
                    &dedup(issues.iter().map(|(_, m)| m.clone())).join("; "),
                    generation,
                ),
            };
            let mut conditions = vec![accepted, resolved];
            if !dropped.is_empty() && !all_dropped && rejected.is_none() && outcome.is_ok() {
                conditions.push(cond(
                    "PartiallyInvalid",
                    true,
                    "UnsupportedValue",
                    &format!("Dropped Rule(s): {}", dropped.join("; ")),
                    generation,
                ));
            }
            status_parents.push(HttpRouteStatusParents {
                conditions,
                controller_name: options.controller_name.clone(),
                parent_ref: parent_ref.clone(),
            });
        }
        let statuses = match kind {
            RouteKind::Grpc => &mut desired.status.grpc_routes,
            // Only HTTPRoutes and GRPCRoutes come here.
            RouteKind::Http | RouteKind::Tls | RouteKind::Tcp => &mut desired.status.routes,
        };
        statuses.insert(
            key.clone(),
            HttpRouteStatus {
                parents: status_parents,
            },
        );
        if all_dropped || rejected.is_some() {
            continue;
        }

        for (_, outcome) in &parents {
            let Ok(attachments) = outcome else { continue };
            for attachment in attachments {
                let listener = &mut listeners[attachment.listener];
                let hosts = intersect_hostnames(listener.hostname.as_deref(), &hostnames);
                listener.attached.insert((kind, key.clone()));
                listener.served.push((kind, key.clone(), hosts.clone()));
                let listener = &listeners[attachment.listener];
                for rule in compiled.iter().flatten() {
                    for target in &rule.tls_targets {
                        policy_uses
                            .entry(target.clone())
                            .or_default()
                            .insert(listener.owner.gateway.clone());
                    }
                }
                if !listener.programmed() {
                    continue;
                }
                let client_cert = client_certs
                    .get(&listener.owner.gateway)
                    .and_then(|c| c.as_ref().ok())
                    .and_then(Option::as_ref);
                for rule in compiled.iter().flatten() {
                    let upstream = rule
                        .upstream
                        .as_ref()
                        .map(|(name, kind)| upstream_variant(name, kind, client_cert));
                    for server in &listener.servers {
                        for host in &hosts {
                            let Some(fenced) =
                                isolation(&listeners, attachment.listener, host.as_deref())
                            else {
                                continue;
                            };
                            for m in &rule.matches {
                                for inner in &fenced {
                                    candidates.entry(server.clone()).or_default().push(
                                        isolation_location(
                                            kind, &key, age, rule, m, server, inner, listener,
                                        ),
                                    );
                                }
                                for mut candidate in cors_locations(
                                    kind,
                                    &key,
                                    age,
                                    rule,
                                    m,
                                    server,
                                    host.as_deref(),
                                    listener,
                                ) {
                                    if candidate.entry.upstream.is_some()
                                        && let Some((name, kind)) = &upstream
                                    {
                                        candidate.entry.upstream = Some(name.clone());
                                        upstreams
                                            .entry(name.clone())
                                            .or_insert_with(|| kind.clone());
                                    }
                                    candidates
                                        .entry(server.clone())
                                        .or_default()
                                        .push(candidate);
                                }
                            }
                        }
                    }
                }
            }
        }
    }

    // ---- Weights ----
    for (server, mut list) in candidates {
        list.sort_by(|a, b| a.order.cmp(&b.order));
        let mut seen = BTreeSet::new();
        let mut names = Vec::new();
        let mut position: u16 = 0;
        for candidate in list {
            if !seen.insert(candidate.name.clone()) {
                continue;
            }
            let mut entry = candidate.entry;
            entry.weight = WEIGHT_TOP.saturating_sub(position).max(WEIGHT_FLOOR);
            position = position.saturating_add(1);
            for (name, plugin) in candidate.plugins {
                desired.plugins.insert(name, plugin);
            }
            // Only the upstreams a location uses.
            match entry.upstream.as_ref().and_then(|u| upstreams.get(u)) {
                Some(UpstreamKind::Generated(config)) => {
                    let name = entry.upstream.clone().unwrap_or_default();
                    desired.upstreams.insert(name, config.clone());
                }
                Some(UpstreamKind::External(external)) => {
                    let name = entry.upstream.clone().unwrap_or_default();
                    desired.external.insert(name, external.clone());
                }
                None => {}
            }
            names.push(candidate.name.clone());
            desired.locations.insert(candidate.name, entry);
        }
        desired.server_locations.insert(server, names);
    }

    // ---- TLSRoutes and TCPRoutes: stream targets ----
    if options.l4_routes {
        translate_l4_routes(
            input,
            &gateway_index,
            &gateway_listeners,
            &set_index,
            &set_states,
            &mut listeners,
            &mut desired,
        );
    }

    // ---- Gateway and listener statuses, certificates ----
    // One certificate per (Secret, listener hostname): listeners with different
    // hostnames get different certificates even from one Secret, so Pingap's
    // `strict_sni` answers 421 for a request whose Host belongs to another listener.
    let mut cert_hosts: BTreeMap<(SecretKey, Option<String>), (String, String)> = BTreeMap::new();
    for listener in &listeners {
        if !listener.programmed() {
            continue;
        }
        for (secret, cert, key) in &listener.certs {
            cert_hosts
                .entry((secret.clone(), listener.hostname.clone()))
                .or_insert_with(|| (cert.clone(), key.clone()));
        }
    }
    // Pingap's certificate store is one for all servers, so every listener hostname
    // counts. The default certificate (listeners without hostname) is served for its own
    // names except those, so no name has two certificates.
    let listener_hosts: BTreeSet<&str> = cert_hosts
        .keys()
        .filter_map(|(_, h)| h.as_deref())
        .collect();
    // Hostname -> the client certificate validation its certificates set in place of
    // the server's. Every listener with an overlapping hostname asks for the same one
    // ([`claim_client_auth`]), so every certificate of the hostname gets it. (A listener
    // that asks for none always wins its servers, so it never needs this.)
    let cert_auth: BTreeMap<&str, &ClientAuth> = listeners
        .iter()
        .filter(|l| l.cert_auth && claims_client_auth(l))
        .filter_map(|l| Some((l.hostname.as_deref()?, l.client_auth.as_ref()?)))
        .collect();
    for ((secret, host), (tls_cert, tls_key)) in &cert_hosts {
        let (domains, is_default) = match host {
            Some(host) => (vec![host.clone()], false),
            None => (
                tls::certificate_names(tls_cert)
                    .into_iter()
                    .filter(|name| !listener_hosts.iter().any(|h| hostname_claims(h, name)))
                    .collect(),
                true,
            ),
        };
        desired.certificates.insert(
            names::certificate_name(secret, host.as_deref()),
            CertificateEntry {
                secret: secret.clone(),
                domains,
                is_default,
                tls_cert: tls_cert.clone(),
                tls_key: tls_key.clone(),
                client_auth: host
                    .as_deref()
                    .and_then(|h| cert_auth.get(h))
                    .map(|auth| (*auth).clone()),
            },
        );
    }
    for (gi, gateway) in gateways.iter().enumerate() {
        let key = object_key(&gateway.metadata);
        let client_cert = client_certs.get(&key).cloned().unwrap_or(Ok(None));
        let status = gateway_status(
            options,
            gateway,
            &assigned[gi],
            &gateway_listeners[gi],
            &listeners,
            attached_sets[gi],
            &client_cert,
        );
        desired.status.gateways.insert(key, status);
    }
    for (si, set) in sets.iter().enumerate() {
        let parent_programmed = desired
            .status
            .gateways
            .get(&parent_gateway_key(set))
            .and_then(|s| s.conditions.as_ref())
            .and_then(|c| c.iter().find(|c| c.type_ == "Programmed"))
            .is_some_and(|c| c.status == "True");
        let status = listener_set_status(set, &set_states[si], &listeners, parent_programmed);
        desired
            .status
            .listener_sets
            .insert(object_key(&set.metadata), status);
    }
    desired.status.policies = policies.statuses(&policy_uses, &options.controller_name);
    desired
}

/// TLSRoutes and TCPRoutes, oldest first: their statuses, and the targets of the
/// streams their listeners are programmed on ([`Desired::stream_targets`]).
///
/// - A TLSRoute hostname (intersected with the listener hostname) becomes an
///   `sni_routes` entry to the route's upstream. On a hostname two routes share, the
///   older route wins.
/// - A TCPRoute becomes the stream's `upstream`. Every TCPRoute a TCP listener allows is
///   accepted and counted in its `attachedRoutes`, but a stream forwards to one upstream:
///   the oldest route's (also across the Gateways sharing the stream). The Gateway API
///   resolves this conflict the same way: the oldest route wins.
/// - The backends of the rule share one upstream, weighted as for HTTPRoutes. Invalid
///   backends are left out of it (their share goes to the valid ones) and reported in
///   `ResolvedRefs`; without a valid backend the route forwards to
///   [`names::REJECT_UPSTREAM`], which refuses connections.
#[allow(clippy::too_many_arguments)]
fn translate_l4_routes(
    input: &TranslateInput<'_>,
    gateway_index: &BTreeMap<GatewayKey, usize>,
    gateway_listeners: &[Vec<usize>],
    set_index: &BTreeMap<ListenerSetKey, usize>,
    set_states: &[SetState],
    listeners: &mut [Listener<'_>],
    desired: &mut Desired,
) {
    let options = input.options;
    // Every stream a TLS or TCP listener is programmed on gets targets, even without a
    // route: Pingap needs one in every stream.
    for listener in listeners.iter() {
        let Some(mode) = listener.l4 else { continue };
        if !listener.programmed() {
            continue;
        }
        for stream in &listener.servers {
            let targets = desired.stream_targets.entry(stream.clone()).or_default();
            targets.tcp |= mode == L4Mode::Tcp;
        }
    }
    let mut routes = l4_http_routes(input);
    routes.sort_by_cached_key(|(kind, r)| (age_key(&r.metadata), *kind));
    for (kind, route) in &routes {
        let kind = *kind;
        let key = object_key(&route.metadata);
        let generation = route.metadata.generation;
        let hostnames = route_hostnames(route);
        let mut parents: Vec<(HttpRouteStatusParentsParentRef, Attached)> = Vec::new();
        for parent in parent_refs(route) {
            let outcome = match parent_target(parent, &key.namespace) {
                Some(ParentTarget::Gateway(gw_key)) => {
                    let Some(&gi) = gateway_index.get(&gw_key) else {
                        continue;
                    };
                    attach(
                        input,
                        route,
                        kind,
                        parent,
                        &gateway_listeners[gi],
                        listeners,
                    )
                }
                Some(ParentTarget::ListenerSet(set_key)) => {
                    let Some(&si) = set_index.get(&set_key) else {
                        continue;
                    };
                    match &set_states[si] {
                        SetState::Evaluated { indices, valid } if *valid > 0 => {
                            attach(input, route, kind, parent, indices, listeners)
                        }
                        _ => Err((
                            "NotAllowedByListeners",
                            format!("ListenerSet {set_key} is not accepted by its Gateway"),
                        )),
                    }
                }
                None => continue,
            };
            parents.push((status_parent_ref(parent), outcome));
        }
        if parents.is_empty() {
            continue;
        }

        let rule = route.spec.rules.iter().flatten().next();
        let backends = resolve_l4_backends(input, kind, &key, rule);
        let mut status_parents = Vec::new();
        for (parent_ref, outcome) in &parents {
            let accepted = match outcome {
                Err((reason, message)) => cond("Accepted", false, reason, message, generation),
                Ok(_) => cond(
                    "Accepted",
                    true,
                    "Accepted",
                    "Route is accepted",
                    generation,
                ),
            };
            let resolved = match backends.issues.first() {
                None => cond(
                    "ResolvedRefs",
                    true,
                    "ResolvedRefs",
                    "All references are resolved",
                    generation,
                ),
                Some((reason, _)) => cond(
                    "ResolvedRefs",
                    false,
                    reason,
                    &dedup(backends.issues.iter().map(|(_, m)| m.clone())).join("; "),
                    generation,
                ),
            };
            status_parents.push(HttpRouteStatusParents {
                conditions: vec![accepted, resolved],
                controller_name: options.controller_name.clone(),
                parent_ref: parent_ref.clone(),
            });
        }
        let statuses = if kind == RouteKind::Tls {
            &mut desired.status.tls_routes
        } else {
            &mut desired.status.tcp_routes
        };
        statuses.insert(
            key.clone(),
            HttpRouteStatus {
                parents: status_parents,
            },
        );

        let upstream = backends
            .upstream
            .as_ref()
            .map_or(names::REJECT_UPSTREAM, |(name, _)| name.as_str());
        let mut used = false;
        for (_, outcome) in &parents {
            let Ok(attachments) = outcome else { continue };
            for attachment in attachments {
                let listener = &mut listeners[attachment.listener];
                let hosts = intersect_hostnames(listener.hostname.as_deref(), &hostnames);
                listener.attached.insert((kind, key.clone()));
                listener.served.push((kind, key.clone(), hosts.clone()));
                if !listener.programmed() {
                    continue;
                }
                for stream in &listener.servers {
                    let targets = desired.stream_targets.entry(stream.clone()).or_default();
                    if kind == RouteKind::Tcp {
                        if targets.upstream.is_none() {
                            targets.upstream = Some(upstream.to_string());
                            used = true;
                        }
                        continue;
                    }
                    for host in hosts.iter().flatten() {
                        if !targets.sni_routes.contains_key(host) {
                            targets
                                .sni_routes
                                .insert(host.clone(), upstream.to_string());
                            used = true;
                        }
                    }
                }
            }
        }
        if used {
            match &backends.upstream {
                Some((name, UpstreamKind::Generated(config))) => {
                    desired.upstreams.insert(name.clone(), config.clone());
                }
                Some((name, UpstreamKind::External(external))) => {
                    desired.external.insert(name.clone(), external.clone());
                }
                None => {}
            }
        }
    }
}

/// The backends of a TLSRoute or TCPRoute rule.
#[derive(Default)]
struct L4Backends {
    upstream: Option<(String, UpstreamKind)>,
    issues: Vec<(&'static str, String)>,
}

/// Resolves the backendRefs of the rule of a TLSRoute or TCPRoute into one upstream:
/// the Service port, a weighted set of Service ports, or one `ExternalName` Service
/// (with `external_name`). Bytes are forwarded as they are, so the `appProtocol` of a
/// port is not checked and BackendTLSPolicies do not apply. Invalid backends and those
/// with weight 0 are left out.
fn resolve_l4_backends(
    input: &TranslateInput<'_>,
    route_kind: RouteKind,
    route: &RouteKey,
    rule: Option<&HttpRouteRules>,
) -> L4Backends {
    let options = input.options;
    let mut out = L4Backends::default();
    // (Service key, port, weight, external host).
    let mut valid: Vec<(ServiceKey, i32, u32, Option<String>)> = Vec::new();
    for b in rule
        .and_then(|r| r.backend_refs.as_deref())
        .unwrap_or_default()
    {
        let weight = u32::try_from(b.weight.unwrap_or(1)).unwrap_or(0);
        let group = b.group.as_deref().unwrap_or("");
        let kind = b.kind.as_deref().unwrap_or(KIND_SERVICE);
        let namespace = b
            .namespace
            .clone()
            .unwrap_or_else(|| route.namespace.clone());
        let key = ServiceKey {
            namespace: namespace.clone(),
            name: b.name.clone(),
        };
        let checked: Result<(i32, Option<String>), (&'static str, String)> = (|| {
            if !group.is_empty() || kind != KIND_SERVICE {
                let shown = if group.is_empty() {
                    kind.to_string()
                } else {
                    format!("{group}/{kind}")
                };
                return Err((
                    "InvalidKind",
                    format!("backend {} has the unsupported kind {shown}", b.name),
                ));
            }
            if namespace != route.namespace
                && !granted(
                    input.grants,
                    &route.namespace,
                    route_kind.as_str(),
                    &namespace,
                    KIND_SERVICE,
                    &b.name,
                )
            {
                return Err((
                    "RefNotPermitted",
                    format!("no ReferenceGrant allows a reference to Service {key}"),
                ));
            }
            let Some(port) = b.port else {
                return Err((
                    "BackendNotFound",
                    format!("backend Service {key} has no port"),
                ));
            };
            let Some(service) = input.services.get(&key) else {
                return Err(("BackendNotFound", format!("Service {key} does not exist")));
            };
            let spec = service.spec.as_ref();
            if spec.and_then(|s| s.type_.as_deref()) == Some("ExternalName") {
                if !options.external_name {
                    return Err((
                        "InvalidKind",
                        format!("Service {key} is of type ExternalName, which is not enabled"),
                    ));
                }
                let host = spec
                    .and_then(|s| s.external_name.as_deref())
                    .map(|h| h.trim().trim_end_matches('.'))
                    .filter(|h| !h.is_empty());
                let Some(host) = host else {
                    return Err((
                        "BackendNotFound",
                        format!("ExternalName Service {key} has no externalName"),
                    ));
                };
                if !(1..=65535).contains(&port) {
                    return Err((
                        "BackendNotFound",
                        format!("port {port} of Service {key} is not valid"),
                    ));
                }
                return Ok((port, Some(host.to_string())));
            }
            if service_port(service, port).is_none() {
                return Err((
                    "BackendNotFound",
                    format!("Service {key} has no port {port}"),
                ));
            }
            Ok((port, None))
        })();
        match checked {
            Ok((port, host)) => valid.push((key, port, weight, host)),
            Err(problem) => out.issues.push(problem),
        }
    }
    valid.retain(|v| v.2 > 0);
    // An ExternalName backend is a single address: it cannot share a weighted set.
    if valid.len() > 1 && valid.iter().any(|v| v.3.is_some()) {
        for v in valid.iter().filter(|v| v.3.is_some()) {
            out.issues.push((
                "InvalidKind",
                format!(
                    "ExternalName Service {} can only be the single backend of a rule",
                    v.0
                ),
            ));
        }
        valid.retain(|v| v.3.is_none());
    }
    let health_check = options.health_check.as_deref();
    if let [(key, port, _, Some(host))] = valid.as_slice() {
        let name = names::upstream_name(
            &key.namespace,
            &key.name,
            &PortRef::Number(*port),
            BackendKind::External,
            health_check,
        );
        let addr = if host.parse::<Ipv6Addr>().is_ok() {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        out.upstream = Some((
            name,
            UpstreamKind::External(ExternalUpstream {
                service: key.clone(),
                addr,
                health_check: health_check.map(String::from),
                h2c: false,
                tls: None,
                algo: None,
            }),
        ));
        return out;
    }
    let kind = match options.upstream_defaults.target {
        UpstreamTarget::Pods => BackendKind::Pods,
        UpstreamTarget::Service { .. } => BackendKind::Service,
    };
    let mut upstream_options = options.upstream_defaults.clone();
    let (name, services) = match valid.as_slice() {
        [] => return out,
        [(key, port, _, _)] => {
            upstream_options.spread_weights = false;
            (
                names::upstream_name(
                    &key.namespace,
                    &key.name,
                    &PortRef::Number(*port),
                    kind,
                    health_check,
                ),
                vec![ServiceRef {
                    key: key.clone(),
                    port: PortRef::Number(*port),
                    weight: None,
                }],
            )
        }
        _ => {
            upstream_options.spread_weights = true;
            let services: Vec<ServiceRef> = valid
                .iter()
                .map(|(key, port, weight, _)| ServiceRef {
                    key: key.clone(),
                    port: PortRef::Number(*port),
                    weight: Some(*weight),
                })
                .collect();
            (
                names::split_upstream_name(&services, kind, health_check),
                services,
            )
        }
    };
    out.upstream = Some((
        name,
        UpstreamKind::Generated(UpstreamConfig {
            services,
            options: upstream_options,
            health_check: health_check.map(String::from),
            h2c: false,
            tls: None,
            algo: None,
        }),
    ));
    out
}

/// Whether a request for the certificate name `name` goes to the listener with the
/// hostname `listener` rather than to one without hostname: the same name, or a name
/// below a wildcard listener hostname (`*.example.com` takes `a.example.com`,
/// `a.b.example.com` and `*.a.example.com`, not `example.com`).
fn hostname_claims(listener: &str, name: &str) -> bool {
    if listener == name {
        return true;
    }
    match listener.strip_prefix('*') {
        Some(suffix) if suffix.starts_with('.') => {
            name.len() > suffix.len() && name.ends_with(suffix)
        }
        _ => false,
    }
}

/// A Gateway's backend client certificate (`tls.crt`, `tls.key`): `Ok(None)` when it has
/// none, `Err((reason, message))` when the reference is not usable.
type ClientCertificate = Result<Option<(String, String)>, (&'static str, String)>;

fn client_certificate_ref(gateway: &Gateway) -> Option<&GatewayTlsBackendClientCertificateRef> {
    gateway
        .spec
        .tls
        .as_ref()?
        .backend
        .as_ref()?
        .client_certificate_ref
        .as_ref()
}

/// Resolves `spec.tls.backend.clientCertificateRef`: a core Secret with `tls.crt` and
/// `tls.key`, in another namespace only with a ReferenceGrant.
fn backend_client_certificate(input: &TranslateInput<'_>, gateway: &Gateway) -> ClientCertificate {
    let Some(r) = client_certificate_ref(gateway) else {
        return Ok(None);
    };
    let gateway_key = object_key(&gateway.metadata);
    let group = r.group.as_deref().unwrap_or("");
    let kind = r.kind.as_deref().unwrap_or(KIND_SECRET);
    if !group.is_empty() || kind != KIND_SECRET {
        return Err((
            "InvalidClientCertificateRef",
            format!(
                "clientCertificateRef {group}/{kind} {} is not a Secret",
                r.name
            ),
        ));
    }
    let secret = SecretKey::new(
        r.namespace
            .clone()
            .unwrap_or_else(|| gateway_key.namespace.clone()),
        r.name.clone(),
    );
    if secret.namespace != gateway_key.namespace
        && !granted(
            input.grants,
            &gateway_key.namespace,
            KIND_GATEWAY,
            &secret.namespace,
            KIND_SECRET,
            &secret.name,
        )
    {
        return Err((
            "RefNotPermitted",
            format!("no ReferenceGrant allows a reference to Secret {secret}"),
        ));
    }
    let Some(object) = input.secrets.get(&secret) else {
        return Err((
            "InvalidClientCertificateRef",
            format!("Secret {secret} does not exist"),
        ));
    };
    tls::certificate_from_secret(object)
        .map(Some)
        .map_err(|reason| {
            (
                "InvalidClientCertificateRef",
                format!("Secret {secret}: {reason}"),
            )
        })
}

/// The cookie Pingap keeps a rule's clients on their backend with (`algo =
/// "sticky:<cookie>"`), from its `sessionPersistence` (Experimental channel); `None`
/// when it has none. Pingap gives the client a session cookie with `Path=/` (plus
/// `HttpOnly`, `SameSite=Lax` and `Secure` over TLS) and no expiry, so only that is
/// supported: header sessions, permanent cookies, another path and `absoluteTimeout`
/// drop the rule. An unnamed cookie is named after the route and the rule.
fn session_cookie(
    options: &TranslateOptions,
    kind: RouteKind,
    route: &RouteKey,
    index: usize,
    rule: &HttpRouteRules,
) -> Result<Option<String>, String> {
    let Some(session) = &rule.session_persistence else {
        return Ok(None);
    };
    if !options.session_persistence {
        return Err(
            "sessionPersistence is not enabled in this controller (gateway.session_persistence)"
                .into(),
        );
    }
    match session.r#type.as_deref().unwrap_or("Cookie") {
        "Cookie" => {}
        "Header" => {
            return Err(
                "sessionPersistence type Header is not supported (Pingap keeps sessions by cookie)"
                    .into(),
            );
        }
        other => {
            return Err(format!(
                "sessionPersistence type {other:?} is not supported"
            ));
        }
    }
    if session.absolute_timeout.is_some() {
        return Err(
            "sessionPersistence absoluteTimeout is not supported (Pingap sets session cookies \
             without expiry)"
                .into(),
        );
    }
    let cookie = session.cookie.as_ref();
    match cookie
        .and_then(|c| c.lifetime_type.as_deref())
        .unwrap_or("Session")
    {
        "Session" => {}
        other => {
            return Err(format!(
                "sessionPersistence cookie lifetimeType {other} is not supported (Pingap sets \
                 session cookies)"
            ));
        }
    }
    if let Some(path) = cookie.and_then(|c| c.path.as_deref())
        && path != "/"
    {
        return Err(format!(
            "sessionPersistence cookie path {path:?} is not supported (Pingap sets Path=/)"
        ));
    }
    let name = match cookie.and_then(|c| c.name.as_deref()) {
        Some(name) => {
            check_token(name, "sessionPersistence cookie name")?;
            name.to_string()
        }
        None => names::session_cookie_name(kind, route, rule.name.as_deref(), index),
    };
    Ok(Some(name))
}

/// The variant of a rule's upstream that keeps each client on one backend by `cookie`:
/// its own name ([`names::sticky_upstream_name`]) and `algo = "sticky:<cookie>"`.
fn sticky_variant(name: &str, kind: UpstreamKind, cookie: &str) -> (String, UpstreamKind) {
    let algo = Some(format!("sticky:{cookie}"));
    let kind = match kind {
        UpstreamKind::Generated(config) => {
            UpstreamKind::Generated(UpstreamConfig { algo, ..config })
        }
        UpstreamKind::External(external) => {
            UpstreamKind::External(ExternalUpstream { algo, ..external })
        }
    };
    (names::sticky_upstream_name(name, cookie), kind)
}

/// The upstream a location of a Gateway uses: `name` and `kind` as the rule resolved
/// them, or for a TLS upstream with the Gateway's client certificate (`None`: none) its
/// own TLS variant.
fn upstream_variant(
    name: &str,
    kind: &UpstreamKind,
    client_cert: Option<&(String, String)>,
) -> (String, UpstreamKind) {
    let Some(tls) = kind.tls() else {
        return (name.to_string(), kind.clone());
    };
    let tls = UpstreamTls {
        client_cert: client_cert.cloned(),
        ..tls.clone()
    };
    let variant = names::tls_upstream_name(name, &tls);
    let kind = match kind {
        UpstreamKind::Generated(config) => UpstreamKind::Generated(UpstreamConfig {
            tls: Some(tls),
            ..config.clone()
        }),
        UpstreamKind::External(external) => UpstreamKind::External(ExternalUpstream {
            tls: Some(tls),
            ..external.clone()
        }),
    };
    (variant, kind)
}

// ---- classes and Gateways ----

fn class_status(class: &GatewayClass, l4_routes: bool) -> GatewayClassStatus {
    let mut features: Vec<&str> = SUPPORTED_FEATURES.to_vec();
    if l4_routes {
        features.extend(L4_FEATURES);
        features.sort_unstable();
    }
    let generation = class.metadata.generation;
    let accepted = if class.spec.parameters_ref.is_some() {
        cond(
            "Accepted",
            false,
            "InvalidParameters",
            "parametersRef is not supported by this controller",
            generation,
        )
    } else {
        cond(
            "Accepted",
            true,
            "Accepted",
            "GatewayClass is accepted",
            generation,
        )
    };
    GatewayClassStatus {
        conditions: Some(vec![
            accepted,
            cond(
                "SupportedVersion",
                true,
                "SupportedVersion",
                "Gateway API v1.7 is supported",
                generation,
            ),
        ]),
        supported_features: Some(
            features
                .iter()
                .map(|f| GatewayClassStatusSupportedFeatures {
                    name: f.to_string(),
                })
                .collect(),
        ),
    }
}

/// The Gateways whose class has our `controllerName` and is accepted.
fn our_gateways<'a>(input: &TranslateInput<'a>) -> Vec<&'a Arc<Gateway>> {
    let classes: BTreeSet<&str> = input
        .classes
        .iter()
        .filter(|c| {
            c.spec.controller_name == input.options.controller_name
                && c.spec.parameters_ref.is_none()
        })
        .filter_map(|c| c.metadata.name.as_deref())
        .collect();
    input
        .gateways
        .iter()
        .filter(|g| classes.contains(g.spec.gateway_class_name.as_str()))
        .collect()
}

/// The ListenerSets whose `parentRef` names one of `gateways`, oldest first.
fn our_listener_sets<'a>(
    input: &TranslateInput<'a>,
    gateways: &BTreeSet<GatewayKey>,
) -> Vec<&'a Arc<ListenerSet>> {
    let mut sets: Vec<&Arc<ListenerSet>> = input
        .listener_sets
        .iter()
        .filter(|s| {
            let parent = &s.spec.parent_ref;
            parent.group.as_deref().unwrap_or(GATEWAY_GROUP) == GATEWAY_GROUP
                && parent.kind.as_deref().unwrap_or(KIND_GATEWAY) == KIND_GATEWAY
                && gateways.contains(&parent_gateway_key(s))
        })
        .collect();
    sets.sort_by_cached_key(|s| age_key(&s.metadata));
    sets
}

/// The Gateway a ListenerSet's `parentRef` names (its own namespace by default).
fn parent_gateway_key(set: &ListenerSet) -> GatewayKey {
    let parent = &set.spec.parent_ref;
    ObjectKey::new(
        parent
            .namespace
            .clone()
            .or_else(|| set.metadata.namespace.clone())
            .unwrap_or_default(),
        parent.name.clone(),
    )
}

/// A ListenerSet listener as a Gateway listener: the fields are the same.
fn gateway_listener(entry: &ListenerSetListeners) -> GatewayListeners {
    serde_json::to_value(entry)
        .ok()
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_else(|| GatewayListeners {
            name: entry.name.clone(),
            port: entry.port,
            protocol: entry.protocol.clone(),
            ..Default::default()
        })
}

/// Whether the Gateway's `allowedListeners` lets ListenerSets of `namespace` attach
/// (by default none may).
fn listener_sets_allowed(input: &TranslateInput<'_>, gateway: &Gateway, namespace: &str) -> bool {
    let namespaces = gateway
        .spec
        .allowed_listeners
        .as_ref()
        .and_then(|a| a.namespaces.as_ref());
    let from = namespaces
        .and_then(|n| n.from.clone())
        .unwrap_or(GatewayAllowedListenersNamespacesFrom::None);
    match from {
        GatewayAllowedListenersNamespacesFrom::All => true,
        GatewayAllowedListenersNamespacesFrom::Same => {
            gateway.metadata.namespace.as_deref() == Some(namespace)
        }
        GatewayAllowedListenersNamespacesFrom::Selector => {
            let Some(selector) = namespaces.and_then(|n| n.selector.as_ref()) else {
                return false;
            };
            let expressions = selector.match_expressions.iter().flatten().map(|e| {
                (
                    e.key.as_str(),
                    e.operator.as_str(),
                    e.values.as_deref().unwrap_or_default(),
                )
            });
            namespace_labels_match(
                input,
                namespace,
                selector.match_labels.as_ref(),
                expressions,
            )
        }
        GatewayAllowedListenersNamespacesFrom::None => false,
    }
}

/// What became of a ListenerSet of one of our Gateways.
#[derive(Clone, Debug)]
enum SetState {
    /// The Gateway's `allowedListeners` does not select its namespace.
    NotAllowed,
    /// The Gateway is not accepted.
    ParentNotAccepted,
    /// Its listeners were evaluated: their indices and how many are valid. With none
    /// valid the ListenerSet is not accepted and routes do not attach to it.
    Evaluated { indices: Vec<usize>, valid: usize },
}

// ---- server groups ----

/// Where the listeners of a Gateway are programmed.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Placement {
    /// On the servers of `options.groups[i]`, which no other Gateway has.
    Group(usize),
    /// On the servers of the shared group, merged with the other Gateways there.
    Shared,
    /// Nowhere: the reason and message of the Gateway's `Programmed` condition.
    Unplaced(&'static str, String),
    /// `spec.addresses` has a type that is not supported: the Gateway is not accepted.
    Unsupported(String),
}

#[derive(Clone, Debug)]
struct Assigned {
    placement: Placement,
    /// The addresses `spec.addresses` asks for; `None` when it asks for none.
    requested: Option<Vec<String>>,
}

/// The values of `spec.addresses` (each `IPAddress` or `Hostname`), or why the
/// Gateway can not be accepted. Entries without a value ask for no particular address.
fn requested_addresses(gateway: &Gateway) -> Result<Vec<String>, String> {
    let mut values = Vec::new();
    for address in gateway.spec.addresses.iter().flatten() {
        let kind = address.r#type.as_deref().unwrap_or("IPAddress");
        if kind != "IPAddress" && kind != "Hostname" {
            return Err(format!("address type {kind} is not supported"));
        }
        if let Some(value) = address.value.as_deref().filter(|v| !v.is_empty()) {
            values.push(value.to_string());
        }
    }
    Ok(dedup(values))
}

/// The placement of every Gateway (`gateways` oldest first):
///
/// 1. A Gateway whose `spec.addresses` are all addresses of one group gets that group
///    (shared with other Gateways asking for it), or the shared group when they are
///    all shared addresses; otherwise it is not programmed (`AddressNotUsable`).
///    Groups asked for this way are given to no other Gateway.
/// 2. A Gateway whose `status.addresses` are the addresses of a group keeps it, so a
///    restart or a new leader does not move Gateways.
/// 3. The other Gateways, oldest first, take the free groups in config order, each the
///    first one with a server or stream for every listener port (see [`group_serves`]).
/// 4. The rest go to the shared group; with groups configured and no shared address,
///    they are not programmed (`AddressNotAssigned`).
fn assign_groups(
    options: &TranslateOptions,
    servers: &[ServerInfo],
    streams: &[StreamInfo],
    gateways: &[&Arc<Gateway>],
) -> Vec<Assigned> {
    let groups = &options.groups;
    let shared = groups.is_empty() || !options.addresses.is_empty();
    let mut taken = vec![false; groups.len()];
    let mut out: Vec<Option<Assigned>> = Vec::with_capacity(gateways.len());
    for gateway in gateways {
        let assigned = match requested_addresses(gateway) {
            Err(message) => Some(Assigned {
                placement: Placement::Unsupported(message),
                requested: None,
            }),
            Ok(requested) if requested.is_empty() => None,
            Ok(requested) => {
                let within = |list: &[String]| requested.iter().all(|a| list.contains(a));
                let placement = if let Some(gi) = groups.iter().position(|g| within(&g.addresses)) {
                    taken[gi] = true;
                    Placement::Group(gi)
                } else if shared && within(&options.addresses) {
                    Placement::Shared
                } else {
                    let known = |a: &&String| {
                        options.addresses.contains(a)
                            || groups.iter().any(|g| g.addresses.contains(a))
                    };
                    let message = match requested.iter().find(|a| !known(a)) {
                        Some(a) => format!(
                            "address {a} is not one of the addresses this controller serves on"
                        ),
                        None => format!(
                            "addresses {} are not addresses of one server group",
                            requested.join(", ")
                        ),
                    };
                    Placement::Unplaced("AddressNotUsable", message)
                };
                Some(Assigned {
                    placement,
                    requested: Some(requested),
                })
            }
        };
        out.push(assigned);
    }
    // Sticky: the group the Gateway's published addresses belong to.
    for (i, gateway) in gateways.iter().enumerate() {
        if out[i].is_some() {
            continue;
        }
        let current: BTreeSet<&str> = gateway
            .status
            .as_ref()
            .and_then(|s| s.addresses.as_ref())
            .into_iter()
            .flatten()
            .map(|a| a.value.as_str())
            .collect();
        if current.is_empty() {
            continue;
        }
        let sticky = (0..groups.len()).find(|&gi| {
            !taken[gi]
                && groups[gi]
                    .addresses
                    .iter()
                    .map(String::as_str)
                    .collect::<BTreeSet<_>>()
                    == current
        });
        if let Some(gi) = sticky {
            taken[gi] = true;
            out[i] = Some(Assigned {
                placement: Placement::Group(gi),
                requested: None,
            });
        }
    }
    out.into_iter()
        .zip(gateways)
        .map(|(assigned, gateway)| {
            assigned.unwrap_or_else(|| {
                let free = (0..groups.len()).find(|&gi| {
                    !taken[gi] && group_serves(options, &groups[gi], servers, streams, gateway)
                });
                let placement = match free {
                    Some(gi) => {
                        taken[gi] = true;
                        Placement::Group(gi)
                    }
                    None if shared => Placement::Shared,
                    None => Placement::Unplaced(
                        "AddressNotAssigned",
                        format!(
                            "all {} server groups are in use by older Gateways and no shared address is configured",
                            groups.len()
                        ),
                    ),
                };
                Assigned {
                    placement,
                    requested: None,
                }
            })
        })
        .collect()
}

/// Whether `group` has a server for every HTTP and HTTPS listener port of `gateway` and,
/// with `l4_routes`, a stream for every TLS and TCP one: a free group that does not is
/// left to another Gateway, so the Gateway's listeners are not `PortUnavailable` there.
fn group_serves(
    options: &TranslateOptions,
    group: &crate::config::GatewayGroup,
    servers: &[ServerInfo],
    streams: &[StreamInfo],
    gateway: &Gateway,
) -> bool {
    gateway.spec.listeners.iter().all(|l| {
        let Ok(port) = u16::try_from(l.port) else {
            return true;
        };
        let mapped = group.ports.get(&port).copied().unwrap_or(port);
        match l.protocol.as_str() {
            "HTTP" | "HTTPS" => {
                let port = group.server_ports.get(&mapped).copied().unwrap_or(mapped);
                servers
                    .iter()
                    .any(|s| group.servers.contains(&s.name) && s.ports.contains(&port))
            }
            "TLS" | "TCP" if options.l4_routes => streams
                .iter()
                .any(|s| group.streams.contains(&s.name) && s.ports.contains(&mapped)),
            _ => true,
        }
    })
}

/// Whether a stored server belongs to the shared group: listed in `servers` (every
/// server when empty) or generated, and in no group.
fn shared_server(options: &TranslateOptions, name: &str) -> bool {
    (options.servers.is_empty() || options.servers.iter().any(|s| s == name) || is_owned(name))
        && !options
            .groups
            .iter()
            .any(|g| g.servers.iter().any(|s| s == name))
}

/// Whether a stored stream belongs to the shared group: listed in `streams` (every
/// stream when empty) or generated, and in no group.
fn shared_stream(options: &TranslateOptions, name: &str) -> bool {
    (options.streams.is_empty() || options.streams.iter().any(|s| s == name) || is_owned(name))
        && !options
            .groups
            .iter()
            .any(|g| g.streams.iter().any(|s| s == name))
}

/// The servers and streams a placement programs listeners on.
struct Place<'s> {
    servers: Vec<&'s ServerInfo>,
    streams: Vec<&'s StreamInfo>,
    /// Listener port -> server or stream port (groups only).
    ports: Option<&'s BTreeMap<u16, u16>>,
    /// Port -> server port for HTTP and HTTPS listeners only (`server_ports` of the
    /// shared group or of the group), applied after `ports`.
    server_ports: Option<&'s BTreeMap<u16, u16>>,
}

fn placement_servers<'s>(input: &TranslateInput<'s>, placement: &Placement) -> Option<Place<'s>> {
    let options = input.options;
    match placement {
        Placement::Group(gi) => {
            let group = options.groups.get(*gi)?;
            Some(Place {
                servers: input
                    .servers
                    .iter()
                    .filter(|s| group.servers.contains(&s.name))
                    .collect(),
                streams: input
                    .streams
                    .iter()
                    .filter(|s| group.streams.contains(&s.name))
                    .collect(),
                ports: Some(&group.ports),
                server_ports: Some(&group.server_ports),
            })
        }
        Placement::Shared => Some(Place {
            servers: input
                .servers
                .iter()
                .filter(|s| shared_server(options, &s.name))
                .collect(),
            streams: input
                .streams
                .iter()
                .filter(|s| shared_stream(options, &s.name))
                .collect(),
            ports: None,
            server_ports: Some(&options.server_ports),
        }),
        Placement::Unplaced(..) | Placement::Unsupported(_) => None,
    }
}

/// The object that defines a listener: a Gateway or a ListenerSet.
#[derive(Clone, Debug)]
struct Owner {
    /// The Gateway the listener belongs to (a ListenerSet's parent).
    gateway: GatewayKey,
    namespace: String,
    /// [`KIND_GATEWAY`] or [`KIND_LISTENER_SET`] (ReferenceGrants name it).
    kind: &'static str,
}

/// What Pingap does with the connections of a TLS or TCP listener (`l4_routes`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum L4Mode {
    /// TLS terminated with the listener's certificates: a stream with
    /// `global_certificates`, routed by SNI.
    Terminate,
    /// TLS forwarded as it is, routed by the SNI of the ClientHello.
    Passthrough,
    /// TCP forwarded as it is to the stream's `upstream`.
    Tcp,
}

/// One listener of one of our Gateways or of one of their ListenerSets, evaluated.
struct Listener<'a> {
    owner: Owner,
    spec: &'a GatewayListeners,
    /// Lowercase; `None` for any host (always for TCP).
    hostname: Option<String>,
    /// Pingap serves its certificates: HTTPS, or TLS in `Terminate` mode.
    tls: bool,
    /// HTTP or HTTPS, and with `l4_routes` TLS or TCP.
    supported_protocol: bool,
    /// TLS or TCP: programmed on Pingap streams instead of servers.
    l4: Option<L4Mode>,
    /// The Gateway has servers, and a ListenerSet listener's ListenerSet is accepted.
    active: bool,
    /// The Pingap servers it is programmed on, or the streams for a TLS or TCP listener.
    servers: Vec<String>,
    supported_kinds: Vec<GatewayStatusListenersSupportedKinds>,
    /// `Err((reason, message))`: not accepted.
    accepted: Result<(), (&'static str, String)>,
    conflicted: Option<(&'static str, String)>,
    resolved: Result<(), (&'static str, String)>,
    /// The usable certificates: Secret, `tls.crt`, `tls.key`.
    certs: Vec<(SecretKey, String, String)>,
    /// Generated servers of `servers` Pingap does not listen with yet (it binds them
    /// when it starts).
    pending: Vec<String>,
    /// The client certificate validation it asks for (an HTTPS listener).
    client_auth: Option<ClientAuth>,
    /// Servers of `servers` whose client certificate validation Pingap does not apply
    /// yet (it reads it when it starts).
    pending_auth: Vec<String>,
    /// Its client certificate validation is set on the certificates of its hostname
    /// (`client_auth_per_certificate`), instead of on its servers or as well.
    cert_auth: bool,
    attached: BTreeSet<(RouteKind, RouteKey)>,
    /// The accepted routes attached so far (oldest first) and their hosts here.
    served: Vec<(RouteKind, RouteKey, Vec<Option<String>>)>,
}

impl Listener<'_> {
    /// Routes may attach to it.
    fn attachable(&self) -> bool {
        self.accepted.is_ok() && self.conflicted.is_none() && !self.supported_kinds.is_empty()
    }

    /// Its routes become locations.
    fn programmed(&self) -> bool {
        self.attachable() && self.active && (!self.tls || !self.certs.is_empty())
    }

    /// Accepted, not conflicted and every reference resolved (what a ListenerSet
    /// needs at least one of to be accepted).
    fn valid(&self) -> bool {
        self.accepted.is_ok() && self.conflicted.is_none() && self.resolved.is_ok()
    }

    /// In use, so a later listener of a ListenerSet that is not distinct from it is
    /// conflicted.
    fn claims_port(&self) -> bool {
        self.supported_protocol && self.accepted.is_ok() && self.conflicted.is_none()
    }

    /// Routes of `kind` may attach to it.
    fn allows(&self, kind: RouteKind) -> bool {
        self.supported_kinds.iter().any(|k| k.kind == kind.as_str())
    }
}

/// `place`: the servers of the Gateway; `None` when it has none (the listener is
/// checked but not programmed).
fn evaluate_listener<'a>(
    input: &TranslateInput<'_>,
    owner: Owner,
    gateway: &Gateway,
    spec: &'a GatewayListeners,
    place: Option<&Place<'_>>,
) -> Listener<'a> {
    let l4 = match (spec.protocol.as_str(), input.options.l4_routes) {
        ("TLS", true) if is_passthrough(spec) => Some(L4Mode::Passthrough),
        ("TLS", true) => Some(L4Mode::Terminate),
        ("TCP", true) => Some(L4Mode::Tcp),
        _ => None,
    };
    // A TCP listener matches no hostname: Pingap sees none.
    let hostname = spec
        .hostname
        .as_deref()
        .filter(|h| !h.is_empty() && l4 != Some(L4Mode::Tcp))
        .map(str::to_ascii_lowercase);
    let tls = terminates_tls(spec, input.options.l4_routes);
    let supported_protocol = spec.protocol == "HTTPS" || spec.protocol == "HTTP" || l4.is_some();
    let mut listener = Listener {
        owner,
        spec,
        hostname,
        tls,
        supported_protocol,
        l4,
        active: place.is_some(),
        servers: Vec::new(),
        supported_kinds: Vec::new(),
        accepted: Ok(()),
        conflicted: None,
        resolved: Ok(()),
        certs: Vec::new(),
        pending: Vec::new(),
        client_auth: None,
        pending_auth: Vec::new(),
        cert_auth: false,
        attached: BTreeSet::new(),
        served: Vec::new(),
    };
    if !supported_protocol {
        listener.accepted = Err((
            "UnsupportedProtocol",
            format!("protocol {} is not supported", spec.protocol),
        ));
        let kinds = spec.allowed_routes.as_ref().and_then(|a| a.kinds.as_ref());
        if let Some(kinds) = kinds.filter(|k| !k.is_empty()) {
            let invalid: Vec<String> = kinds
                .iter()
                .map(|k| format!("{}/{}", k.group.as_deref().unwrap_or(GATEWAY_GROUP), k.kind))
                .collect();
            listener.resolved = Err((
                "InvalidRouteKinds",
                format!(
                    "route kinds {} are not supported on protocol {}",
                    invalid.join(", "),
                    spec.protocol
                ),
            ));
        }
        return listener;
    }

    let port = u16::try_from(spec.port)
        .ok()
        .map(|p| place.and_then(|pl| pl.ports?.get(&p).copied()).unwrap_or(p));
    if let Some(mode) = l4 {
        return evaluate_l4_listener(input, listener, gateway, mode, port, place);
    }
    let port = port.map(|p| {
        place
            .and_then(|pl| pl.server_ports?.get(&p).copied())
            .unwrap_or(p)
    });

    // Route kinds. GRPCRoutes need HTTP/2 from the client: every server the listener
    // is programmed on must set `enabled_h2`.
    let matching: Vec<&ServerInfo> = place
        .map(|pl| pl.servers.as_slice())
        .unwrap_or_default()
        .iter()
        .copied()
        .filter(|s| port.is_some_and(|p| s.ports.contains(&p)) && s.tls == tls)
        .collect();
    let without_h2: Vec<&str> = matching
        .iter()
        .filter(|s| !s.h2)
        .map(|s| s.name.as_str())
        .collect();
    let kinds = spec.allowed_routes.as_ref().and_then(|a| a.kinds.as_ref());
    match kinds.filter(|k| !k.is_empty()) {
        None => {
            listener.supported_kinds.push(route_kind(KIND_HTTP_ROUTE));
            if without_h2.is_empty() {
                listener.supported_kinds.push(route_kind(KIND_GRPC_ROUTE));
            }
        }
        Some(kinds) => {
            let mut invalid = Vec::new();
            let mut no_h2 = false;
            for kind in kinds {
                let group = kind.group.as_deref().unwrap_or(GATEWAY_GROUP);
                let known = group == GATEWAY_GROUP
                    && (kind.kind == KIND_HTTP_ROUTE || kind.kind == KIND_GRPC_ROUTE);
                if !known {
                    invalid.push(format!("{group}/{}", kind.kind));
                } else if kind.kind == KIND_GRPC_ROUTE && !without_h2.is_empty() {
                    no_h2 = true;
                } else if !listener.supported_kinds.iter().any(|k| k.kind == kind.kind) {
                    listener.supported_kinds.push(route_kind(&kind.kind));
                }
            }
            let mut problems = Vec::new();
            if !invalid.is_empty() {
                problems.push(format!(
                    "route kinds {} are not supported",
                    invalid.join(", ")
                ));
            }
            if no_h2 {
                problems.push(format!(
                    "GRPCRoutes need HTTP/2, which the Pingap server(s) {} do not enable \
                     (enabled_h2)",
                    without_h2.join(", ")
                ));
            }
            if !problems.is_empty() {
                listener.resolved = Err(("InvalidRouteKinds", problems.join("; ")));
            }
        }
    }

    if let Some(host) = &listener.hostname
        && let Err(reason) = valid_host(host)
    {
        listener.accepted = Err(("UnsupportedValue", format!("hostname {host:?} {reason}")));
        return listener;
    }

    listener.servers = matching.iter().map(|s| s.name.clone()).collect();
    listener.pending = matching
        .iter()
        .filter(|s| !s.live)
        .map(|s| s.name.clone())
        .collect();
    if place.is_some() && listener.servers.is_empty() {
        listener.accepted = Err((
            "PortUnavailable",
            format!(
                "no Pingap {} server listens on port {}",
                if tls { "TLS" } else { "plain HTTP" },
                port.map_or_else(|| spec.port.to_string(), |p| p.to_string())
            ),
        ));
        return listener;
    }

    if tls {
        if is_passthrough(spec) {
            listener.accepted = Err((
                "UnsupportedValue",
                "TLS passthrough is not supported on an HTTPS listener".into(),
            ));
            return listener;
        }
        resolve_certificates(input, &mut listener, gateway);
    }
    listener
}

/// A TLS or TCP listener (`l4_routes`): its route kind, and the Pingap streams on its
/// port (`port`, mapped by the group) that terminate TLS for `Terminate`, or forward
/// the bytes as they are for `Passthrough` and TCP.
fn evaluate_l4_listener<'a>(
    input: &TranslateInput<'_>,
    mut listener: Listener<'a>,
    gateway: &Gateway,
    mode: L4Mode,
    port: Option<u16>,
    place: Option<&Place<'_>>,
) -> Listener<'a> {
    let spec = listener.spec;
    let own_kind = if mode == L4Mode::Tcp {
        KIND_TCP_ROUTE
    } else {
        KIND_TLS_ROUTE
    };
    let kinds = spec.allowed_routes.as_ref().and_then(|a| a.kinds.as_ref());
    match kinds.filter(|k| !k.is_empty()) {
        None => listener.supported_kinds.push(route_kind(own_kind)),
        Some(kinds) => {
            let mut invalid = Vec::new();
            for kind in kinds {
                let group = kind.group.as_deref().unwrap_or(GATEWAY_GROUP);
                if group != GATEWAY_GROUP || kind.kind != own_kind {
                    invalid.push(format!("{group}/{}", kind.kind));
                } else if listener.supported_kinds.is_empty() {
                    listener.supported_kinds.push(route_kind(own_kind));
                }
            }
            if !invalid.is_empty() {
                listener.resolved = Err((
                    "InvalidRouteKinds",
                    format!(
                        "route kinds {} are not supported on protocol {}",
                        invalid.join(", "),
                        spec.protocol
                    ),
                ));
            }
        }
    }

    if let Some(host) = &listener.hostname
        && let Err(reason) = valid_host(host)
    {
        listener.accepted = Err(("UnsupportedValue", format!("hostname {host:?} {reason}")));
        return listener;
    }

    let terminate = mode == L4Mode::Terminate;
    let matching: Vec<&StreamInfo> = place
        .map(|pl| pl.streams.as_slice())
        .unwrap_or_default()
        .iter()
        .copied()
        .filter(|s| port.is_some_and(|p| s.ports.contains(&p)) && s.terminate == terminate)
        .collect();
    listener.servers = matching.iter().map(|s| s.name.clone()).collect();
    listener.pending = matching
        .iter()
        .filter(|s| !s.live)
        .map(|s| s.name.clone())
        .collect();
    if place.is_some() && listener.servers.is_empty() {
        listener.accepted = Err((
            "PortUnavailable",
            format!(
                "no Pingap stream {} listens on port {}",
                if terminate {
                    "that terminates TLS (global_certificates)"
                } else {
                    "that forwards TLS and TCP as they are (no global_certificates)"
                },
                port.map_or_else(|| spec.port.to_string(), |p| p.to_string())
            ),
        ));
        return listener;
    }
    if terminate {
        resolve_certificates(input, &mut listener, gateway);
    }
    listener
}

/// Resolves the client certificate validation of an HTTPS listener (see
/// [`resolve_client_validation`]) and the `certificateRefs` of a listener that
/// terminates TLS into `listener.certs`.
fn resolve_certificates(
    input: &TranslateInput<'_>,
    listener: &mut Listener<'_>,
    gateway: &Gateway,
) {
    let spec = listener.spec;
    if spec.protocol == "HTTPS" {
        resolve_client_validation(input, listener, gateway);
    }
    {
        let listener_tls = spec.tls.as_ref();
        let refs = listener_tls.and_then(|t| t.certificate_refs.as_ref());
        let mut problem: Option<(&'static str, String)> = None;
        let mut note = |reason: &'static str, message: String| {
            if problem.is_none() {
                problem = Some((reason, message));
            }
        };
        let refs: Vec<_> = refs.into_iter().flatten().collect();
        if refs.is_empty() {
            note("InvalidCertificateRef", "no certificateRefs".into());
        }
        for r in refs {
            let group = r.group.as_deref().unwrap_or("");
            let kind = r.kind.as_deref().unwrap_or(KIND_SECRET);
            if !group.is_empty() || kind != KIND_SECRET {
                note(
                    "InvalidCertificateRef",
                    format!("certificateRef {group}/{kind} {} is not a Secret", r.name),
                );
                continue;
            }
            let owner = &listener.owner;
            let secret = SecretKey::new(
                r.namespace
                    .clone()
                    .unwrap_or_else(|| owner.namespace.clone()),
                r.name.clone(),
            );
            if secret.namespace != owner.namespace
                && !granted(
                    input.grants,
                    &owner.namespace,
                    owner.kind,
                    &secret.namespace,
                    KIND_SECRET,
                    &secret.name,
                )
            {
                note(
                    "RefNotPermitted",
                    format!("no ReferenceGrant allows a reference to Secret {secret}"),
                );
                continue;
            }
            let Some(object) = input.secrets.get(&secret) else {
                note(
                    "InvalidCertificateRef",
                    format!("Secret {secret} does not exist"),
                );
                continue;
            };
            match tls::certificate_from_secret(object) {
                Ok((cert, key)) => listener.certs.push((secret, cert, key)),
                Err(reason) => note(
                    "InvalidCertificateRef",
                    format!("Secret {secret}: {reason}"),
                ),
            }
        }
        if let Some(problem) = problem
            && listener.resolved.is_ok()
        {
            listener.resolved = Err(problem);
        }
    }
}

/// A `caCertificateRefs` entry of `spec.tls.frontend`.
struct CaRef<'g> {
    group: &'g str,
    kind: &'g str,
    name: &'g str,
    namespace: Option<&'g str>,
}

/// One client certificate validation of `spec.tls.frontend`.
struct FrontendValidation<'g> {
    refs: Vec<CaRef<'g>>,
    /// `AllowInsecureFallback`.
    insecure: bool,
}

/// The `validation` of `default` or of a `perPort` entry: the two have the same fields
/// in different generated types.
macro_rules! frontend_validation_of {
    ($v:expr, $insecure:expr) => {
        FrontendValidation {
            refs: $v
                .ca_certificate_refs
                .iter()
                .map(|r| CaRef {
                    group: &r.group,
                    kind: &r.kind,
                    name: &r.name,
                    namespace: r.namespace.as_deref(),
                })
                .collect(),
            insecure: $v.mode == Some($insecure),
        }
    };
}

/// The client certificate validation of the HTTPS listeners of `gateway` on `port`: the
/// `perPort` entry of the port (none when it has no `validation`), else `default`.
fn frontend_validation(gateway: &Gateway, port: i32) -> Option<FrontendValidation<'_>> {
    let frontend = gateway.spec.tls.as_ref()?.frontend.as_ref()?;
    match frontend.per_port.iter().flatten().find(|p| p.port == port) {
        Some(entry) => entry.tls.validation.as_ref().map(|v| {
            frontend_validation_of!(
                v,
                GatewayTlsFrontendPerPortTlsValidationMode::AllowInsecureFallback
            )
        }),
        None => frontend.default.validation.as_ref().map(|v| {
            frontend_validation_of!(
                v,
                GatewayTlsFrontendDefaultValidationMode::AllowInsecureFallback
            )
        }),
    }
}

/// Every client certificate validation of `gateway`: `default` and the `perPort` ones.
fn frontend_validations(gateway: &Gateway) -> Vec<FrontendValidation<'_>> {
    let Some(frontend) = gateway.spec.tls.as_ref().and_then(|t| t.frontend.as_ref()) else {
        return Vec::new();
    };
    let default = frontend.default.validation.as_ref().map(|v| {
        frontend_validation_of!(
            v,
            GatewayTlsFrontendDefaultValidationMode::AllowInsecureFallback
        )
    });
    let per_port = frontend.per_port.iter().flatten().filter_map(|entry| {
        entry.tls.validation.as_ref().map(|v| {
            frontend_validation_of!(
                v,
                GatewayTlsFrontendPerPortTlsValidationMode::AllowInsecureFallback
            )
        })
    });
    default.into_iter().chain(per_port).collect()
}

/// The client certificate validation of an HTTPS listener into `listener.client_auth`:
/// the `ca.crt` bundles of its valid ConfigMap references (in another namespace only
/// with a ReferenceGrant to the Gateway). An invalid reference makes `ResolvedRefs`
/// false (`InvalidCACertificateKind`, `RefNotPermitted` or `InvalidCACertificateRef`);
/// without a valid one the listener is not accepted (`NoValidCACertificate`).
fn resolve_client_validation(
    input: &TranslateInput<'_>,
    listener: &mut Listener<'_>,
    gateway: &Gateway,
) {
    let Some(validation) = frontend_validation(gateway, listener.spec.port) else {
        return;
    };
    let namespace = gateway.metadata.namespace.clone().unwrap_or_default();
    let mut bundle = String::new();
    let mut problems: Vec<(&'static str, String)> = Vec::new();
    for r in &validation.refs {
        if !r.group.is_empty() || r.kind != KIND_CONFIG_MAP {
            let shown = if r.group.is_empty() {
                r.kind.to_string()
            } else {
                format!("{}/{}", r.group, r.kind)
            };
            problems.push((
                "InvalidCACertificateKind",
                format!(
                    "caCertificateRef {} has the unsupported kind {shown} (only ConfigMap)",
                    r.name
                ),
            ));
            continue;
        }
        let key = ConfigMapKey::new(r.namespace.unwrap_or(&namespace), r.name);
        if key.namespace != namespace
            && !granted(
                input.grants,
                &namespace,
                KIND_GATEWAY,
                &key.namespace,
                KIND_CONFIG_MAP,
                &key.name,
            )
        {
            problems.push((
                "RefNotPermitted",
                format!("no ReferenceGrant allows a reference to ConfigMap {key}"),
            ));
            continue;
        }
        let Some(object) = input.config_maps.get(&key) else {
            problems.push((
                "InvalidCACertificateRef",
                format!("ConfigMap {key} does not exist"),
            ));
            continue;
        };
        let Some(text) = object.data.as_ref().and_then(|d| d.get(CA_CERT_KEY)) else {
            problems.push((
                "InvalidCACertificateRef",
                format!("ConfigMap {key} has no {CA_CERT_KEY}"),
            ));
            continue;
        };
        match tls::ca_bundle(text) {
            Ok(pem) => bundle.push_str(&pem),
            Err(reason) => problems.push((
                "InvalidCACertificateRef",
                format!("{CA_CERT_KEY} of ConfigMap {key}: {reason}"),
            )),
        }
    }
    let message = problems
        .iter()
        .map(|(_, m)| m.as_str())
        .collect::<Vec<_>>()
        .join("; ");
    if let Some((reason, _)) = problems.first()
        && listener.resolved.is_ok()
    {
        listener.resolved = Err((reason, format!("client certificate validation: {message}")));
    }
    if bundle.is_empty() {
        listener.accepted = Err((
            "NoValidCACertificate",
            format!("no valid CA certificate for client certificate validation: {message}"),
        ));
        return;
    }
    listener.client_auth = Some(ClientAuth {
        ca: bundle,
        optional: validation.insecure,
    });
}

/// The client certificate validation each Pingap server is set to, and the listener
/// that set it.
type ServerClaims = BTreeMap<String, (Option<ClientAuth>, String)>;

/// Whether `l` is an HTTPS listener that takes part in the client certificate claims.
fn claims_client_auth(l: &Listener<'_>) -> bool {
    l.active && l.tls && l.l4.is_none() && l.accepted.is_ok() && l.conflicted.is_none()
}

/// `name of Gateway ns/gw` or `name of a ListenerSet ...` for messages.
fn listener_label(l: &Listener<'_>) -> String {
    if l.owner.kind == KIND_GATEWAY {
        format!("{} of Gateway {}", l.spec.name, l.owner.gateway)
    } else {
        format!(
            "{} of a ListenerSet in namespace {} (Gateway {})",
            l.spec.name, l.owner.namespace, l.owner.gateway
        )
    }
}

/// Whether two listener hostnames (`None`: any host) can match one name.
fn hostnames_overlap(a: Option<&str>, b: Option<&str>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => hostname_claims(a, b) || hostname_claims(b, a),
        _ => true,
    }
}

/// The client certificate validation a listener that serves the stored certificates
/// asks for: an accepted HTTPS listener its own, a TLS listener in `Terminate` mode
/// none (the provider never sets one on a stream). `None` for any other listener.
fn certificate_client_auth<'l>(l: &'l Listener<'_>) -> Option<Option<&'l ClientAuth>> {
    if claims_client_auth(l) {
        return Some(l.client_auth.as_ref());
    }
    let terminates = l.active
        && l.tls
        && l.l4 == Some(L4Mode::Terminate)
        && l.accepted.is_ok()
        && l.conflicted.is_none();
    terminates.then_some(None)
}

/// Whether listener `i` may set its client certificate validation on the certificates
/// of its hostname. Pingap's certificate store is one for all servers and streams, so
/// the validation applies to every handshake whose SNI the hostname matches, on any
/// port: every other listener whose hostname overlaps it must ask for the same one. A
/// listener without hostname overlaps every other one and never may.
fn can_set_on_certificates(listeners: &[Listener<'_>], i: usize) -> Result<(), String> {
    let l = &listeners[i];
    let Some(host) = l.hostname.as_deref() else {
        return Err("it has no hostname".into());
    };
    let wanted = l.client_auth.as_ref();
    for (j, other) in listeners.iter().enumerate() {
        if j == i || !hostnames_overlap(Some(host), other.hostname.as_deref()) {
            continue;
        }
        if let Some(theirs) = certificate_client_auth(other)
            && theirs != wanted
        {
            return Err(format!(
                "listener {} has an overlapping hostname and asks for {}",
                listener_label(other),
                match theirs {
                    None => "no client certificate validation",
                    Some(_) => "another client certificate validation",
                }
            ));
        }
    }
    Ok(())
}

/// Sets the client certificate validation of each Pingap server from the accepted
/// HTTPS listeners on it, which are in precedence order (oldest Gateway first, its own
/// listeners before its ListenerSets'):
///
/// - a listener that asks for validation on a server whose `tls_client_ca` was set by
///   hand is not accepted;
/// - a listener that asks for no validation always wins its servers, so turning
///   validation on for one Gateway never takes a shared server away from the others;
/// - otherwise the oldest listener's validation wins.
///
/// A listener that does not get what it asks for on one of its servers sets it on the
/// certificates of its hostname instead (`per_certificate`, see
/// [`can_set_on_certificates`]), and then claims no server; one that gets it sets it on
/// both when it may. Otherwise it is not accepted
/// (`ClientCertificateValidationConflict`): its routes do not attach, so nothing is
/// served without the validation it asks for. Repeated until no listener changes, as
/// one that drops out no longer claims its other servers.
fn claim_client_auth(
    servers: &[ServerInfo],
    listeners: &mut [Listener<'_>],
    per_certificate: bool,
) -> ServerClaims {
    for l in listeners.iter_mut() {
        if !claims_client_auth(l) || l.client_auth.is_none() {
            continue;
        }
        let by_hand = l.servers.iter().find(|name| {
            servers
                .iter()
                .any(|s| &s.name == *name && s.client_auth == StoredClientAuth::ByHand)
        });
        if let Some(name) = by_hand {
            l.accepted = Err((
                REASON_CLIENT_VALIDATION_CONFLICT,
                format!(
                    "Pingap server {name} has a tls_client_ca set by hand, which the \
                     controller does not change; put this Gateway in a server group of its own"
                ),
            ));
        }
    }
    let claims = loop {
        let mut claims = ServerClaims::new();
        // No validation first: it wins every server it is asked for on.
        for wants_none in [true, false] {
            for l in listeners.iter() {
                if !claims_client_auth(l) || l.cert_auth || l.client_auth.is_none() != wants_none {
                    continue;
                }
                for name in &l.servers {
                    claims
                        .entry(name.clone())
                        .or_insert_with(|| (l.client_auth.clone(), listener_label(l)));
                }
            }
        }
        let mut changed = false;
        for i in 0..listeners.len() {
            let l = &listeners[i];
            if !claims_client_auth(l) || l.cert_auth {
                continue;
            }
            let lost = l.servers.iter().find_map(|name| {
                claims
                    .get(name)
                    .filter(|(claimed, _)| *claimed != l.client_auth)
                    .map(|(claimed, by)| (name, claimed, by))
            });
            let Some((name, claimed, by)) = lost else {
                continue;
            };
            let mut message = format!(
                "Pingap server {name} is shared with listener {by}, which asks for {}; \
                 client certificate validation is set per Pingap server",
                match claimed {
                    None => "no client certificate validation",
                    Some(_) => "another client certificate validation",
                }
            );
            let on_certificates = if per_certificate {
                can_set_on_certificates(listeners, i)
            } else {
                Err(String::new())
            };
            changed = true;
            match on_certificates {
                Ok(()) => listeners[i].cert_auth = true,
                Err(why) => {
                    if per_certificate {
                        message.push_str(&format!(
                            ", and it can not be set on the certificates of this listener: {why}"
                        ));
                    }
                    message.push_str(": put this Gateway in a server group of its own");
                    listeners[i].accepted = Err((REASON_CLIENT_VALIDATION_CONFLICT, message));
                }
            }
        }
        if !changed {
            break claims;
        }
    };
    // A listener that got its validation on its servers sets it on its certificates as
    // well when it may, so it does not move between the two as other listeners come and
    // go: the writer puts certificates before servers, and removing one before the
    // other is applied would leave its hostname without validation for a moment.
    if per_certificate {
        for i in 0..listeners.len() {
            let l = &listeners[i];
            if claims_client_auth(l)
                && !l.cert_auth
                && l.client_auth.is_some()
                && can_set_on_certificates(listeners, i).is_ok()
            {
                listeners[i].cert_auth = true;
            }
        }
    }
    claims
}

/// The servers of each accepted HTTPS listener whose stored client certificate
/// validation is not the one claimed for it, or not applied by Pingap yet.
fn mark_pending_client_auth(
    servers: &[ServerInfo],
    listeners: &mut [Listener<'_>],
    claims: &ServerClaims,
) {
    for l in listeners.iter_mut() {
        if !(l.tls && l.l4.is_none() && l.accepted.is_ok() && l.conflicted.is_none()) {
            continue;
        }
        // Pingap applies a certificate's validation without a restart.
        if l.cert_auth {
            l.pending_auth.clear();
            continue;
        }
        let pending: Vec<String> = l
            .servers
            .iter()
            .filter(|name| !l.pending.contains(name))
            .filter(|name| {
                let wanted = claims.get(*name).and_then(|(c, _)| c.as_ref());
                let stored = servers.iter().find(|s| &s.name == *name);
                match stored.map(|s| &s.client_auth) {
                    None | Some(StoredClientAuth::ByHand) => false,
                    Some(StoredClientAuth::None) => wanted.is_some(),
                    Some(StoredClientAuth::Owned { auth, live }) => !*live || wanted != Some(auth),
                }
            })
            .cloned()
            .collect();
        l.pending_auth = pending;
    }
}

/// Whether a client certificate validation of `gateway` uses `AllowInsecureFallback`.
fn insecure_frontend_validation(gateway: &Gateway) -> bool {
    frontend_validations(gateway).iter().any(|v| v.insecure)
}

fn route_kind(kind: &str) -> GatewayStatusListenersSupportedKinds {
    GatewayStatusListenersSupportedKinds {
        group: Some(GATEWAY_GROUP.into()),
        kind: kind.into(),
    }
}

/// Marks the listeners `indices` (one Gateway or one ListenerSet) that are not distinct
/// among themselves: all of them, none wins. Listeners of different Gateways are never
/// conflicted: Gateways sharing a server are merged onto it (the
/// `GatewaySpec.listeners` "MAY merge separate Gateways" case), and their routes are
/// served side by side.
fn mark_conflicts(listeners: &mut [Listener<'_>], indices: &[usize]) {
    // A TLS or TCP listener without a stream on its port still conflicts (TLS modes on one
    // port); an HTTP or HTTPS one keeps `PortUnavailable` and leaves the others valid.
    let candidates = |l: &Listener<'_>| {
        l.supported_protocol
            && l.conflicted.is_none()
            && (l.accepted.is_ok()
                || (open_for_conflicts(l) && matches!(l.spec.protocol.as_str(), "TLS" | "TCP")))
    };
    let mut found: Vec<(usize, &'static str, String)> = Vec::new();
    for &i in indices {
        let l = &listeners[i];
        if !candidates(l) {
            continue;
        }
        // Inside the Gateway: every listener of the set is conflicted.
        for &j in indices {
            let o = &listeners[j];
            if i == j || !candidates(o) || o.spec.port != l.spec.port {
                continue;
            }
            if protocols_differ(o.spec, l.spec) {
                found.push((
                    i,
                    "ProtocolConflict",
                    format!(
                        "listener {} uses port {} with protocol {}",
                        o.spec.name, o.spec.port, o.spec.protocol
                    ),
                ));
                break;
            }
            if o.hostname == l.hostname {
                found.push((
                    i,
                    "HostnameConflict",
                    format!("listener {} uses the same port and hostname", o.spec.name),
                ));
                break;
            }
        }
    }
    for (i, reason, message) in found {
        if listeners[i].conflicted.is_none() {
            listeners[i].conflicted = Some((reason, message));
        }
    }
}

/// Marks the listeners `later` (one ListenerSet) that are not distinct from a listener
/// in use among `earlier` (the Gateway's own, then those of older ListenerSets): the
/// earlier one has precedence. A listener of a protocol this controller does not
/// support is conflicted too when it shares a port with one in use.
fn mark_precedence_conflicts(listeners: &mut [Listener<'_>], earlier: &[usize], later: &[usize]) {
    for &i in later {
        let l = &listeners[i];
        if l.conflicted.is_some() || (!open_for_conflicts(l) && l.supported_protocol) {
            continue;
        }
        let found = earlier.iter().find_map(|&j| {
            let o = &listeners[j];
            if !o.claims_port() || o.spec.port != l.spec.port {
                return None;
            }
            if protocols_differ(o.spec, l.spec) {
                return Some((
                    "ProtocolConflict",
                    format!(
                        "listener {} uses port {} with protocol {}",
                        o.spec.name, o.spec.port, o.spec.protocol
                    ),
                ));
            }
            (o.hostname == l.hostname).then(|| {
                (
                    "HostnameConflict",
                    format!(
                        "listener {} of the Gateway or an older ListenerSet uses the same port and hostname",
                        o.spec.name
                    ),
                )
            })
        });
        if found.is_some() {
            listeners[i].conflicted = found;
        }
    }
}

/// Listeners on one port that cannot be served together: different protocols, or TLS
/// listeners of different modes (a Pingap stream either ends TLS or passes it on; no
/// `TLSRouteModeMixed`).
fn protocols_differ(a: &GatewayListeners, b: &GatewayListeners) -> bool {
    a.protocol != b.protocol || (a.protocol == "TLS" && is_passthrough(a) != is_passthrough(b))
}

/// Checked for conflicts: accepted, or not accepted only for lack of a Pingap server or
/// stream on its port (a conflict is the better reason then).
fn open_for_conflicts(l: &Listener<'_>) -> bool {
    match &l.accepted {
        Ok(()) => true,
        Err((reason, _)) => *reason == "PortUnavailable",
    }
}

/// The `supportedKinds` reported for a listener: none while it is conflicted.
fn reported_kinds(l: &Listener<'_>) -> Vec<GatewayStatusListenersSupportedKinds> {
    if l.conflicted.is_some() {
        Vec::new()
    } else {
        l.supported_kinds.clone()
    }
}

/// Whether the Gateway is accepted: a supported address type and a usable listener.
fn gateway_accepts(placement: &Placement, indices: &[usize], listeners: &[Listener<'_>]) -> bool {
    !matches!(placement, Placement::Unsupported(_))
        && indices
            .iter()
            .any(|&i| listeners[i].accepted.is_ok() && listeners[i].conflicted.is_none())
}

fn gateway_status(
    options: &TranslateOptions,
    gateway: &Gateway,
    assigned: &Assigned,
    indices: &[usize],
    listeners: &[Listener<'_>],
    attached_sets: usize,
    client_cert: &ClientCertificate,
) -> GatewayStatus {
    let generation = gateway.metadata.generation;
    let ours: Vec<&Listener<'_>> = indices.iter().map(|&i| &listeners[i]).collect();
    let usable = ours
        .iter()
        .filter(|l| l.accepted.is_ok() && l.conflicted.is_none())
        .count();

    let accepted = if let Placement::Unsupported(message) = &assigned.placement {
        cond("Accepted", false, "UnsupportedAddress", message, generation)
    } else if usable == 0 {
        cond(
            "Accepted",
            false,
            "ListenersNotValid",
            "No listener is valid",
            generation,
        )
    } else if usable < ours.len() {
        let invalid: Vec<&str> = ours
            .iter()
            .filter(|l| l.accepted.is_err() || l.conflicted.is_some())
            .map(|l| l.spec.name.as_str())
            .collect();
        cond(
            "Accepted",
            true,
            "ListenersNotValid",
            &format!("Listeners not valid: {}", invalid.join(", ")),
            generation,
        )
    } else {
        cond(
            "Accepted",
            true,
            "Accepted",
            "Gateway is accepted",
            generation,
        )
    };
    let is_accepted = accepted.status == "True";
    let programmed = if !is_accepted {
        cond(
            "Programmed",
            false,
            "Invalid",
            "Gateway is not accepted",
            generation,
        )
    } else if let Placement::Unplaced(reason, message) = &assigned.placement {
        cond("Programmed", false, reason, message, generation)
    } else if assigned.placement == Placement::Shared && options.addresses.is_empty() {
        cond(
            "Programmed",
            false,
            "AddressNotAssigned",
            "No address is configured for this controller",
            generation,
        )
    } else {
        cond(
            "Programmed",
            true,
            "Programmed",
            "Gateway is programmed",
            generation,
        )
    };

    // References outside the listeners (the backend client certificate), and a summary
    // of the listeners' ResolvedRefs.
    let resolved = match client_cert {
        Err((reason, message)) => cond("ResolvedRefs", false, reason, message, generation),
        Ok(_) if ours.iter().any(|l| l.resolved.is_err()) => cond(
            "ResolvedRefs",
            false,
            "ListenersNotResolved",
            "A listener has unresolved references",
            generation,
        ),
        Ok(_) => cond(
            "ResolvedRefs",
            true,
            "ResolvedRefs",
            "All references are resolved",
            generation,
        ),
    };

    let listener_statuses = ours
        .iter()
        .map(|l| GatewayStatusListeners {
            attached_routes: i32::try_from(l.attached.len()).unwrap_or(i32::MAX),
            conditions: listener_conditions(l, generation),
            name: l.spec.name.clone(),
            supported_kinds: Some(reported_kinds(l)),
        })
        .collect();

    let served = match &assigned.placement {
        Placement::Group(gi) => options.groups.get(*gi).map(|g| g.addresses.as_slice()),
        Placement::Shared => Some(options.addresses.as_slice()),
        Placement::Unplaced(..) | Placement::Unsupported(_) => None,
    };
    let addresses = served.filter(|_| is_accepted).map(|served| {
        assigned
            .requested
            .as_deref()
            .unwrap_or(served)
            .iter()
            .map(|a| GatewayStatusAddresses {
                r#type: Some(
                    if a.parse::<IpAddr>().is_ok() {
                        "IPAddress"
                    } else {
                        "Hostname"
                    }
                    .into(),
                ),
                value: a.clone(),
            })
            .collect()
    });
    let mut conditions = vec![accepted, programmed, resolved];
    if insecure_frontend_validation(gateway) {
        conditions.push(cond(
            "InsecureFrontendValidationMode",
            true,
            "ConfigurationChanged",
            "Client certificate validation uses AllowInsecureFallback: clients without a \
             certificate are let in (Pingap still refuses a certificate that does not verify)",
            generation,
        ));
    }
    GatewayStatus {
        addresses,
        attached_listener_sets: Some(i32::try_from(attached_sets).unwrap_or(i32::MAX)),
        conditions: Some(conditions),
        listeners: Some(listener_statuses),
    }
}

/// The conditions of one listener, for `generation` of the object that defines it.
fn listener_conditions(l: &Listener<'_>, generation: Option<i64>) -> Vec<Condition> {
    let mut conditions = Vec::new();
    conditions.push(match (&l.conflicted, &l.accepted) {
        (Some((reason, message)), _) | (None, Err((reason, message))) => {
            cond("Accepted", false, reason, message, generation)
        }
        (None, Ok(())) => cond(
            "Accepted",
            true,
            "Accepted",
            "Listener is accepted",
            generation,
        ),
    });
    conditions.push(match &l.conflicted {
        None => cond(
            "Conflicted",
            false,
            "NoConflicts",
            "No conflicts",
            generation,
        ),
        Some((reason, message)) => cond("Conflicted", true, reason, message, generation),
    });
    conditions.push(match &l.resolved {
        Ok(()) => cond(
            "ResolvedRefs",
            true,
            "ResolvedRefs",
            "All references are resolved",
            generation,
        ),
        Err((reason, message)) => cond("ResolvedRefs", false, reason, message, generation),
    });
    conditions.push(
        if l.programmed() && l.pending.is_empty() && !l.pending_auth.is_empty() {
            cond(
                "Programmed",
                false,
                "Pending",
                &format!(
                    "the client certificate validation of Pingap server(s) {} changed; Pingap \
                 applies it once it restarts: restart the Pingap pods",
                    l.pending_auth.join(", ")
                ),
                generation,
            )
        } else if l.programmed() && !l.pending.is_empty() {
            cond(
                "Programmed",
                false,
                "Pending",
                &if l.l4.is_some() {
                    format!(
                        "Pingap stream(s) {} were generated for this listener; Pingap listens on \
                     a new stream once it restarts: restart the Pingap pods",
                        l.pending.join(", ")
                    )
                } else {
                    format!(
                        "Pingap server(s) {} were generated for this listener; Pingap listens on \
                     a new server once it restarts: restart the Pingap pods",
                        l.pending.join(", ")
                    )
                },
                generation,
            )
        } else if l.programmed() {
            cond(
                "Programmed",
                true,
                "Programmed",
                "Listener is programmed",
                generation,
            )
        } else {
            let (reason, why) = match (&l.conflicted, &l.accepted) {
                (Some((reason, m)), _) => (*reason, m.clone()),
                (None, Err((_, m))) => ("Invalid", m.clone()),
                _ if l.supported_kinds.is_empty() => ("Invalid", "no supported route kind".into()),
                _ if !l.active => ("Invalid", "not served: no address".into()),
                _ => ("Invalid", "no usable certificate".into()),
            };
            cond("Programmed", false, reason, &why, generation)
        },
    );
    conditions
}

/// The status of a ListenerSet of one of our Gateways.
fn listener_set_status(
    set: &ListenerSet,
    state: &SetState,
    listeners: &[Listener<'_>],
    parent_programmed: bool,
) -> ListenerSetStatus {
    let generation = set.metadata.generation;
    let both = |reason: &str, message: &str| {
        Some(vec![
            cond("Accepted", false, reason, message, generation),
            cond("Programmed", false, reason, message, generation),
        ])
    };
    match state {
        SetState::NotAllowed => ListenerSetStatus {
            conditions: both(
                "NotAllowed",
                "the allowedListeners of the parent Gateway do not select this namespace",
            ),
            listeners: None,
        },
        SetState::ParentNotAccepted => ListenerSetStatus {
            conditions: both("ParentNotAccepted", "the parent Gateway is not accepted"),
            listeners: None,
        },
        SetState::Evaluated { indices, valid } => {
            let ours: Vec<&Listener<'_>> = indices.iter().map(|&i| &listeners[i]).collect();
            let invalid: Vec<&str> = ours
                .iter()
                .filter(|l| !l.valid())
                .map(|l| l.spec.name.as_str())
                .collect();
            let conditions = if *valid == 0 {
                both("ListenersNotValid", "No listener is valid")
            } else {
                let accepted = if invalid.is_empty() {
                    cond(
                        "Accepted",
                        true,
                        "Accepted",
                        "ListenerSet is accepted",
                        generation,
                    )
                } else {
                    cond(
                        "Accepted",
                        true,
                        "ListenersNotValid",
                        &format!("Listeners not valid: {}", invalid.join(", ")),
                        generation,
                    )
                };
                let programmed = if parent_programmed {
                    cond(
                        "Programmed",
                        true,
                        "Programmed",
                        "ListenerSet is programmed",
                        generation,
                    )
                } else {
                    cond(
                        "Programmed",
                        false,
                        "ParentNotProgrammed",
                        "the parent Gateway is not programmed",
                        generation,
                    )
                };
                Some(vec![accepted, programmed])
            };
            let statuses = ours
                .iter()
                .map(|l| ListenerSetStatusListeners {
                    attached_routes: i32::try_from(l.attached.len()).unwrap_or(i32::MAX),
                    conditions: listener_conditions(l, generation),
                    name: l.spec.name.clone(),
                    supported_kinds: Some(
                        reported_kinds(l)
                            .iter()
                            .map(|k| ListenerSetStatusListenersSupportedKinds {
                                group: k.group.clone(),
                                kind: k.kind.clone(),
                            })
                            .collect(),
                    ),
                })
                .collect();
            ListenerSetStatus {
                conditions,
                listeners: Some(statuses),
            }
        }
    }
}

// ---- route attachment ----

/// A listener a route parentRef attached to.
struct Attachment {
    listener: usize,
}

/// The listeners a parentRef attached to, or why it attached to none.
type Attached = Result<Vec<Attachment>, (&'static str, String)>;

fn parent_refs(route: &HttpRoute) -> &[HttpRouteParentRefs] {
    route.spec.parent_refs.as_deref().unwrap_or_default()
}

/// What a route parentRef names.
enum ParentTarget {
    Gateway(GatewayKey),
    ListenerSet(ListenerSetKey),
}

/// The Gateway or ListenerSet a parentRef names, when it names one.
fn parent_target(parent: &HttpRouteParentRefs, route_namespace: &str) -> Option<ParentTarget> {
    let group = parent.group.as_deref().unwrap_or(GATEWAY_GROUP);
    let kind = parent.kind.as_deref().unwrap_or(KIND_GATEWAY);
    if group != GATEWAY_GROUP {
        return None;
    }
    let key = ObjectKey::new(
        parent
            .namespace
            .clone()
            .unwrap_or_else(|| route_namespace.to_string()),
        parent.name.clone(),
    );
    match kind {
        KIND_GATEWAY => Some(ParentTarget::Gateway(key)),
        KIND_LISTENER_SET => Some(ParentTarget::ListenerSet(key)),
        _ => None,
    }
}

fn status_parent_ref(parent: &HttpRouteParentRefs) -> HttpRouteStatusParentsParentRef {
    HttpRouteStatusParentsParentRef {
        group: parent.group.clone(),
        kind: parent.kind.clone(),
        name: parent.name.clone(),
        namespace: parent.namespace.clone(),
        port: parent.port,
        section_name: parent.section_name.clone(),
    }
}

/// The listeners of one Gateway or ListenerSet (`indices`) a parentRef attaches the
/// route to, or the reason it attaches to none.
fn attach(
    input: &TranslateInput<'_>,
    route: &HttpRoute,
    kind: RouteKind,
    parent: &HttpRouteParentRefs,
    indices: &[usize],
    listeners: &[Listener<'_>],
) -> Attached {
    let namespace = route.metadata.namespace.clone().unwrap_or_default();
    let selected: Vec<usize> = indices
        .iter()
        .copied()
        .filter(|&i| {
            let spec = listeners[i].spec;
            parent.section_name.as_ref().is_none_or(|s| *s == spec.name)
                && parent.port.is_none_or(|p| p == spec.port)
        })
        .collect();
    if selected.is_empty() {
        return Err((
            "NoMatchingParent",
            "no listener matches the sectionName and port of the parentRef".into(),
        ));
    }
    let allowed: Vec<usize> = selected
        .into_iter()
        .filter(|&i| {
            listeners[i].attachable()
                && listeners[i].allows(kind)
                && namespace_allowed(input, &listeners[i], &namespace)
        })
        .collect();
    if allowed.is_empty() {
        return Err((
            "NotAllowedByListeners",
            "no matching listener allows this route".into(),
        ));
    }
    let hostnames = route_hostnames(route);
    let attached: Vec<Attachment> = allowed
        .into_iter()
        .filter(|&i| !intersect_hostnames(listeners[i].hostname.as_deref(), &hostnames).is_empty())
        .map(|listener| Attachment { listener })
        .collect();
    if attached.is_empty() {
        return Err((
            "NoMatchingListenerHostname",
            "no hostname of the route matches a listener hostname".into(),
        ));
    }
    Ok(attached)
}

/// Drops the attachments to listeners that already serve an accepted route of the other
/// kind on an intersecting hostname. `GRPCRouteSpec.hostnames` lets an implementation
/// reject one of an HTTPRoute and a GRPCRoute that share a listener and a hostname, and
/// then it must keep the older one (then the first by `namespace/name`); routes are
/// translated in that order, so the routes already served win. Requests of the two
/// kinds are never mixed on one host of a listener.
fn exclude_other_kind(
    outcome: Attached,
    kind: RouteKind,
    hostnames: &[String],
    listeners: &[Listener<'_>],
) -> Attached {
    let attachments = outcome?;
    let mut conflict = None;
    let kept: Vec<Attachment> = attachments
        .into_iter()
        .filter(|a| {
            let listener = &listeners[a.listener];
            let hosts = intersect_hostnames(listener.hostname.as_deref(), hostnames);
            let other = listener
                .served
                .iter()
                .find(|(k, _, served)| *k != kind && hosts_overlap(&hosts, served));
            match other {
                None => true,
                Some((k, key, _)) => {
                    conflict.get_or_insert_with(|| {
                        format!(
                            "listener {} already serves {} {key} on an intersecting hostname",
                            listener.spec.name,
                            k.as_str()
                        )
                    });
                    false
                }
            }
        })
        .collect();
    match conflict {
        Some(message) if kept.is_empty() => Err(("NotAllowedByListeners", message)),
        _ => Ok(kept),
    }
}

/// Whether two host lists (`None` is every host) have a host in common.
fn hosts_overlap(a: &[Option<String>], b: &[Option<String>]) -> bool {
    let covers = |wildcard: &str, host: &str| {
        wildcard
            .strip_prefix('*')
            .is_some_and(|suffix| host.len() > suffix.len() && host.ends_with(suffix))
    };
    a.iter().any(|x| {
        b.iter().any(|y| match (x, y) {
            (None, _) | (_, None) => true,
            (Some(x), Some(y)) => x == y || covers(x, y) || covers(y, x),
        })
    })
}

/// Whether every host of `inner` is a host of `outer` (`None` is every host).
fn host_covers(outer: Option<&str>, inner: Option<&str>) -> bool {
    match (outer, inner) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(outer), Some(inner)) => {
            outer == inner
                || outer
                    .strip_prefix('*')
                    .is_some_and(|suffix| inner.len() > suffix.len() && inner.ends_with(suffix))
        }
    }
}

/// Listener isolation: a request goes to the listener of its Gateway and port with the
/// most specific hostname that matches it, and only the routes of that listener may
/// serve it. For the locations of listener `li` with host `host`: `None` when a more
/// specific listener takes every host of `host` (no location), else the hostnames of
/// the more specific listeners inside `host`, each of which gets a 404 location for the
/// same match, tried after its own locations (see [`isolation_location`]).
fn isolation(listeners: &[Listener<'_>], li: usize, host: Option<&str>) -> Option<Vec<String>> {
    let listener = &listeners[li];
    let mut fenced = Vec::new();
    for (i, other) in listeners.iter().enumerate() {
        let Some(hostname) = other.hostname.as_deref() else {
            continue;
        };
        if i == li
            || other.owner.gateway != listener.owner.gateway
            || other.spec.port != listener.spec.port
            || !other.programmed()
            || listener.hostname.as_deref() == Some(hostname)
            || !host_covers(listener.hostname.as_deref(), Some(hostname))
        {
            continue;
        }
        if host_covers(Some(hostname), host) {
            return None;
        }
        if host_covers(host, Some(hostname)) && !fenced.iter().any(|h| h == hostname) {
            fenced.push(hostname.to_string());
        }
    }
    Some(fenced)
}

/// The 404 location of listener isolation: the match of a route of a less specific
/// listener, on the hostname `host` of a more specific listener. It goes after every
/// location of that hostname, so the routes of the more specific listener come first.
#[allow(clippy::too_many_arguments)]
fn isolation_location(
    kind: RouteKind,
    route: &RouteKey,
    age: usize,
    rule: &Rule,
    m: &Match,
    server: &str,
    host: &str,
    listener: &Listener<'_>,
) -> Candidate {
    let mut candidate = build_location(kind, route, age, rule, m, server, Some(host), listener);
    let plugin = mock_status(100, 404);
    candidate.entry.upstream = None;
    candidate.entry.rewrite = None;
    candidate.entry.proxy_set_headers = Vec::new();
    candidate.entry.options = LocationOptions::default();
    candidate.entry.plugins = vec![plugin.0.clone()];
    candidate.plugins = vec![plugin];
    candidate.order.isolation = true;
    candidate
}

fn namespace_allowed(input: &TranslateInput<'_>, listener: &Listener<'_>, namespace: &str) -> bool {
    let namespaces = listener
        .spec
        .allowed_routes
        .as_ref()
        .and_then(|a| a.namespaces.as_ref());
    let from = namespaces
        .and_then(|n| n.from.clone())
        .unwrap_or(GatewayListenersAllowedRoutesNamespacesFrom::Same);
    match from {
        GatewayListenersAllowedRoutesNamespacesFrom::All => true,
        GatewayListenersAllowedRoutesNamespacesFrom::Same => namespace == listener.owner.namespace,
        GatewayListenersAllowedRoutesNamespacesFrom::Selector => {
            let Some(selector) = namespaces.and_then(|n| n.selector.as_ref()) else {
                return false;
            };
            let expressions = selector.match_expressions.iter().flatten().map(|e| {
                (
                    e.key.as_str(),
                    e.operator.as_str(),
                    e.values.as_deref().unwrap_or_default(),
                )
            });
            namespace_labels_match(
                input,
                namespace,
                selector.match_labels.as_ref(),
                expressions,
            )
        }
    }
}

/// A Kubernetes label selector on the labels of a namespace: every `matchLabels` entry
/// and every expression (key, operator, values) holds. A namespace that is not known
/// matches nothing.
fn namespace_labels_match<'e>(
    input: &TranslateInput<'_>,
    namespace: &str,
    match_labels: Option<&BTreeMap<String, String>>,
    expressions: impl IntoIterator<Item = (&'e str, &'e str, &'e [String])>,
) -> bool {
    let Some(object) = input.namespaces.get(namespace) else {
        return false;
    };
    let empty = BTreeMap::new();
    let labels = object.metadata.labels.as_ref().unwrap_or(&empty);
    let match_labels = match_labels
        .into_iter()
        .flatten()
        .all(|(k, v)| labels.get(k) == Some(v));
    let expressions = expressions.into_iter().all(|(key, operator, values)| {
        let value = labels.get(key);
        match operator {
            "In" => value.is_some_and(|v| values.contains(v)),
            "NotIn" => value.is_none_or(|v| !values.contains(v)),
            "Exists" => value.is_some(),
            "DoesNotExist" => value.is_none(),
            _ => false,
        }
    });
    match_labels && expressions
}

/// `spec.hostnames`, lowercased; invalid ones are left out.
fn route_hostnames(route: &HttpRoute) -> Vec<String> {
    route
        .spec
        .hostnames
        .iter()
        .flatten()
        .map(|h| h.to_ascii_lowercase())
        .filter(|h| valid_host(h).is_ok())
        .collect()
}

/// The hosts a route serves on a listener: `None` is every host. Empty when they do
/// not intersect. A wildcard matches one or more labels, never the bare suffix.
fn intersect_hostnames(listener: Option<&str>, route: &[String]) -> Vec<Option<String>> {
    let Some(listener) = listener else {
        if route.is_empty() {
            return vec![None];
        }
        return dedup(route.iter().cloned()).into_iter().map(Some).collect();
    };
    if route.is_empty() {
        return vec![Some(listener.to_string())];
    }
    let covers = |wildcard: &str, host: &str| {
        wildcard
            .strip_prefix('*')
            .is_some_and(|suffix| host.len() > suffix.len() && host.ends_with(suffix))
    };
    let out = route.iter().filter_map(|h| {
        if h == listener || (listener.starts_with("*.") && covers(listener, h)) {
            Some(h.clone())
        } else if h.starts_with("*.") && covers(h, listener) {
            Some(listener.to_string())
        } else {
            None
        }
    });
    dedup(out).into_iter().map(Some).collect()
}

// ---- rules ----

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum PathKind {
    Regex,
    Prefix,
    Exact,
}

/// One route match in Pingap terms.
#[derive(Clone, Debug)]
struct Match {
    index: usize,
    kind: PathKind,
    /// Exact: the path; Prefix: without trailing `/` (empty for `/`); Regex: the regex.
    value: String,
    pingap_path: String,
    headers: Vec<String>,
    query: Vec<String>,
}

#[derive(Clone, Debug, PartialEq)]
enum PathModifier {
    Full(String),
    Prefix(String),
}

#[derive(Clone, Debug)]
struct Redirect {
    scheme: Option<&'static str>,
    hostname: Option<String>,
    port: Option<u16>,
    path: Option<PathModifier>,
    status: i64,
}

/// What the backendRefs of a rule resolve to.
#[derive(Default)]
struct Backends {
    /// The upstream and what to register for it.
    upstream: Option<(String, UpstreamKind)>,
    /// Share of the requests that get a 500, in percent.
    invalid_percent: u8,
    issues: Vec<(&'static str, String)>,
    /// The BackendTLSPolicy targets of the backends, for the policy statuses.
    tls_targets: Vec<Target>,
}

#[derive(Clone)]
enum UpstreamKind {
    Generated(UpstreamConfig),
    External(ExternalUpstream),
}

impl UpstreamKind {
    fn tls(&self) -> Option<&UpstreamTls> {
        match self {
            UpstreamKind::Generated(config) => config.tls.as_ref(),
            UpstreamKind::External(external) => external.tls.as_ref(),
        }
    }
}

/// A rule of a route that is supported, ready to become locations.
struct Rule {
    index: usize,
    matches: Vec<Match>,
    /// Plugins in run order, before the 500 mock and the redirect.
    plugins: Vec<(String, PluginEntry)>,
    /// Plugins of the filters of the backendRefs, after the 500 mock (see
    /// [`backend_filters`]).
    backend_plugins: Vec<(String, PluginEntry)>,
    host_header: Option<String>,
    rewrite: Option<PathModifier>,
    redirect: Option<Redirect>,
    /// The upstream name before the Gateway's TLS variant ([`upstream_variant`]).
    upstream: Option<(String, UpstreamKind)>,
    invalid_percent: u8,
    backend_issues: Vec<(&'static str, String)>,
    /// Retries and timeouts.
    options: LocationOptions,
    tls_targets: Vec<Target>,
    /// The location variants of a CORS filter that echoes request headers (empty: one
    /// location per match).
    cors_variants: Vec<extended::CorsVariant>,
}

fn compile_rule(
    input: &TranslateInput<'_>,
    policies: &BackendTlsPolicies<'_>,
    kind: RouteKind,
    route: &RouteKey,
    index: usize,
    rule: &HttpRouteRules,
) -> Result<Rule, String> {
    let mut matches = Vec::new();
    let specs = rule.matches.as_deref().unwrap_or_default();
    if specs.is_empty() {
        matches.push(Match {
            index: 0,
            kind: PathKind::Prefix,
            value: String::new(),
            pingap_path: String::new(),
            headers: Vec::new(),
            query: Vec::new(),
        });
    }
    for (i, spec) in specs.iter().enumerate() {
        if spec.method.is_some() {
            return Err("method matches are not supported".into());
        }
        let kind = spec
            .path
            .as_ref()
            .and_then(|p| p.r#type.clone())
            .unwrap_or(HttpRouteRulesMatchesPathType::PathPrefix);
        let raw = spec
            .path
            .as_ref()
            .and_then(|p| p.value.clone())
            .unwrap_or_else(|| "/".into());
        let (kind, value, pingap_path) = pingap_path(&kind, &raw)?;

        let mut headers = Vec::new();
        let mut seen = BTreeSet::new();
        for h in spec.headers.iter().flatten() {
            if h.r#type == Some(HttpRouteRulesMatchesHeadersType::RegularExpression) {
                return Err("regular expression header matches are not supported".into());
            }
            let name = h.name.to_ascii_lowercase();
            if !seen.insert(name.clone()) {
                continue;
            }
            check_token(&name, "header name")?;
            check_match_value(&h.value)?;
            headers.push(format!("{name}:{}", h.value));
        }
        let mut query = Vec::new();
        let mut seen = BTreeSet::new();
        for q in spec.query_params.iter().flatten() {
            if q.r#type == Some(HttpRouteRulesMatchesQueryParamsType::RegularExpression) {
                return Err("regular expression query param matches are not supported".into());
            }
            if !seen.insert(q.name.clone()) {
                continue;
            }
            if q.name.is_empty() || q.name.contains(':') || q.name.trim() != q.name {
                return Err(format!("query param name {:?} is not supported", q.name));
            }
            check_match_value(&q.value)?;
            query.push(format!("{}:{}", q.name, q.value));
        }
        matches.push(Match {
            index: i,
            kind,
            value,
            pingap_path,
            headers,
            query,
        });
    }

    let options = extended::location_options(rule)?;
    let session_cookie = session_cookie(input.options, kind, route, index, rule)?;
    let mut plugins = Vec::new();
    let mut host_header = None;
    let mut rewrite = None;
    let mut redirect = None;
    let mut mirror_issues = Vec::new();
    let mut cors_variants = Vec::new();
    for filter in rule.filters.iter().flatten() {
        match filter.r#type {
            HttpRouteRulesFiltersType::Cors => {
                let Some(cors) = filter.cors.as_ref() else {
                    return Err("cors is missing".into());
                };
                if let Some(cors) = extended::cors_plugin(cors)? {
                    if !cors_variants.is_empty() && !cors.variants.is_empty() {
                        return Err("more than one CORS filter is not supported".into());
                    }
                    plugins.push(cors.plugin);
                    cors_variants = cors.variants;
                }
                continue;
            }
            HttpRouteRulesFiltersType::RequestMirror => {
                let Some(mirror) = filter.request_mirror.as_ref() else {
                    return Err("requestMirror is missing".into());
                };
                let percent = extended::mirror_percent(mirror)?;
                match extended::mirror_target(input, route, mirror) {
                    Ok(target) if percent > 0 => {
                        plugins.push(extended::mirror_plugin(&target, percent));
                    }
                    Ok(_) => {}
                    Err(issue) => mirror_issues.push(issue),
                }
                continue;
            }
            _ => {}
        }
        apply_filter(
            filter,
            &mut plugins,
            &mut host_header,
            &mut rewrite,
            &mut redirect,
        )?;
    }
    let backend_plugins = backend_filters(rule, &mut host_header, &mut rewrite, &mut redirect)?;
    let prefix_modifier = matches!(rewrite, Some(PathModifier::Prefix(_)))
        || matches!(
            redirect.as_ref().and_then(|r: &Redirect| r.path.as_ref()),
            Some(PathModifier::Prefix(_))
        );
    if prefix_modifier && matches.iter().any(|m| m.kind != PathKind::Prefix) {
        return Err("ReplacePrefixMatch needs PathPrefix matches only".into());
    }

    let mut backends = resolve_backends(input, policies, kind, route, rule);
    backends.issues.extend(mirror_issues);
    if let Some(cookie) = &session_cookie {
        backends.upstream = backends
            .upstream
            .map(|(name, kind)| sticky_variant(&name, kind, cookie));
    }
    Ok(Rule {
        index,
        matches,
        plugins,
        host_header,
        rewrite,
        redirect,
        backend_plugins,
        upstream: backends.upstream,
        invalid_percent: backends.invalid_percent,
        backend_issues: backends.issues,
        options,
        tls_targets: backends.tls_targets,
        cors_variants,
    })
}

/// The plugins of the filters of the backendRefs of a rule.
///
/// The backends of a rule share one location and one upstream, so Pingap cannot run
/// filters for the requests of one backend only: a location has one upstream and its
/// plugins run for every request it takes, and the first matching location takes the
/// request (there is no random fall-through to the next one). Backend filters are
/// therefore supported when every backendRef with a weight above zero has the same
/// filters (a single backend, most of the time): they then run exactly for the requests
/// forwarded to a backend, after the filters of the rule. RequestHeaderModifier,
/// ResponseHeaderModifier and URLRewrite (when the rule has no URLRewrite or
/// RequestRedirect of its own) are supported there; anything else drops the rule.
fn backend_filters(
    rule: &HttpRouteRules,
    host_header: &mut Option<String>,
    rewrite: &mut Option<PathModifier>,
    redirect: &mut Option<Redirect>,
) -> Result<Vec<(String, PluginEntry)>, String> {
    let mut lists = rule
        .backend_refs
        .iter()
        .flatten()
        .filter(|b| b.weight.unwrap_or(1) > 0)
        .map(|b| b.filters.as_deref().unwrap_or_default());
    let Some(first) = lists.next() else {
        return Ok(Vec::new());
    };
    if lists.any(|other| other != first) {
        return Err(
            "backendRefs with different filters are not supported (the backends \
                    of a rule share one Pingap location)"
                .into(),
        );
    }
    let mut plugins = Vec::new();
    for filter in first {
        let filter: HttpRouteRulesFilters = serde_json::to_value(filter)
            .and_then(serde_json::from_value)
            .map_err(|_| "a filter of a backendRef could not be read".to_string())?;
        match filter.r#type {
            HttpRouteRulesFiltersType::RequestHeaderModifier
            | HttpRouteRulesFiltersType::ResponseHeaderModifier => {
                apply_filter(&filter, &mut plugins, host_header, &mut None, &mut None)?;
            }
            HttpRouteRulesFiltersType::UrlRewrite => {
                if rewrite.is_some() || redirect.is_some() {
                    return Err(
                        "a URLRewrite on backendRefs cannot be combined with a URLRewrite or \
                         RequestRedirect of the rule"
                            .into(),
                    );
                }
                apply_filter(&filter, &mut plugins, host_header, rewrite, redirect)?;
            }
            other => {
                let name = serde_json::to_value(&other)
                    .ok()
                    .and_then(|v| v.as_str().map(String::from))
                    .unwrap_or_default();
                return Err(format!("{name} filters on backendRefs are not supported"));
            }
        }
    }
    Ok(plugins)
}

/// A Gateway API path match in Pingap syntax: (kind, normalized value, Pingap path).
fn pingap_path(
    kind: &HttpRouteRulesMatchesPathType,
    raw: &str,
) -> Result<(PathKind, String, String), String> {
    let plain = |p: &str| -> Result<(), String> {
        if !p.starts_with('/') {
            return Err(format!("path {p:?} must start with '/'"));
        }
        if p.chars().any(|c| c.is_whitespace() || c.is_control()) {
            return Err(format!("path {p:?} must not contain whitespace"));
        }
        Ok(())
    };
    match kind {
        HttpRouteRulesMatchesPathType::Exact => {
            plain(raw)?;
            Ok((PathKind::Exact, raw.to_string(), format!("={raw}")))
        }
        HttpRouteRulesMatchesPathType::PathPrefix => {
            plain(raw)?;
            let trimmed = raw.trim_end_matches('/');
            let pingap = if trimmed.is_empty() {
                String::new()
            } else {
                format!("~^{}(/|$)", regex::escape(trimmed))
            };
            Ok((PathKind::Prefix, trimmed.to_string(), pingap))
        }
        HttpRouteRulesMatchesPathType::RegularExpression => {
            if raw.is_empty() {
                return Err("a regular expression path must not be empty".into());
            }
            Regex::new(raw).map_err(|e| format!("invalid path regular expression: {e}"))?;
            Ok((PathKind::Regex, raw.to_string(), format!("~^(?:{raw})$")))
        }
    }
}

/// An HTTP token (RFC 9110): a header name.
pub(super) fn check_token(name: &str, what: &str) -> Result<(), String> {
    let ok = !name.is_empty()
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"!#$%&'*+-.^_`|~".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(format!("{what} {name:?} is not valid"))
    }
}

/// Pingap trims match values: one with surrounding whitespace could never match.
fn check_match_value(value: &str) -> Result<(), String> {
    if value.is_empty() || value.trim() != value || value.chars().any(|c| c.is_control()) {
        return Err(format!("match value {value:?} is not supported"));
    }
    Ok(())
}

/// A header value Pingap passes on as written: printable, not trimmed away, and not
/// starting with `$` or `:` (those are replaced by Pingap variables, `$NAME` by the
/// environment of the Pingap process).
fn check_header_value(name: &str, value: &str) -> Result<(), String> {
    if value.trim() != value || value.chars().any(|c| c.is_control()) {
        return Err(format!(
            "header {name}: value {value:?} has surrounding whitespace or control characters"
        ));
    }
    if value.starts_with('$') || value.starts_with(':') {
        return Err(format!(
            "header {name}: values starting with '$' or ':' are not supported"
        ));
    }
    Ok(())
}

/// A path for a redirect or rewrite: no whitespace, no `$` (Pingap substitutes it).
fn check_replacement(path: &str, absolute: bool) -> Result<(), String> {
    if absolute && !path.starts_with('/') {
        return Err(format!("replacement path {path:?} must start with '/'"));
    }
    if !path.is_empty() && !path.starts_with('/') {
        return Err(format!("replacement prefix {path:?} must start with '/'"));
    }
    if path
        .chars()
        .any(|c| c.is_whitespace() || c.is_control() || c == '$' || c == '?' || c == '#')
    {
        return Err(format!("replacement path {path:?} is not supported"));
    }
    Ok(())
}

fn apply_filter(
    filter: &HttpRouteRulesFilters,
    plugins: &mut Vec<(String, PluginEntry)>,
    host_header: &mut Option<String>,
    rewrite: &mut Option<PathModifier>,
    redirect: &mut Option<Redirect>,
) -> Result<(), String> {
    match filter.r#type {
        HttpRouteRulesFiltersType::RequestHeaderModifier => {
            let Some(m) = filter.request_header_modifier.as_ref() else {
                return Err("requestHeaderModifier is missing".into());
            };
            let set: Vec<(&str, &str)> = m
                .set
                .iter()
                .flatten()
                .map(|h| (h.name.as_str(), h.value.as_str()))
                .collect();
            let add: Vec<(&str, &str)> = m
                .add
                .iter()
                .flatten()
                .map(|h| (h.name.as_str(), h.value.as_str()))
                .collect();
            let remove: Vec<&str> = m.remove.iter().flatten().map(String::as_str).collect();
            if let Some(plugin) =
                header_plugin("request_headers", &set, &add, &remove, host_header)?
            {
                plugins.push(plugin);
            }
        }
        HttpRouteRulesFiltersType::ResponseHeaderModifier => {
            let Some(m) = filter.response_header_modifier.as_ref() else {
                return Err("responseHeaderModifier is missing".into());
            };
            let set: Vec<(&str, &str)> = m
                .set
                .iter()
                .flatten()
                .map(|h| (h.name.as_str(), h.value.as_str()))
                .collect();
            let add: Vec<(&str, &str)> = m
                .add
                .iter()
                .flatten()
                .map(|h| (h.name.as_str(), h.value.as_str()))
                .collect();
            let remove: Vec<&str> = m.remove.iter().flatten().map(String::as_str).collect();
            if let Some(plugin) = header_plugin("response_headers", &set, &add, &remove, &mut None)?
            {
                plugins.push(plugin);
            }
        }
        HttpRouteRulesFiltersType::RequestRedirect => {
            let Some(r) = filter.request_redirect.as_ref() else {
                return Err("requestRedirect is missing".into());
            };
            let hostname = r.hostname.as_deref().map(str::to_ascii_lowercase);
            if let Some(h) = &hostname {
                valid_host(h).map_err(|e| format!("redirect hostname {h:?} {e}"))?;
                if h.starts_with("*.") {
                    return Err("a redirect hostname must not be a wildcard".into());
                }
            }
            let port = r
                .port
                .map(|p| {
                    u16::try_from(p)
                        .ok()
                        .filter(|p| *p != 0)
                        .ok_or_else(|| format!("redirect port {p} is not valid"))
                })
                .transpose()?;
            let path = match r.path.as_ref() {
                None => None,
                Some(p) => Some(match p.r#type {
                    HttpRouteRulesFiltersRequestRedirectPathType::ReplaceFullPath => {
                        let v = p.replace_full_path.clone().unwrap_or_else(|| "/".into());
                        check_replacement(&v, true)?;
                        PathModifier::Full(v)
                    }
                    HttpRouteRulesFiltersRequestRedirectPathType::ReplacePrefixMatch => {
                        let v = p.replace_prefix_match.clone().unwrap_or_default();
                        check_replacement(&v, false)?;
                        PathModifier::Prefix(v)
                    }
                }),
            };
            let status = r.status_code.unwrap_or(302);
            if ![301, 302, 303, 307, 308].contains(&status) {
                return Err(format!("redirect status {status} is not supported"));
            }
            *redirect = Some(Redirect {
                scheme: r.scheme.as_ref().map(|s| match s {
                    HttpRouteRulesFiltersRequestRedirectScheme::Http => "http",
                    HttpRouteRulesFiltersRequestRedirectScheme::Https => "https",
                }),
                hostname,
                port,
                path,
                status,
            });
        }
        HttpRouteRulesFiltersType::UrlRewrite => {
            let Some(r) = filter.url_rewrite.as_ref() else {
                return Err("urlRewrite is missing".into());
            };
            if let Some(h) = r.hostname.as_deref() {
                let h = h.to_ascii_lowercase();
                valid_host(&h).map_err(|e| format!("rewrite hostname {h:?} {e}"))?;
                if h.starts_with("*.") {
                    return Err("a rewrite hostname must not be a wildcard".into());
                }
                *host_header = Some(h);
            }
            if let Some(p) = r.path.as_ref() {
                *rewrite = Some(match p.r#type {
                    HttpRouteRulesFiltersUrlRewritePathType::ReplaceFullPath => {
                        let v = p.replace_full_path.clone().unwrap_or_else(|| "/".into());
                        check_replacement(&v, true)?;
                        PathModifier::Full(v)
                    }
                    HttpRouteRulesFiltersUrlRewritePathType::ReplacePrefixMatch => {
                        let v = p.replace_prefix_match.clone().unwrap_or_default();
                        check_replacement(&v, false)?;
                        PathModifier::Prefix(v)
                    }
                });
            }
        }
        // Need the snapshot: compile_rule handles them.
        HttpRouteRulesFiltersType::RequestMirror | HttpRouteRulesFiltersType::Cors => {}
        HttpRouteRulesFiltersType::ExtensionRef => {
            return Err("ExtensionRef filters are not supported".into());
        }
    }
    Ok(())
}

/// A `request_headers` or `response_headers` plugin. For requests, Host goes to
/// `host_header` (set and add both replace it; it cannot be removed).
fn header_plugin(
    category: &str,
    set: &[(&str, &str)],
    add: &[(&str, &str)],
    remove: &[&str],
    host_header: &mut Option<String>,
) -> Result<Option<(String, PluginEntry)>, String> {
    let request = category == "request_headers";
    let mut set_list = Vec::new();
    let mut add_list = Vec::new();
    let mut remove_list = Vec::new();
    for (list, entries) in [(&mut set_list, set), (&mut add_list, add)] {
        for (name, value) in entries {
            check_token(name, "header name")?;
            let lower = name.to_ascii_lowercase();
            if request && lower == "host" {
                valid_host(&value.to_ascii_lowercase())
                    .map_err(|e| format!("Host header value {value:?} {e}"))?;
                *host_header = Some(value.to_ascii_lowercase());
                continue;
            }
            if request && (lower == "content-length" || lower == "transfer-encoding") {
                return Err(format!("the {name} header cannot be modified"));
            }
            check_header_value(name, value)?;
            list.push(toml::Value::String(format!("{name}:{value}")));
        }
    }
    for name in remove {
        check_token(name, "header name")?;
        let lower = name.to_ascii_lowercase();
        if request && ["host", "content-length", "transfer-encoding"].contains(&lower.as_str()) {
            return Err(format!("the {name} header cannot be removed"));
        }
        remove_list.push(toml::Value::String(name.to_string()));
    }
    let mut fields = toml::Table::new();
    if !add_list.is_empty() {
        fields.insert("add_headers".into(), toml::Value::Array(add_list));
    }
    if !remove_list.is_empty() {
        fields.insert("remove_headers".into(), toml::Value::Array(remove_list));
    }
    if !set_list.is_empty() {
        fields.insert("set_headers".into(), toml::Value::Array(set_list));
    }
    if fields.is_empty() {
        return Ok(None);
    }
    Ok(Some(plugin(category, fields)))
}

/// A generated plugin, named after its content.
pub(super) fn plugin(category: &str, fields: toml::Table) -> (String, PluginEntry) {
    let content = toml::to_string(&fields).unwrap_or_default();
    (
        names::plugin_name(category, &content),
        PluginEntry {
            category: category.to_string(),
            fields,
        },
    )
}

/// The `mock` plugin that answers 500 for `percent` percent of the requests.
fn mock_500(percent: u8) -> (String, PluginEntry) {
    mock_status(percent, 500)
}

/// The `mock` plugin that answers `status` for `percent` percent of the requests. For
/// GRPCRoutes it is 503, which gRPC clients report as `UNAVAILABLE`, the status
/// `GRPCRouteRule.backendRefs` asks for invalid backends.
fn mock_status(percent: u8, status: i64) -> (String, PluginEntry) {
    let mut fields = toml::Table::new();
    if percent < 100 {
        fields.insert(
            "percentage".into(),
            toml::Value::Integer(i64::from(percent)),
        );
    }
    fields.insert("status".into(), toml::Value::Integer(status));
    plugin("mock", fields)
}

/// How Pingap reaches port `port` of a backend Service: plain text (`Ok(None)`), TLS, or
/// not at all (`Err`: a BackendTLSPolicy applies but is not accepted). The target is
/// recorded for the policy status.
fn backend_tls(
    policies: &BackendTlsPolicies<'_>,
    key: &ServiceKey,
    port: &ServicePort,
    targets: &mut Vec<Target>,
) -> Result<Option<UpstreamTls>, String> {
    let Some((target, tls)) = policies.lookup(key, port) else {
        return Ok(None);
    };
    if !targets.contains(&target) {
        targets.push(target);
    }
    match tls {
        PortTls::Tls(tls) => Ok(Some(tls)),
        PortTls::Invalid(message) => Err(message),
    }
}

/// Resolves the backendRefs of a rule into an upstream, the share of the requests that
/// get a 500 and the problems for `ResolvedRefs`.
///
/// The upstream speaks HTTP/1.1, or HTTP/2 with prior knowledge (h2c, Pingap `alpn =
/// "H2"`) for a GRPCRoute (whatever the `appProtocol`, unless it names HTTP/1.1) and for
/// HTTPRoute backends whose Service port has an `appProtocol` of
/// [`H2C_APP_PROTOCOLS`](crate::resolve::H2C_APP_PROTOCOLS).
/// One upstream has one protocol: an HTTPRoute backend that does not speak the protocol
/// of the first valid backend of the rule is invalid (`UnsupportedProtocol`).
fn resolve_backends(
    input: &TranslateInput<'_>,
    policies: &BackendTlsPolicies<'_>,
    route_kind: RouteKind,
    route: &RouteKey,
    rule: &HttpRouteRules,
) -> Backends {
    let options = input.options;
    let mut out = Backends::default();
    let refs = rule.backend_refs.as_deref().unwrap_or_default();
    // (Service key, port number, weight, external host, (TLS, HTTP/2)).
    #[allow(clippy::type_complexity)]
    let mut valid: Vec<(
        ServiceKey,
        i32,
        u32,
        Option<String>,
        (Option<UpstreamTls>, bool),
    )> = Vec::new();
    let grpc = route_kind == RouteKind::Grpc;
    let mut total: u64 = 0;
    let mut invalid: u64 = 0;
    for b in refs {
        let weight = u32::try_from(b.weight.unwrap_or(1)).unwrap_or(0);
        total += u64::from(weight);
        let group = b.group.as_deref().unwrap_or("");
        let kind = b.kind.as_deref().unwrap_or(KIND_SERVICE);
        let namespace = b
            .namespace
            .clone()
            .unwrap_or_else(|| route.namespace.clone());
        let key = ServiceKey {
            namespace: namespace.clone(),
            name: b.name.clone(),
        };
        // `Err(None)`: invalid without a route condition (a BackendTLSPolicy that is not
        // accepted; its status says why).
        let checked: Result<(), Option<(&'static str, String)>> = (|| {
            if !group.is_empty() || kind != KIND_SERVICE {
                let shown = if group.is_empty() {
                    kind.to_string()
                } else {
                    format!("{group}/{kind}")
                };
                return Err(Some((
                    "InvalidKind",
                    format!("backend {} has the unsupported kind {shown}", b.name),
                )));
            }
            if namespace != route.namespace
                && !granted(
                    input.grants,
                    &route.namespace,
                    route_kind.as_str(),
                    &namespace,
                    KIND_SERVICE,
                    &b.name,
                )
            {
                return Err(Some((
                    "RefNotPermitted",
                    format!("no ReferenceGrant allows a reference to Service {key}"),
                )));
            }
            let Some(port) = b.port else {
                return Err(Some((
                    "BackendNotFound",
                    format!("backend Service {key} has no port"),
                )));
            };
            let Some(service) = input.services.get(&key) else {
                return Err(Some((
                    "BackendNotFound",
                    format!("Service {key} does not exist"),
                )));
            };
            let spec = service.spec.as_ref();
            if spec.and_then(|s| s.type_.as_deref()) == Some("ExternalName") {
                if !options.external_name {
                    return Err(Some((
                        "InvalidKind",
                        format!("Service {key} is of type ExternalName, which is not enabled"),
                    )));
                }
                let host = spec
                    .and_then(|s| s.external_name.as_deref())
                    .map(|h| h.trim().trim_end_matches('.'))
                    .filter(|h| !h.is_empty());
                let Some(host) = host else {
                    return Err(Some((
                        "BackendNotFound",
                        format!("ExternalName Service {key} has no externalName"),
                    )));
                };
                if !(1..=65535).contains(&port) {
                    return Err(Some((
                        "BackendNotFound",
                        format!("port {port} of Service {key} is not valid"),
                    )));
                }
                let named = service_port(service, port).cloned().unwrap_or(ServicePort {
                    port,
                    ..ServicePort::default()
                });
                let tls =
                    backend_tls(policies, &key, &named, &mut out.tls_targets).map_err(|_| None)?;
                valid.push((
                    key.clone(),
                    port,
                    weight,
                    Some(host.to_string()),
                    (tls, grpc),
                ));
                return Ok(());
            }
            let Some(service_port) = service_port(service, port) else {
                return Err(Some((
                    "BackendNotFound",
                    format!("Service {key} has no port {port}"),
                )));
            };
            let tls = backend_tls(policies, &key, service_port, &mut out.tls_targets);
            let mut h2 = grpc;
            if let Some(protocol) = service_port.app_protocol.as_deref() {
                let lower = protocol.to_ascii_lowercase();
                let tls_protocol = TLS_APP_PROTOCOLS.contains(&lower.as_str());
                let h2c_protocol = crate::resolve::is_h2c_app_protocol(&lower);
                if tls_protocol && matches!(tls, Ok(None)) {
                    return Err(Some((
                        "UnsupportedProtocol",
                        format!(
                            "appProtocol {protocol} of Service {key} port {port} needs a BackendTLSPolicy"
                        ),
                    )));
                }
                if grpc && APP_PROTOCOLS.contains(&lower.as_str()) {
                    return Err(Some((
                        "UnsupportedProtocol",
                        format!(
                            "appProtocol {protocol} of Service {key} port {port} is not \
                             supported for a GRPCRoute, which needs HTTP/2"
                        ),
                    )));
                }
                if !tls_protocol && !h2c_protocol && !APP_PROTOCOLS.contains(&lower.as_str()) {
                    return Err(Some((
                        "UnsupportedProtocol",
                        format!(
                            "appProtocol {protocol} of Service {key} port {port} is not supported"
                        ),
                    )));
                }
                h2 = h2 || h2c_protocol;
            }
            let tls = tls.map_err(|_| None)?;
            valid.push((key.clone(), port, weight, None, (tls, h2)));
            Ok(())
        })();
        if let Err(problem) = checked {
            invalid += u64::from(weight);
            out.issues.extend(problem);
        }
    }
    valid.retain(|v| v.2 > 0);
    // An ExternalName backend is a single address: it cannot share a weighted set.
    if valid.len() > 1 && valid.iter().any(|v| v.3.is_some()) {
        for v in valid.iter().filter(|v| v.3.is_some()) {
            invalid += u64::from(v.2);
            out.issues.push((
                "InvalidKind",
                format!(
                    "ExternalName Service {} can only be the single backend of a rule",
                    v.0
                ),
            ));
        }
        valid.retain(|v| v.3.is_none());
    }
    // The backends of a rule share one upstream, so one protocol (HTTP/1.1 or HTTP/2) and
    // one TLS setting: the pair with the most weight (the first on a tie) is kept.
    let mut settings: Vec<(&(Option<UpstreamTls>, bool), u64)> = Vec::new();
    for v in &valid {
        match settings.iter_mut().find(|(tls, _)| *tls == &v.4) {
            Some((_, w)) => *w += u64::from(v.2),
            None => settings.push((&v.4, u64::from(v.2))),
        }
    }
    let chosen = settings
        .iter()
        .rev()
        .max_by_key(|(_, w)| *w)
        .map(|(tls, _)| (*tls).clone());
    if let Some(chosen) = chosen {
        for v in valid.iter().filter(|v| v.4 != chosen) {
            invalid += u64::from(v.2);
            out.issues.push((
                "UnsupportedProtocol",
                format!(
                    "Service {} port {} needs another protocol (HTTP/1.1 or HTTP/2) or other \
                     TLS settings (BackendTLSPolicy) than the other backends of the rule, \
                     which share one upstream",
                    v.0, v.1
                ),
            ));
        }
        valid.retain(|v| v.4 == chosen);
    }
    if valid.is_empty() {
        out.invalid_percent = 100;
        return out;
    }
    out.invalid_percent = if invalid == 0 {
        0
    } else {
        // Rounded, and never all or nothing while both kinds carry traffic.
        u8::try_from((invalid * 100 + total / 2) / total)
            .unwrap_or(100)
            .clamp(1, 99)
    };
    let kind = match options.upstream_defaults.target {
        UpstreamTarget::Pods => BackendKind::Pods,
        UpstreamTarget::Service { .. } => BackendKind::Service,
    };
    let health_check = options.health_check.as_deref();
    let (tls, h2c) = valid[0].4.clone();
    let protocol_name = |name: String| {
        if h2c {
            names::h2c_upstream_name(&name)
        } else {
            name
        }
    };
    if let [(key, port, _, Some(host), _)] = valid.as_slice() {
        let name = protocol_name(names::upstream_name(
            &key.namespace,
            &key.name,
            &PortRef::Number(*port),
            BackendKind::External,
            health_check,
        ));
        let addr = if host.parse::<Ipv6Addr>().is_ok() {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        out.upstream = Some((
            name,
            UpstreamKind::External(ExternalUpstream {
                service: key.clone(),
                addr,
                health_check: health_check.map(String::from),
                h2c,
                tls,
                algo: None,
            }),
        ));
        return out;
    }
    let mut upstream_options = options.upstream_defaults.clone();
    let (name, services) = if let [(key, port, _, _, _)] = valid.as_slice() {
        upstream_options.spread_weights = false;
        (
            names::upstream_name(
                &key.namespace,
                &key.name,
                &PortRef::Number(*port),
                kind,
                health_check,
            ),
            vec![ServiceRef {
                key: key.clone(),
                port: PortRef::Number(*port),
                weight: None,
            }],
        )
    } else {
        upstream_options.spread_weights = true;
        let services: Vec<ServiceRef> = valid
            .iter()
            .map(|(key, port, weight, _, _)| ServiceRef {
                key: key.clone(),
                port: PortRef::Number(*port),
                weight: Some(*weight),
            })
            .collect();
        (
            names::split_upstream_name(&services, kind, health_check),
            services,
        )
    };
    out.upstream = Some((
        protocol_name(name),
        UpstreamKind::Generated(UpstreamConfig {
            services,
            options: upstream_options,
            health_check: health_check.map(String::from),
            h2c,
            tls,
            algo: None,
        }),
    ));
    out
}

pub(super) fn service_port(
    service: &Service,
    port: i32,
) -> Option<&k8s_openapi::api::core::v1::ServicePort> {
    service
        .spec
        .as_ref()?
        .ports
        .as_deref()?
        .iter()
        .find(|p| p.port == port)
}

/// Whether a ReferenceGrant in `to_namespace` lets `from_kind` objects of
/// `from_namespace` refer to the core `to_kind` object `to_name`.
pub(super) fn granted(
    grants: &[Arc<ReferenceGrant>],
    from_namespace: &str,
    from_kind: &str,
    to_namespace: &str,
    to_kind: &str,
    to_name: &str,
) -> bool {
    grants.iter().any(|g| {
        g.metadata.namespace.as_deref() == Some(to_namespace)
            && g.spec.from.iter().any(|f| {
                f.group == GATEWAY_GROUP && f.kind == from_kind && f.namespace == from_namespace
            })
            && g.spec.to.iter().any(|t| {
                t.group.is_empty()
                    && t.kind == to_kind
                    && t.name
                        .as_deref()
                        .is_none_or(|n| n.is_empty() || n == to_name)
            })
    })
}

// ---- locations ----

/// A location before its weight, with the plugins it uses and its precedence.
struct Candidate {
    name: String,
    entry: LocationEntry,
    plugins: Vec<(String, PluginEntry)>,
    order: Order,
}

/// Sorts highest precedence first.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Order {
    exact_host_len: std::cmp::Reverse<usize>,
    host_len: std::cmp::Reverse<usize>,
    /// A 404 location of listener isolation: after the routes of its hostname.
    isolation: bool,
    /// A GRPCRoute match without method match: after every method match (zero characters
    /// of service and method), where an HTTPRoute `PathPrefix /` goes before regular
    /// expressions.
    any_method: bool,
    path_kind: std::cmp::Reverse<PathKind>,
    path_len: std::cmp::Reverse<usize>,
    headers: std::cmp::Reverse<usize>,
    query: std::cmp::Reverse<usize>,
    /// Position of the route, oldest first.
    route: usize,
    rule: usize,
    match_index: usize,
    /// The CORS variant of the match ([`Rule::cors_variants`]): the variants of one match
    /// are tried in their order, right before what comes after the match.
    cors_variant: usize,
}

#[allow(clippy::too_many_arguments)]
fn build_location(
    kind: RouteKind,
    route: &RouteKey,
    age: usize,
    rule: &Rule,
    m: &Match,
    server: &str,
    host: Option<&str>,
    listener: &Listener<'_>,
) -> Candidate {
    let name = names::route_location_name(
        kind,
        route,
        server,
        host,
        &m.pingap_path,
        &m.headers,
        &m.query,
    );
    let mut plugins = rule.plugins.clone();
    let mut upstream = None;
    if let Some(redirect) = &rule.redirect {
        plugins.push(redirect_plugin(redirect, listener, host, m));
    } else {
        if rule.invalid_percent > 0 {
            plugins.push(match kind {
                RouteKind::Grpc => mock_status(rule.invalid_percent, 503),
                RouteKind::Http | RouteKind::Tls | RouteKind::Tcp => mock_500(rule.invalid_percent),
            });
        }
        if rule.invalid_percent < 100 {
            plugins.extend(rule.backend_plugins.iter().cloned());
            upstream = rule.upstream.as_ref().map(|(n, _)| n.clone());
        }
    }
    let rewrite = rule.rewrite.as_ref().map(|r| match r {
        PathModifier::Full(path) => format!(".* {path}"),
        PathModifier::Prefix(replacement) => {
            let prefix = regex::escape(&m.value);
            let replacement = replacement.trim_end_matches('/');
            if replacement.is_empty() {
                format!("^{prefix}/? /")
            } else {
                format!("^{prefix} {replacement}")
            }
        }
    });
    let host_len = host.map_or(0, str::len);
    let exact_host_len = host.filter(|h| !h.starts_with("*.")).map_or(0, str::len);
    let path_len = match m.kind {
        PathKind::Prefix if m.value.is_empty() => 1,
        _ => m.value.len(),
    };
    Candidate {
        entry: LocationEntry {
            owner: route.clone(),
            owner_kind: kind,
            server: server.to_string(),
            host: host.map(String::from),
            path: m.pingap_path.clone(),
            match_headers: m.headers.clone(),
            match_query: m.query.clone(),
            upstream,
            weight: 0,
            rewrite,
            proxy_set_headers: rule
                .host_header
                .iter()
                .map(|h| format!("host:{h}"))
                .collect(),
            plugins: plugins.iter().map(|(n, _)| n.clone()).collect(),
            options: rule.options.clone(),
        },
        name,
        plugins,
        order: Order {
            exact_host_len: std::cmp::Reverse(exact_host_len),
            host_len: std::cmp::Reverse(host_len),
            isolation: false,
            any_method: kind == RouteKind::Grpc && m.pingap_path.is_empty(),
            path_kind: std::cmp::Reverse(m.kind),
            path_len: std::cmp::Reverse(path_len),
            headers: std::cmp::Reverse(m.headers.len()),
            query: std::cmp::Reverse(m.query.len()),
            route: age,
            rule: rule.index,
            match_index: m.index,
            cors_variant: 0,
        },
    }
}

/// The locations of one match: [`build_location`], or one per CORS variant of the rule
/// ([`extended::cors_variants`]). A variant adds its required request headers to the
/// match (without a value: present) and its plugin after the others. It keeps the
/// precedence of the match (the required headers do not count as header matches), so
/// the variants take only requests the match itself would take.
#[allow(clippy::too_many_arguments)]
fn cors_locations(
    kind: RouteKind,
    route: &RouteKey,
    age: usize,
    rule: &Rule,
    m: &Match,
    server: &str,
    host: Option<&str>,
    listener: &Listener<'_>,
) -> Vec<Candidate> {
    if rule.cors_variants.is_empty() {
        return vec![build_location(
            kind, route, age, rule, m, server, host, listener,
        )];
    }
    rule.cors_variants
        .iter()
        .enumerate()
        .map(|(i, variant)| {
            let mut with = m.clone();
            with.headers.extend(variant.present.iter().cloned());
            let mut candidate =
                build_location(kind, route, age, rule, &with, server, host, listener);
            candidate.order.headers = std::cmp::Reverse(m.headers.len());
            candidate.order.cors_variant = i;
            candidate.entry.plugins.push(variant.plugin.0.clone());
            candidate.plugins.push(variant.plugin.clone());
            candidate
        })
        .collect()
}

/// The `redirect` plugin of a RequestRedirect, for one location: the target follows
/// the Gateway API rules (the scheme of the listener unless set; the port of the
/// listener unless the scheme or the port is set, the well-known port of the scheme
/// when only the scheme is; no port in the URL for http:80 and https:443; the host of
/// the request unless set). Pingap appends the query to a path target, so a path target
/// is used whenever Pingap's own choice of scheme and authority is the right one, and a
/// whole URL otherwise.
fn redirect_plugin(
    redirect: &Redirect,
    listener: &Listener<'_>,
    location_host: Option<&str>,
    m: &Match,
) -> (String, PluginEntry) {
    let listener_scheme = if listener.tls { "https" } else { "http" };
    let listener_port = u16::try_from(listener.spec.port).unwrap_or(0);
    let scheme = redirect.scheme.unwrap_or(listener_scheme);
    let well_known = if scheme == "https" { 443 } else { 80 };
    let port = redirect.port.unwrap_or(if redirect.scheme.is_some() {
        well_known
    } else {
        listener_port
    });
    let port_suffix = if port == well_known {
        String::new()
    } else {
        format!(":{port}")
    };
    let exact_location_host = location_host.filter(|h| !h.starts_with("*."));
    let target_host = redirect.hostname.as_deref().or(exact_location_host);

    // Pingap keeps the request's authority (scheme unchanged) or takes its host on the
    // well-known port (plain HTTP to HTTPS) when the target host is the request host.
    let implicit_authority = if scheme == listener_scheme {
        port == listener_port
    } else {
        !listener.tls && scheme == "https" && port == 443
    };
    let to_https = !listener.tls && scheme == "https";
    let mut host_field = None;
    let relative = if listener.tls && scheme == "http" {
        false
    } else {
        match target_host {
            // The request host is the target host on every request.
            Some(h) if exact_location_host == Some(h) => implicit_authority,
            Some(h) if implicit_authority || exact_location_host.is_some() => {
                host_field = Some(format!("{h}{port_suffix}"));
                true
            }
            Some(_) => false,
            None => implicit_authority,
        }
    };

    let path_rules: Vec<(String, String)> = match &redirect.path {
        None => vec![("^/(.*)$".into(), "/${1}".into())],
        Some(PathModifier::Full(path)) => vec![("^/".into(), path.clone())],
        Some(PathModifier::Prefix(replacement)) => {
            let prefix = regex::escape(&m.value);
            let replacement = replacement.trim_end_matches('/');
            if replacement.is_empty() {
                vec![
                    (format!("^{prefix}/?$"), "/".into()),
                    (format!("^{prefix}/(.*)$"), "/${1}".into()),
                ]
            } else {
                vec![(format!("^{prefix}(/.*)?$"), format!("{replacement}${{1}}"))]
            }
        }
    };
    let mut fields = toml::Table::new();
    let rules: Vec<toml::Value> = path_rules
        .into_iter()
        .map(|(pattern, target)| {
            let target = if relative {
                target
            } else {
                let authority = target_host.unwrap_or("$host");
                format!("{scheme}://{authority}{port_suffix}{target}")
            };
            toml::Value::String(format!("{pattern} {target}"))
        })
        .collect();
    if let Some(host) = host_field.filter(|_| relative) {
        fields.insert("host".into(), toml::Value::String(host));
    }
    // On a plain listener this also makes `$host` the request host without its port.
    if to_https || (!relative && !listener.tls) {
        fields.insert("http_to_https".into(), toml::Value::Boolean(true));
    }
    fields.insert("rules".into(), toml::Value::Array(rules));
    fields.insert("status".into(), toml::Value::Integer(redirect.status));
    plugin("redirect", fields)
}

// ---- helpers ----

pub(super) fn cond(
    type_: &str,
    ok: bool,
    reason: &str,
    message: &str,
    generation: Option<i64>,
) -> Condition {
    Condition {
        last_transition_time: Time(Timestamp::UNIX_EPOCH),
        message: message.to_string(),
        observed_generation: generation,
        reason: reason.to_string(),
        status: if ok { "True" } else { "False" }.to_string(),
        type_: type_.to_string(),
    }
}

pub(super) fn object_key(
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> ObjectKey {
    ObjectKey::new(
        meta.namespace.clone().unwrap_or_default(),
        meta.name.clone().unwrap_or_default(),
    )
}

/// Oldest first; a missing timestamp counts as newest; then namespace/name.
pub(super) fn age_key(
    meta: &k8s_openapi::apimachinery::pkg::apis::meta::v1::ObjectMeta,
) -> (bool, Option<Time>, ObjectKey) {
    (
        meta.creation_timestamp.is_none(),
        meta.creation_timestamp.clone(),
        object_key(meta),
    )
}

/// The distinct items, in their first order.
fn dedup<T: PartialEq>(items: impl IntoIterator<Item = T>) -> Vec<T> {
    let mut out: Vec<T> = Vec::new();
    for item in items {
        if !out.contains(&item) {
            out.push(item);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use k8s_openapi::api::core::v1::{ConfigMap, Namespace, Secret};
    use serde_json::{Value, json};

    use crate::gateway::api::backendtlspolicies::BackendTlsPolicy;

    use super::*;
    use crate::config::GatewayGroup;
    use crate::gateway::api::gateways::GatewayListenersAllowedRoutesNamespacesSelector;
    use crate::gateway::api::grpcroutes::GrpcRoute;
    use crate::gateway::api::tcproutes::TcpRoute;
    use crate::gateway::api::tlsroutes::TlsRoute;
    use crate::gateway::model::{StreamTargets, TranslateOptions};
    use crate::gateway::tls::tests::{cert_pem, key_pem, tls_secret};
    use crate::types::UpstreamOptions;

    const CONTROLLER: &str = "pingap.io/gateway-controller";

    fn opts() -> TranslateOptions {
        TranslateOptions {
            controller_name: CONTROLLER.into(),
            external_name: false,
            upstream_defaults: UpstreamOptions {
                include_not_ready: false,
                drain_terminating: true,
                ip_family: crate::types::IpFamily::Primary,
                external_name: false,
                debounce: Duration::from_millis(100),
                debounce_max: Duration::from_secs(1),
                target: UpstreamTarget::Pods,
                spread_weights: false,
            },
            health_check: None,
            cluster_domain: "cluster.local".into(),
            servers: Vec::new(),
            addresses: vec!["192.0.2.1".into()],
            groups: Vec::new(),
            session_persistence: false,
            generate_servers: None,
            l4_routes: false,
            streams: Vec::new(),
            server_ports: BTreeMap::new(),
            client_auth_hot_reload: false,
            client_auth_per_certificate: false,
        }
    }

    fn server(name: &str, ports: &[u16], tls: bool) -> ServerInfo {
        ServerInfo {
            name: name.into(),
            ports: ports.iter().copied().collect(),
            tls,
            h2: false,
            live: true,
            client_auth: StoredClientAuth::None,
        }
    }

    fn class(name: &str, controller: &str) -> GatewayClass {
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "GatewayClass",
            "metadata": {"name": name, "generation": 2},
            "spec": {"controllerName": controller}
        }))
        .unwrap()
    }

    fn gateway(ns: &str, name: &str, age: i64, listeners: Value) -> Gateway {
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "Gateway",
            "metadata": {
                "namespace": ns, "name": name, "generation": 3,
                "creationTimestamp": ts(age),
            },
            "spec": {"gatewayClassName": "pingap", "listeners": listeners}
        }))
        .unwrap()
    }

    fn http_listener(name: &str, port: i32, hostname: Option<&str>) -> Value {
        let mut l = json!({"name": name, "port": port, "protocol": "HTTP"});
        if let Some(h) = hostname {
            l["hostname"] = json!(h);
        }
        l
    }

    fn https_listener(name: &str, hostname: Option<&str>, secret: &str) -> Value {
        let mut l = json!({
            "name": name, "port": 443, "protocol": "HTTPS",
            "tls": {"mode": "Terminate", "certificateRefs": [{"name": secret}]},
        });
        if let Some(h) = hostname {
            l["hostname"] = json!(h);
        }
        l
    }

    fn ts(age: i64) -> String {
        Timestamp::from_second(1_700_000_000 + age)
            .unwrap()
            .to_string()
    }

    /// An HTTPRoute in `ns` with parentRef `gw` (same namespace) and `spec` merged in.
    fn route(ns: &str, name: &str, age: i64, spec: Value) -> HttpRoute {
        let mut full = json!({"parentRefs": [{"name": "gw"}]});
        for (k, v) in spec.as_object().unwrap() {
            full[k] = v.clone();
        }
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "HTTPRoute",
            "metadata": {
                "namespace": ns, "name": name, "generation": 5,
                "creationTimestamp": ts(age),
            },
            "spec": full,
        }))
        .unwrap()
    }

    fn backend(name: &str, port: i32) -> Value {
        json!({"name": name, "port": port})
    }

    fn service(ns: &str, name: &str, ports: &[i32]) -> Service {
        serde_json::from_value(json!({
            "metadata": {"namespace": ns, "name": name},
            "spec": {"ports": ports.iter().map(|p| json!({"port": p})).collect::<Vec<_>>()},
        }))
        .unwrap()
    }

    fn grant(
        ns: &str,
        from_kind: &str,
        from_ns: &str,
        to_kind: &str,
        to_name: Option<&str>,
    ) -> ReferenceGrant {
        let mut to = json!({"group": "", "kind": to_kind});
        if let Some(n) = to_name {
            to["name"] = json!(n);
        }
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "ReferenceGrant",
            "metadata": {"namespace": ns, "name": "grant"},
            "spec": {
                "from": [{"group": GATEWAY_GROUP, "kind": from_kind, "namespace": from_ns}],
                "to": [to],
            }
        }))
        .unwrap()
    }

    struct World {
        classes: Vec<Arc<GatewayClass>>,
        gateways: Vec<Arc<Gateway>>,
        routes: Vec<Arc<HttpRoute>>,
        grpc_routes: Vec<Arc<GrpcRoute>>,
        tls_routes: Vec<Arc<TlsRoute>>,
        tcp_routes: Vec<Arc<TcpRoute>>,
        listener_sets: Vec<Arc<ListenerSet>>,
        grants: Vec<Arc<ReferenceGrant>>,
        namespaces: BTreeMap<String, Arc<Namespace>>,
        services: BTreeMap<ServiceKey, Arc<Service>>,
        secrets: BTreeMap<SecretKey, Arc<Secret>>,
        policies: Vec<Arc<BackendTlsPolicy>>,
        config_maps: BTreeMap<ObjectKey, Arc<ConfigMap>>,
        servers: Vec<ServerInfo>,
        streams: Vec<StreamInfo>,
        plugins: BTreeSet<String>,
        options: TranslateOptions,
    }

    impl World {
        /// Our class `pingap`, servers `http` (80, 8080) and `https` (443), Services
        /// `ns/web:80`, `ns/api:80`, `ns/v2:80`.
        fn new() -> Self {
            let mut w = World {
                classes: vec![
                    Arc::new(class("pingap", CONTROLLER)),
                    Arc::new(class("other", "x.io/other")),
                ],
                gateways: Vec::new(),
                routes: Vec::new(),
                grpc_routes: Vec::new(),
                tls_routes: Vec::new(),
                tcp_routes: Vec::new(),
                listener_sets: Vec::new(),
                grants: Vec::new(),
                namespaces: BTreeMap::new(),
                services: BTreeMap::new(),
                secrets: BTreeMap::new(),
                policies: Vec::new(),
                config_maps: BTreeMap::new(),
                servers: vec![
                    server("http", &[80, 8080], false),
                    server("https", &[443], true),
                ],
                streams: Vec::new(),
                plugins: BTreeSet::new(),
                options: opts(),
            };
            for name in ["web", "api", "v2"] {
                w.service(service("ns", name, &[80]));
            }
            w.namespace("ns", &[("team", "a")]);
            w.namespace("other", &[("team", "b")]);
            w
        }
        fn gw(mut self, g: Gateway) -> Self {
            self.gateways.push(Arc::new(g));
            self
        }
        fn rt(mut self, r: HttpRoute) -> Self {
            self.routes.push(Arc::new(r));
            self
        }
        fn ls(mut self, s: ListenerSet) -> Self {
            self.listener_sets.push(Arc::new(s));
            self
        }
        fn service(&mut self, s: Service) {
            let key = ServiceKey {
                namespace: s.metadata.namespace.clone().unwrap(),
                name: s.metadata.name.clone().unwrap(),
            };
            self.services.insert(key, Arc::new(s));
        }
        fn namespace(&mut self, name: &str, labels: &[(&str, &str)]) {
            let mut l: BTreeMap<String, String> = labels
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_string()))
                .collect();
            l.insert("kubernetes.io/metadata.name".into(), name.into());
            let ns: Namespace =
                serde_json::from_value(json!({"metadata": {"name": name, "labels": l}})).unwrap();
            self.namespaces.insert(name.into(), Arc::new(ns));
        }
        fn secret(&mut self, ns: &str, name: &str) {
            self.secrets.insert(
                SecretKey::new(ns, name),
                Arc::new(tls_secret(ns, name, Some(cert_pem()), Some(key_pem()))),
            );
        }
        /// A Secret with a self-signed certificate for `sans`.
        fn secret_for(&mut self, ns: &str, name: &str, sans: &[&str]) {
            let generated = rcgen::generate_simple_self_signed(
                sans.iter().map(|n| n.to_string()).collect::<Vec<_>>(),
            )
            .unwrap();
            let (cert, key) = (generated.cert.pem(), generated.signing_key.serialize_pem());
            self.secrets.insert(
                SecretKey::new(ns, name),
                Arc::new(tls_secret(ns, name, Some(&cert), Some(&key))),
            );
        }
        fn input(&self) -> TranslateInput<'_> {
            TranslateInput {
                classes: &self.classes,
                gateways: &self.gateways,
                routes: &self.routes,
                grpc_routes: &self.grpc_routes,
                tls_routes: &self.tls_routes,
                tcp_routes: &self.tcp_routes,
                listener_sets: &self.listener_sets,
                grants: &self.grants,
                namespaces: &self.namespaces,
                services: &self.services,
                secrets: &self.secrets,
                policies: &self.policies,
                config_maps: &self.config_maps,
                servers: &self.servers,
                streams: &self.streams,
                plugins: &self.plugins,
                options: &self.options,
            }
        }
        fn run(&self) -> Desired {
            translate(&self.input())
        }
        fn clone_world(&self) -> World {
            World {
                classes: self.classes.clone(),
                gateways: self.gateways.clone(),
                routes: self.routes.clone(),
                grpc_routes: self.grpc_routes.clone(),
                tls_routes: self.tls_routes.clone(),
                tcp_routes: self.tcp_routes.clone(),
                listener_sets: self.listener_sets.clone(),
                grants: self.grants.clone(),
                namespaces: self.namespaces.clone(),
                services: self.services.clone(),
                secrets: self.secrets.clone(),
                policies: self.policies.clone(),
                config_maps: self.config_maps.clone(),
                servers: self.servers.clone(),
                streams: self.streams.clone(),
                plugins: self.plugins.clone(),
                options: self.options.clone(),
            }
        }
    }

    /// The usual Gateway `ns/gw` with an HTTP listener `http` on port 80.
    fn basic_gateway() -> Gateway {
        gateway("ns", "gw", 0, json!([http_listener("http", 80, None)]))
    }

    fn rkey(ns: &str, name: &str) -> RouteKey {
        RouteKey::new(ns, name)
    }

    fn condition<'c>(conditions: &'c [Condition], type_: &str) -> &'c Condition {
        conditions
            .iter()
            .find(|c| c.type_ == type_)
            .unwrap_or_else(|| panic!("no {type_} in {conditions:?}"))
    }

    /// (status, reason) of a condition of the first parent of a route.
    fn route_cond(d: &Desired, route: &RouteKey, type_: &str) -> (String, String) {
        let c = condition(&d.status.routes[route].parents[0].conditions, type_);
        (c.status.clone(), c.reason.clone())
    }

    fn listener_status<'d>(d: &'d Desired, gw: &str, listener: &str) -> &'d GatewayStatusListeners {
        d.status.gateways[&ObjectKey::new("ns", gw)]
            .listeners
            .as_ref()
            .unwrap()
            .iter()
            .find(|l| l.name == listener)
            .unwrap()
    }

    fn listener_cond(d: &Desired, gw: &str, listener: &str, type_: &str) -> (String, String) {
        let c = condition(&listener_status(d, gw, listener).conditions, type_);
        (c.status.clone(), c.reason.clone())
    }

    fn gateway_cond(d: &Desired, gw: &str, type_: &str) -> (String, String) {
        let c = condition(
            d.status.gateways[&ObjectKey::new("ns", gw)]
                .conditions
                .as_ref()
                .unwrap(),
            type_,
        );
        (c.status.clone(), c.reason.clone())
    }

    fn tf(status: &str, reason: &str) -> (String, String) {
        (status.to_string(), reason.to_string())
    }

    /// The locations of a server in weight order.
    fn locations<'d>(d: &'d Desired, server: &str) -> Vec<&'d LocationEntry> {
        d.server_locations[server]
            .iter()
            .map(|n| &d.locations[n])
            .collect()
    }

    fn plugins_of<'d>(d: &'d Desired, location: &LocationEntry) -> Vec<&'d PluginEntry> {
        location.plugins.iter().map(|n| &d.plugins[n]).collect()
    }

    fn strings(value: &toml::Value) -> Vec<String> {
        value
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    }

    // ---- classes ----

    #[test]
    fn supported_features_are_sorted_and_known() {
        let mut sorted = SUPPORTED_FEATURES.to_vec();
        sorted.sort();
        assert_eq!(sorted, SUPPORTED_FEATURES.to_vec());
        sorted.dedup();
        assert_eq!(sorted.len(), SUPPORTED_FEATURES.len());
    }

    #[test]
    fn class_status_for_our_classes_only() {
        let mut w = World::new();
        let mut with_params = class("params", CONTROLLER);
        with_params.spec.parameters_ref = Some(Default::default());
        w.classes.push(Arc::new(with_params));
        let d = w.run();
        assert_eq!(d.status.classes.len(), 2, "{:?}", d.status.classes.keys());
        let ours = &d.status.classes["pingap"];
        let conditions = ours.conditions.as_ref().unwrap();
        let accepted = condition(conditions, "Accepted");
        assert_eq!(
            (accepted.status.as_str(), accepted.reason.as_str()),
            ("True", "Accepted")
        );
        assert_eq!(accepted.observed_generation, Some(2));
        assert_eq!(accepted.last_transition_time, Time(Timestamp::UNIX_EPOCH));
        assert_eq!(condition(conditions, "SupportedVersion").status, "True");
        let features: Vec<&str> = ours
            .supported_features
            .as_ref()
            .unwrap()
            .iter()
            .map(|f| f.name.as_str())
            .collect();
        assert_eq!(features, SUPPORTED_FEATURES.to_vec());
        let rejected = condition(
            d.status.classes["params"].conditions.as_ref().unwrap(),
            "Accepted",
        );
        assert_eq!(
            (rejected.status.as_str(), rejected.reason.as_str()),
            ("False", "InvalidParameters")
        );
    }

    // ---- attachment ----

    #[test]
    fn simple_route() {
        let w = World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [{"backendRefs": [backend("web", 80)]}]}),
        ));
        let d = w.run();
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        let l = locs[0];
        assert_eq!(l.host, None);
        assert_eq!(l.path, "");
        assert_eq!(l.weight, WEIGHT_TOP);
        assert_eq!(l.owner, rkey("ns", "r"));
        let upstream = l.upstream.clone().unwrap();
        assert_eq!(
            upstream,
            names::upstream_name("ns", "web", &PortRef::Number(80), BackendKind::Pods, None)
        );
        let config = &d.upstreams[&upstream];
        assert_eq!(
            config.services,
            vec![ServiceRef {
                key: ServiceKey {
                    namespace: "ns".into(),
                    name: "web".into()
                },
                port: PortRef::Number(80),
                weight: None,
            }]
        );
        assert!(!config.options.spread_weights);
        assert!(l.plugins.is_empty());
        assert!(d.server_locations["https"].is_empty());

        let parent = &d.status.routes[&rkey("ns", "r")].parents[0];
        assert_eq!(parent.controller_name, CONTROLLER);
        assert_eq!(parent.parent_ref.name, "gw");
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(
            condition(&parent.conditions, "Accepted").observed_generation,
            Some(5)
        );
        assert!(
            !parent
                .conditions
                .iter()
                .any(|c| c.type_ == "PartiallyInvalid")
        );

        let ls = listener_status(&d, "gw", "http");
        assert_eq!(ls.attached_routes, 1);
        assert_eq!(
            ls.supported_kinds.as_ref().unwrap(),
            &vec![route_kind(KIND_HTTP_ROUTE)]
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "Programmed"),
            tf("True", "Programmed")
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "Conflicted"),
            tf("False", "NoConflicts")
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(gateway_cond(&d, "gw", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            gateway_cond(&d, "gw", "Programmed"),
            tf("True", "Programmed")
        );
        let gs = &d.status.gateways[&ObjectKey::new("ns", "gw")];
        assert_eq!(
            gs.addresses.as_ref().unwrap(),
            &vec![GatewayStatusAddresses {
                r#type: Some("IPAddress".into()),
                value: "192.0.2.1".into()
            }]
        );
        assert_eq!(
            d.referenced.services,
            BTreeSet::from([ServiceKey {
                namespace: "ns".into(),
                name: "web".into()
            }])
        );
    }

    #[test]
    fn routes_and_gateways_of_other_controllers_are_left_alone() {
        let mut other = basic_gateway();
        other.spec.gateway_class_name = "other".into();
        other.metadata.name = Some("foreign".into());
        let r = route(
            "ns",
            "r",
            0,
            json!({"parentRefs": [{"name": "foreign"}, {"name": "missing"}],
            "rules": [{"backendRefs": [backend("web", 80)]}]}),
        );
        let d = World::new().gw(other).rt(r).run();
        assert!(d.status.gateways.is_empty());
        assert!(d.status.routes.is_empty());
        assert!(d.locations.is_empty());
        assert!(d.referenced.services.is_empty());
    }

    #[test]
    fn section_name_and_port() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                http_listener("a", 80, Some("a.example.com")),
                http_listener("b", 8080, Some("b.example.com")),
            ]),
        );
        let rules = json!([{"backendRefs": [backend("web", 80)]}]);
        let w = World::new()
            .gw(gw)
            .rt(route("ns", "by-name", 0, json!({"parentRefs": [{"name": "gw", "sectionName": "b"}], "rules": rules})))
            .rt(route("ns", "by-port", 1, json!({"parentRefs": [{"name": "gw", "port": 80}], "rules": rules})))
            .rt(route("ns", "both-mismatch", 2, json!({"parentRefs": [{"name": "gw", "sectionName": "a", "port": 8080}], "rules": rules})))
            .rt(route("ns", "no-such", 3, json!({"parentRefs": [{"name": "gw", "sectionName": "c"}], "rules": rules})));
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "by-name"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "by-port"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "both-mismatch"), "Accepted"),
            tf("False", "NoMatchingParent")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "no-such"), "Accepted"),
            tf("False", "NoMatchingParent")
        );
        assert_eq!(listener_status(&d, "gw", "a").attached_routes, 1);
        assert_eq!(listener_status(&d, "gw", "b").attached_routes, 1);
        let hosts: Vec<(Option<String>, RouteKey)> = locations(&d, "http")
            .iter()
            .map(|l| (l.host.clone(), l.owner.clone()))
            .collect();
        assert_eq!(
            hosts,
            // Same host length: the older route first.
            vec![
                (Some("b.example.com".into()), rkey("ns", "by-name")),
                (Some("a.example.com".into()), rkey("ns", "by-port")),
            ]
        );
    }

    #[test]
    fn allowed_routes_namespaces_and_kinds() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                http_listener("same", 80, Some("same.example.com")),
                {"name": "all", "port": 80, "protocol": "HTTP", "hostname": "all.example.com",
                 "allowedRoutes": {"namespaces": {"from": "All"}}},
                {"name": "team-b", "port": 80, "protocol": "HTTP", "hostname": "b.example.com",
                 "allowedRoutes": {"namespaces": {"from": "Selector", "selector": {
                     "matchLabels": {"team": "b"},
                     "matchExpressions": [{"key": "kubernetes.io/metadata.name", "operator": "In", "values": ["other"]},
                                          {"key": "frozen", "operator": "DoesNotExist"}]}}}},
                {"name": "grpc-only", "port": 80, "protocol": "HTTP", "hostname": "g.example.com",
                 "allowedRoutes": {"kinds": [{"kind": "GRPCRoute"}], "namespaces": {"from": "All"}}},
            ]),
        );
        let mut w = World::new().gw(gw);
        w.service(service("other", "web", &[80]));
        let rules = json!([{"backendRefs": [backend("web", 80)]}]);
        let parent =
            |section: &str| json!([{"name": "gw", "namespace": "ns", "sectionName": section}]);
        for section in ["same", "all", "team-b", "grpc-only"] {
            w = w.rt(route(
                "other",
                section,
                0,
                json!({"parentRefs": parent(section), "rules": rules}),
            ));
        }
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("other", "same"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert_eq!(
            route_cond(&d, &rkey("other", "all"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("other", "team-b"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("other", "grpc-only"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert_eq!(
            listener_cond(&d, "gw", "grpc-only", "ResolvedRefs"),
            tf("False", "InvalidRouteKinds")
        );
        assert_eq!(
            listener_status(&d, "gw", "grpc-only").supported_kinds,
            Some(vec![])
        );
        assert_eq!(listener_status(&d, "gw", "same").attached_routes, 0);
        assert_eq!(listener_status(&d, "gw", "all").attached_routes, 1);

        // A namespace label change detaches the route.
        let mut w2 = World::new();
        w2.gateways = w.gateways.clone();
        w2.routes = w.routes.clone();
        w2.service(service("other", "web", &[80]));
        w2.namespace("other", &[("team", "b"), ("frozen", "yes")]);
        let d = w2.run();
        assert_eq!(
            route_cond(&d, &rkey("other", "team-b"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
    }

    #[test]
    fn selector_operators() {
        let mut w = World::new();
        w.namespace("sel", &[("a", "1")]);
        let input = w.input();
        let matches_in = |namespace: &str, v: Value| {
            let sel: GatewayListenersAllowedRoutesNamespacesSelector =
                serde_json::from_value(v).unwrap();
            let expressions = sel.match_expressions.iter().flatten().map(|e| {
                (
                    e.key.as_str(),
                    e.operator.as_str(),
                    e.values.as_deref().unwrap_or_default(),
                )
            });
            namespace_labels_match(&input, namespace, sel.match_labels.as_ref(), expressions)
        };
        let matches = |v: Value| matches_in("sel", v);
        assert!(matches(json!({})));
        assert!(!matches_in("unknown", json!({})));
        assert!(matches(json!({"matchLabels": {"a": "1"}})));
        assert!(!matches(json!({"matchLabels": {"a": "2"}})));
        let expr = |op: &str, values: Value| {
            matches(json!({"matchExpressions": [{"key": "a", "operator": op, "values": values}]}))
        };
        assert!(expr("In", json!(["1", "2"])));
        assert!(!expr("NotIn", json!(["1"])));
        assert!(expr("NotIn", json!(["2"])));
        assert!(expr("Exists", json!([])));
        assert!(!expr("DoesNotExist", json!([])));
        assert!(!expr("Bogus", json!([])));
    }

    #[test]
    fn hostname_intersection() {
        let r = |hosts: &[&str]| hosts.iter().map(|h| h.to_string()).collect::<Vec<_>>();
        let some = |h: &str| Some(h.to_string());
        assert_eq!(intersect_hostnames(None, &[]), vec![None]);
        assert_eq!(
            intersect_hostnames(None, &r(&["a.com", "a.com"])),
            vec![some("a.com")]
        );
        assert_eq!(intersect_hostnames(Some("a.com"), &[]), vec![some("a.com")]);
        assert_eq!(
            intersect_hostnames(Some("a.com"), &r(&["a.com", "b.com"])),
            vec![some("a.com")]
        );
        assert!(intersect_hostnames(Some("a.com"), &r(&["b.com"])).is_empty());
        // Wildcard listener: covers one or more labels, never the bare domain.
        assert_eq!(
            intersect_hostnames(
                Some("*.example.com"),
                &r(&[
                    "x.example.com",
                    "a.b.example.com",
                    "example.com",
                    "*.b.example.com"
                ])
            ),
            vec![
                some("x.example.com"),
                some("a.b.example.com"),
                some("*.b.example.com")
            ]
        );
        // Wildcard route hostname narrowed to the listener.
        assert_eq!(
            intersect_hostnames(Some("foo.example.com"), &r(&["*.example.com"])),
            vec![some("foo.example.com")]
        );
        assert_eq!(
            intersect_hostnames(Some("*.example.com"), &r(&["*.example.com"])),
            vec![some("*.example.com")]
        );
        assert!(intersect_hostnames(Some("*.a.example.com"), &r(&["*.b.example.com"])).is_empty());
        assert!(intersect_hostnames(Some("example.com"), &r(&["*.example.com"])).is_empty());
    }

    #[test]
    fn no_matching_listener_hostname() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([http_listener("http", 80, Some("*.example.com"))]),
        );
        let w = World::new()
            .gw(gw)
            .rt(route("ns", "miss", 0, json!({"hostnames": ["example.org"], "rules": [{"backendRefs": [backend("web", 80)]}]})))
            .rt(route("ns", "hit", 1, json!({"hostnames": ["Foo.Example.com", "example.org"], "rules": [{"backendRefs": [backend("web", 80)]}]})));
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "miss"), "Accepted"),
            tf("False", "NoMatchingListenerHostname")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "hit"), "Accepted"),
            tf("True", "Accepted")
        );
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].host.as_deref(), Some("foo.example.com"));
        assert_eq!(listener_status(&d, "gw", "http").attached_routes, 1);
    }

    /// What Pingap does with a request to `host` and `path` on `server`: the owner of
    /// the first location (by weight) whose host and path match, and the status of its
    /// `mock` plugin, if any. `None` when no location matches (404).
    fn serve<'d>(
        d: &'d Desired,
        server: &str,
        host: &str,
        path: &str,
    ) -> Option<(&'d str, Option<i64>)> {
        let location = locations(d, server).into_iter().find(|l| {
            let host_ok = match l.host.as_deref() {
                None => true,
                Some(h) => host_covers(Some(h), Some(host)),
            };
            let path_ok = match l.path.strip_prefix('~') {
                Some(re) => Regex::new(re).unwrap().is_match(path),
                None => l.path.is_empty() || l.path.strip_prefix('=') == Some(path),
            };
            host_ok && path_ok
        })?;
        let status = plugins_of(d, location)
            .iter()
            .find(|p| p.category == "mock")
            .and_then(|p| p.fields.get("status").and_then(toml::Value::as_integer));
        Some((location.owner.name.as_str(), status))
    }

    #[test]
    fn host_coverage() {
        assert!(host_covers(None, None));
        assert!(host_covers(None, Some("a.example.com")));
        assert!(!host_covers(Some("a.example.com"), None));
        assert!(host_covers(
            Some("*.example.com"),
            Some("*.foo.example.com")
        ));
        assert!(host_covers(
            Some("*.example.com"),
            Some("abc.foo.example.com")
        ));
        assert!(host_covers(Some("*.example.com"), Some("*.example.com")));
        assert!(!host_covers(
            Some("*.foo.example.com"),
            Some("*.example.com")
        ));
        assert!(!host_covers(Some("*.example.com"), Some("example.com")));
        assert!(!host_covers(Some("a.example.com"), Some("b.example.com")));
    }

    /// The listeners of conformance test GatewayHTTPListenerIsolation, with the routes of
    /// its two Gateways (without and with route hostnames).
    fn isolation_world(route_hostnames: Value) -> World {
        let listener = |name: &str, hostname: Option<&str>| {
            let mut l = http_listener(name, 80, hostname);
            l["allowedRoutes"] = json!({"namespaces": {"from": "All"}});
            l
        };
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                listener("empty", None),
                listener("wildcard-example-com", Some("*.example.com")),
                listener("wildcard-foo-example-com", Some("*.foo.example.com")),
                listener("abc-foo-example-com", Some("abc.foo.example.com")),
            ]),
        );
        let mut w = World::new().gw(gw);
        for (age, section) in [
            "empty",
            "wildcard-example-com",
            "wildcard-foo-example-com",
            "abc-foo-example-com",
        ]
        .into_iter()
        .enumerate()
        {
            w = w.rt(route(
                "ns",
                section,
                age as i64,
                json!({
                    "parentRefs": [{"name": "gw", "sectionName": section}],
                    "hostnames": route_hostnames,
                    "rules": [{"matches": [{"path": {"type": "PathPrefix", "value": format!("/{section}")}}],
                               "backendRefs": [backend("web", 80)]}],
                }),
            ));
        }
        w
    }

    #[test]
    fn listener_isolation() {
        let sections = [
            "empty",
            "wildcard-example-com",
            "wildcard-foo-example-com",
            "abc-foo-example-com",
        ];
        // Host of the request -> the listener it selects.
        let hosts = [
            ("bar.com", "empty"),
            ("bar.example.com", "wildcard-example-com"),
            ("bar.foo.example.com", "wildcard-foo-example-com"),
            ("abc.foo.example.com", "abc-foo-example-com"),
        ];
        let route_hostnames = [
            json!([]),
            json!([
                "bar.com",
                "*.example.com",
                "*.foo.example.com",
                "abc.foo.example.com"
            ]),
        ];
        for hostnames in route_hostnames {
            let d = isolation_world(hostnames.clone()).run();
            for section in sections {
                assert_eq!(
                    route_cond(&d, &rkey("ns", section), "Accepted"),
                    tf("True", "Accepted")
                );
            }
            for (host, selected) in hosts {
                for section in sections {
                    let got = serve(&d, "http", host, &format!("/{section}"));
                    if section == selected {
                        assert_eq!(got, Some((section, None)), "{hostnames} {host} /{section}");
                    } else {
                        // Not served by the route: a 404, from an isolation location or
                        // because nothing matches.
                        assert!(
                            got.is_none_or(|(_, status)| status == Some(404)),
                            "{hostnames} {host} /{section}: {got:?}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn listener_isolation_locations() {
        let d = isolation_world(json!([])).run();
        let got: Vec<(Option<&str>, &str, bool)> = locations(&d, "http")
            .iter()
            .map(|l| {
                (
                    l.host.as_deref(),
                    l.owner.name.as_str(),
                    l.upstream.is_none(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (Some("abc.foo.example.com"), "abc-foo-example-com", false),
                // Longer path first.
                (
                    Some("abc.foo.example.com"),
                    "wildcard-foo-example-com",
                    true
                ),
                (Some("abc.foo.example.com"), "wildcard-example-com", true),
                (Some("abc.foo.example.com"), "empty", true),
                (Some("*.foo.example.com"), "wildcard-foo-example-com", false),
                (Some("*.foo.example.com"), "wildcard-example-com", true),
                (Some("*.foo.example.com"), "empty", true),
                (Some("*.example.com"), "wildcard-example-com", false),
                (Some("*.example.com"), "empty", true),
                (None, "empty", false),
            ]
        );
        // A more specific listener that takes every host of a route: no location.
        let d = isolation_world(json!(["abc.foo.example.com"])).run();
        let got: Vec<(Option<&str>, &str)> = locations(&d, "http")
            .iter()
            .map(|l| (l.host.as_deref(), l.owner.name.as_str()))
            .collect();
        assert_eq!(
            got,
            vec![(Some("abc.foo.example.com"), "abc-foo-example-com")]
        );
        for section in ["empty", "wildcard-example-com", "wildcard-foo-example-com"] {
            assert_eq!(
                route_cond(&d, &rkey("ns", section), "Accepted"),
                tf("True", "Accepted")
            );
        }
    }

    #[test]
    fn listener_isolation_is_per_gateway_and_port() {
        // A wildcard listener of another Gateway, and one on another port, on the same
        // server: no isolation location for them.
        let w = World::new()
            .gw(gateway(
                "ns",
                "any",
                0,
                json!([http_listener("http", 80, None)]),
            ))
            .gw(gateway(
                "ns",
                "wild",
                1,
                json!([
                    http_listener("http", 80, Some("*.example.com")),
                    http_listener("alt", 8080, Some("a.example.com"))
                ]),
            ))
            .rt(route(
                "ns",
                "r",
                0,
                json!({"parentRefs": [{"name": "any"}],
                "rules": [{"backendRefs": [backend("web", 80)]}]}),
            ));
        let d = w.run();
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].host, None);
        assert!(locs[0].upstream.is_some());
    }

    // ---- matching and precedence ----

    #[test]
    fn path_translation() {
        use HttpRouteRulesMatchesPathType as T;
        let p = |t: T, v: &str| pingap_path(&t, v).map(|(_, _, p)| p);
        assert_eq!(p(T::PathPrefix, "/"), Ok(String::new()));
        assert_eq!(p(T::PathPrefix, "/foo"), Ok("~^/foo(/|$)".into()));
        assert_eq!(p(T::PathPrefix, "/foo/"), Ok("~^/foo(/|$)".into()));
        assert_eq!(p(T::PathPrefix, "/a.b+c"), Ok(r"~^/a\.b\+c(/|$)".into()));
        assert_eq!(p(T::Exact, "/x"), Ok("=/x".into()));
        assert_eq!(
            p(T::RegularExpression, "/v[0-9]+/.*"),
            Ok("~^(?:/v[0-9]+/.*)$".into())
        );
        assert!(p(T::RegularExpression, "/v[").is_err());
        assert!(p(T::Exact, "x").is_err());
        assert!(p(T::PathPrefix, "/a b").is_err());
        // The segment-aware prefix regex does what Gateway API says.
        let re = Regex::new("^/foo(/|$)").unwrap();
        for path in ["/foo", "/foo/", "/foo/bar"] {
            assert!(re.is_match(path), "{path}");
        }
        assert!(!re.is_match("/foobar"));
    }

    #[test]
    fn precedence_becomes_weights() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                {"name": "http", "port": 80, "protocol": "HTTP", "allowedRoutes": {"namespaces": {"from": "All"}}}
            ]),
        );
        let be = json!([backend("web", 80)]);
        let w = World::new()
            .gw(gw)
            // Newer route, same match as `old`: after it.
            .rt(route("ns", "new", 10, json!({"rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/api"}}], "backendRefs": be}]})))
            .rt(route("ns", "old", 1, json!({"rules": [
                {"matches": [{"path": {"type": "PathPrefix", "value": "/api"}}], "backendRefs": be},
                {"matches": [{"path": {"type": "PathPrefix", "value": "/api/v1"}}], "backendRefs": be},
                {"matches": [{"path": {"type": "Exact", "value": "/api"}}], "backendRefs": be},
                {"matches": [{"path": {"type": "RegularExpression", "value": "/r.*"}}], "backendRefs": be},
                {"matches": [{"path": {"type": "PathPrefix", "value": "/api"}, "headers": [{"name": "x", "value": "1"}]}], "backendRefs": be},
                {"matches": [{"path": {"type": "PathPrefix", "value": "/api"}, "headers": [{"name": "x", "value": "1"}],
                              "queryParams": [{"name": "q", "value": "2"}]}], "backendRefs": be},
            ]})))
            .rt(route("ns", "hosts", 5, json!({"hostnames": ["a.example.com", "*.example.com", "*.b.example.com"],
                "rules": [{"backendRefs": be}]})));
        let d = w.run();
        let got: Vec<(Option<&str>, &str, usize, usize, &str)> = locations(&d, "http")
            .iter()
            .map(|l| {
                (
                    l.host.as_deref(),
                    l.path.as_str(),
                    l.match_headers.len(),
                    l.match_query.len(),
                    l.owner.name.as_str(),
                )
            })
            .collect();
        assert_eq!(
            got,
            vec![
                (Some("a.example.com"), "", 0, 0, "hosts"),
                (Some("*.b.example.com"), "", 0, 0, "hosts"),
                (Some("*.example.com"), "", 0, 0, "hosts"),
                (None, "=/api", 0, 0, "old"),
                (None, "~^/api/v1(/|$)", 0, 0, "old"),
                (None, "~^/api(/|$)", 1, 1, "old"),
                (None, "~^/api(/|$)", 1, 0, "old"),
                (None, "~^/api(/|$)", 0, 0, "old"),
                (None, "~^/api(/|$)", 0, 0, "new"),
                (None, "~^(?:/r.*)$", 0, 0, "old"),
            ]
        );
        let weights: Vec<u16> = locations(&d, "http").iter().map(|l| l.weight).collect();
        let expected: Vec<u16> = (0..weights.len() as u16).map(|i| WEIGHT_TOP - i).collect();
        assert_eq!(weights, expected);
        assert!(weights.iter().all(|w| *w >= WEIGHT_FLOOR));
    }

    #[test]
    fn header_and_query_matches() {
        let w = World::new().gw(basic_gateway()).rt(route("ns", "r", 0, json!({"rules": [{
            "matches": [{"headers": [{"name": "X-Version", "value": "v2"}, {"name": "x-version", "value": "ignored"},
                                     {"name": "Accept", "value": "a:b"}],
                         "queryParams": [{"name": "debug", "value": "1"}, {"name": "debug", "value": "2"}]}],
            "backendRefs": [backend("web", 80)]}]})));
        let d = w.run();
        let l = locations(&d, "http")[0];
        assert_eq!(l.match_headers, vec!["x-version:v2", "accept:a:b"]);
        assert_eq!(l.match_query, vec!["debug:1"]);
    }

    #[test]
    fn unsupported_matches_drop_the_rule() {
        let be = json!([backend("web", 80)]);
        let w = World::new()
            .gw(basic_gateway())
            .rt(route("ns", "partial", 0, json!({"rules": [
                {"matches": [{"path": {"type": "PathPrefix", "value": "/ok"}}], "backendRefs": be},
                {"matches": [{"method": "GET"}], "backendRefs": be},
                {"matches": [{"headers": [{"type": "RegularExpression", "name": "x", "value": ".*"}]}], "backendRefs": be},
                {"matches": [{"path": {"type": "RegularExpression", "value": "(("}}], "backendRefs": be},
            ]})))
            .rt(route("ns", "none", 1, json!({"rules": [
                {"matches": [{"queryParams": [{"type": "RegularExpression", "name": "q", "value": "x"}]}], "backendRefs": be},
            ]})));
        let d = w.run();
        let partial = rkey("ns", "partial");
        assert_eq!(route_cond(&d, &partial, "Accepted"), tf("True", "Accepted"));
        let pi = condition(
            &d.status.routes[&partial].parents[0].conditions,
            "PartiallyInvalid",
        );
        assert_eq!(
            (pi.status.as_str(), pi.reason.as_str()),
            ("True", "UnsupportedValue")
        );
        assert!(pi.message.starts_with("Dropped Rule"), "{}", pi.message);
        assert!(
            pi.message.contains("rule 1")
                && pi.message.contains("rule 2")
                && pi.message.contains("rule 3")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "none"), "Accepted"),
            tf("False", "UnsupportedValue")
        );
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path, "~^/ok(/|$)");
        // Only accepted routes count.
        assert_eq!(listener_status(&d, "gw", "http").attached_routes, 1);
    }

    // ---- backends ----

    #[test]
    fn invalid_backends_get_500() {
        let mut w = World::new().gw(basic_gateway()).rt(route("ns", "r", 0, json!({"rules": [
            {"matches": [{"path": {"value": "/missing"}}], "backendRefs": [backend("gone", 80)]},
            {"matches": [{"path": {"value": "/half"}}], "backendRefs": [backend("web", 80), backend("gone", 80)]},
            {"matches": [{"path": {"value": "/quarter"}}], "backendRefs": [
                {"name": "web", "port": 80, "weight": 3}, {"name": "gone", "port": 80, "weight": 1}]},
            {"matches": [{"path": {"value": "/zero"}}], "backendRefs": [{"name": "web", "port": 80, "weight": 0}]},
            {"matches": [{"path": {"value": "/none"}}]},
            {"matches": [{"path": {"value": "/kind"}}], "backendRefs": [{"group": "example.com", "kind": "Bucket", "name": "b"}]},
            {"matches": [{"path": {"value": "/port"}}], "backendRefs": [backend("web", 81)]},
            {"matches": [{"path": {"value": "/proto"}}], "backendRefs": [backend("h2", 80)]},
        ]})));
        w.service(
            serde_json::from_value(json!({"metadata": {"namespace": "ns", "name": "h2"},
            "spec": {"ports": [{"port": 80, "appProtocol": "kubernetes.io/wss"}]}}))
            .unwrap(),
        );
        let d = w.run();
        let by_path: BTreeMap<&str, &LocationEntry> = locations(&d, "http")
            .into_iter()
            .map(|l| (l.path.as_str(), l))
            .collect();
        let full_500 = |p: &str| {
            let l = by_path[format!("~^/{p}(/|$)").as_str()];
            assert_eq!(l.upstream, None, "{p}");
            let plugins = plugins_of(&d, l);
            assert_eq!(plugins.len(), 1, "{p}");
            assert_eq!(plugins[0].category, "mock");
            assert_eq!(plugins[0].fields["status"].as_integer(), Some(500));
            assert!(!plugins[0].fields.contains_key("percentage"));
        };
        for p in ["missing", "zero", "none", "kind", "port", "proto"] {
            full_500(p);
        }
        let share = |p: &str, percent: i64| {
            let l = by_path[format!("~^/{p}(/|$)").as_str()];
            assert!(l.upstream.is_some(), "{p}");
            let plugins = plugins_of(&d, l);
            assert_eq!(plugins[0].category, "mock");
            assert_eq!(
                plugins[0].fields["percentage"].as_integer(),
                Some(percent),
                "{p}"
            );
        };
        share("half", 50);
        share("quarter", 25);
        // The 500 mocks are shared between locations.
        assert_eq!(
            d.plugins.values().filter(|p| p.category == "mock").count(),
            3
        );
        let (status, reason) = route_cond(&d, &rkey("ns", "r"), "ResolvedRefs");
        assert_eq!(
            (status.as_str(), reason.as_str()),
            ("False", "BackendNotFound")
        );
        let message = &condition(
            &d.status.routes[&rkey("ns", "r")].parents[0].conditions,
            "ResolvedRefs",
        )
        .message;
        assert!(
            message.contains("ns/gone") && message.contains("Bucket") && message.contains("wss"),
            "{message}"
        );
        // Invalid backends do not affect acceptance.
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("True", "Accepted")
        );
    }

    #[test]
    fn weighted_backends_share_one_upstream() {
        let be = json!([{"name": "web", "port": 80, "weight": 90}, {"name": "v2", "port": 80, "weight": 10}]);
        let be_reordered = json!([{"name": "v2", "port": 80, "weight": 10}, {"name": "web", "port": 80, "weight": 90}]);
        let w = World::new()
            .gw(basic_gateway())
            .rt(route("ns", "a", 0, json!({"rules": [{"matches": [{"path": {"value": "/a"}}], "backendRefs": be}]})))
            .rt(route("ns", "b", 1, json!({"rules": [{"matches": [{"path": {"value": "/b"}}], "backendRefs": be_reordered}]})));
        let d = w.run();
        assert_eq!(d.upstreams.len(), 1);
        let (name, config) = d.upstreams.iter().next().unwrap();
        assert!(name.contains("-split-"), "{name}");
        assert!(config.options.spread_weights);
        let weights: BTreeMap<&str, Option<u32>> = config
            .services
            .iter()
            .map(|s| (s.key.name.as_str(), s.weight))
            .collect();
        assert_eq!(
            weights,
            BTreeMap::from([("web", Some(90)), ("v2", Some(10))])
        );
        assert!(
            locations(&d, "http")
                .iter()
                .all(|l| l.upstream.as_ref() == Some(name))
        );
    }

    #[test]
    fn backend_reference_grants() {
        let mut w = World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [
            {"backendRefs": [{"name": "web", "namespace": "other", "port": 80}]}]}),
        ));
        w.service(service("other", "web", &[80]));
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        assert_eq!(locations(&d, "http")[0].upstream, None);
        assert!(d.referenced.services.contains(&ServiceKey {
            namespace: "other".into(),
            name: "web".into()
        }));

        // A grant for another Service or from another kind does not help.
        w.grants = vec![
            Arc::new(grant("other", "HTTPRoute", "ns", "Service", Some("api"))),
            Arc::new(grant("other", "Gateway", "ns", "Service", None)),
        ];
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );

        w.grants.push(Arc::new(grant(
            "other",
            "HTTPRoute",
            "ns",
            "Service",
            Some("web"),
        )));
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        let upstream = locations(&d, "http")[0].upstream.clone().unwrap();
        assert_eq!(d.upstreams[&upstream].services[0].key.namespace, "other");
    }

    #[test]
    fn external_name_backends() {
        let mut w = World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [
            {"backendRefs": [backend("ext", 443)]}]}),
        ));
        w.service(
            serde_json::from_value(json!({"metadata": {"namespace": "ns", "name": "ext"},
            "spec": {"type": "ExternalName", "externalName": "api.example.net."}}))
            .unwrap(),
        );
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("False", "InvalidKind")
        );
        assert!(d.external.is_empty());

        w.options.external_name = true;
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        let name = locations(&d, "http")[0].upstream.clone().unwrap();
        assert!(
            name.ends_with(&name[name.len() - 8..]) && name.contains("-ext-"),
            "{name}"
        );
        assert_eq!(d.external[&name].addr, "api.example.net:443");
        assert!(d.upstreams.is_empty());
    }

    // ---- TLS ----

    #[test]
    fn https_listener_certificates() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                https_listener("a", Some("a.example.com"), "cert"),
                https_listener("b", Some("b.example.com"), "cert"),
                https_listener("missing", Some("m.example.com"), "nope"),
                {"name": "cross", "port": 443, "protocol": "HTTPS", "hostname": "x.example.com",
                 "tls": {"certificateRefs": [{"name": "shared", "namespace": "certs"}]}},
                {"name": "kind", "port": 443, "protocol": "HTTPS", "hostname": "k.example.com",
                 "tls": {"certificateRefs": [{"group": "example.com", "kind": "Vault", "name": "v"}]}},
            ]),
        );
        let mut w = World::new().gw(gw).rt(route(
            "ns",
            "r",
            0,
            json!({
            "parentRefs": [{"name": "gw"}], "rules": [{"backendRefs": [backend("web", 80)]}]}),
        ));
        w.secret("ns", "cert");
        w.secret("certs", "shared");
        let d = w.run();
        // One certificate per listener hostname, also from one Secret.
        assert_eq!(d.certificates.len(), 2);
        for host in ["a.example.com", "b.example.com"] {
            let cert = &d.certificates
                [&names::certificate_name(&SecretKey::new("ns", "cert"), Some(host))];
            assert_eq!(cert.domains, vec![host]);
            assert_eq!(cert.tls_cert, cert_pem());
        }
        assert_eq!(
            listener_cond(&d, "gw", "missing", "ResolvedRefs"),
            tf("False", "InvalidCertificateRef")
        );
        assert_eq!(listener_cond(&d, "gw", "missing", "Programmed").0, "False");
        assert_eq!(
            listener_cond(&d, "gw", "cross", "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        assert_eq!(
            listener_cond(&d, "gw", "kind", "ResolvedRefs"),
            tf("False", "InvalidCertificateRef")
        );
        // Routes still attach to listeners with unresolved references.
        assert_eq!(listener_status(&d, "gw", "missing").attached_routes, 1);
        let hosts: Vec<Option<&str>> = locations(&d, "https")
            .iter()
            .map(|l| l.host.as_deref())
            .collect();
        assert_eq!(hosts, vec![Some("a.example.com"), Some("b.example.com")]);
        assert!(d.server_locations["http"].is_empty());
        assert_eq!(
            d.referenced.secrets,
            BTreeSet::from([
                SecretKey::new("ns", "cert"),
                SecretKey::new("ns", "nope"),
                SecretKey::new("certs", "shared")
            ])
        );

        w.grants
            .push(Arc::new(grant("certs", "Gateway", "ns", "Secret", None)));
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "cross", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(d.certificates.len(), 3);
    }

    #[test]
    fn certificate_of_a_listener_without_hostname_is_the_default() {
        let gw = gateway("ns", "gw", 0, json!([https_listener("a", None, "cert")]));
        let mut w = World::new().gw(gw);
        w.secret("ns", "cert");
        let d = w.run();
        let cert = d.certificates.values().next().unwrap();
        // Its own names (the SAN of the fixture), explicitly.
        assert_eq!(cert.domains, vec!["example.com"]);
        assert!(cert.is_default);
    }

    #[test]
    fn hostname_claims_names() {
        assert!(hostname_claims("a.example.com", "a.example.com"));
        assert!(!hostname_claims("a.example.com", "b.example.com"));
        assert!(!hostname_claims("a.example.com", "*.example.com"));
        assert!(hostname_claims("*.example.com", "*.example.com"));
        assert!(hostname_claims("*.example.com", "a.example.com"));
        assert!(hostname_claims("*.example.com", "a.b.example.com"));
        assert!(hostname_claims("*.example.com", "*.a.example.com"));
        assert!(!hostname_claims("*.example.com", "example.com"));
        assert!(!hostname_claims("*.example.com", "aexample.com"));
        assert!(!hostname_claims("*.example.com", "*"));
    }

    /// The listeners of the misdirected-request conformance test: one Secret for a
    /// listener without hostname, an exact, a wildcard and an exact name inside the
    /// wildcard. Each hostname gets its own certificate, so `strict_sni` can tell them
    /// apart; the listener without hostname keeps the default certificate.
    #[test]
    fn listeners_sharing_a_secret_get_a_certificate_each() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                https_listener("https", None, "cert"),
                https_listener("host", Some("second-example.org"), "cert"),
                https_listener("wild", Some("*.wildcard.org"), "cert"),
                https_listener("in-wild", Some("fourth-example.wildcard.org"), "cert"),
            ]),
        );
        let mut w = World::new().gw(gw);
        // The SANs of the conformance suite's certificate.
        w.secret_for("ns", "cert", &["*", "*.org", "*.wildcard.org"]);
        let d = w.run();
        let secret = SecretKey::new("ns", "cert");
        let cert = |host: Option<&str>| &d.certificates[&names::certificate_name(&secret, host)];
        assert_eq!(d.certificates.len(), 4);
        // `*.wildcard.org` belongs to its listener: the default certificate keeps the rest.
        assert_eq!(cert(None).domains, vec!["*", "*.org"]);
        assert!(cert(None).is_default);
        for host in [
            "second-example.org",
            "*.wildcard.org",
            "fourth-example.wildcard.org",
        ] {
            assert_eq!(cert(Some(host)).domains, vec![host.to_string()]);
            assert!(!cert(Some(host)).is_default);
        }
    }

    // ---- listeners ----

    #[test]
    fn unsupported_listeners() {
        let gw = gateway(
            "ns",
            "gw",
            0,
            json!([
                http_listener("ok", 80, None),
                {"name": "tcp", "port": 9000, "protocol": "TCP"},
                http_listener("noport", 9999, None),
            ]),
        );
        let d = World::new().gw(gw).run();
        assert_eq!(
            listener_cond(&d, "gw", "tcp", "Accepted"),
            tf("False", "UnsupportedProtocol")
        );
        assert_eq!(
            listener_status(&d, "gw", "tcp").supported_kinds,
            Some(vec![])
        );
        assert_eq!(
            listener_cond(&d, "gw", "noport", "Accepted"),
            tf("False", "PortUnavailable")
        );
        assert_eq!(listener_cond(&d, "gw", "noport", "Programmed").0, "False");
        assert_eq!(
            gateway_cond(&d, "gw", "Accepted"),
            tf("True", "ListenersNotValid")
        );

        let only_bad = gateway(
            "ns",
            "gw",
            0,
            json!([{"name": "udp", "port": 53, "protocol": "UDP"}]),
        );
        let d = World::new().gw(only_bad).run();
        assert_eq!(
            gateway_cond(&d, "gw", "Accepted"),
            tf("False", "ListenersNotValid")
        );
        assert_eq!(gateway_cond(&d, "gw", "Programmed").0, "False");
        assert!(
            d.status.gateways[&ObjectKey::new("ns", "gw")]
                .addresses
                .is_none()
        );
    }

    #[test]
    fn servers_option_limits_the_servers() {
        let mut w = World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [{"backendRefs": [backend("web", 80)]}]}),
        ));
        w.servers.push(server("http2", &[80], false));
        let d = w.run();
        assert_eq!(locations(&d, "http").len(), 1);
        assert_eq!(locations(&d, "http2").len(), 1);
        w.options.servers = vec!["http2".into()];
        let d = w.run();
        assert!(!d.server_locations.contains_key("http"));
        assert_eq!(locations(&d, "http2").len(), 1);
    }

    #[test]
    fn listener_conflicts() {
        let mut w = World::new()
            .gw(gateway("ns", "old", 0, json!([http_listener("http", 80, Some("a.example.com"))])))
            .gw(gateway("ns", "new", 5, json!([
                http_listener("same", 80, Some("a.example.com")),
                http_listener("other", 80, Some("b.example.com")),
            ])))
            .gw(gateway("ns", "mixed", 9, json!([
                {"name": "plain", "port": 8000, "protocol": "HTTP"},
                {"name": "tls", "port": 8000, "protocol": "HTTPS", "tls": {"certificateRefs": [{"name": "cert"}]}},
            ])));
        w.servers.push(server("plain8000", &[8000], false));
        w.servers.push(server("tls8000", &[8000], true));
        w.secret("ns", "cert");
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "old", "http", "Conflicted"),
            tf("False", "NoConflicts")
        );
        // Across Gateways: merged, not conflicted.
        for name in ["same", "other"] {
            assert_eq!(
                listener_cond(&d, "new", name, "Conflicted"),
                tf("False", "NoConflicts")
            );
            assert_eq!(
                listener_cond(&d, "new", name, "Programmed"),
                tf("True", "Programmed")
            );
        }
        assert_eq!(gateway_cond(&d, "new", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            listener_cond(&d, "mixed", "plain", "Conflicted"),
            tf("True", "ProtocolConflict")
        );
        assert_eq!(
            listener_cond(&d, "mixed", "tls", "Conflicted"),
            tf("True", "ProtocolConflict")
        );
        assert_eq!(
            gateway_cond(&d, "mixed", "Accepted"),
            tf("False", "ListenersNotValid")
        );
    }

    #[test]
    fn gateways_share_servers() {
        let w = World::new()
            .gw(gateway("ns", "gw", 0, json!([http_listener("http", 80, Some("a.example.com"))])))
            .gw(gateway("ns", "gw2", 1, json!([http_listener("http", 80, Some("b.example.com"))])))
            .rt(route("ns", "a", 0, json!({"rules": [{"backendRefs": [backend("web", 80)]}]})))
            .rt(route("ns", "b", 1, json!({"parentRefs": [{"name": "gw2"}], "rules": [{"backendRefs": [backend("web", 80)]}]})));
        let d = w.run();
        let hosts: Vec<Option<&str>> = locations(&d, "http")
            .iter()
            .map(|l| l.host.as_deref())
            .collect();
        assert_eq!(hosts, vec![Some("a.example.com"), Some("b.example.com")]);
        // One upstream for the same backend.
        assert_eq!(d.upstreams.len(), 1);
        assert_eq!(
            gateway_cond(&d, "gw2", "Programmed"),
            tf("True", "Programmed")
        );
    }

    #[test]
    fn gateways_with_the_same_listener_are_merged() {
        // The conformance base Gateways: three plain HTTP listeners on port 80 without
        // hostname, each with its routes.
        let w = World::new()
            .gw(gateway("ns", "gw", 0, json!([http_listener("http", 80, None)])))
            .gw(gateway("ns", "gw2", 1, json!([http_listener("http", 80, None)])))
            .rt(route("ns", "a", 0, json!({"rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/a"}}], "backendRefs": [backend("web", 80)]}]})))
            .rt(route("ns", "b", 1, json!({"parentRefs": [{"name": "gw2"}], "rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/b"}}], "backendRefs": [backend("web", 80)]}]})));
        let d = w.run();
        for g in ["gw", "gw2"] {
            assert_eq!(gateway_cond(&d, g, "Accepted"), tf("True", "Accepted"));
            assert_eq!(gateway_cond(&d, g, "Programmed"), tf("True", "Programmed"));
            assert_eq!(
                listener_cond(&d, g, "http", "Conflicted"),
                tf("False", "NoConflicts")
            );
        }
        let mut paths: Vec<&str> = locations(&d, "http")
            .iter()
            .map(|l| l.path.as_str())
            .collect();
        paths.sort_unstable();
        assert_eq!(paths, vec!["~^/a(/|$)", "~^/b(/|$)"]);
    }

    #[test]
    fn requested_addresses() {
        let mut g = basic_gateway();
        g.spec.addresses = Some(vec![
            serde_json::from_value(json!({"type": "IPAddress", "value": "192.0.2.1"})).unwrap(),
        ]);
        let d = World::new().gw(g.clone()).run();
        assert_eq!(
            gateway_cond(&d, "gw", "Programmed"),
            tf("True", "Programmed")
        );
        g.spec.addresses = Some(vec![
            serde_json::from_value(json!({"type": "IPAddress", "value": "198.51.100.7"})).unwrap(),
        ]);
        let d = World::new().gw(g.clone()).run();
        assert_eq!(
            gateway_cond(&d, "gw", "Programmed"),
            tf("False", "AddressNotUsable")
        );
        g.spec.addresses = Some(vec![
            serde_json::from_value(json!({"type": "example.com/named", "value": "x"})).unwrap(),
        ]);
        let d = World::new().gw(g).run();
        assert_eq!(
            gateway_cond(&d, "gw", "Accepted"),
            tf("False", "UnsupportedAddress")
        );
        let mut w = World::new().gw(basic_gateway());
        w.options.addresses = vec!["lb.example.com".into()];
        let d = w.run();
        assert_eq!(
            d.status.gateways[&ObjectKey::new("ns", "gw")]
                .addresses
                .as_ref()
                .unwrap()[0]
                .r#type
                .as_deref(),
            Some("Hostname")
        );
        w.options.addresses.clear();
        assert_eq!(
            gateway_cond(&w.run(), "gw", "Programmed"),
            tf("False", "AddressNotAssigned")
        );
    }

    // ---- filters ----

    fn one_rule(filters: Value, matches: Value) -> World {
        World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [{
            "matches": matches, "filters": filters, "backendRefs": [backend("web", 80)]}]}),
        ))
    }

    #[test]
    fn header_modifiers() {
        let d = one_rule(
            json!([
                {"type": "RequestHeaderModifier", "requestHeaderModifier": {
                    "set": [{"name": "X-Set", "value": "1"}, {"name": "Host", "value": "Internal.example.com"}],
                    "add": [{"name": "X-Add", "value": "a b"}], "remove": ["X-Drop"]}},
                {"type": "ResponseHeaderModifier", "responseHeaderModifier": {"set": [{"name": "X-Resp", "value": "2"}]}},
            ]),
            json!([]),
        )
        .run();
        let l = locations(&d, "http")[0];
        assert_eq!(l.proxy_set_headers, vec!["host:internal.example.com"]);
        let plugins = plugins_of(&d, l);
        assert_eq!(plugins.len(), 2);
        assert_eq!(plugins[0].category, "request_headers");
        assert_eq!(strings(&plugins[0].fields["set_headers"]), vec!["X-Set:1"]);
        assert_eq!(
            strings(&plugins[0].fields["add_headers"]),
            vec!["X-Add:a b"]
        );
        assert_eq!(
            strings(&plugins[0].fields["remove_headers"]),
            vec!["X-Drop"]
        );
        assert_eq!(plugins[1].category, "response_headers");
        assert_eq!(strings(&plugins[1].fields["set_headers"]), vec!["X-Resp:2"]);
        assert!(l.upstream.is_some());
    }

    #[test]
    fn unsafe_or_unsupported_filters_drop_the_rule() {
        for filters in [
            json!([{"type": "RequestHeaderModifier", "requestHeaderModifier": {"set": [{"name": "X", "value": "$HOME"}]}}]),
            json!([{"type": "ResponseHeaderModifier", "responseHeaderModifier": {"add": [{"name": "X", "value": ":path"}]}}]),
            json!([{"type": "RequestHeaderModifier", "requestHeaderModifier": {"remove": ["Host"]}}]),
            json!([{"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "web", "port": 80}, "percent": 101}}]),
            json!([{"type": "CORS", "cors": {"allowOrigins": ["ftp://a.example.com"]}}]),
            json!([{"type": "ExtensionRef", "extensionRef": {"group": "x", "kind": "y", "name": "z"}}]),
            json!([{"type": "URLRewrite", "urlRewrite": {"path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/x"}}}]),
        ] {
            let matches = json!([{"path": {"type": "Exact", "value": "/e"}}]);
            let d = one_rule(filters.clone(), matches).run();
            assert_eq!(
                route_cond(&d, &rkey("ns", "r"), "Accepted"),
                tf("False", "UnsupportedValue"),
                "{filters}"
            );
            assert!(d.locations.is_empty(), "{filters}");
        }
    }

    fn header_filter(kind: &str, name: &str, value: &str) -> Value {
        let field = if kind == "RequestHeaderModifier" {
            "requestHeaderModifier"
        } else {
            "responseHeaderModifier"
        };
        json!({"type": kind, field: {"set": [{"name": name, "value": value}]}})
    }

    fn categories<'d>(d: &'d Desired, l: &LocationEntry) -> Vec<&'d str> {
        plugins_of(d, l)
            .iter()
            .map(|p| p.category.as_str())
            .collect()
    }

    #[test]
    fn backend_filters_of_a_single_backend() {
        let d = World::new()
            .gw(basic_gateway())
            .rt(route("ns", "r", 0, json!({"rules": [{
                "filters": [header_filter("RequestHeaderModifier", "X-Both", "rule")],
                "backendRefs": [{"name": "web", "port": 80, "filters": [
                    {"type": "RequestHeaderModifier", "requestHeaderModifier": {
                        "set": [{"name": "X-Both", "value": "backend"}, {"name": "Host", "value": "web.internal"}],
                        "add": [{"name": "X-Add", "value": "a"}], "remove": ["X-Drop"]}},
                    header_filter("ResponseHeaderModifier", "X-Resp", "1"),
                ]}],
            }]})))
            .run();
        let r = rkey("ns", "r");
        assert_eq!(route_cond(&d, &r, "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            route_cond(&d, &r, "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        let l = locations(&d, "http")[0];
        assert!(l.upstream.is_some());
        assert_eq!(l.proxy_set_headers, vec!["host:web.internal"]);
        // The rule's filters run first, so the backend's set wins.
        assert_eq!(
            categories(&d, l),
            vec!["request_headers", "request_headers", "response_headers"]
        );
        let plugins = plugins_of(&d, l);
        assert_eq!(
            strings(&plugins[0].fields["set_headers"]),
            vec!["X-Both:rule"]
        );
        assert_eq!(
            strings(&plugins[1].fields["set_headers"]),
            vec!["X-Both:backend"]
        );
        assert_eq!(strings(&plugins[1].fields["add_headers"]), vec!["X-Add:a"]);
        assert_eq!(
            strings(&plugins[1].fields["remove_headers"]),
            vec!["X-Drop"]
        );
        assert_eq!(strings(&plugins[2].fields["set_headers"]), vec!["X-Resp:1"]);

        // The location and its plugins are valid Pingap entries.
        let name = &d.server_locations["http"][0];
        let out = super::super::render::render_location(name, l);
        let doc: toml::Table = toml::from_str(&out).unwrap();
        let conf = doc["locations"][name.as_str()].as_table().unwrap();
        assert_eq!(strings(&conf["plugins"]), l.plugins);
        for plugin in &l.plugins {
            let out = super::super::render::render_plugin(plugin, &d.plugins[plugin]);
            let doc: toml::Table = toml::from_str(&out).unwrap();
            let entry = doc["plugins"][plugin.as_str()].as_table().unwrap();
            assert!(entry["category"].as_str().unwrap().ends_with("_headers"));
            assert!(entry["set_headers"].as_array().is_some());
        }
    }

    #[test]
    fn same_backend_filters_on_every_weighted_backend() {
        let f = json!([header_filter("RequestHeaderModifier", "X-Pool", "blue")]);
        let other = json!([header_filter("RequestHeaderModifier", "X-Pool", "green")]);
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [{"backendRefs": [
                    {"name": "web", "port": 80, "weight": 3, "filters": f},
                    {"name": "v2", "port": 80, "weight": 1, "filters": f},
                    // Never forwarded to, so its filters do not matter.
                    {"name": "api", "port": 80, "weight": 0, "filters": other},
                ]}]}),
            ))
            .run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("True", "Accepted")
        );
        let l = locations(&d, "http")[0];
        assert!(l.upstream.as_ref().unwrap().contains("-split-"));
        let plugins = plugins_of(&d, l);
        assert_eq!(plugins.len(), 1);
        assert_eq!(
            strings(&plugins[0].fields["set_headers"]),
            vec!["X-Pool:blue"]
        );
    }

    #[test]
    fn different_backend_filters_drop_the_rule() {
        // The manifest of the HTTPRouteRequestHeaderModifierBackendWeights test: Pingap
        // cannot pick the plugins of a location by the backend a request goes to.
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [
                    {"matches": [{"path": {"value": "/ok"}}], "backendRefs": [backend("web", 80)]},
                    {"backendRefs": [
                        {"name": "web", "port": 80, "weight": 10,
                         "filters": [header_filter("RequestHeaderModifier", "Backend", "web")]},
                        {"name": "v2", "port": 80, "weight": 10,
                         "filters": [header_filter("RequestHeaderModifier", "Backend", "v2")]},
                    ]},
                    {"matches": [{"path": {"value": "/some"}}], "backendRefs": [
                        {"name": "web", "port": 80,
                         "filters": [header_filter("RequestHeaderModifier", "Backend", "web")]},
                        backend("v2", 80),
                    ]},
                ]}),
            ))
            .run();
        let r = rkey("ns", "r");
        assert_eq!(route_cond(&d, &r, "Accepted"), tf("True", "Accepted"));
        let pi = condition(
            &d.status.routes[&r].parents[0].conditions,
            "PartiallyInvalid",
        );
        assert_eq!(pi.reason, "UnsupportedValue");
        assert!(
            pi.message
                .contains("rule 1: backendRefs with different filters")
                && pi
                    .message
                    .contains("rule 2: backendRefs with different filters"),
            "{}",
            pi.message
        );
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        assert_eq!(locs[0].path, "~^/ok(/|$)");
    }

    #[test]
    fn unsupported_backend_filters_drop_the_rule() {
        for filter in [
            json!({"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "v2", "port": 80}}}),
            json!({"type": "CORS", "cors": {"allowOrigins": ["https://a.example.com"]}}),
            json!({"type": "ExtensionRef", "extensionRef": {"group": "x", "kind": "y", "name": "z"}}),
            json!({"type": "RequestHeaderModifier", "requestHeaderModifier": {"set": [{"name": "X", "value": "$HOME"}]}}),
        ] {
            let d = World::new()
                .gw(basic_gateway())
                .rt(route(
                    "ns",
                    "r",
                    0,
                    json!({"rules": [{"backendRefs": [
                    {"name": "web", "port": 80, "filters": [filter]}]}]}),
                ))
                .run();
            let r = rkey("ns", "r");
            assert_eq!(
                route_cond(&d, &r, "Accepted"),
                tf("False", "UnsupportedValue"),
                "{filter}"
            );
            assert!(d.locations.is_empty(), "{filter}");
        }
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [{"backendRefs": [
                {"name": "web", "port": 80, "filters": [
                    {"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "v2", "port": 80}}}]}]}]}),
            ))
            .run();
        let message = &condition(
            &d.status.routes[&rkey("ns", "r")].parents[0].conditions,
            "Accepted",
        )
        .message;
        assert!(
            message.contains("RequestMirror filters on backendRefs are not supported"),
            "{message}"
        );
    }

    #[test]
    fn backend_filters_skip_the_500_share() {
        let f = json!([header_filter("ResponseHeaderModifier", "X-Backend", "1")]);
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [
                    {"matches": [{"path": {"value": "/half"}}], "backendRefs": [
                        {"name": "web", "port": 80, "filters": f},
                        {"name": "gone", "port": 80, "filters": f}]},
                    {"matches": [{"path": {"value": "/gone"}}], "backendRefs": [
                        {"name": "gone", "port": 80, "filters": f}]},
                ]}),
            ))
            .run();
        let by_path: BTreeMap<&str, &LocationEntry> = locations(&d, "http")
            .into_iter()
            .map(|l| (l.path.as_str(), l))
            .collect();
        let half = by_path["~^/half(/|$)"];
        assert!(half.upstream.is_some());
        // Requests the mock answers stop before the backend's request plugins, and
        // `response_headers` (without `always`) leaves the mock's response alone.
        assert_eq!(categories(&d, half), vec!["mock", "response_headers"]);
        let gone = by_path["~^/gone(/|$)"];
        assert_eq!(gone.upstream, None);
        assert_eq!(categories(&d, gone), vec!["mock"]);
    }

    #[test]
    fn grpc_backend_filters() {
        let w = World::h2().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [{
                "matches": [{"method": {"service": "pkg.Svc", "method": "Get"}}],
                "backendRefs": [{"name": "grpc", "port": 9000, "filters": [
                    header_filter("RequestHeaderModifier", "x-backend", "grpc"),
                    header_filter("ResponseHeaderModifier", "x-resp", "1"),
                ]}],
            }]}),
        ));
        let d = w.run();
        let key = rkey("ns", "g");
        assert_eq!(grpc_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        let l = locations(&d, "http")[0];
        assert!(d.upstreams[l.upstream.as_ref().unwrap()].h2c);
        assert_eq!(
            categories(&d, l),
            vec!["request_headers", "response_headers"]
        );
        assert_eq!(
            strings(&plugins_of(&d, l)[0].fields["set_headers"]),
            vec!["x-backend:grpc"]
        );
    }

    #[test]
    fn url_rewrite() {
        let rewrite = |filter: Value, prefix: &str| {
            let d = one_rule(
                json!([{"type": "URLRewrite", "urlRewrite": filter}]),
                json!([{"path": {"type": "PathPrefix", "value": prefix}}]),
            )
            .run();
            let l = locations(&d, "http")[0].clone();
            (l.rewrite, l.proxy_set_headers)
        };
        assert_eq!(
            rewrite(
                json!({"hostname": "Backend.example.com", "path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/xyz/"}}),
                "/foo"
            ),
            (
                Some("^/foo /xyz".into()),
                vec!["host:backend.example.com".to_string()]
            )
        );
        assert_eq!(
            rewrite(
                json!({"path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/"}}),
                "/foo/"
            ),
            (Some("^/foo/? /".into()), vec![])
        );
        assert_eq!(
            rewrite(
                json!({"path": {"type": "ReplaceFullPath", "replaceFullPath": "/one"}}),
                "/foo"
            ),
            (Some(".* /one".into()), vec![])
        );
        // The prefix rewrite with Pingap's semantics (first match replaced, rest kept)
        // gives the table of the Gateway API spec.
        let apply = |rule: &str, path: &str| {
            let (pattern, replacement) = rule.split_once(' ').unwrap();
            Regex::new(pattern)
                .unwrap()
                .replace(path, replacement)
                .to_string()
        };
        for (path, prefix, replace, want) in [
            ("/foo/bar", "/foo", "/xyz", "/xyz/bar"),
            ("/foo/bar", "/foo", "/xyz/", "/xyz/bar"),
            ("/foo", "/foo", "/xyz", "/xyz"),
            ("/foo/", "/foo", "/xyz", "/xyz/"),
            ("/foo/bar", "/foo", "", "/bar"),
            ("/foo/", "/foo", "", "/"),
            ("/foo", "/foo", "", "/"),
            ("/foo/", "/foo", "/", "/"),
            ("/foo", "/foo", "/", "/"),
        ] {
            let (rule, _) = rewrite(
                json!({"path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": replace}}),
                prefix,
            );
            assert_eq!(
                apply(&rule.unwrap(), path),
                want,
                "{path} {prefix} {replace}"
            );
        }
    }

    #[test]
    fn backend_url_rewrite() {
        let full = json!({"type": "URLRewrite", "urlRewrite": {"path": {"type": "ReplaceFullPath", "replaceFullPath": "/rewritten-full"}}});
        let prefix = json!({"type": "URLRewrite", "urlRewrite": {"hostname": "B.example.com",
            "path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/rewritten-prefix"}}});
        let header = json!({"type": "RequestHeaderModifier", "requestHeaderModifier": {"set": [{"name": "x", "value": "1"}]}});
        let with = |name: &str, filters: Value| {
            let mut b = backend(name, 80);
            b["filters"] = filters;
            b
        };
        let run = |rule_filters: Value, backends: Value| {
            let w = World::new().gw(basic_gateway()).rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [{"matches": [{"path": {"type": "PathPrefix", "value": "/p"}}],
                                  "filters": rule_filters, "backendRefs": backends}]}),
            ));
            w.run()
        };
        // One backend, or the same filter on every backend: the rule's rewrite.
        for backends in [
            json!([with("web", json!([full]))]),
            json!([with("web", json!([full])), with("v2", json!([full]))]),
        ] {
            let d = run(json!([]), backends);
            let l = locations(&d, "http")[0];
            assert_eq!(l.rewrite.as_deref(), Some(".* /rewritten-full"));
            assert!(l.upstream.is_some());
        }
        let d = run(json!([header]), json!([with("web", json!([prefix]))]));
        let l = locations(&d, "http")[0];
        assert_eq!(l.rewrite.as_deref(), Some("^/p /rewritten-prefix"));
        assert_eq!(l.proxy_set_headers, vec!["host:b.example.com".to_string()]);
        assert_eq!(plugins_of(&d, l)[0].category, "request_headers");
        // Different filters per backend, other backend filters, or a rewrite of the rule
        // too: the rule is dropped.
        for (rule_filters, backends) in [
            (
                json!([]),
                json!([with("web", json!([full])), backend("v2", 80)]),
            ),
            (
                json!([]),
                json!([with("web", json!([full])), with("v2", json!([prefix]))]),
            ),
            (json!([full]), json!([with("web", json!([prefix]))])),
        ] {
            let d = run(rule_filters.clone(), backends.clone());
            assert!(d.locations.is_empty(), "{rule_filters} {backends}");
            assert_eq!(
                route_cond(&d, &rkey("ns", "r"), "Accepted"),
                tf("False", "UnsupportedValue"),
                "{rule_filters} {backends}"
            );
        }
    }

    /// The redirect plugin fields of the only location of `route_spec` on `server`.
    fn redirect_of(gw: Gateway, filter: Value, hostnames: Value, server: &str) -> toml::Table {
        let mut w = World::new().gw(gw).rt(route(
            "ns",
            "r",
            0,
            json!({"hostnames": hostnames, "rules": [{
            "matches": [{"path": {"type": "PathPrefix", "value": "/old"}}],
            "filters": [{"type": "RequestRedirect", "requestRedirect": filter}]}]}),
        ));
        w.secret("ns", "cert");
        let d = w.run();
        let l = locations(&d, server)[0];
        assert_eq!(l.upstream, None);
        let plugins = plugins_of(&d, l);
        assert_eq!(plugins.len(), 1);
        assert_eq!(plugins[0].category, "redirect");
        plugins[0].fields.clone()
    }

    #[test]
    fn redirects() {
        let http = basic_gateway;
        let https = || {
            gateway(
                "ns",
                "gw",
                0,
                json!([https_listener("https", None, "cert")]),
            )
        };
        let any = json!([]);

        // Hostname only: a path target (keeps the query) with the host.
        let f = redirect_of(
            http(),
            json!({"hostname": "example.org"}),
            any.clone(),
            "http",
        );
        assert_eq!(f["host"].as_str(), Some("example.org"));
        assert_eq!(strings(&f["rules"]), vec!["^/(.*)$ /${1}"]);
        assert_eq!(f["status"].as_integer(), Some(302));
        assert!(!f.contains_key("http_to_https"));

        // To HTTPS on the well-known port, host of the request.
        let f = redirect_of(
            http(),
            json!({"scheme": "https", "statusCode": 301}),
            any.clone(),
            "http",
        );
        assert_eq!(f["http_to_https"].as_bool(), Some(true));
        assert!(!f.contains_key("host"));
        assert_eq!(f["status"].as_integer(), Some(301));

        // Another port of the request host: a whole URL, host without its port.
        let f = redirect_of(http(), json!({"port": 8083}), any.clone(), "http");
        assert_eq!(strings(&f["rules"]), vec!["^/(.*)$ http://$host:8083/${1}"]);
        assert_eq!(f["http_to_https"].as_bool(), Some(true));

        // Hostname and port, default port elided.
        let f = redirect_of(
            http(),
            json!({"hostname": "example.org", "port": 80}),
            any.clone(),
            "http",
        );
        assert_eq!(f["host"].as_str(), Some("example.org"));
        let f = redirect_of(
            http(),
            json!({"hostname": "example.org", "scheme": "https", "port": 8443}),
            any.clone(),
            "http",
        );
        // A request for example.org itself must go to the other port too, and Pingap
        // keeps the request authority for its own host: a whole URL.
        assert_eq!(
            strings(&f["rules"]),
            vec!["^/(.*)$ https://example.org:8443/${1}"]
        );
        assert!(!f.contains_key("host"));

        // Exact location host, other port: Pingap would keep the request port.
        let f = redirect_of(
            http(),
            json!({"port": 8080}),
            json!(["a.example.com"]),
            "http",
        );
        assert_eq!(
            strings(&f["rules"]),
            vec!["^/(.*)$ http://a.example.com:8080/${1}"]
        );

        // HTTPS listener: to plain HTTP needs a whole URL.
        let f = redirect_of(
            https(),
            json!({"scheme": "http", "hostname": "example.org"}),
            any.clone(),
            "https",
        );
        assert_eq!(
            strings(&f["rules"]),
            vec!["^/(.*)$ http://example.org/${1}"]
        );
        assert!(!f.contains_key("http_to_https"));
        let f = redirect_of(
            https(),
            json!({"hostname": "example.org"}),
            any.clone(),
            "https",
        );
        assert_eq!(f["host"].as_str(), Some("example.org"));

        // Paths.
        let f = redirect_of(
            http(),
            json!({"path": {"type": "ReplaceFullPath", "replaceFullPath": "/full"}}),
            any.clone(),
            "http",
        );
        assert_eq!(strings(&f["rules"]), vec!["^/ /full"]);
        let f = redirect_of(
            http(),
            json!({"path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": "/new"}}),
            any.clone(),
            "http",
        );
        assert_eq!(strings(&f["rules"]), vec!["^/old(/.*)?$ /new${1}"]);
        let f = redirect_of(
            http(),
            json!({"path": {"type": "ReplacePrefixMatch", "replacePrefixMatch": ""}}),
            any,
            "http",
        );
        assert_eq!(
            strings(&f["rules"]),
            vec!["^/old/?$ /", "^/old/(.*)$ /${1}"]
        );
    }

    // ---- whole-output properties ----

    // ---- retries, timeouts, CORS and mirrors ----

    #[test]
    fn retries_and_timeouts_become_location_options() {
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [
                    {"matches": [{"path": {"value": "/t"}}], "backendRefs": [backend("web", 80)],
                     "timeouts": {"request": "10s", "backendRequest": "500ms"},
                     "retry": {"attempts": 4}},
                    {"matches": [{"path": {"value": "/off"}}], "backendRefs": [backend("web", 80)],
                     "timeouts": {"request": "0s"}},
                    {"matches": [{"path": {"value": "/plain"}}], "backendRefs": [backend("web", 80)]},
                ]}),
            ))
            .run();
        let by_path: BTreeMap<&str, &LocationEntry> = locations(&d, "http")
            .into_iter()
            .map(|l| (l.path.as_str(), l))
            .collect();
        let t = &by_path["~^/t(/|$)"].options;
        assert_eq!(t.max_retries, Some(4));
        assert_eq!(t.max_retry_window, Some(10_000));
        assert_eq!(
            (t.connection_timeout, t.read_timeout, t.write_timeout),
            (Some(500), Some(500), Some(500))
        );
        let off = &by_path["~^/off(/|$)"].options;
        assert_eq!(off.read_timeout, Some(extended::LONGEST_TIMEOUT_MS));
        assert_eq!(off.max_retries, None);
        assert_eq!(by_path["~^/plain(/|$)"].options, LocationOptions::default());
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("True", "Accepted")
        );
    }

    #[test]
    fn retry_codes_become_status_retries_and_backoff_rejects_the_route() {
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "codes",
                0,
                json!({"rules": [
                    {"matches": [{"path": {"value": "/a"}}], "backendRefs": [backend("web", 80)],
                     "retry": {"attempts": 2, "codes": [503, 500]}},
                    {"matches": [{"path": {"value": "/b"}}], "backendRefs": [backend("web", 80)]},
                ]}),
            ))
            .rt(route(
                "ns",
                "backoff",
                1,
                json!({"hostnames": ["backoff.example.com"], "rules": [
                    {"backendRefs": [backend("web", 80)], "retry": {"attempts": 2, "backoff": "100ms"}},
                    {"matches": [{"path": {"value": "/ok"}}], "backendRefs": [backend("web", 80)]},
                ]}),
            ))
            .run();
        let codes = rkey("ns", "codes");
        assert_eq!(route_cond(&d, &codes, "Accepted"), tf("True", "Accepted"));
        let conditions = &d.status.routes[&codes].parents[0].conditions;
        assert!(
            conditions.iter().all(|c| c.type_ != "PartiallyInvalid"),
            "{conditions:?}"
        );
        let by_path: BTreeMap<&str, &LocationEntry> = locations(&d, "http")
            .into_iter()
            .map(|l| (l.path.as_str(), l))
            .collect();
        let a = &by_path["~^/a(/|$)"].options;
        assert_eq!(
            (a.max_retries, a.retry_status_codes.as_slice()),
            (Some(2), &[500, 503][..])
        );
        assert!(by_path["~^/b(/|$)"].options.retry_status_codes.is_empty());
        let backoff = rkey("ns", "backoff");
        assert_eq!(
            route_cond(&d, &backoff, "Accepted"),
            tf("False", "UnsupportedValue")
        );
        let message =
            &condition(&d.status.routes[&backoff].parents[0].conditions, "Accepted").message;
        assert!(message.contains("retry.backoff"), "{message}");
        let owners: BTreeSet<&RouteKey> = d.locations.values().map(|l| &l.owner).collect();
        assert_eq!(owners, BTreeSet::from([&codes]));
        assert_eq!(d.locations.len(), 2);
    }

    #[test]
    fn cors_filter_becomes_the_cors_plugin() {
        let d = one_rule(
            json!([{"type": "CORS", "cors": {
                "allowOrigins": ["https://www.foo.com"], "allowMethods": ["GET"],
                "allowCredentials": true, "maxAge": 60}}]),
            json!([]),
        )
        .run();
        let l = locations(&d, "http")[0];
        let plugins = plugins_of(&d, l);
        assert_eq!(plugins.len(), 1);
        assert_eq!(plugins[0].category, "cors");
        assert_eq!(plugins[0].fields["allow_methods"].as_str(), Some("GET"));
        assert_eq!(plugins[0].fields["max_age"].as_str(), Some("60s"));
        assert!(l.upstream.is_some());
    }

    #[test]
    fn cors_wildcards_with_credentials_get_echo_variants() {
        let cors = json!([{"type": "CORS", "cors": {
            "allowOrigins": ["*"], "allowMethods": ["*"], "allowHeaders": ["*"],
            "allowCredentials": true}}]);
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "cors",
                0,
                json!({"rules": [{
                    "matches": [{"path": {"type": "PathPrefix", "value": "/a"}}],
                    "filters": cors, "backendRefs": [backend("web", 80)]}]}),
            ))
            .rt(route(
                "ns",
                "header",
                1,
                json!({"rules": [{
                    "matches": [{"path": {"type": "PathPrefix", "value": "/a"},
                                 "headers": [{"name": "x-foo", "value": "1"}]}],
                    "backendRefs": [backend("web", 80)]}]}),
            ))
            .run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "cors"), "Accepted"),
            tf("True", "Accepted")
        );
        let locs = locations(&d, "http");
        // The newer route has a header match, so it still goes first: the required
        // headers of the variants do not count as matches.
        let summary: Vec<(&str, Vec<&str>)> = locs
            .iter()
            .map(|l| {
                (
                    l.owner.name.as_str(),
                    l.match_headers.iter().map(String::as_str).collect(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                ("header", vec!["x-foo:1"]),
                (
                    "cors",
                    vec![
                        "access-control-request-method",
                        "access-control-request-headers"
                    ]
                ),
                ("cors", vec!["access-control-request-headers"]),
                ("cors", vec!["access-control-request-method"]),
                ("cors", vec![]),
            ]
        );
        assert!(locs.windows(2).all(|w| w[0].weight > w[1].weight));
        for l in &locs[1..] {
            assert_eq!(l.path, "~^/a(/|$)");
            assert!(l.upstream.is_some());
            let plugins = plugins_of(&d, l);
            assert_eq!(plugins.len(), 2);
            assert_eq!(plugins[0].category, "cors");
            assert_eq!(plugins[1].category, "response_headers");
            assert_eq!(plugins[1].fields["always"].as_bool(), Some(true));
        }
        assert_eq!(
            strings(&plugins_of(&d, locs[1])[1].fields["set_headers"]),
            vec![
                "access-control-allow-methods:$http_access_control_request_method",
                "access-control-allow-headers:$http_access_control_request_headers",
            ]
        );
        assert_eq!(
            strings(&plugins_of(&d, locs[4])[1].fields["remove_headers"]),
            vec![
                "access-control-allow-methods",
                "access-control-allow-headers"
            ]
        );
    }

    #[test]
    fn cors_variants_are_not_isolation_copies() {
        // A listener without hostname next to one for a.example.com: the 404 copy on
        // a.example.com is one location, the CORS variants are not repeated there.
        let d = World::new()
            .gw(gateway(
                "ns",
                "gw",
                0,
                json!([
                    http_listener("any", 80, None),
                    http_listener("a", 80, Some("a.example.com"))
                ]),
            ))
            .rt(route(
                "ns",
                "r",
                0,
                json!({"parentRefs": [{"name": "gw", "sectionName": "any"}], "rules": [{
                    "filters": [{"type": "CORS", "cors": {"allowOrigins": ["*"],
                        "allowMethods": ["*"], "allowCredentials": true}}],
                    "backendRefs": [backend("web", 80)]}]}),
            ))
            .run();
        let locs: Vec<_> = d.locations.values().collect();
        let isolation = locs.iter().filter(|l| l.host.is_some()).count();
        let served = locs.iter().filter(|l| l.host.is_none()).count();
        assert_eq!((isolation, served), (1, 2), "{locs:#?}");
    }

    /// A route in `ns` with one rule: `filters` and the backend `web`.
    fn mirror_world(filters: Value) -> World {
        let mut w = one_rule(filters, json!([]));
        w.service(service("other", "shadow", &[8080]));
        w.service(
            serde_json::from_value(json!({"metadata": {"namespace": "ns", "name": "headless"},
            "spec": {"clusterIP": "None", "ports": [
                {"port": 80, "targetPort": 3000}, {"port": 81, "targetPort": "http"}]}}))
            .unwrap(),
        );
        w
    }

    fn mirror(name: &str, port: i32) -> Value {
        json!({"type": "RequestMirror", "requestMirror": {"backendRef": {"name": name, "port": port}}})
    }

    #[test]
    fn mirrors_become_mirror_plugins() {
        let d = mirror_world(json!([
            {"type": "RequestHeaderModifier", "requestHeaderModifier": {"set": [{"name": "X-Set", "value": "1"}]}},
            mirror("v2", 80),
            {"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "api", "port": 80}, "percent": 20}},
            {"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "headless", "port": 80},
                "fraction": {"numerator": 1, "denominator": 3}}},
            {"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "web", "port": 80}, "percent": 0}},
        ]))
        .run();
        let l = locations(&d, "http")[0];
        let plugins = plugins_of(&d, l);
        let categories: Vec<&str> = plugins.iter().map(|p| p.category.as_str()).collect();
        // In filter order; a 0% mirror is left out.
        assert_eq!(
            categories,
            vec!["request_headers", "mirror", "mirror", "mirror"]
        );
        let target = |i: usize| plugins[i].fields["target"].as_str().unwrap();
        let percent = |i: usize| {
            plugins[i]
                .fields
                .get("percentage")
                .and_then(|v| v.as_integer())
        };
        assert_eq!(target(1), "http://v2.ns.svc.cluster.local:80");
        assert_eq!(percent(1), None);
        assert_eq!(target(2), "http://api.ns.svc.cluster.local:80");
        assert_eq!(percent(2), Some(20));
        // Headless: the pods, on the target port.
        assert_eq!(target(3), "http://headless.ns.svc.cluster.local:3000");
        assert_eq!(percent(3), Some(33));
        assert!(l.upstream.is_some());
        let r = rkey("ns", "r");
        assert_eq!(
            route_cond(&d, &r, "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert!(d.referenced.services.contains(&ServiceKey {
            namespace: "ns".into(),
            name: "headless".into()
        }));
    }

    #[test]
    fn invalid_mirror_backends_are_left_out_and_reported() {
        let cases = [
            (mirror("gone", 80), "BackendNotFound"),
            (mirror("v2", 81), "BackendNotFound"),
            (mirror("headless", 81), "BackendNotFound"),
            (
                json!({"type": "RequestMirror", "requestMirror": {"backendRef": {"name": "shadow", "namespace": "other", "port": 8080}}}),
                "RefNotPermitted",
            ),
            (
                json!({"type": "RequestMirror", "requestMirror": {"backendRef": {"group": "example.com", "kind": "Bucket", "name": "b"}}}),
                "InvalidKind",
            ),
        ];
        for (filter, reason) in cases {
            let d = mirror_world(json!([filter.clone()])).run();
            let r = rkey("ns", "r");
            assert_eq!(
                route_cond(&d, &r, "Accepted"),
                tf("True", "Accepted"),
                "{filter}"
            );
            assert_eq!(
                route_cond(&d, &r, "ResolvedRefs"),
                tf("False", reason),
                "{filter}"
            );
            let l = locations(&d, "http")[0];
            assert!(plugins_of(&d, l).is_empty(), "{filter}");
            assert!(l.upstream.is_some(), "{filter}");
        }

        // A ReferenceGrant lets the route mirror to another namespace.
        let mut w = mirror_world(json!([{"type": "RequestMirror", "requestMirror": {
            "backendRef": {"name": "shadow", "namespace": "other", "port": 8080}}}]));
        w.grants.push(Arc::new(grant(
            "other",
            KIND_HTTP_ROUTE,
            "ns",
            KIND_SERVICE,
            Some("shadow"),
        )));
        let d = w.run();
        let l = locations(&d, "http")[0];
        let plugins = plugins_of(&d, l);
        assert_eq!(
            plugins[0].fields["target"].as_str(),
            Some("http://shadow.other.svc.cluster.local:8080")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
    }

    // ---- BackendTLSPolicy ----

    /// A BackendTLSPolicy in `ns` for Service `svc` (port `section` when set), CA from
    /// ConfigMap `ca`.
    fn btls_policy(
        name: &str,
        age: i64,
        svc: &str,
        section: Option<&str>,
        host: &str,
    ) -> BackendTlsPolicy {
        let mut target = json!({"group": "", "kind": "Service", "name": svc});
        if let Some(s) = section {
            target["sectionName"] = json!(s);
        }
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "BackendTLSPolicy",
            "metadata": {"namespace": "ns", "name": name, "generation": 2, "creationTimestamp": ts(age)},
            "spec": {
                "targetRefs": [target],
                "validation": {
                    "hostname": host,
                    "caCertificateRefs": [{"group": "", "kind": "ConfigMap", "name": "ca"}],
                },
            },
        }))
        .unwrap()
    }

    fn tls_service(name: &str, app_protocol: Option<&str>) -> Service {
        let mut port = json!({"name": "btls", "port": 443, "targetPort": 8443});
        if let Some(p) = app_protocol {
            port["appProtocol"] = json!(p);
        }
        serde_json::from_value(json!({
            "metadata": {"namespace": "ns", "name": name},
            "spec": {"ports": [port]},
        }))
        .unwrap()
    }

    impl World {
        fn ca_config_map(&mut self, data: Option<&str>) {
            let mut cm = json!({"metadata": {"namespace": "ns", "name": "ca"}});
            if let Some(d) = data {
                cm["data"] = json!({"ca.crt": d});
            }
            self.config_maps.insert(
                ObjectKey::new("ns", "ca"),
                Arc::new(serde_json::from_value(cm).unwrap()),
            );
        }
    }

    fn policy_cond(d: &Desired, policy: &str, type_: &str) -> (String, String) {
        let status = &d.status.policies[&ObjectKey::new("ns", policy)];
        let c = condition(&status.ancestors[0].conditions, type_);
        (c.status.clone(), c.reason.clone())
    }

    /// Gateway `ns/gw` with HTTP on 80, a route `r` to `secure:443`, a policy for it and
    /// the CA ConfigMap.
    fn btls_world(app_protocol: Option<&str>) -> World {
        let mut w = World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [{"backendRefs": [backend("secure", 443)]}]}),
        ));
        w.service(tls_service("secure", app_protocol));
        w.policies.push(Arc::new(btls_policy(
            "p",
            0,
            "secure",
            Some("btls"),
            "secure.example.com",
        )));
        w.ca_config_map(Some(cert_pem()));
        w
    }

    #[test]
    fn backend_tls_policy_makes_a_tls_upstream() {
        for app_protocol in [None, Some("HTTPS"), Some("kubernetes.io/wss")] {
            let w = btls_world(app_protocol);
            let d = w.run();
            let l = locations(&d, "http")[0];
            let name = l.upstream.clone().unwrap();
            let base = names::upstream_name(
                "ns",
                "secure",
                &PortRef::Number(443),
                BackendKind::Pods,
                None,
            );
            let tls = UpstreamTls {
                sni: "secure.example.com".into(),
                ca: Some(cert_pem().to_string()),
                client_cert: None,
            };
            assert_eq!(
                name,
                names::tls_upstream_name(&base, &tls),
                "{app_protocol:?}"
            );
            assert_eq!(d.upstreams[&name].tls, Some(tls));
            assert!(l.plugins.is_empty());
            assert_eq!(
                route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
                tf("True", "ResolvedRefs")
            );
            assert_eq!(policy_cond(&d, "p", "Accepted"), tf("True", "Accepted"));
            assert_eq!(
                policy_cond(&d, "p", "ResolvedRefs"),
                tf("True", "ResolvedRefs")
            );
            let ancestors = &d.status.policies[&ObjectKey::new("ns", "p")].ancestors;
            assert_eq!(ancestors.len(), 1);
            assert_eq!(ancestors[0].ancestor_ref.name, "gw");
            assert_eq!(ancestors[0].controller_name, CONTROLLER);
            assert_eq!(
                gateway_cond(&d, "gw", "ResolvedRefs"),
                tf("True", "ResolvedRefs")
            );
        }
    }

    #[test]
    fn backend_tls_policy_applies_to_grpc_backends() {
        // A GRPCRoute (grpc.example.com) and an HTTPRoute (www.example.com) to the same
        // policy-targeted Service: two TLS upstreams, the gRPC one HTTP/2.
        let mut w = World::h2()
            .gw(basic_gateway())
            .grt(grpc_route(
                "ns",
                "g",
                0,
                json!({"hostnames": ["grpc.example.com"],
                       "rules": [{"backendRefs": [backend("secure", 443)]}]}),
            ))
            .rt(route(
                "ns",
                "r",
                1,
                json!({"hostnames": ["www.example.com"],
                       "rules": [{"backendRefs": [backend("secure", 443)]}]}),
            ));
        w.service(tls_service("secure", None));
        w.policies.push(Arc::new(btls_policy(
            "p",
            0,
            "secure",
            Some("btls"),
            "secure.example.com",
        )));
        w.ca_config_map(Some(cert_pem()));
        let d = w.run();
        let tls = UpstreamTls {
            sni: "secure.example.com".into(),
            ca: Some(cert_pem().to_string()),
            client_cert: None,
        };
        let base = names::upstream_name(
            "ns",
            "secure",
            &PortRef::Number(443),
            BackendKind::Pods,
            None,
        );
        let by_kind: BTreeMap<RouteKind, String> = locations(&d, "http")
            .iter()
            .map(|l| (l.owner_kind, l.upstream.clone().unwrap()))
            .collect();
        let grpc = &by_kind[&RouteKind::Grpc];
        assert_eq!(
            grpc,
            &names::tls_upstream_name(&names::h2c_upstream_name(&base), &tls)
        );
        assert_eq!(d.upstreams[grpc].tls, Some(tls.clone()));
        assert!(d.upstreams[grpc].h2c);
        let http = &by_kind[&RouteKind::Http];
        assert_eq!(http, &names::tls_upstream_name(&base, &tls));
        assert!(!d.upstreams[http].h2c);
        assert_ne!(grpc, http);
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "g"), "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(policy_cond(&d, "p", "Accepted"), tf("True", "Accepted"));

        // Reached through a GRPCRoute only: the Gateway is still an ancestor.
        w.routes.clear();
        let d = w.run();
        let ancestors = &d.status.policies[&ObjectKey::new("ns", "p")].ancestors;
        assert_eq!(ancestors.len(), 1);
        assert_eq!(ancestors[0].ancestor_ref.name, "gw");
        assert_eq!(
            policy_cond(&d, "p", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
    }

    #[test]
    fn tls_app_protocol_needs_a_policy() {
        let mut w = btls_world(Some("https"));
        w.policies.clear();
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("False", "UnsupportedProtocol")
        );
        assert!(d.upstreams.is_empty());
        assert!(d.status.policies.is_empty());
    }

    #[test]
    fn invalid_policy_fails_requests_without_a_route_condition() {
        for data in [None, Some("")] {
            let mut w = btls_world(Some("HTTPS"));
            w.config_maps.clear();
            if data.is_some() {
                w.ca_config_map(data);
            }
            let d = w.run();
            let l = locations(&d, "http")[0];
            assert_eq!(l.upstream, None);
            let mock = plugins_of(&d, l);
            assert_eq!(mock[0].category, "mock");
            assert_eq!(mock[0].fields["status"], toml::Value::Integer(500));
            assert!(d.upstreams.is_empty());
            assert_eq!(
                route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
                tf("True", "ResolvedRefs")
            );
            assert_eq!(
                route_cond(&d, &rkey("ns", "r"), "Accepted"),
                tf("True", "Accepted")
            );
            assert_eq!(
                policy_cond(&d, "p", "Accepted"),
                tf("False", "NoValidCACertificate")
            );
            assert_eq!(
                policy_cond(&d, "p", "ResolvedRefs"),
                tf("False", "InvalidCACertificateRef")
            );
        }
    }

    #[test]
    fn conflicting_policies_oldest_applies() {
        let mut w = btls_world(None);
        w.policies.push(Arc::new(btls_policy(
            "newer",
            9,
            "secure",
            Some("btls"),
            "other.example.com",
        )));
        let d = w.run();
        let name = locations(&d, "http")[0].upstream.clone().unwrap();
        assert_eq!(
            d.upstreams[&name].tls.as_ref().unwrap().sni,
            "secure.example.com"
        );
        assert_eq!(policy_cond(&d, "p", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            policy_cond(&d, "newer", "Accepted"),
            tf("False", "Conflicted")
        );
    }

    #[test]
    fn backends_of_a_rule_share_tls_settings() {
        let mut w = btls_world(None).rt(route(
            "ns",
            "mixed",
            1,
            json!({"rules": [{"matches": [{"path": {"value": "/m"}}], "backendRefs": [
                {"name": "secure", "port": 443, "weight": 3},
                {"name": "web", "port": 80, "weight": 1},
            ]}]}),
        ));
        w.options.upstream_defaults.spread_weights = false;
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "mixed"), "ResolvedRefs"),
            tf("False", "UnsupportedProtocol")
        );
        let l = locations(&d, "http")
            .into_iter()
            .find(|l| l.owner == rkey("ns", "mixed"))
            .unwrap();
        let name = l.upstream.clone().unwrap();
        // The TLS backend carries most of the weight: it stays, the other gets a 500 share.
        assert!(d.upstreams[&name].tls.is_some());
        assert_eq!(d.upstreams[&name].services.len(), 1);
        assert_eq!(
            plugins_of(&d, l)[0].fields["percentage"],
            toml::Value::Integer(25)
        );
    }

    #[test]
    fn gateway_backend_client_certificate() {
        let mut gw = basic_gateway();
        gw.spec.tls = Some(serde_json::from_value(json!({
            "backend": {"clientCertificateRef": {"group": "", "kind": "Secret", "name": "client"}}
        })).unwrap());
        let mut w = btls_world(None);
        w.gateways = vec![Arc::new(gw.clone())];
        // The plain route of another Gateway without a client certificate shares the
        // backend: it gets its own upstream.
        w = w
            .gw(gateway(
                "ns",
                "gw2",
                1,
                json!([http_listener("alt", 8080, None)]),
            ))
            .rt(route(
                "ns",
                "r2",
                1,
                json!({
                    "parentRefs": [{"name": "gw2"}],
                    "rules": [{"backendRefs": [backend("secure", 443)]}],
                }),
            ));

        // Missing Secret: the Gateway says so; no client certificate.
        let d = w.run();
        assert!(
            d.referenced
                .secrets
                .contains(&SecretKey::new("ns", "client"))
        );
        assert_eq!(
            gateway_cond(&d, "gw", "ResolvedRefs"),
            tf("False", "InvalidClientCertificateRef")
        );
        assert_eq!(
            gateway_cond(&d, "gw2", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(d.upstreams.len(), 1);

        w.secret("ns", "client");
        let d = w.run();
        assert_eq!(
            gateway_cond(&d, "gw", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(d.upstreams.len(), 2);
        let by_owner = |owner: &str| {
            let loc = d
                .locations
                .values()
                .find(|l| l.owner == rkey("ns", owner))
                .unwrap();
            d.upstreams[loc.upstream.as_ref().unwrap()]
                .tls
                .clone()
                .unwrap()
        };
        assert_eq!(
            by_owner("r").client_cert,
            Some((cert_pem().to_string(), key_pem().to_string()))
        );
        assert_eq!(by_owner("r2").client_cert, None);
        assert_eq!(by_owner("r").sni, by_owner("r2").sni);
        // One ancestor per Gateway.
        assert_eq!(
            d.status.policies[&ObjectKey::new("ns", "p")]
                .ancestors
                .len(),
            2
        );

        // A plain backend gets no client certificate.
        let mut plain = w.clone_world();
        plain.policies.clear();
        let d = plain.run();
        assert!(d.upstreams.values().all(|u| u.tls.is_none()));

        // Another namespace needs a ReferenceGrant.
        gw.spec.tls = Some(
            serde_json::from_value(json!({
                "backend": {"clientCertificateRef": {"name": "client", "namespace": "other"}}
            }))
            .unwrap(),
        );
        w.gateways[0] = Arc::new(gw);
        w.secret("other", "client");
        let d = w.run();
        assert_eq!(
            gateway_cond(&d, "gw", "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        w.grants.push(Arc::new(grant(
            "other",
            "Gateway",
            "ns",
            "Secret",
            Some("client"),
        )));
        let d = w.run();
        assert_eq!(
            gateway_cond(&d, "gw", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
    }

    #[test]
    fn external_name_mirror_backends() {
        let filters = json!([mirror("legacy", 8080)]);
        let mut w = mirror_world(filters.clone());
        w.service(
            serde_json::from_value(json!({"metadata": {"namespace": "ns", "name": "legacy"},
            "spec": {"type": "ExternalName", "externalName": "Shadow.Example.com."}}))
            .unwrap(),
        );
        let d = w.run();
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("False", "InvalidKind")
        );
        w.options.external_name = true;
        let d = w.run();
        let l = locations(&d, "http")[0];
        assert_eq!(
            plugins_of(&d, l)[0].fields["target"].as_str(),
            Some("http://shadow.example.com:8080")
        );
    }

    #[test]
    fn gateway_resolved_refs_summarizes_listeners() {
        let w = World::new().gw(gateway(
            "ns",
            "gw",
            0,
            json!([https_listener("https", None, "missing")]),
        ));
        let d = w.run();
        assert_eq!(
            gateway_cond(&d, "gw", "ResolvedRefs"),
            tf("False", "ListenersNotResolved")
        );
    }

    #[test]
    fn referenced_ca_config_maps() {
        let w = btls_world(None);
        let d = w.run();
        assert_eq!(
            d.referenced.config_maps,
            BTreeSet::from([ObjectKey::new("ns", "ca")])
        );
        // Not referenced when no route uses the Service.
        let mut w = w;
        w.routes.clear();
        assert!(w.run().referenced.config_maps.is_empty());
    }

    fn busy_world() -> World {
        let mut w = World::new()
            .gw(gateway(
                "ns",
                "gw",
                0,
                json!([
                    http_listener("http", 80, None),
                    https_listener("https", Some("*.example.com"), "cert"),
                ]),
            ))
            .gw(gateway(
                "ns",
                "gw2",
                3,
                json!([http_listener("alt", 8080, Some("alt.example.com"))]),
            ));
        w.secret("ns", "cert");
        for (i, name) in ["a", "b", "c"].iter().enumerate() {
            w = w.rt(route("ns", name, i as i64, json!({
                "parentRefs": [{"name": "gw"}, {"name": "gw2"}],
                "hostnames": [format!("{name}.example.com"), "alt.example.com"],
                "rules": [
                    {"matches": [{"path": {"value": format!("/{name}")}}],
                     "filters": [{"type": "RequestHeaderModifier", "requestHeaderModifier": {"set": [{"name": "x", "value": "1"}]}}],
                     "backendRefs": [backend("web", 80), {"name": "api", "port": 80, "weight": 2}]},
                    {"backendRefs": [backend("gone", 80)]},
                ]})));
        }
        w
    }

    fn summary(d: &Desired) -> String {
        format!(
            "{:?}\n{:?}\n{:?}\n{:?}\n{:?}\n{:?}",
            d.server_locations, d.locations, d.upstreams, d.plugins, d.certificates, d.status
        )
    }

    #[test]
    fn deterministic() {
        let w = busy_world();
        let a = w.run();
        assert_eq!(summary(&a), summary(&w.run()));
        let mut shuffled = busy_world();
        shuffled.routes.reverse();
        shuffled.gateways.reverse();
        assert_eq!(summary(&a), summary(&shuffled.run()));
        // Names do not depend on rule positions.
        assert!(a.locations.keys().all(|n| n.starts_with("k8s-ns-")));
        for (server, names) in &a.server_locations {
            let weights: Vec<u16> = names.iter().map(|n| a.locations[n].weight).collect();
            assert!(
                weights.windows(2).all(|w| w[0] > w[1]),
                "{server}: {weights:?}"
            );
        }
        assert_eq!(a.referenced, referenced(&w.input()));
    }

    // ---- server groups ----

    fn group(name: &str, servers: &[&str], address: &str, ports: &[(u16, u16)]) -> GatewayGroup {
        GatewayGroup {
            name: name.into(),
            servers: servers.iter().map(|s| s.to_string()).collect(),
            streams: Vec::new(),
            addresses: vec![address.into()],
            ports: ports.iter().copied().collect(),
            server_ports: BTreeMap::new(),
        }
    }

    /// Group `a` (server `gw-a` on 9080 for listener port 80, `gw-a-tls` on 9443 for
    /// 443) next to the shared `http`/`https` servers.
    fn grouped_world() -> World {
        let mut w = World::new();
        w.servers.push(server("gw-a", &[9080], false));
        w.servers.push(server("gw-a-tls", &[9443], true));
        w.options.groups = vec![group(
            "a",
            &["gw-a", "gw-a-tls"],
            "a.example.com",
            &[(80, 9080), (443, 9443)],
        )];
        w
    }

    /// A route `name` in `ns` on Gateway `gw` for every path, to Service `backend`.
    fn catch_all(name: &str, gw: &str, age: i64, backend_name: &str) -> HttpRoute {
        route(
            "ns",
            name,
            age,
            json!({"parentRefs": [{"name": gw}], "rules": [{"backendRefs": [backend(backend_name, 80)]}]}),
        )
    }

    fn upstream_services(d: &Desired, server: &str) -> Vec<String> {
        locations(d, server)
            .iter()
            .map(|l| {
                let upstream = l.upstream.clone().unwrap_or_default();
                ["web", "api", "v2"]
                    .into_iter()
                    .find(|s| upstream.contains(&format!("-{s}-")))
                    .unwrap_or("?")
                    .to_string()
            })
            .collect()
    }

    fn status_addresses(d: &Desired, gw: &str) -> Vec<String> {
        d.status.gateways[&ObjectKey::new("ns", gw)]
            .addresses
            .iter()
            .flatten()
            .map(|a| a.value.clone())
            .collect()
    }

    fn with_status_addresses(mut g: Gateway, addresses: &[&str]) -> Gateway {
        g.status = Some(GatewayStatus {
            addresses: Some(
                addresses
                    .iter()
                    .map(|a| GatewayStatusAddresses {
                        r#type: Some("Hostname".into()),
                        value: a.to_string(),
                    })
                    .collect(),
            ),
            ..Default::default()
        });
        g
    }

    fn with_spec_addresses(mut g: Gateway, addresses: Value) -> Gateway {
        g.spec.addresses = Some(serde_json::from_value(addresses).unwrap());
        g
    }

    fn port_80(name: &str, age: i64) -> Gateway {
        gateway("ns", name, age, json!([http_listener("http", 80, None)]))
    }

    #[test]
    fn gateways_with_a_group_do_not_share_routes() {
        let d = grouped_world()
            .gw(port_80("old", 0))
            .gw(port_80("young", 1))
            .rt(catch_all("to-old", "old", 0, "web"))
            .rt(catch_all("to-young", "young", 1, "api"))
            .run();
        // The older Gateway has the group (its port 80 is server port 9080), the other
        // the shared servers; group servers are never shared.
        assert_eq!(upstream_services(&d, "gw-a"), vec!["web"]);
        assert_eq!(upstream_services(&d, "http"), vec!["api"]);
        assert!(d.server_locations["gw-a-tls"].is_empty());
        assert!(d.server_locations["https"].is_empty());
        assert_eq!(status_addresses(&d, "old"), vec!["a.example.com"]);
        assert_eq!(status_addresses(&d, "young"), vec!["192.0.2.1"]);
        for gw in ["old", "young"] {
            assert_eq!(gateway_cond(&d, gw, "Programmed"), tf("True", "Programmed"));
            assert_eq!(
                listener_cond(&d, gw, "http", "Programmed"),
                tf("True", "Programmed")
            );
        }
    }

    #[test]
    fn group_assignment_is_sticky() {
        // The younger Gateway published the group's address: it keeps the group.
        let young = with_status_addresses(port_80("young", 1), &["a.example.com"]);
        let d = grouped_world()
            .gw(port_80("old", 0))
            .gw(young)
            .rt(catch_all("to-old", "old", 0, "web"))
            .rt(catch_all("to-young", "young", 1, "api"))
            .run();
        assert_eq!(upstream_services(&d, "gw-a"), vec!["api"]);
        assert_eq!(upstream_services(&d, "http"), vec!["web"]);
        assert_eq!(status_addresses(&d, "young"), vec!["a.example.com"]);
        // Shared addresses in the status do not hold a group.
        let old = with_status_addresses(port_80("old", 0), &["192.0.2.1"]);
        let d = grouped_world().gw(old).run();
        assert_eq!(status_addresses(&d, "old"), vec!["a.example.com"]);
        // Order in the input does not matter.
        let mut w = grouped_world()
            .gw(port_80("young", 1))
            .gw(port_80("old", 0));
        assert_eq!(status_addresses(&w.run(), "old"), vec!["a.example.com"]);
        w.gateways.reverse();
        assert_eq!(status_addresses(&w.run(), "old"), vec!["a.example.com"]);
    }

    #[test]
    fn requested_addresses_pick_the_group() {
        let young = with_spec_addresses(
            port_80("young", 1),
            json!([{"type": "Hostname", "value": "a.example.com"}]),
        );
        // The older one published the group address, but a request wins.
        let old = with_status_addresses(port_80("old", 0), &["a.example.com"]);
        let d = grouped_world()
            .gw(old)
            .gw(young)
            .rt(catch_all("to-old", "old", 0, "web"))
            .rt(catch_all("to-young", "young", 1, "api"))
            .run();
        assert_eq!(upstream_services(&d, "gw-a"), vec!["api"]);
        assert_eq!(status_addresses(&d, "young"), vec!["a.example.com"]);
        assert_eq!(status_addresses(&d, "old"), vec!["192.0.2.1"]);

        // A shared address picks the shared servers.
        let g = with_spec_addresses(port_80("gw", 0), json!([{"value": "192.0.2.1"}]));
        let d = grouped_world()
            .gw(g)
            .rt(catch_all("r", "gw", 0, "web"))
            .run();
        assert_eq!(upstream_services(&d, "http"), vec!["web"]);
        assert_eq!(status_addresses(&d, "gw"), vec!["192.0.2.1"]);

        // An address of no group: accepted, not programmed, not served.
        let g = with_spec_addresses(
            port_80("gw", 0),
            json!([{"type": "Hostname", "value": "a.example.com"}, {"value": "198.51.100.1"}]),
        );
        let d = grouped_world()
            .gw(g)
            .rt(catch_all("r", "gw", 0, "web"))
            .run();
        assert_eq!(gateway_cond(&d, "gw", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            gateway_cond(&d, "gw", "Programmed"),
            tf("False", "AddressNotUsable")
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "Programmed"),
            tf("False", "Invalid")
        );
        assert!(d.locations.is_empty());
        assert!(status_addresses(&d, "gw").is_empty());

        // An address type that is not supported: not accepted.
        let g = with_spec_addresses(
            port_80("gw", 0),
            json!([{"type": "test/fake", "value": "x"}, {"value": "a.example.com"}]),
        );
        let d = grouped_world().gw(g).run();
        assert_eq!(
            gateway_cond(&d, "gw", "Accepted"),
            tf("False", "UnsupportedAddress")
        );
    }

    #[test]
    fn without_shared_addresses_a_gateway_may_get_no_group() {
        let mut w = grouped_world()
            .gw(port_80("old", 0))
            .gw(port_80("young", 1))
            .rt(catch_all("to-old", "old", 0, "web"))
            .rt(catch_all("to-young", "young", 1, "api"));
        w.options.addresses.clear();
        let d = w.run();
        assert_eq!(upstream_services(&d, "gw-a"), vec!["web"]);
        assert!(d.server_locations["http"].is_empty());
        assert_eq!(
            gateway_cond(&d, "young", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            gateway_cond(&d, "young", "Programmed"),
            tf("False", "AddressNotAssigned")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "to-young"), "Accepted"),
            tf("True", "Accepted")
        );
        // Without groups, the shared servers serve without an address (as before).
        let mut w = World::new()
            .gw(basic_gateway())
            .rt(catch_all("r", "gw", 0, "web"));
        w.options.addresses.clear();
        let d = w.run();
        assert_eq!(upstream_services(&d, "http"), vec!["web"]);
        assert_eq!(
            gateway_cond(&d, "gw", "Programmed"),
            tf("False", "AddressNotAssigned")
        );
    }

    #[test]
    fn group_port_without_server_is_unavailable() {
        // Asked for by address: the group, and no server there for 8080.
        let g = with_spec_addresses(
            gateway("ns", "gw", 0, json!([http_listener("http", 8080, None)])),
            json!([{"type": "Hostname", "value": "a.example.com"}]),
        );
        let d = grouped_world().gw(g).run();
        assert_eq!(
            listener_cond(&d, "gw", "http", "Accepted"),
            tf("False", "PortUnavailable")
        );
    }

    #[test]
    fn free_group_goes_to_a_gateway_it_serves() {
        // The oldest Gateway needs port 8080, which group `a` has no server for: it
        // stays on the shared servers, and the next one, on 80 and 443, takes the group.
        let w = grouped_world()
            .gw(gateway(
                "ns",
                "odd",
                0,
                json!([http_listener("http", 8080, None)]),
            ))
            .gw(gateway(
                "ns",
                "fits",
                1,
                json!([
                    http_listener("http", 80, None),
                    https_listener("https", None, "cert")
                ]),
            ));
        let d = w.run();
        assert_eq!(status_addresses(&d, "fits"), vec!["a.example.com"]);
        assert_ne!(status_addresses(&d, "odd"), vec!["a.example.com"]);
        assert_eq!(
            listener_cond(&d, "odd", "http", "Accepted"),
            tf("True", "Accepted")
        );
    }

    #[test]
    fn long_gateway_names_are_fine() {
        let name = format!("gateway-name-maximum-length-{}", "a".repeat(225));
        assert_eq!(name.len(), 253);
        let d = World::new()
            .gw(port_80(&name, 0))
            .rt(catch_all("r", &name, 0, "web"))
            .run();
        assert_eq!(gateway_cond(&d, &name, "Accepted"), tf("True", "Accepted"));
        assert!(
            d.locations.keys().all(|n| n.len() < 64),
            "{:?}",
            d.locations.keys()
        );
    }

    // ---- rule order ----

    #[test]
    fn identical_matches_first_rule_wins() {
        let m = |headers: Value| json!([{"path": {"type": "Exact", "value": "/rule-order"}, "headers": headers}]);
        let d = World::new()
            .gw(basic_gateway())
            .rt(route(
                "ns",
                "r",
                0,
                json!({"rules": [
                    {"matches": m(json!([{"name": "x-version", "value": "one"}, {"name": "x-color", "value": "blue"}])),
                     "backendRefs": [backend("web", 80)]},
                    {"matches": m(json!([{"name": "x-color", "value": "blue"}, {"name": "x-version", "value": "one"}])),
                     "backendRefs": [backend("api", 80)]},
                    {"matches": [{"path": {"type": "Exact", "value": "/invalid"}}],
                     "backendRefs": [backend("missing", 80)]},
                    {"matches": [{"path": {"type": "Exact", "value": "/invalid"}}],
                     "backendRefs": [backend("v2", 80)]},
                ]}),
            ))
            .run();
        let first = |path: &str| {
            *locations(&d, "http")
                .iter()
                .find(|l| l.path == path)
                .unwrap()
        };
        assert!(
            first("=/rule-order")
                .upstream
                .as_deref()
                .unwrap()
                .contains("-web-")
        );
        let invalid = first("=/invalid");
        assert_eq!(invalid.upstream, None);
        assert_eq!(plugins_of(&d, invalid)[0].category, "mock");
    }

    // ---- ListenerSets ----

    fn listener_set(
        ns: &str,
        name: &str,
        age: i64,
        gateway: Value,
        listeners: Value,
    ) -> ListenerSet {
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "ListenerSet",
            "metadata": {
                "namespace": ns, "name": name, "generation": 7,
                "creationTimestamp": ts(age),
            },
            "spec": {"parentRef": gateway, "listeners": listeners}
        }))
        .unwrap()
    }

    /// Gateway `ns/gw` with listener `gw` (port 80, `gw.example.com`) allowing
    /// ListenerSets `from`.
    fn parent_gateway(from: &str) -> Gateway {
        let mut g = gateway(
            "ns",
            "gw",
            0,
            json!([http_listener("gw", 80, Some("gw.example.com"))]),
        );
        g.spec.allowed_listeners =
            Some(serde_json::from_value(json!({"namespaces": {"from": from}})).unwrap());
        g
    }

    fn ls_status<'d>(d: &'d Desired, ns: &str, name: &str) -> &'d ListenerSetStatus {
        &d.status.listener_sets[&ObjectKey::new(ns, name)]
    }

    fn ls_cond(d: &Desired, ns: &str, name: &str, type_: &str) -> (String, String) {
        let c = condition(ls_status(d, ns, name).conditions.as_ref().unwrap(), type_);
        (c.status.clone(), c.reason.clone())
    }

    fn ls_listener<'d>(
        d: &'d Desired,
        ns: &str,
        name: &str,
        listener: &str,
    ) -> &'d ListenerSetStatusListeners {
        ls_status(d, ns, name)
            .listeners
            .as_ref()
            .unwrap()
            .iter()
            .find(|l| l.name == listener)
            .unwrap()
    }

    fn ls_listener_cond(
        d: &Desired,
        ns: &str,
        name: &str,
        listener: &str,
        type_: &str,
    ) -> (String, String) {
        let c = condition(&ls_listener(d, ns, name, listener).conditions, type_);
        (c.status.clone(), c.reason.clone())
    }

    fn attached_sets(d: &Desired) -> Option<i32> {
        d.status.gateways[&ObjectKey::new("ns", "gw")].attached_listener_sets
    }

    fn ls_ref(name: &str) -> Value {
        json!({"group": GATEWAY_GROUP, "kind": "ListenerSet", "name": name})
    }

    fn hosts(d: &Desired, server: &str) -> Vec<(Option<String>, String)> {
        locations(d, server)
            .iter()
            .map(|l| (l.host.clone(), l.path.clone()))
            .collect()
    }

    #[test]
    fn listener_set_listeners_are_merged_into_the_gateway() {
        let rule = |path: &str| json!([{"matches": [{"path": {"type": "PathPrefix", "value": path}}], "backendRefs": [backend("web", 80)]}]);
        let d = World::new()
            .gw(parent_gateway("Same"))
            .ls(listener_set(
                "ns",
                "ls",
                1,
                json!({"name": "gw"}),
                json!([http_listener("ls", 80, Some("ls.example.com"))]),
            ))
            .rt(route("ns", "via-gw", 0, json!({"rules": rule("/gw")})))
            .rt(route("ns", "via-ls", 1, json!({"parentRefs": [ls_ref("ls")], "rules": rule("/ls")})))
            .rt(route(
                "ns",
                "both",
                2,
                json!({"parentRefs": [{"name": "gw", "sectionName": "ls"}, ls_ref("ls")], "rules": rule("/both")}),
            ))
            .run();
        let mut got = hosts(&d, "http");
        got.sort();
        let h = |host: &str, path: &str| (Some(host.to_string()), format!("~^{path}(/|$)"));
        assert_eq!(
            got,
            vec![
                h("gw.example.com", "/gw"),
                h("ls.example.com", "/both"),
                h("ls.example.com", "/ls"),
            ]
        );
        assert_eq!(attached_sets(&d), Some(1));
        assert_eq!(ls_cond(&d, "ns", "ls", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            ls_cond(&d, "ns", "ls", "Programmed"),
            tf("True", "Programmed")
        );
        assert_eq!(ls_listener(&d, "ns", "ls", "ls").attached_routes, 2);
        assert_eq!(listener_status(&d, "gw", "gw").attached_routes, 1);
        // The Gateway parentRef with a ListenerSet listener's name matches nothing.
        let both = &d.status.routes[&rkey("ns", "both")].parents;
        let accepted: Vec<(String, String)> = both
            .iter()
            .map(|p| {
                let c = condition(&p.conditions, "Accepted");
                (c.status.clone(), c.reason.clone())
            })
            .collect();
        assert_eq!(
            accepted,
            vec![tf("False", "NoMatchingParent"), tf("True", "Accepted")]
        );
        assert_eq!(both[1].parent_ref.kind.as_deref(), Some("ListenerSet"));
        let generation = condition(
            &ls_status(&d, "ns", "ls").conditions.clone().unwrap(),
            "Accepted",
        )
        .observed_generation;
        assert_eq!(generation, Some(7));
    }

    #[test]
    fn listener_sets_must_be_allowed() {
        let set = |ns: &str, name: &str| {
            listener_set(
                ns,
                name,
                1,
                json!({"name": "gw", "namespace": "ns"}),
                json!([http_listener("l", 80, Some(&format!("{name}.example.com")))]),
            )
        };
        let via = |ns: &str, name: &str| {
            route(
                ns,
                &format!("via-{name}"),
                1,
                json!({"parentRefs": [{"group": GATEWAY_GROUP, "kind": "ListenerSet", "name": name, "namespace": ns}],
                       "rules": [{"backendRefs": [backend("web", 80)]}]}),
            )
        };
        // Not allowed by default.
        let d = World::new()
            .gw(gateway(
                "ns",
                "gw",
                0,
                json!([http_listener("gw", 80, Some("gw.example.com"))]),
            ))
            .ls(set("ns", "a"))
            .rt(via("ns", "a"))
            .run();
        assert_eq!(
            ls_cond(&d, "ns", "a", "Accepted"),
            tf("False", "NotAllowed")
        );
        assert_eq!(
            ls_cond(&d, "ns", "a", "Programmed"),
            tf("False", "NotAllowed")
        );
        assert_eq!(attached_sets(&d), Some(0));
        assert_eq!(
            route_cond(&d, &rkey("ns", "via-a"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert_eq!(hosts(&d, "http"), vec![]);

        for (from, same, other) in [
            ("None", false, false),
            ("Same", true, false),
            ("All", true, true),
        ] {
            let d = World::new()
                .gw(parent_gateway(from))
                .ls(set("ns", "a"))
                .ls(set("other", "b"))
                .run();
            let reason = |ok: bool| {
                if ok {
                    tf("True", "Accepted")
                } else {
                    tf("False", "NotAllowed")
                }
            };
            assert_eq!(ls_cond(&d, "ns", "a", "Accepted"), reason(same), "{from}");
            assert_eq!(
                ls_cond(&d, "other", "b", "Accepted"),
                reason(other),
                "{from}"
            );
        }
        let mut g = parent_gateway("Selector");
        g.spec.allowed_listeners = Some(
            serde_json::from_value(
                json!({"namespaces": {"from": "Selector", "selector": {"matchLabels": {"team": "b"}}}}),
            )
            .unwrap(),
        );
        let d = World::new()
            .gw(g)
            .ls(set("ns", "a"))
            .ls(set("other", "b"))
            .run();
        assert_eq!(
            ls_cond(&d, "ns", "a", "Accepted"),
            tf("False", "NotAllowed")
        );
        assert_eq!(
            ls_cond(&d, "other", "b", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(attached_sets(&d), Some(1));
        // A ListenerSet of a Gateway that is not ours gets no status.
        let mut d_world = World::new().gw(parent_gateway("All"));
        d_world.gateways = vec![Arc::new({
            let mut g = parent_gateway("All");
            g.spec.gateway_class_name = "other".into();
            g
        })];
        let d = d_world.ls(set("ns", "a")).run();
        assert!(d.status.listener_sets.is_empty());
    }

    #[test]
    fn listener_set_conflicts_follow_precedence() {
        let mut g = parent_gateway("Same");
        g.spec.listeners.push(
            serde_json::from_value(http_listener("taken", 80, Some("taken.example.com"))).unwrap(),
        );
        let tcp = json!({"name": "tcp", "port": 80, "protocol": "TCP"});
        let d = World::new()
            .gw(g)
            .ls(listener_set(
                "ns",
                "first",
                1,
                json!({"name": "gw"}),
                json!([
                    http_listener("ok", 80, Some("first.example.com")),
                    http_listener("taken", 80, Some("taken.example.com")),
                    http_listener("shared", 80, Some("shared.example.com")),
                ]),
            ))
            .ls(listener_set(
                "ns",
                "second",
                2,
                json!({"name": "gw"}),
                json!([http_listener("shared", 80, Some("shared.example.com")), tcp]),
            ))
            .run();
        // The Gateway's own listeners win.
        assert_eq!(
            listener_cond(&d, "gw", "taken", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(gateway_cond(&d, "gw", "Accepted"), tf("True", "Accepted"));
        let conflicted = |ls: &str, l: &str, reason: &str| {
            for type_ in ["Accepted", "Programmed"] {
                assert_eq!(
                    ls_listener_cond(&d, "ns", ls, l, type_),
                    tf("False", reason),
                    "{ls}/{l} {type_}"
                );
            }
            assert_eq!(
                ls_listener_cond(&d, "ns", ls, l, "Conflicted"),
                tf("True", reason)
            );
        };
        conflicted("first", "taken", "HostnameConflict");
        assert_eq!(
            ls_listener_cond(&d, "ns", "first", "shared", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            ls_cond(&d, "ns", "first", "Accepted"),
            tf("True", "ListenersNotValid")
        );
        assert_eq!(
            ls_cond(&d, "ns", "first", "Programmed"),
            tf("True", "Programmed")
        );
        // The older ListenerSet wins; a protocol this controller does not support still
        // conflicts.
        conflicted("second", "shared", "HostnameConflict");
        conflicted("second", "tcp", "ProtocolConflict");
        assert_eq!(
            ls_cond(&d, "ns", "second", "Accepted"),
            tf("False", "ListenersNotValid")
        );
        assert_eq!(
            ls_cond(&d, "ns", "second", "Programmed"),
            tf("False", "ListenersNotValid")
        );
        assert_eq!(attached_sets(&d), Some(1));
    }

    #[test]
    fn listener_set_references_are_its_own() {
        let https = |name: &str, host: &str| {
            json!({"name": name, "port": 443, "protocol": "HTTPS", "hostname": host,
                   "tls": {"certificateRefs": [{"name": "cert", "namespace": "certs"}]}})
        };
        let mut w = World::new()
            .gw(parent_gateway("All"))
            .ls(listener_set(
                "ns",
                "granted",
                1,
                json!({"name": "gw", "namespace": "ns"}),
                json!([https("l", "granted.example.com")]),
            ))
            .ls(listener_set(
                "other",
                "denied",
                2,
                json!({"name": "gw", "namespace": "ns"}),
                json!([https("l", "denied.example.com")]),
            ));
        w.secret("certs", "cert");
        // The grant names ListenerSets of `ns`; one for Gateways does not count.
        w.grants.push(Arc::new(grant(
            "certs",
            "ListenerSet",
            "ns",
            "Secret",
            None,
        )));
        w.grants
            .push(Arc::new(grant("certs", "Gateway", "other", "Secret", None)));
        let d = w.run();
        assert!(
            d.referenced
                .secrets
                .contains(&SecretKey::new("certs", "cert"))
        );
        assert_eq!(
            ls_listener_cond(&d, "ns", "granted", "l", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(
            ls_cond(&d, "ns", "granted", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            ls_listener_cond(&d, "other", "denied", "l", "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        assert_eq!(
            ls_cond(&d, "other", "denied", "Accepted"),
            tf("False", "ListenersNotValid")
        );
        let cert = &d.certificates[&names::certificate_name(
            &SecretKey::new("certs", "cert"),
            Some("granted.example.com"),
        )];
        assert_eq!(cert.domains, vec!["granted.example.com".to_string()]);
    }

    #[test]
    fn listener_set_routes_follow_its_allowed_routes() {
        let mut w = World::new().gw(parent_gateway("All")).ls(listener_set(
            "other",
            "ls",
            1,
            json!({"name": "gw", "namespace": "ns"}),
            json!([http_listener("same", 80, Some("ls.example.com"))]),
        ));
        w.service(service("other", "web", &[80]));
        let parent = json!([{"group": GATEWAY_GROUP, "kind": "ListenerSet", "name": "ls", "namespace": "other"}]);
        let d = w
            .rt(route(
                "other",
                "local",
                0,
                json!({"parentRefs": parent, "rules": [{"backendRefs": [backend("web", 80)]}]}),
            ))
            .rt(route(
                "ns",
                "remote",
                1,
                json!({"parentRefs": parent, "rules": [{"backendRefs": [backend("web", 80)]}]}),
            ))
            .run();
        // "Same" is the ListenerSet's namespace.
        assert_eq!(
            route_cond(&d, &rkey("other", "local"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "remote"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert_eq!(ls_listener(&d, "other", "ls", "same").attached_routes, 1);
        assert!(d.referenced.services.contains(&ServiceKey {
            namespace: "other".into(),
            name: "web".into()
        }));
    }

    #[test]
    fn listener_set_unsupported_protocol_with_kinds() {
        let d = World::new()
            .gw(parent_gateway("All"))
            .ls(listener_set(
                "ns",
                "ls",
                1,
                json!({"name": "gw"}),
                json!([{"name": "tls", "port": 443, "protocol": "TLS", "hostname": "t.example.com",
                        "allowedRoutes": {"kinds": [{"kind": "HTTPRoute"}]}, "tls": {"mode": "Passthrough"}}]),
            ))
            .run();
        assert_eq!(
            ls_listener_cond(&d, "ns", "ls", "tls", "ResolvedRefs"),
            tf("False", "InvalidRouteKinds")
        );
        assert_eq!(
            ls_listener_cond(&d, "ns", "ls", "tls", "Accepted"),
            tf("False", "UnsupportedProtocol")
        );
    }

    #[test]
    fn listener_sets_of_unaccepted_gateways() {
        let mut g = parent_gateway("All");
        g.spec.listeners = vec![
            serde_json::from_value(json!({"name": "x", "port": 80, "protocol": "UDP"})).unwrap(),
        ];
        let d = World::new()
            .gw(g)
            .ls(listener_set(
                "ns",
                "ls",
                1,
                json!({"name": "gw"}),
                json!([http_listener("l", 80, None)]),
            ))
            .run();
        assert_eq!(
            ls_cond(&d, "ns", "ls", "Accepted"),
            tf("False", "ParentNotAccepted")
        );
        assert_eq!(attached_sets(&d), Some(0));
        // A Gateway without an address: the ListenerSet is accepted, not programmed.
        let mut w = grouped_world()
            .gw(port_80("other", -1))
            .gw(parent_gateway("All"))
            .ls(listener_set(
                "ns",
                "ls",
                1,
                json!({"name": "gw"}),
                json!([http_listener("l", 80, None)]),
            ));
        w.options.addresses.clear();
        let d = w.run();
        assert_eq!(ls_cond(&d, "ns", "ls", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            ls_cond(&d, "ns", "ls", "Programmed"),
            tf("False", "ParentNotProgrammed")
        );
        // Listeners of a group Gateway's ListenerSet use the group's servers.
        let d = grouped_world()
            .gw(parent_gateway("All"))
            .ls(listener_set("ns", "ls", 1, json!({"name": "gw"}), json!([http_listener("l", 80, Some("ls.example.com"))])))
            .rt(route("ns", "r", 0, json!({"parentRefs": [ls_ref("ls")], "rules": [{"backendRefs": [backend("web", 80)]}]})))
            .run();
        assert_eq!(upstream_services(&d, "gw-a"), vec!["web"]);
        assert!(d.server_locations["http"].is_empty());
    }

    #[test]
    fn secrets_of_listener_sets_that_are_not_allowed_are_not_watched() {
        let https = |secret: &str| {
            json!([{"name": "l", "port": 443, "protocol": "HTTPS", "hostname": "h.example.com",
                    "tls": {"certificateRefs": [{"name": secret}]}}])
        };
        let w = World::new()
            .gw(parent_gateway("Same"))
            .ls(listener_set(
                "ns",
                "in",
                1,
                json!({"name": "gw"}),
                https("in-cert"),
            ))
            .ls(listener_set(
                "other",
                "out",
                2,
                json!({"name": "gw", "namespace": "ns"}),
                https("out-cert"),
            ));
        let refs = referenced(&w.input());
        assert!(refs.secrets.contains(&SecretKey::new("ns", "in-cert")));
        assert!(!refs.secrets.contains(&SecretKey::new("other", "out-cert")));
    }

    #[test]
    fn backend_tls_for_listener_set_routes_of_a_group_gateway() {
        let mut gw = parent_gateway("Same");
        gw.spec.tls = Some(
            serde_json::from_value(json!({
                "backend": {"clientCertificateRef": {"name": "client"}}
            }))
            .unwrap(),
        );
        let mut w = grouped_world()
            .gw(gw)
            .ls(listener_set(
                "ns",
                "ls",
                1,
                json!({"name": "gw"}),
                json!([http_listener("l", 80, Some("ls.example.com"))]),
            ))
            .rt(route(
                "ns",
                "r",
                0,
                json!({"parentRefs": [ls_ref("ls")], "rules": [{"backendRefs": [backend("secure", 443)]}]}),
            ));
        w.service(tls_service("secure", None));
        w.policies.push(Arc::new(btls_policy(
            "p",
            0,
            "secure",
            Some("btls"),
            "secure.example.com",
        )));
        w.ca_config_map(Some(cert_pem()));
        w.secret("ns", "client");
        let d = w.run();
        // On the group's server, with the Gateway's client certificate.
        let l = locations(&d, "gw-a")[0];
        let tls = d.upstreams[l.upstream.as_ref().unwrap()]
            .tls
            .clone()
            .unwrap();
        assert_eq!(tls.sni, "secure.example.com");
        assert_eq!(
            tls.client_cert,
            Some((cert_pem().to_string(), key_pem().to_string()))
        );
        assert!(d.server_locations["http"].is_empty());
        // The policy's ancestor is the ListenerSet's Gateway.
        let ancestors = &d.status.policies[&ObjectKey::new("ns", "p")].ancestors;
        assert_eq!(ancestors.len(), 1);
        assert_eq!(ancestors[0].ancestor_ref.name, "gw");
        assert_eq!(policy_cond(&d, "p", "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            gateway_cond(&d, "gw", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert!(d.referenced.services.contains(&ServiceKey {
            namespace: "ns".into(),
            name: "secure".into()
        }));
    }

    // ---- GRPCRoutes ----

    /// A GRPCRoute in `ns` with parentRef `gw` (same namespace) and `spec` merged in.
    fn grpc_route(ns: &str, name: &str, age: i64, spec: Value) -> GrpcRoute {
        let mut full = json!({"parentRefs": [{"name": "gw"}]});
        for (k, v) in spec.as_object().unwrap() {
            full[k] = v.clone();
        }
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "GRPCRoute",
            "metadata": {
                "namespace": ns, "name": name, "generation": 6,
                "creationTimestamp": ts(age),
            },
            "spec": full,
        }))
        .unwrap()
    }

    fn grpc_cond(d: &Desired, route: &RouteKey, type_: &str) -> (String, String) {
        let c = condition(&d.status.grpc_routes[route].parents[0].conditions, type_);
        (c.status.clone(), c.reason.clone())
    }

    fn grpc_message(d: &Desired, route: &RouteKey, type_: &str) -> String {
        condition(&d.status.grpc_routes[route].parents[0].conditions, type_)
            .message
            .clone()
    }

    fn app_service(ns: &str, name: &str, port: i32, protocol: Option<&str>) -> Service {
        let mut p = json!({"port": port});
        if let Some(protocol) = protocol {
            p["appProtocol"] = json!(protocol);
        }
        serde_json::from_value(json!({
            "metadata": {"namespace": ns, "name": name},
            "spec": {"ports": [p]},
        }))
        .unwrap()
    }

    impl World {
        fn grt(mut self, r: GrpcRoute) -> Self {
            self.grpc_routes.push(Arc::new(r));
            self
        }
        /// Servers `http` (80, 8080) and `https` (443), both with `enabled_h2`, and the
        /// Service `ns/grpc:9000` without `appProtocol`.
        fn h2() -> Self {
            let mut w = World::new();
            for s in &mut w.servers {
                s.h2 = true;
            }
            w.service(app_service("ns", "grpc", 9000, None));
            w
        }
    }

    fn grpc_kinds() -> Vec<GatewayStatusListenersSupportedKinds> {
        vec![route_kind(KIND_HTTP_ROUTE), route_kind(KIND_GRPC_ROUTE)]
    }

    #[test]
    fn grpc_route_becomes_h2c_locations() {
        let w = World::h2().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [{
                "matches": [{"method": {"service": "pkg.Svc", "method": "Get"}}],
                "backendRefs": [backend("grpc", 9000)],
            }]}),
        ));
        let d = w.run();
        let key = rkey("ns", "g");
        assert_eq!(grpc_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            grpc_cond(&d, &key, "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        let parent = &d.status.grpc_routes[&key].parents[0];
        assert_eq!(parent.controller_name, CONTROLLER);
        assert_eq!(
            condition(&parent.conditions, "Accepted").observed_generation,
            Some(6)
        );
        assert!(d.status.routes.is_empty());

        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        let l = locs[0];
        assert_eq!(l.path, "=/pkg.Svc/Get");
        assert_eq!(l.owner, key);
        assert_eq!(l.owner_kind, RouteKind::Grpc);
        let upstream = l.upstream.clone().unwrap();
        let h1 = names::upstream_name(
            "ns",
            "grpc",
            &PortRef::Number(9000),
            BackendKind::Pods,
            None,
        );
        assert_eq!(upstream, names::h2c_upstream_name(&h1));
        assert!(d.upstreams[&upstream].h2c);
        assert_eq!(
            d.server_locations["http"],
            vec![names::route_location_name(
                RouteKind::Grpc,
                &key,
                "http",
                None,
                "=/pkg.Svc/Get",
                &[],
                &[]
            )]
        );

        let ls = listener_status(&d, "gw", "http");
        assert_eq!(ls.attached_routes, 1);
        assert_eq!(ls.supported_kinds.as_ref().unwrap(), &grpc_kinds());
        let referenced = referenced(&w.input());
        assert!(referenced.services.contains(&ServiceKey {
            namespace: "ns".into(),
            name: "grpc".into()
        }));
    }

    #[test]
    fn grpc_routes_need_enabled_h2() {
        // Default kinds: no GRPCRoute on servers without enabled_h2.
        let mut w = World::new().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [{"backendRefs": [backend("web", 80)]}]}),
        ));
        let d = w.run();
        assert_eq!(
            listener_status(&d, "gw", "http")
                .supported_kinds
                .as_ref()
                .unwrap(),
            &vec![route_kind(KIND_HTTP_ROUTE)]
        );
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "g"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert!(d.locations.is_empty());

        // Asked for: an invalid route kind, named with the server.
        let mut l = http_listener("http", 80, None);
        l["allowedRoutes"] = json!({"kinds": [{"kind": "GRPCRoute"}]});
        w.gateways = vec![Arc::new(gateway("ns", "gw", 0, json!([l])))];
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "http", "ResolvedRefs"),
            tf("False", "InvalidRouteKinds")
        );
        let ls = listener_status(&d, "gw", "http");
        assert!(ls.supported_kinds.as_ref().unwrap().is_empty());
        let message = &condition(&ls.conditions, "ResolvedRefs").message;
        assert!(
            message.contains("enabled_h2") && message.contains("http"),
            "{message}"
        );
        assert_eq!(
            listener_cond(&d, "gw", "http", "Programmed"),
            tf("False", "Invalid")
        );

        // With enabled_h2, kinds [GRPCRoute] admit GRPCRoutes only.
        for s in &mut w.servers {
            s.h2 = true;
        }
        w.routes.push(Arc::new(route(
            "ns",
            "r",
            1,
            json!({"hostnames": ["a.example.com"]}),
        )));
        let d = w.run();
        let ls = listener_status(&d, "gw", "http");
        assert_eq!(
            ls.supported_kinds.as_ref().unwrap(),
            &vec![route_kind(KIND_GRPC_ROUTE)]
        );
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "g"), "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert_eq!(ls.attached_routes, 1);
    }

    #[test]
    fn grpc_precedence_follows_service_then_method_then_headers() {
        let w = World::h2().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [
                {"matches": [{"headers": [{"name": "version", "value": "two"}]}],
                 "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"method": {"method": "Get"}}], "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"method": {"service": "pkg.Svc"}}], "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"method": {"service": "pkg.Svc", "method": "Get"}}],
                 "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"method": {"service": "pkg.Svc", "method": "Get"},
                              "headers": [{"name": "version", "value": "two"}]}],
                 "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"method": {"type": "RegularExpression", "service": "pkg\\..+"}}],
                 "backendRefs": [backend("grpc", 9000)]},
            ]}),
        ));
        let d = w.run();
        let paths: Vec<(String, usize)> = locations(&d, "http")
            .iter()
            .map(|l| (l.path.clone(), l.match_headers.len()))
            .collect();
        assert_eq!(
            paths,
            vec![
                ("=/pkg.Svc/Get".to_string(), 1),
                ("=/pkg.Svc/Get".to_string(), 0),
                ("~^/pkg\\.Svc(/|$)".to_string(), 0),
                ("~^(?:/(?:pkg\\..+)/[^/]+)$".to_string(), 0),
                ("~^(?:/[^/]+/Get)$".to_string(), 0),
                (String::new(), 1),
            ]
        );
        // One upstream for every rule.
        assert_eq!(d.upstreams.len(), 1);
    }

    #[test]
    fn grpc_header_modifiers_and_dropped_rules() {
        let w = World::h2().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [
                {"matches": [{"method": {"service": "pkg.Svc", "method": "Get"}}],
                 "filters": [
                    {"type": "RequestHeaderModifier", "requestHeaderModifier": {
                        "set": [{"name": "x-set", "value": "1"}], "add": [{"name": "x-add", "value": "2"}],
                        "remove": ["x-rm"]}},
                    {"type": "ResponseHeaderModifier", "responseHeaderModifier": {
                        "set": [{"name": "x-resp", "value": "3"}]}},
                 ],
                 "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"method": {"service": "pkg.Svc", "method": "Mirror"}}],
                 "filters": [{"type": "RequestMirror", "requestMirror": {"backendRef": backend("grpc", 9000)}}],
                 "backendRefs": [backend("grpc", 9000)]},
                {"matches": [{"headers": [{"type": "RegularExpression", "name": "v", "value": "t.*"}]}],
                 "backendRefs": [backend("gone", 9000)]},
            ]}),
        ));
        let d = w.run();
        let key = rkey("ns", "g");
        assert_eq!(grpc_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            grpc_cond(&d, &key, "PartiallyInvalid"),
            tf("True", "UnsupportedValue")
        );
        let message = grpc_message(&d, &key, "PartiallyInvalid");
        assert!(
            message.contains("rule 1: RequestMirror")
                && message.contains("rule 2: regular expression"),
            "{message}"
        );
        // The backends of a dropped rule are still reported.
        assert_eq!(
            grpc_cond(&d, &key, "ResolvedRefs"),
            tf("False", "BackendNotFound")
        );
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 1);
        let categories: Vec<&str> = plugins_of(&d, locs[0])
            .iter()
            .map(|p| p.category.as_str())
            .collect();
        assert_eq!(categories, vec!["request_headers", "response_headers"]);
        let request = plugins_of(&d, locs[0])[0];
        assert_eq!(strings(&request.fields["set_headers"]), vec!["x-set:1"]);
        assert_eq!(strings(&request.fields["add_headers"]), vec!["x-add:2"]);
        assert_eq!(strings(&request.fields["remove_headers"]), vec!["x-rm"]);
    }

    #[test]
    fn grpc_backend_protocols() {
        let mut w = World::h2().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [
                {"matches": [{"method": {"service": "a.A"}}], "backendRefs": [backend("h1", 80)]},
                {"matches": [{"method": {"service": "b.B"}}], "backendRefs": [backend("h2c", 80)]},
                {"matches": [{"method": {"service": "c.C"}}], "backendRefs": [backend("tagged", 80)]},
                {"matches": [{"method": {"service": "d.D"}}], "backendRefs": [backend("wss", 80)]},
            ]}),
        ));
        w.service(app_service("ns", "h1", 80, Some("kubernetes.io/http")));
        w.service(app_service("ns", "h2c", 80, Some("kubernetes.io/h2c")));
        w.service(app_service("ns", "tagged", 80, Some("grpc")));
        w.service(app_service("ns", "wss", 80, Some("kubernetes.io/wss")));
        let d = w.run();
        let key = rkey("ns", "g");
        assert_eq!(
            grpc_cond(&d, &key, "ResolvedRefs"),
            tf("False", "UnsupportedProtocol")
        );
        let message = grpc_message(&d, &key, "ResolvedRefs");
        assert!(
            message.contains("ns/h1")
                && message.contains("needs HTTP/2")
                && message.contains("ns/wss"),
            "{message}"
        );
        let by_path: BTreeMap<&str, &LocationEntry> = locations(&d, "http")
            .into_iter()
            .map(|l| (l.path.as_str(), l))
            .collect();
        assert_eq!(by_path["~^/a\\.A(/|$)"].upstream, None);
        assert_eq!(by_path["~^/d\\.D(/|$)"].upstream, None);
        // Invalid gRPC backends answer 503 (UNAVAILABLE for gRPC clients), not 500.
        let mock = plugins_of(&d, by_path["~^/a\\.A(/|$)"])[0];
        assert_eq!(mock.category, "mock");
        assert_eq!(mock.fields["status"].as_integer(), Some(503));
        for p in ["~^/b\\.B(/|$)", "~^/c\\.C(/|$)"] {
            let upstream = by_path[p].upstream.clone().unwrap();
            assert!(upstream.contains("-h2c-"), "{upstream}");
            assert!(d.upstreams[&upstream].h2c, "{upstream}");
        }
    }

    #[test]
    fn http_route_h2c_backends() {
        let mut w = World::new().gw(basic_gateway()).rt(route("ns", "r", 0, json!({"rules": [
            {"matches": [{"path": {"value": "/h2c"}}], "backendRefs": [backend("h2c", 80)]},
            {"matches": [{"path": {"value": "/mixed"}}], "backendRefs": [
                {"name": "h2c", "port": 80, "weight": 3}, {"name": "web", "port": 80, "weight": 1}]},
            {"matches": [{"path": {"value": "/h1"}}], "backendRefs": [backend("web", 80)]},
        ]})));
        w.service(app_service("ns", "h2c", 80, Some("kubernetes.io/h2c")));
        let d = w.run();
        let by_path: BTreeMap<&str, &LocationEntry> = locations(&d, "http")
            .into_iter()
            .map(|l| (l.path.as_str(), l))
            .collect();
        let h2c = by_path["~^/h2c(/|$)"].upstream.clone().unwrap();
        let h1 = names::upstream_name("ns", "h2c", &PortRef::Number(80), BackendKind::Pods, None);
        assert_eq!(h2c, names::h2c_upstream_name(&h1));
        assert!(d.upstreams[&h2c].h2c);
        // Mixed: the protocol with the most weight wins, the other backend gets a 500 share.
        let mixed = by_path["~^/mixed(/|$)"];
        assert_eq!(mixed.upstream, Some(h2c.clone()));
        let mock = plugins_of(&d, mixed)[0];
        assert_eq!(mock.category, "mock");
        assert_eq!(mock.fields["percentage"].as_integer(), Some(25));
        let plain = by_path["~^/h1(/|$)"].upstream.clone().unwrap();
        assert!(!d.upstreams[&plain].h2c);
        assert!(!plain.contains("-h2c-"));
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "ResolvedRefs"),
            tf("False", "UnsupportedProtocol")
        );
        let message = &condition(
            &d.status.routes[&rkey("ns", "r")].parents[0].conditions,
            "ResolvedRefs",
        )
        .message;
        assert!(message.contains("needs another protocol"), "{message}");
    }

    #[test]
    fn grpc_and_http_routes_share_a_listener_on_distinct_hosts_only() {
        let backends = json!({"rules": [{"backendRefs": [backend("grpc", 9000)]}]});
        let both = |http_age: i64, grpc_age: i64, http_host: &str, grpc_host: &str| {
            let mut spec = backends.clone();
            spec["hostnames"] = json!([grpc_host]);
            let mut http = json!({"rules": [{"backendRefs": [backend("web", 80)]}]});
            http["hostnames"] = json!([http_host]);
            World::h2()
                .gw(gateway(
                    "ns",
                    "gw",
                    0,
                    json!([http_listener("http", 80, Some("*.example.com"))]),
                ))
                .rt(route("ns", "same", http_age, http))
                .grt(grpc_route("ns", "same", grpc_age, spec))
                .run()
        };
        let key = rkey("ns", "same");
        // Older HTTPRoute wins an intersecting hostname.
        let d = both(0, 1, "*.example.com", "api.example.com");
        assert_eq!(route_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            grpc_cond(&d, &key, "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        assert!(grpc_message(&d, &key, "Accepted").contains("HTTPRoute ns/same"));
        assert!(
            locations(&d, "http")
                .iter()
                .all(|l| l.owner_kind == RouteKind::Http)
        );
        assert_eq!(listener_status(&d, "gw", "http").attached_routes, 1);
        // Older GRPCRoute wins.
        let d = both(1, 0, "*.example.com", "api.example.com");
        assert_eq!(grpc_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        assert_eq!(
            route_cond(&d, &key, "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
        // Distinct hosts: both served, with their own location names.
        let d = both(0, 1, "www.example.com", "api.example.com");
        assert_eq!(route_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        assert_eq!(grpc_cond(&d, &key, "Accepted"), tf("True", "Accepted"));
        let locs = locations(&d, "http");
        assert_eq!(locs.len(), 2);
        let kinds: BTreeSet<RouteKind> = locs.iter().map(|l| l.owner_kind).collect();
        assert_eq!(kinds.len(), 2);
        assert_ne!(d.server_locations["http"][0], d.server_locations["http"][1]);
        assert_eq!(listener_status(&d, "gw", "http").attached_routes, 2);
    }

    #[test]
    fn grpc_cross_namespace_backends_need_a_grpcroute_grant() {
        let mut w = World::h2().gw(basic_gateway()).grt(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [{"backendRefs": [{"name": "grpc", "namespace": "other", "port": 9000}]}]}),
        ));
        w.service(app_service("other", "grpc", 9000, None));
        // A grant for HTTPRoutes does not cover GRPCRoutes.
        w.grants = vec![Arc::new(grant(
            "other",
            KIND_HTTP_ROUTE,
            "ns",
            KIND_SERVICE,
            None,
        ))];
        let d = w.run();
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "g"), "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        w.grants = vec![Arc::new(grant(
            "other",
            KIND_GRPC_ROUTE,
            "ns",
            KIND_SERVICE,
            Some("grpc"),
        ))];
        let d = w.run();
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "g"), "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert!(locations(&d, "http")[0].upstream.is_some());
    }

    #[test]
    fn grpc_listener_hostnames_and_section_names() {
        let listeners = json!([
            http_listener("l1", 80, Some("bar.com")),
            http_listener("l2", 80, Some("foo.bar.com")),
            http_listener("l3", 80, Some("*.bar.com")),
        ]);
        let mut a = grpc_route(
            "ns",
            "a",
            0,
            json!({"rules": [{"backendRefs": [backend("grpc", 9000)]}]}),
        );
        a.spec.parent_refs = Some(vec![
            serde_json::from_value(json!({"name": "gw", "sectionName": "l1"})).unwrap(),
        ]);
        let mut b = grpc_route(
            "ns",
            "b",
            1,
            json!({"hostnames": ["other.com"], "rules": []}),
        );
        b.spec.parent_refs = Some(vec![
            serde_json::from_value(json!({"name": "gw", "sectionName": "l3"})).unwrap(),
        ]);
        let d = World::h2()
            .gw(gateway("ns", "gw", 0, listeners))
            .grt(a)
            .grt(b)
            .run();
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "a"), "Accepted"),
            tf("True", "Accepted")
        );
        let hosts: Vec<Option<String>> = locations(&d, "http")
            .iter()
            .map(|l| l.host.clone())
            .collect();
        assert_eq!(hosts, vec![Some("bar.com".to_string())]);
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "b"), "Accepted"),
            tf("False", "NoMatchingListenerHostname")
        );
    }

    #[test]
    fn grpc_routes_attach_to_listener_sets() {
        let d = World::h2()
            .gw(parent_gateway("Same"))
            .ls(listener_set(
                "ns",
                "ls",
                1,
                json!({"name": "gw"}),
                json!([http_listener("ls", 80, Some("ls.example.com"))]),
            ))
            .grt(grpc_route(
                "ns",
                "g",
                0,
                json!({"parentRefs": [ls_ref("ls")],
                       "rules": [{"matches": [{"method": {"service": "pkg.Svc", "method": "Get"}}],
                                  "backendRefs": [backend("grpc", 9000)]}]}),
            ))
            .run();
        assert_eq!(
            grpc_cond(&d, &rkey("ns", "g"), "Accepted"),
            tf("True", "Accepted")
        );
        let parent = &d.status.grpc_routes[&rkey("ns", "g")].parents[0];
        assert_eq!(parent.parent_ref.kind.as_deref(), Some("ListenerSet"));
        assert_eq!(
            hosts(&d, "http"),
            vec![(
                Some("ls.example.com".to_string()),
                "=/pkg.Svc/Get".to_string()
            )]
        );
        let l = ls_listener(&d, "ns", "ls", "ls");
        assert_eq!(l.attached_routes, 1);
        let kinds: Vec<&str> = l
            .supported_kinds
            .iter()
            .flatten()
            .map(|k| k.kind.as_str())
            .collect();
        assert_eq!(kinds, vec!["HTTPRoute", "GRPCRoute"]);
    }

    // ---- session persistence ----

    fn sticky_world(session: Value) -> World {
        let mut w = World::new().gw(basic_gateway()).rt(route(
            "ns",
            "r",
            0,
            json!({"rules": [
                {"backendRefs": [backend("web", 80)], "sessionPersistence": session},
                {"matches": [{"path": {"type": "PathPrefix", "value": "/plain"}}],
                 "backendRefs": [backend("web", 80)]}
            ]}),
        ));
        w.options.session_persistence = true;
        w
    }

    fn upstream_of(d: &Desired, path: &str) -> String {
        locations(d, "http")
            .into_iter()
            .find(|l| l.path == path)
            .and_then(|l| l.upstream.clone())
            .unwrap_or_else(|| panic!("no location {path}"))
    }

    #[test]
    fn session_persistence_cookie_becomes_a_sticky_upstream() {
        let d = sticky_world(json!({"type": "Cookie", "cookie": {"name": "shop-session"}})).run();
        let r = rkey("ns", "r");
        assert_eq!(route_cond(&d, &r, "Accepted"), tf("True", "Accepted"));
        let sticky = upstream_of(&d, "");
        let plain = upstream_of(&d, "~^/plain(/|$)");
        assert_ne!(sticky, plain, "the rules must not share an upstream");
        assert!(sticky.contains("-sticky-"), "{sticky}");
        assert_eq!(
            d.upstreams[&sticky].algo.as_deref(),
            Some("sticky:shop-session")
        );
        assert_eq!(d.upstreams[&plain].algo, None);
        assert_eq!(d.upstreams[&sticky].services, d.upstreams[&plain].services);
    }

    #[test]
    fn session_persistence_defaults() {
        // No type, no cookie name: a cookie named after the route and the rule.
        let d = sticky_world(json!({"cookie": {}})).run();
        let sticky = upstream_of(&d, "");
        let cookie = names::session_cookie_name(RouteKind::Http, &rkey("ns", "r"), None, 0);
        assert!(cookie.starts_with("k8s-session-"), "{cookie}");
        assert_eq!(
            d.upstreams[&sticky].algo.as_deref(),
            Some(format!("sticky:{cookie}").as_str())
        );
        // Session lifetime and path "/" are what Pingap does.
        let d = sticky_world(json!({"type": "Cookie", "cookie": {
            "name": "s", "lifetimeType": "Session", "path": "/"}}))
        .run();
        assert_eq!(
            d.upstreams[&upstream_of(&d, "")].algo.as_deref(),
            Some("sticky:s")
        );
    }

    #[test]
    fn unsupported_session_persistence_drops_the_rule() {
        for (session, message) in [
            (
                json!({"type": "Header", "header": {"name": "x-session"}}),
                "type Header",
            ),
            (
                json!({"type": "Cookie", "cookie": {"name": "s", "lifetimeType": "Permanent"},
                       "absoluteTimeout": "1h"}),
                "absoluteTimeout",
            ),
            (
                json!({"type": "Cookie", "cookie": {"name": "s", "lifetimeType": "Permanent"}}),
                "lifetimeType Permanent",
            ),
            (
                json!({"cookie": {"name": "s", "path": "/app"}}),
                "cookie path",
            ),
            (json!({"cookie": {"name": "a b"}}), "cookie name"),
        ] {
            let d = sticky_world(session.clone()).run();
            let r = rkey("ns", "r");
            assert_eq!(route_cond(&d, &r, "Accepted"), tf("True", "Accepted"));
            let pi = condition(
                &d.status.routes[&r].parents[0].conditions,
                "PartiallyInvalid",
            );
            assert!(
                pi.message.contains("rule 0") && pi.message.contains(message),
                "{session}: {}",
                pi.message
            );
            let locs = locations(&d, "http");
            assert_eq!(locs.len(), 1, "{session}");
            assert!(d.upstreams.values().all(|u| u.algo.is_none()), "{session}");
        }
    }

    #[test]
    fn session_persistence_needs_the_option() {
        let mut w = sticky_world(json!({"cookie": {"name": "s"}}));
        w.options.session_persistence = false;
        let d = w.run();
        let pi = condition(
            &d.status.routes[&rkey("ns", "r")].parents[0].conditions,
            "PartiallyInvalid",
        );
        assert!(
            pi.message.contains("gateway.session_persistence"),
            "{}",
            pi.message
        );
        assert_eq!(locations(&d, "http").len(), 1);
    }

    #[test]
    fn grpc_session_persistence() {
        let mut w = World::new().gw(gateway(
            "ns",
            "gw",
            0,
            json!([http_listener("http", 80, None)]),
        ));
        w.servers = vec![ServerInfo {
            h2: true,
            ..server("http", &[80], false)
        }];
        w.service(service("ns", "grpc", &[9000]));
        w.grpc_routes.push(Arc::new(grpc_route(
            "ns",
            "g",
            0,
            json!({"rules": [{"backendRefs": [backend("grpc", 9000)],
                              "sessionPersistence": {"cookie": {"name": "g"}}}]}),
        )));
        w.options.session_persistence = true;
        let d = w.run();
        let upstream = locations(&d, "http")[0].upstream.clone().unwrap();
        assert_eq!(d.upstreams[&upstream].algo.as_deref(), Some("sticky:g"));
        assert!(d.upstreams[&upstream].h2c);
    }

    // ---- generated servers ----

    fn generating_world() -> World {
        let mut w = World::new();
        w.options.generate_servers = Some(ServerGeneration {
            listen: "[::]".into(),
            exclude_ports: BTreeSet::from([3018]),
        });
        w
    }

    fn on_port(name: &str, listeners: Value) -> Gateway {
        gateway("ns", name, 0, listeners)
    }

    #[test]
    fn listener_without_server_gets_a_generated_one() {
        let mut w = generating_world()
            .gw(on_port("gw", json!([http_listener("alt", 8081, None)])))
            .rt(catch_all("r", "gw", 0, "web"));
        w.secret("ns", "tls");
        let d = w.run();
        assert_eq!(
            d.servers["k8s-http-8081"],
            GeneratedServer {
                port: 8081,
                tls: false,
                listen: "[::]".into(),
                client_auth: None,
            }
        );
        assert_eq!(
            listener_cond(&d, "gw", "alt", "Accepted"),
            tf("True", "Accepted")
        );
        // Not stored yet: Pingap does not listen on it until it restarts.
        assert_eq!(
            listener_cond(&d, "gw", "alt", "Programmed"),
            tf("False", "Pending")
        );
        let message = condition(&listener_status(&d, "gw", "alt").conditions, "Programmed")
            .message
            .clone();
        assert!(message.contains("restart the Pingap pods"), "{message}");
        // Its locations are written already, so they serve once Pingap listens.
        assert_eq!(locations(&d, "k8s-http-8081").len(), 1);
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("True", "Accepted")
        );
    }

    #[test]
    fn live_generated_server_is_programmed() {
        let mut w = generating_world()
            .gw(on_port(
                "gw",
                json!([https_listener("tls", Some("a.example.com"), "tls")]),
            ))
            .rt(catch_all("r", "gw", 0, "web"));
        w.secret("ns", "tls");
        // https_listener is on 443, which the hand-made `https` server has: move it.
        w.servers.retain(|s| s.name != "https");
        w.servers.push(ServerInfo {
            h2: true,
            live: true,
            ..server("k8s-https-443", &[443], true)
        });
        let d = w.run();
        assert!(d.servers["k8s-https-443"].tls);
        assert_eq!(
            listener_cond(&d, "gw", "tls", "Programmed"),
            tf("True", "Programmed")
        );
        assert_eq!(locations(&d, "k8s-https-443").len(), 1);
    }

    #[test]
    fn ports_with_hand_made_or_excluded_servers_are_not_generated() {
        let w = generating_world().gw(on_port(
            "gw",
            json!([
                // `http` listens on 80: used, nothing generated.
                http_listener("plain", 80, None),
                // `https` listens on 443 with TLS: a plain listener there conflicts.
                http_listener("other-kind", 443, None),
                // The excluded admin port.
                http_listener("admin", 3018, None),
                // Not HTTP.
                {"name": "tcp", "port": 9000, "protocol": "TCP"}
            ]),
        ));
        let d = w.run();
        assert!(d.servers.is_empty(), "{:?}", d.servers);
        assert_eq!(
            listener_cond(&d, "gw", "plain", "Programmed"),
            tf("True", "Programmed")
        );
        for listener in ["other-kind", "admin"] {
            assert_eq!(
                listener_cond(&d, "gw", listener, "Accepted"),
                tf("False", "PortUnavailable"),
                "{listener}"
            );
        }
    }

    #[test]
    fn oldest_gateway_decides_the_tls_of_a_generated_port() {
        let mut w = generating_world()
            .gw(gateway(
                "ns",
                "old",
                0,
                json!([http_listener("p", 8443, None)]),
            ))
            .gw(gateway(
                "ns",
                "young",
                1,
                json!([{"name": "s", "port": 8443, "protocol": "HTTPS",
                        "tls": {"certificateRefs": [{"name": "tls"}]}}]),
            ));
        w.secret("ns", "tls");
        let d = w.run();
        assert_eq!(d.servers.len(), 1);
        assert!(!d.servers["k8s-http-8443"].tls);
        assert_eq!(
            listener_cond(&d, "young", "s", "Accepted"),
            tf("False", "PortUnavailable")
        );
    }

    #[test]
    fn grouped_gateways_get_no_generated_servers() {
        let mut w = grouped_world().gw(port_80("gw", 0));
        w.options.generate_servers = generating_world().options.generate_servers;
        let d = w.run();
        assert!(d.servers.is_empty(), "{:?}", d.servers);
    }

    #[test]
    fn stale_generated_servers_take_no_listener() {
        // Generation off: a stored generated server is not mapped onto, and the
        // desired servers are empty (the plan deletes it).
        let mut w = World::new().gw(on_port("gw", json!([http_listener("alt", 8081, None)])));
        w.servers.push(server("k8s-http-8081", &[8081], false));
        let d = w.run();
        assert!(d.servers.is_empty());
        assert!(!d.server_locations.contains_key("k8s-http-8081"));
        assert_eq!(
            listener_cond(&d, "gw", "alt", "Accepted"),
            tf("False", "PortUnavailable")
        );
    }

    #[test]
    fn listener_sets_get_generated_servers() {
        let mut w = generating_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([http_listener("http", 80, None)]),
        ));
        let mut g = (*w.gateways[0]).clone();
        g.spec.allowed_listeners =
            serde_json::from_value(json!({"namespaces": {"from": "Same"}})).unwrap();
        w.gateways[0] = Arc::new(g);
        w = w.ls(serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "ListenerSet",
            "metadata": {"namespace": "ns", "name": "set", "generation": 1,
                         "creationTimestamp": ts(1)},
            "spec": {"parentRef": {"name": "gw"},
                     "listeners": [{"name": "extra", "port": 9090, "protocol": "HTTP"}]}
        }))
        .unwrap());
        let d = w.run();
        assert!(d.servers.contains_key("k8s-http-9090"), "{:?}", d.servers);
    }

    // ---- TLSRoutes and TCPRoutes (l4_routes) ----

    fn stream(name: &str, ports: &[u16], terminate: bool) -> StreamInfo {
        StreamInfo {
            name: name.into(),
            ports: ports.iter().copied().collect(),
            terminate,
            live: true,
        }
    }

    fn tls_listener(name: &str, port: i32, hostname: Option<&str>, mode: &str) -> Value {
        let mut l = json!({"name": name, "port": port, "protocol": "TLS", "tls": {"mode": mode}});
        if let Some(h) = hostname {
            l["hostname"] = json!(h);
        }
        l
    }

    fn tcp_listener(name: &str, port: i32) -> Value {
        json!({"name": name, "port": port, "protocol": "TCP"})
    }

    fn tls_route(name: &str, age: i64, hostnames: &[&str], backends: Value) -> TlsRoute {
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "TLSRoute",
            "metadata": {"namespace": "ns", "name": name, "generation": 2,
                         "creationTimestamp": ts(age)},
            "spec": {"parentRefs": [{"name": "gw"}], "hostnames": hostnames,
                     "rules": [{"backendRefs": backends}]},
        }))
        .unwrap()
    }

    fn tcp_route(name: &str, age: i64, backends: Value) -> TcpRoute {
        serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "TCPRoute",
            "metadata": {"namespace": "ns", "name": name, "generation": 2,
                         "creationTimestamp": ts(age)},
            "spec": {"parentRefs": [{"name": "gw"}], "rules": [{"backendRefs": backends}]},
        }))
        .unwrap()
    }

    /// `l4_routes` on, with the streams `tls` (8443, passthrough), `tls-term` (9443,
    /// terminating) and `db` (5432).
    fn l4_world() -> World {
        let mut w = World::new();
        w.options.l4_routes = true;
        w.streams = vec![
            stream("tls", &[8443], false),
            stream("tls-term", &[9443], true),
            stream("db", &[5432], false),
        ];
        w.service(service("ns", "pg", &[5432]));
        w.service(service("ns", "pg2", &[5432]));
        w
    }

    fn l4_route_cond(
        statuses: &BTreeMap<RouteKey, HttpRouteStatus>,
        name: &str,
        type_: &str,
    ) -> (String, String) {
        let c = condition(&statuses[&rkey("ns", name)].parents[0].conditions, type_);
        (c.status.clone(), c.reason.clone())
    }

    fn features(d: &Desired) -> Vec<String> {
        d.status.classes["pingap"]
            .supported_features
            .as_ref()
            .unwrap()
            .iter()
            .map(|f| f.name.clone())
            .collect()
    }

    #[test]
    fn without_l4_routes_tls_and_tcp_listeners_stay_unsupported() {
        let mut w = World::new().gw(gateway(
            "ns",
            "gw",
            0,
            json!([
                tls_listener("tls", 8443, None, "Passthrough"),
                tcp_listener("db", 5432),
                http_listener("http", 80, None),
            ]),
        ));
        w.streams = vec![stream("tls", &[8443], false)];
        w.tls_routes.push(Arc::new(tls_route(
            "t",
            0,
            &["a.example.com"],
            json!([backend("web", 80)]),
        )));
        let d = w.run();
        for listener in ["tls", "db"] {
            assert_eq!(
                listener_cond(&d, "gw", listener, "Accepted"),
                tf("False", "UnsupportedProtocol")
            );
        }
        assert!(d.stream_targets.is_empty() && d.status.tls_routes.is_empty());
        assert!(!features(&d).iter().any(|f| f == "TLSRoute"));
    }

    #[test]
    fn tls_passthrough_route_becomes_sni_routes() {
        let mut w = l4_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([tls_listener(
                "tls",
                8443,
                Some("*.example.com"),
                "Passthrough"
            )]),
        ));
        w.tls_routes.push(Arc::new(tls_route(
            "t",
            0,
            // `other.org` is outside the listener hostname.
            &["a.example.com", "*.b.example.com", "other.org"],
            json!([backend("web", 80)]),
        )));
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "tls", "Programmed"),
            tf("True", "Programmed")
        );
        let listener = listener_status(&d, "gw", "tls");
        assert_eq!(listener.attached_routes, 1);
        assert_eq!(
            listener.supported_kinds.as_ref().unwrap()[0].kind,
            KIND_TLS_ROUTE
        );
        assert_eq!(
            l4_route_cond(&d.status.tls_routes, "t", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            l4_route_cond(&d.status.tls_routes, "t", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        let targets = &d.stream_targets["tls"];
        assert!(!targets.tcp && targets.upstream.is_none());
        let hosts: Vec<&str> = targets.sni_routes.keys().map(String::as_str).collect();
        assert_eq!(hosts, vec!["*.b.example.com", "a.example.com"]);
        let upstream = &targets.sni_routes["a.example.com"];
        assert_eq!(d.upstreams[upstream].services[0].key.name, "web");
        assert!(!d.upstreams[upstream].h2c && d.upstreams[upstream].tls.is_none());
        // Streams other than the listener's are left alone; no location is written.
        assert_eq!(d.stream_targets.len(), 1);
        assert!(d.locations.is_empty());
        let features = features(&d);
        for f in L4_FEATURES {
            assert!(features.iter().any(|g| g == f), "{f} in {features:?}");
        }
        let mut sorted = features.clone();
        sorted.sort();
        assert_eq!(sorted, features);
    }

    #[test]
    fn older_tls_route_keeps_a_shared_hostname() {
        let mut w = l4_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([tls_listener("tls", 8443, None, "Passthrough")]),
        ));
        w.tls_routes.push(Arc::new(tls_route(
            "newer",
            5,
            &["a.example.com", "c.example.com"],
            json!([backend("api", 80)]),
        )));
        w.tls_routes.push(Arc::new(tls_route(
            "older",
            1,
            &["a.example.com"],
            json!([backend("web", 80)]),
        )));
        let d = w.run();
        let routes = &d.stream_targets["tls"].sni_routes;
        let service = |host: &str| d.upstreams[&routes[host]].services[0].key.name.clone();
        assert_eq!(service("a.example.com"), "web");
        assert_eq!(service("c.example.com"), "api");
        assert_eq!(listener_status(&d, "gw", "tls").attached_routes, 2);
    }

    #[test]
    fn group_server_ports_give_each_gateway_its_own_sni_routes() {
        // Two groups, each with a stream on 9505/9506 for listener port 443 in front of its
        // HTTPS server: two TLS Passthrough Gateways on 443 get a group each, so the
        // `*.com` route of one is not in the stream of the other.
        let mut w = l4_world();
        for (g, n) in [("p", 0u16), ("q", 1)] {
            w.servers
                .push(server(&format!("gw-{g}-https"), &[9405 + n], true));
            w.streams
                .push(stream(&format!("gw-{g}-443"), &[9505 + n], false));
            let mut grp = group(
                g,
                &[&format!("gw-{g}-https")],
                &format!("{g}.example.com"),
                &[(443, 9505 + n)],
            );
            grp.streams = vec![format!("gw-{g}-443")];
            grp.server_ports = BTreeMap::from([(9505 + n, 9405 + n)]);
            w.options.groups.push(grp);
        }
        w.options.addresses = vec!["shared.example.com".into()];
        for (gw, age) in [("exact", 0), ("wide", 1)] {
            let host = (gw == "exact").then_some("abc.example.com");
            w = w.gw(gateway(
                "ns",
                gw,
                age,
                json!([tls_listener("pass", 443, host, "Passthrough")]),
            ));
        }
        for (name, gw, host) in [("r1", "exact", "*.example.com"), ("r2", "wide", "*.com")] {
            let mut r = tls_route(name, 2, &[host], json!([backend("pg", 5432)]));
            r.spec.parent_refs.as_mut().unwrap()[0].name = gw.into();
            w.tls_routes.push(Arc::new(r));
        }
        let d = w.run();
        assert_eq!(status_addresses(&d, "exact"), vec!["p.example.com"]);
        assert_eq!(status_addresses(&d, "wide"), vec!["q.example.com"]);
        let p = &d.stream_targets["gw-p-443"].sni_routes;
        let q = &d.stream_targets["gw-q-443"].sni_routes;
        assert!(
            p.contains_key("abc.example.com") && !p.contains_key("*.com"),
            "{p:?}"
        );
        assert!(
            q.contains_key("*.com") && !q.contains_key("abc.example.com"),
            "{q:?}"
        );

        // An HTTPS Gateway that asks for group p is served by its HTTPS server.
        let mut w = w.gw(with_spec_addresses(
            gateway(
                "ns",
                "web",
                3,
                json!([https_listener("https", Some("web.example.com"), "cert")]),
            ),
            json!([{"type": "Hostname", "value": "p.example.com"}]),
        ));
        w.secret("ns", "cert");
        let d = w
            .rt(route(
                "ns",
                "web",
                4,
                json!({"parentRefs": [{"name": "web"}],
                   "rules": [{"backendRefs": [backend("pg", 5432)]}]}),
            ))
            .run();
        assert_eq!(
            listener_cond(&d, "web", "https", "Programmed"),
            tf("True", "Programmed")
        );
        assert_eq!(d.server_locations["gw-p-https"].len(), 1);
    }

    #[test]
    fn server_ports_put_https_behind_a_stream_on_the_same_port() {
        // TLS Passthrough and HTTPS on port 443: the stream `front` listens on 443 and
        // forwards other names to the HTTPS server `gw-443`, which listens on 10443.
        // Two Gateways share the port (one Gateway with both gets `ProtocolConflict`).
        let mut w = l4_world()
            .gw(gateway(
                "ns",
                "gw",
                0,
                json!([https_listener("https", Some("web.example.com"), "cert")]),
            ))
            .gw(gateway(
                "ns",
                "gw2",
                0,
                json!([tls_listener(
                    "pass",
                    443,
                    Some("db.example.com"),
                    "Passthrough"
                )]),
            ));
        w.streams.push(stream("front", &[443], false));
        w.servers.push(server("gw-443", &[10443], true));
        w.options.server_ports = BTreeMap::from([(443, 10443)]);
        w.secret("ns", "cert");
        let mut db = tls_route("db", 1, &["db.example.com"], json!([backend("pg", 5432)]));
        db.spec.parent_refs.as_mut().unwrap()[0].name = "gw2".into();
        w.tls_routes.push(Arc::new(db));
        w = w.rt(route(
            "ns",
            "web",
            1,
            json!({"parentRefs": [{"name": "gw", "sectionName": "https"}],
                   "rules": [{"backendRefs": [backend("pg", 5432)]}]}),
        ));
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "https", "Programmed"),
            tf("True", "Programmed")
        );
        assert_eq!(
            listener_cond(&d, "gw2", "pass", "Programmed"),
            tf("True", "Programmed")
        );
        assert_eq!(d.server_locations["gw-443"].len(), 1);
        let targets = &d.stream_targets["front"];
        assert!(targets.sni_routes.contains_key("db.example.com"));
        assert_eq!(targets.upstream, None, "the hand-made fallback is kept");

        // Without the mapping the HTTPS listener goes to the world's server on 443.
        w.options.server_ports.clear();
        let d = w.run();
        assert!(
            d.server_locations
                .get("gw-443")
                .is_none_or(|l| l.is_empty())
        );
    }

    #[test]
    fn https_listener_on_a_plain_server_port_does_not_conflict() {
        // e2e 20: HTTPS on the port of a plain server is `PortUnavailable`, and the HTTP
        // listener on that port stays valid, with or without `l4_routes`.
        let mut bad = https_listener("bad-tls", Some("tls.example.com"), "cert");
        bad["port"] = json!(80);
        for world in [World::new(), l4_world()] {
            let gw = gateway(
                "ns",
                "gw",
                0,
                json!([
                    http_listener("http", 80, Some("a.example.com")),
                    bad.clone()
                ]),
            );
            let d = world.gw(gw).run();
            assert_eq!(
                listener_cond(&d, "gw", "http", "Accepted"),
                tf("True", "Accepted")
            );
            assert_eq!(
                listener_cond(&d, "gw", "bad-tls", "Accepted"),
                tf("False", "PortUnavailable")
            );
        }
    }

    #[test]
    fn listener_set_tcp_listener_loses_to_the_gateway_alone() {
        // ListenerSetProtocolConflict with `l4_routes`: the TCP listener on the
        // Gateway's HTTP port conflicts, the other listeners of its set stay valid.
        let mut g = parent_gateway("Same");
        g.spec.listeners.push(
            serde_json::from_value(http_listener("other", 80, Some("other.example.com"))).unwrap(),
        );
        let d = l4_world()
            .gw(g)
            .ls(listener_set(
                "ns",
                "first",
                1,
                json!({"name": "gw"}),
                json!([
                    http_listener("a", 80, Some("a.example.com")),
                    {"name": "tcp", "port": 80, "protocol": "TCP"},
                    http_listener("b", 80, Some("b.example.com")),
                ]),
            ))
            .run();
        for l in ["a", "b"] {
            assert_eq!(
                ls_listener_cond(&d, "ns", "first", l, "Accepted"),
                tf("True", "Accepted"),
                "{l}"
            );
        }
        assert_eq!(
            ls_listener_cond(&d, "ns", "first", "tcp", "Conflicted"),
            tf("True", "ProtocolConflict")
        );
        assert_eq!(ls_cond(&d, "ns", "first", "Accepted").0, "True");
        assert_eq!(attached_sets(&d), Some(1));
    }

    #[test]
    fn tls_listeners_of_both_modes_on_one_port_conflict() {
        let w = l4_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([
                tls_listener("term", 8443, Some("t.example.com"), "Terminate"),
                tls_listener("pass", 8443, Some("p.example.com"), "Passthrough"),
            ]),
        ));
        let d = w.run();
        for l in ["term", "pass"] {
            assert_eq!(
                listener_cond(&d, "gw", l, "Accepted"),
                tf("False", "ProtocolConflict")
            );
            assert_eq!(
                listener_cond(&d, "gw", l, "Conflicted"),
                tf("True", "ProtocolConflict")
            );
            assert_eq!(
                listener_status(&d, "gw", l).supported_kinds.as_deref(),
                Some(&[][..])
            );
        }
    }

    #[test]
    fn tcp_route_becomes_the_stream_upstream() {
        let mut w = l4_world().gw(gateway("ns", "gw", 0, json!([tcp_listener("db", 5432)])));
        w.tcp_routes.push(Arc::new(tcp_route(
            "pg",
            1,
            json!([
                {"name": "pg", "port": 5432, "weight": 90},
                {"name": "pg2", "port": 5432, "weight": 10},
            ]),
        )));
        // A newer TCPRoute on the same listener is accepted and attached, but the stream
        // forwards to the oldest route's backends only.
        w.tcp_routes
            .push(Arc::new(tcp_route("late", 9, json!([backend("pg", 5432)]))));
        let d = w.run();
        let targets = &d.stream_targets["db"];
        assert!(targets.tcp && targets.sni_routes.is_empty());
        let upstream = targets.upstream.as_ref().unwrap();
        let config = &d.upstreams[upstream];
        let weights: Vec<(String, Option<u32>)> = config
            .services
            .iter()
            .map(|s| (s.key.name.clone(), s.weight))
            .collect();
        assert_eq!(
            weights,
            vec![("pg".into(), Some(90)), ("pg2".into(), Some(10))]
        );
        assert!(config.options.spread_weights);
        assert_eq!(
            l4_route_cond(&d.status.tcp_routes, "pg", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            l4_route_cond(&d.status.tcp_routes, "late", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(listener_status(&d, "gw", "db").attached_routes, 2);
        assert_eq!(
            listener_status(&d, "gw", "db")
                .supported_kinds
                .as_ref()
                .unwrap()[0]
                .kind,
            KIND_TCP_ROUTE
        );
    }

    #[test]
    fn tcp_listener_without_route_still_gets_targets() {
        let w = l4_world().gw(gateway("ns", "gw", 0, json!([tcp_listener("db", 5432)])));
        let d = w.run();
        assert_eq!(
            d.stream_targets["db"],
            StreamTargets {
                tcp: true,
                ..StreamTargets::default()
            }
        );
        assert_eq!(
            listener_cond(&d, "gw", "db", "Programmed"),
            tf("True", "Programmed")
        );
    }

    #[test]
    fn invalid_l4_backends_are_reported_and_rejected() {
        let mut w = l4_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([tls_listener("tls", 8443, None, "Passthrough")]),
        ));
        w.service(service("other", "remote", &[443]));
        w.tls_routes.push(Arc::new(tls_route(
            "missing",
            0,
            &["a.example.com"],
            json!([backend("nope", 443)]),
        )));
        w.tls_routes.push(Arc::new(tls_route(
            "remote",
            1,
            &["b.example.com"],
            json!([{"name": "remote", "namespace": "other", "port": 443}]),
        )));
        let d = w.run();
        assert_eq!(
            l4_route_cond(&d.status.tls_routes, "missing", "ResolvedRefs"),
            tf("False", "BackendNotFound")
        );
        assert_eq!(
            l4_route_cond(&d.status.tls_routes, "remote", "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        let routes = &d.stream_targets["tls"].sni_routes;
        assert_eq!(routes["a.example.com"], names::REJECT_UPSTREAM);
        assert_eq!(routes["b.example.com"], names::REJECT_UPSTREAM);

        // A ReferenceGrant from TLSRoutes allows the cross-namespace backend.
        w.grants.push(Arc::new(grant(
            "other",
            KIND_TLS_ROUTE,
            "ns",
            KIND_SERVICE,
            Some("remote"),
        )));
        let d = w.run();
        assert_eq!(
            l4_route_cond(&d.status.tls_routes, "remote", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        let upstream = &d.stream_targets["tls"].sni_routes["b.example.com"];
        assert_eq!(d.upstreams[upstream].services[0].key.namespace, "other");
        assert!(d.referenced.services.contains(&ServiceKey {
            namespace: "other".into(),
            name: "remote".into()
        }));
    }

    #[test]
    fn tls_terminate_needs_a_terminating_stream_and_a_certificate() {
        let mut listener = tls_listener("term", 9443, Some("t.example.com"), "Terminate");
        listener["tls"]["certificateRefs"] = json!([{"name": "cert"}]);
        let mut w = l4_world().gw(gateway("ns", "gw", 0, json!([listener])));
        w.secret("ns", "cert");
        w.tls_routes.push(Arc::new(tls_route(
            "t",
            0,
            &["t.example.com"],
            json!([backend("web", 80)]),
        )));
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "term", "Programmed"),
            tf("True", "Programmed")
        );
        assert!(
            d.stream_targets["tls-term"]
                .sni_routes
                .contains_key("t.example.com")
        );
        let certificate = d.certificates.values().next().unwrap();
        assert_eq!(certificate.domains, vec!["t.example.com".to_string()]);
        assert!(d.referenced.secrets.contains(&SecretKey::new("ns", "cert")));

        // Only a stream that forwards TLS as it is on the port: not usable.
        w.streams = vec![stream("tls", &[9443], false)];
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "term", "Accepted"),
            tf("False", "PortUnavailable")
        );
        assert!(d.certificates.is_empty());
    }

    #[test]
    fn l4_listeners_take_only_their_route_kind() {
        let mut spec = tls_listener("tls", 8443, None, "Passthrough");
        spec["allowedRoutes"] = json!({"kinds": [{"kind": "HTTPRoute"}]});
        let w = l4_world()
            .gw(gateway(
                "ns",
                "gw",
                0,
                json!([spec, tcp_listener("db", 5432)]),
            ))
            .rt(catch_all("r", "gw", 0, "web"));
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "tls", "ResolvedRefs"),
            tf("False", "InvalidRouteKinds")
        );
        assert_eq!(
            route_cond(&d, &rkey("ns", "r"), "Accepted"),
            tf("False", "NotAllowedByListeners")
        );
    }

    #[test]
    fn tls_and_tcp_ports_get_generated_streams() {
        let mut w = generating_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([
                tls_listener("tls", 7443, None, "Passthrough"),
                tcp_listener("db", 6432),
                http_listener("alt", 8081, None),
            ]),
        ));
        w.options.l4_routes = true;
        w.tcp_routes
            .push(Arc::new(tcp_route("pg", 0, json!([backend("web", 80)]))));
        let d = w.run();
        assert_eq!(
            d.streams["k8s-tls-7443"],
            GeneratedStream {
                port: 7443,
                terminate: false,
                tcp: false,
                listen: "[::]".into()
            }
        );
        assert!(d.streams["k8s-tcp-6432"].tcp);
        assert!(d.servers.contains_key("k8s-http-8081"));
        assert!(!d.servers.contains_key("k8s-http-7443"));
        assert_eq!(
            listener_cond(&d, "gw", "db", "Programmed"),
            tf("False", "Pending")
        );
        let message = condition(&listener_status(&d, "gw", "db").conditions, "Programmed")
            .message
            .clone();
        assert!(message.contains("stream(s) k8s-tcp-6432"), "{message}");
        assert!(d.stream_targets["k8s-tcp-6432"].upstream.is_some());

        // Without l4_routes nothing is generated for them.
        w.options.l4_routes = false;
        let d = w.run();
        assert!(d.streams.is_empty());
    }

    #[test]
    fn hand_made_streams_keep_their_ports_from_generated_servers() {
        let mut w = generating_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([http_listener("alt", 5432, None)]),
        ));
        w.streams = vec![stream("db", &[5432], false)];
        let d = w.run();
        assert!(d.servers.is_empty(), "{:?}", d.servers);
    }

    // ---- client certificate validation (spec.tls.frontend) ----

    fn with_frontend(mut g: Gateway, frontend: Value) -> Gateway {
        g.spec.tls = Some(serde_json::from_value(json!({ "frontend": frontend })).unwrap());
        g
    }

    fn validation(refs: Value) -> Value {
        json!({"validation": {"caCertificateRefs": refs}})
    }

    fn ca_ref(name: &str) -> Value {
        json!({"group": "", "kind": "ConfigMap", "name": name})
    }

    /// A self-signed CA certificate, other than `cert_pem`.
    fn other_ca() -> String {
        rcgen::generate_simple_self_signed(vec!["other-ca".to_string()])
            .unwrap()
            .cert
            .pem()
    }

    impl World {
        fn ca_map(&mut self, ns: &str, name: &str, pem: &str) {
            self.config_maps.insert(
                ObjectKey::new(ns, name),
                Arc::new(
                    serde_json::from_value(json!({
                        "metadata": {"namespace": ns, "name": name},
                        "data": {"ca.crt": pem},
                    }))
                    .unwrap(),
                ),
            );
        }
    }

    /// Gateway `name` with an HTTPS listener `https` on 443 and an HTTP listener `http`
    /// on 80, with `frontend` (none when null), and the Secret `tls`.
    fn mtls_gateway(name: &str, age: i64, frontend: Value) -> Gateway {
        let g = gateway(
            "ns",
            name,
            age,
            json!([
                https_listener("https", None, "tls"),
                http_listener("http", 80, None)
            ]),
        );
        if frontend.is_null() {
            g
        } else {
            with_frontend(g, frontend)
        }
    }

    fn ca_auth(pem: &str, optional: bool) -> ClientAuth {
        ClientAuth {
            ca: tls::ca_bundle(pem).unwrap(),
            optional,
        }
    }

    fn listener_message(d: &Desired, gw: &str, listener: &str, type_: &str) -> String {
        condition(&listener_status(d, gw, listener).conditions, type_)
            .message
            .clone()
    }

    #[test]
    fn frontend_validation_sets_the_client_ca_of_the_https_server() {
        let mut w = World::new()
            .gw(mtls_gateway(
                "gw",
                0,
                json!({"default": validation(json!([ca_ref("ca")]))}),
            ))
            .rt(catch_all("r", "gw", 0, "web"));
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert_eq!(
            d.server_client_auth,
            BTreeMap::from([("https".to_string(), ca_auth(cert_pem(), false))])
        );
        assert!(
            d.referenced
                .config_maps
                .contains(&ObjectKey::new("ns", "ca"))
        );
        for t in ["Accepted", "ResolvedRefs"] {
            assert_eq!(listener_cond(&d, "gw", "https", t).0, "True", "{t}");
        }
        // Not stored yet: Pingap applies it when it restarts.
        assert_eq!(
            listener_cond(&d, "gw", "https", "Programmed"),
            tf("False", "Pending")
        );
        let message = listener_message(&d, "gw", "https", "Programmed");
        assert!(message.contains("Pingap server(s) https"), "{message}");
        assert!(message.contains("restart the Pingap pods"), "{message}");
        // The routes are served meanwhile, and HTTP is not affected.
        assert_eq!(locations(&d, "https").len(), 1);
        assert_eq!(
            listener_cond(&d, "gw", "http", "Programmed"),
            tf("True", "Programmed")
        );
        assert!(
            gateway_conditions(&d, "gw")
                .iter()
                .all(|c| c.type_ != "InsecureFrontendValidationMode")
        );

        // Stored and applied: programmed.
        let https = w.servers.iter_mut().find(|s| s.name == "https").unwrap();
        https.client_auth = StoredClientAuth::Owned {
            auth: ca_auth(cert_pem(), false),
            live: true,
        };
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "https", "Programmed"),
            tf("True", "Programmed")
        );
        // Stored but Pingap has not restarted since.
        let https = w.servers.iter_mut().find(|s| s.name == "https").unwrap();
        https.client_auth = StoredClientAuth::Owned {
            auth: ca_auth(cert_pem(), false),
            live: false,
        };
        assert_eq!(
            listener_cond(&w.run(), "gw", "https", "Programmed"),
            tf("False", "Pending")
        );
        // Another CA stored: pending again.
        let https = w.servers.iter_mut().find(|s| s.name == "https").unwrap();
        https.client_auth = StoredClientAuth::Owned {
            auth: ca_auth(&other_ca(), false),
            live: true,
        };
        assert_eq!(
            listener_cond(&w.run(), "gw", "https", "Programmed"),
            tf("False", "Pending")
        );
    }

    fn gateway_conditions<'d>(d: &'d Desired, gw: &str) -> &'d [Condition] {
        d.status.gateways[&ObjectKey::new("ns", gw)]
            .conditions
            .as_deref()
            .unwrap()
    }

    #[test]
    fn invalid_default_validation_only_affects_https_listeners() {
        // As the conformance test GatewayFrontendInvalidDefaultClientCertificateValidation.
        let mut w = World::new()
            .gw(mtls_gateway(
                "gw",
                0,
                json!({
                    "default": validation(json!([ca_ref("does-not-exist")])),
                    "perPort": [{"port": 80, "tls": validation(json!([ca_ref("ca")]))}],
                }),
            ))
            .rt(catch_all("r", "gw", 0, "web"));
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "gw", "https", "ResolvedRefs"),
            tf("False", "InvalidCACertificateRef")
        );
        assert!(
            listener_message(&d, "gw", "https", "ResolvedRefs")
                .contains("ConfigMap ns/does-not-exist does not exist")
        );
        assert_eq!(
            listener_cond(&d, "gw", "https", "Accepted"),
            tf("False", "NoValidCACertificate")
        );
        assert_eq!(listener_cond(&d, "gw", "https", "Programmed").0, "False");
        assert!(d.server_locations["https"].is_empty());
        assert!(d.certificates.is_empty());
        for t in ["Accepted", "ResolvedRefs", "Programmed"] {
            assert_eq!(listener_cond(&d, "gw", "http", t).0, "True", "{t}");
        }
        assert_eq!(locations(&d, "http").len(), 1);
        assert!(d.server_client_auth.is_empty());
    }

    #[test]
    fn ca_certificate_ref_problems() {
        let mut w = World::new();
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        w.ca_map("other", "ca", cert_pem());
        w.ca_map("ns", "bad", "not a certificate");
        let run = |w: &World, refs: Value| {
            let mut w = w.clone_world();
            w.gateways = vec![Arc::new(mtls_gateway(
                "gw",
                0,
                json!({"default": validation(refs)}),
            ))];
            w.run()
        };

        let d = run(&w, json!([{"group": "", "kind": "Secret", "name": "ca"}]));
        assert_eq!(
            listener_cond(&d, "gw", "https", "ResolvedRefs"),
            tf("False", "InvalidCACertificateKind")
        );
        assert_eq!(
            listener_cond(&d, "gw", "https", "Accepted"),
            tf("False", "NoValidCACertificate")
        );

        let d = run(&w, json!([ca_ref("bad")]));
        assert_eq!(
            listener_cond(&d, "gw", "https", "ResolvedRefs"),
            tf("False", "InvalidCACertificateRef")
        );

        let cross = json!([{"group": "", "kind": "ConfigMap", "name": "ca", "namespace": "other"}]);
        let d = run(&w, cross.clone());
        assert_eq!(
            listener_cond(&d, "gw", "https", "ResolvedRefs"),
            tf("False", "RefNotPermitted")
        );
        assert!(
            d.referenced
                .config_maps
                .contains(&ObjectKey::new("other", "ca"))
        );
        w.grants.push(Arc::new(grant(
            "other",
            "Gateway",
            "ns",
            "ConfigMap",
            Some("ca"),
        )));
        let d = run(&w, cross);
        assert_eq!(
            listener_cond(&d, "gw", "https", "ResolvedRefs"),
            tf("True", "ResolvedRefs")
        );
        assert_eq!(d.server_client_auth["https"], ca_auth(cert_pem(), false));

        // One valid reference of two: used, but ResolvedRefs is false.
        let other = other_ca();
        w.ca_map("ns", "second", &other);
        let d = run(
            &w,
            json!([ca_ref("ca"), ca_ref("missing"), ca_ref("second")]),
        );
        assert_eq!(
            listener_cond(&d, "gw", "https", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            listener_cond(&d, "gw", "https", "ResolvedRefs"),
            tf("False", "InvalidCACertificateRef")
        );
        // Several references: the bundles are concatenated.
        let both = format!(
            "{}{}",
            tls::ca_bundle(cert_pem()).unwrap(),
            tls::ca_bundle(&other).unwrap()
        );
        assert_eq!(d.server_client_auth["https"].ca, both);
    }

    #[test]
    fn per_port_validation_overrides_the_default() {
        let mut w = World::new();
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        w.ca_map("ns", "other", &other_ca());
        // A perPort entry without validation turns it off on its port.
        let mut v = w.clone_world().gw(mtls_gateway(
            "gw",
            0,
            json!({
                "default": validation(json!([ca_ref("ca")])),
                "perPort": [{"port": 443, "tls": {}}],
            }),
        ));
        v.secret("ns", "tls");
        assert!(v.run().server_client_auth.is_empty());
        // Another port's entry leaves the default.
        let d = w
            .clone_world()
            .gw(mtls_gateway(
                "gw",
                0,
                json!({
                    "default": validation(json!([ca_ref("ca")])),
                    "perPort": [{"port": 8443, "tls": validation(json!([ca_ref("other")]))}],
                }),
            ))
            .run();
        assert_eq!(d.server_client_auth["https"], ca_auth(cert_pem(), false));
        // The entry of the port wins.
        let d = w
            .clone_world()
            .gw(mtls_gateway(
                "gw",
                0,
                json!({
                    "default": validation(json!([ca_ref("ca")])),
                    "perPort": [{"port": 443, "tls": validation(json!([ca_ref("other")]))}],
                }),
            ))
            .run();
        assert_eq!(
            d.server_client_auth["https"],
            ca_auth(&other_ca_of(&w), false)
        );
    }

    fn other_ca_of(w: &World) -> String {
        w.config_maps[&ObjectKey::new("ns", "other")]
            .data
            .as_ref()
            .unwrap()["ca.crt"]
            .clone()
    }

    #[test]
    fn insecure_fallback_is_optional_and_reported() {
        let mut w = World::new().gw(mtls_gateway(
            "gw",
            0,
            json!({"default": {"validation": {
                "caCertificateRefs": [ca_ref("ca")], "mode": "AllowInsecureFallback",
            }}}),
        ));
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert_eq!(d.server_client_auth["https"], ca_auth(cert_pem(), true));
        assert_eq!(
            gateway_cond(&d, "gw", "InsecureFrontendValidationMode"),
            tf("True", "ConfigurationChanged")
        );
        // Through a perPort entry for a port without listener too.
        let mut w = World::new().gw(mtls_gateway(
            "gw",
            0,
            json!({
                "default": validation(json!([ca_ref("ca")])),
                "perPort": [{"port": 9443, "tls": {"validation": {
                    "caCertificateRefs": [ca_ref("ca")], "mode": "AllowInsecureFallback",
                }}}],
            }),
        ));
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert!(!d.server_client_auth["https"].optional);
        assert_eq!(
            gateway_cond(&d, "gw", "InsecureFrontendValidationMode"),
            tf("True", "ConfigurationChanged")
        );
    }

    #[test]
    fn gateways_sharing_a_server_must_agree_on_validation() {
        let mut w = World::new();
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        w.ca_map("ns", "other", &other_ca());
        let with_ca = |name: &str| json!({"default": validation(json!([ca_ref(name)]))});

        // The older Gateway asks for none: the newer one's HTTPS listener loses.
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, Value::Null))
            .gw(mtls_gateway("young", 1, with_ca("ca")))
            .run();
        assert_eq!(
            listener_cond(&d, "old", "https", "Accepted"),
            tf("True", "Accepted")
        );
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        let message = listener_message(&d, "young", "https", "Accepted");
        assert!(message.contains("Pingap server https"), "{message}");
        assert!(message.contains("https of Gateway ns/old"), "{message}");
        assert!(message.contains("server group"), "{message}");
        assert_eq!(
            listener_cond(&d, "young", "http", "Accepted"),
            tf("True", "Accepted")
        );
        assert!(d.server_client_auth.is_empty());

        // The older one asks for it: no validation still wins the shared server, so
        // turning validation on never takes a server away from the other Gateways.
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, with_ca("ca")))
            .gw(mtls_gateway("young", 1, Value::Null))
            .run();
        assert_eq!(
            listener_cond(&d, "old", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        let message = listener_message(&d, "old", "https", "Accepted");
        assert!(message.contains("https of Gateway ns/young"), "{message}");
        assert!(
            message.contains("no client certificate validation"),
            "{message}"
        );
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("True", "Accepted")
        );
        assert!(d.server_client_auth.is_empty());

        // Two older Gateways ask for it, one newer does not: both lose, the newer one
        // and its routes keep the server.
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, with_ca("ca")))
            .gw(mtls_gateway("mid", 1, with_ca("ca")))
            .gw(mtls_gateway("young", 2, Value::Null))
            .run();
        for gw in ["old", "mid"] {
            assert_eq!(
                listener_cond(&d, gw, "https", "Accepted"),
                tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
            );
        }
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("True", "Accepted")
        );
        assert!(d.server_client_auth.is_empty());

        // Another CA conflicts too; the same one does not.
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, with_ca("ca")))
            .gw(mtls_gateway("young", 1, with_ca("other")))
            .run();
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted").1,
            REASON_CLIENT_VALIDATION_CONFLICT
        );
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, with_ca("ca")))
            .gw(mtls_gateway("young", 1, with_ca("ca")))
            .run();
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("True", "Accepted")
        );
    }

    /// Gateway `name` with an HTTPS listener `https` on 443 for `host`, with `frontend`
    /// (none when null), and the Secret `tls`.
    fn host_mtls_gateway(name: &str, age: i64, host: &str, frontend: Value) -> Gateway {
        let g = gateway(
            "ns",
            name,
            age,
            json!([https_listener("https", Some(host), "tls")]),
        );
        if frontend.is_null() {
            g
        } else {
            with_frontend(g, frontend)
        }
    }

    #[test]
    fn per_certificate_validation_lets_gateways_with_other_hostnames_share_a_server() {
        let mut w = World::new();
        w.options.client_auth_per_certificate = true;
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let other = other_ca();
        w.ca_map("ns", "other", &other);
        let with_ca = |name: &str| json!({"default": validation(json!([ca_ref(name)]))});
        let secret = SecretKey::new("ns", "tls");
        let cert_auth = |d: &Desired, host: &str| {
            d.certificates[&names::certificate_name(&secret, Some(host))]
                .client_auth
                .clone()
        };

        // The older Gateway asks for none and keeps the server; the newer one's
        // validation goes onto the certificate of its hostname.
        let d = w
            .clone_world()
            .gw(host_mtls_gateway("old", 0, "a.example.com", Value::Null))
            .gw(host_mtls_gateway(
                "young",
                1,
                "b.example.com",
                with_ca("ca"),
            ))
            .rt(catch_all("r", "young", 0, "web"))
            .run();
        for gw in ["old", "young"] {
            assert_eq!(
                listener_cond(&d, gw, "https", "Accepted"),
                tf("True", "Accepted"),
                "{gw}"
            );
        }
        assert!(d.server_client_auth.is_empty());
        assert_eq!(cert_auth(&d, "a.example.com"), None);
        assert_eq!(
            cert_auth(&d, "b.example.com"),
            Some(ca_auth(cert_pem(), false))
        );
        // Pingap applies a certificate's validation without a restart.
        assert_eq!(
            listener_cond(&d, "young", "https", "Programmed"),
            tf("True", "Programmed")
        );

        // Both ask for validation with other CAs: the older one keeps the server's,
        // the newer one sets its own on its certificate.
        let d = w
            .clone_world()
            .gw(host_mtls_gateway("old", 0, "a.example.com", with_ca("ca")))
            .gw(host_mtls_gateway(
                "young",
                1,
                "b.example.com",
                with_ca("other"),
            ))
            .run();
        for gw in ["old", "young"] {
            assert_eq!(
                listener_cond(&d, gw, "https", "Accepted"),
                tf("True", "Accepted"),
                "{gw}"
            );
        }
        assert_eq!(
            d.server_client_auth,
            BTreeMap::from([("https".to_string(), ca_auth(cert_pem(), false))])
        );
        // The older one sets it on its certificate as well, so it keeps it there when
        // the server's changes.
        assert_eq!(
            cert_auth(&d, "a.example.com"),
            Some(ca_auth(cert_pem(), false))
        );
        assert_eq!(cert_auth(&d, "b.example.com"), Some(ca_auth(&other, false)));

        // A single Gateway with validation: on the server and on its certificate.
        let d = w
            .clone_world()
            .gw(host_mtls_gateway("gw", 0, "a.example.com", with_ca("ca")))
            .run();
        assert_eq!(
            d.server_client_auth,
            BTreeMap::from([("https".to_string(), ca_auth(cert_pem(), false))])
        );
        assert_eq!(
            cert_auth(&d, "a.example.com"),
            Some(ca_auth(cert_pem(), false))
        );

        // Without the option, they conflict as before.
        let mut off = w.clone_world();
        off.options.client_auth_per_certificate = false;
        let d = off
            .gw(host_mtls_gateway("old", 0, "a.example.com", Value::Null))
            .gw(host_mtls_gateway(
                "young",
                1,
                "b.example.com",
                with_ca("ca"),
            ))
            .run();
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        assert!(d.certificates.values().all(|c| c.client_auth.is_none()));
    }

    #[test]
    fn per_certificate_validation_needs_hostnames_that_do_not_overlap() {
        let mut w = World::new();
        w.options.client_auth_per_certificate = true;
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let with_ca = json!({"default": validation(json!([ca_ref("ca")]))});

        // A listener without hostname overlaps every hostname.
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, Value::Null))
            .gw(host_mtls_gateway(
                "young",
                1,
                "b.example.com",
                with_ca.clone(),
            ))
            .run();
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        let message = listener_message(&d, "young", "https", "Accepted");
        assert!(message.contains("overlapping hostname"), "{message}");
        assert!(message.contains("https of Gateway ns/old"), "{message}");
        assert!(d.certificates.values().all(|c| c.client_auth.is_none()));

        // And the other way round: it can not set validation on a certificate.
        let d = w
            .clone_world()
            .gw(mtls_gateway("old", 0, with_ca.clone()))
            .gw(host_mtls_gateway("young", 1, "b.example.com", Value::Null))
            .run();
        assert_eq!(
            listener_cond(&d, "old", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        let message = listener_message(&d, "old", "https", "Accepted");
        assert!(message.contains("no hostname"), "{message}");

        // A wildcard overlaps the names under it.
        let d = w
            .clone_world()
            .gw(host_mtls_gateway("old", 0, "*.example.com", Value::Null))
            .gw(host_mtls_gateway(
                "young",
                1,
                "b.example.com",
                with_ca.clone(),
            ))
            .run();
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );

        // The same hostname with the same validation does not conflict.
        let d = w
            .clone_world()
            .gw(host_mtls_gateway("old", 0, "a.example.com", Value::Null))
            .gw(host_mtls_gateway(
                "mid",
                1,
                "b.example.com",
                with_ca.clone(),
            ))
            .gw(host_mtls_gateway(
                "young",
                2,
                "b.example.com",
                with_ca.clone(),
            ))
            .run();
        for gw in ["old", "mid", "young"] {
            assert_eq!(
                listener_cond(&d, gw, "https", "Accepted"),
                tf("True", "Accepted"),
                "{gw}"
            );
        }
    }

    #[test]
    fn per_certificate_validation_counts_tls_terminate_listeners() {
        // A TLS listener in Terminate mode shares Pingap's certificate store: a
        // certificate's validation would apply to its stream too.
        let mut term = tls_listener("term", 9443, Some("b.example.com"), "Terminate");
        term["tls"]["certificateRefs"] = json!([{"name": "tls"}]);
        let mut w = l4_world()
            .gw(gateway("ns", "streams", 0, json!([term])))
            .gw(host_mtls_gateway("old", 1, "a.example.com", Value::Null))
            .gw(host_mtls_gateway(
                "young",
                2,
                "b.example.com",
                json!({"default": validation(json!([ca_ref("ca")]))}),
            ));
        w.options.client_auth_per_certificate = true;
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert_eq!(
            listener_cond(&d, "young", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        let message = listener_message(&d, "young", "https", "Accepted");
        assert!(message.contains("term of Gateway ns/streams"), "{message}");
    }

    #[test]
    fn a_server_group_keeps_validation_to_its_gateway() {
        let mut w = grouped_world()
            .gw(mtls_gateway(
                "old",
                0,
                json!({"default": validation(json!([ca_ref("ca")]))}),
            ))
            .gw(mtls_gateway("young", 1, Value::Null));
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        for gw in ["old", "young"] {
            assert_eq!(
                listener_cond(&d, gw, "https", "Accepted"),
                tf("True", "Accepted")
            );
        }
        assert_eq!(
            d.server_client_auth,
            BTreeMap::from([("gw-a-tls".to_string(), ca_auth(cert_pem(), false))])
        );
    }

    #[test]
    fn a_client_ca_set_by_hand_is_not_replaced() {
        let mut w = World::new();
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        w.servers
            .iter_mut()
            .find(|s| s.name == "https")
            .unwrap()
            .client_auth = StoredClientAuth::ByHand;
        let d = w
            .clone_world()
            .gw(mtls_gateway(
                "gw",
                0,
                json!({"default": validation(json!([ca_ref("ca")]))}),
            ))
            .run();
        assert_eq!(
            listener_cond(&d, "gw", "https", "Accepted"),
            tf("False", REASON_CLIENT_VALIDATION_CONFLICT)
        );
        assert!(listener_message(&d, "gw", "https", "Accepted").contains("set by hand"));
        assert!(d.server_client_auth.is_empty());
        // A Gateway without validation uses the server as it is.
        let d = w.gw(mtls_gateway("gw", 0, Value::Null)).run();
        assert_eq!(
            listener_cond(&d, "gw", "https", "Programmed"),
            tf("True", "Programmed")
        );
    }

    #[test]
    fn listener_set_listeners_follow_their_gateway() {
        let parent = with_frontend(
            {
                let mut g = parent_gateway("Same");
                g.spec.listeners.clear();
                g.spec
                    .listeners
                    .push(serde_json::from_value(http_listener("gw", 80, None)).unwrap());
                g
            },
            json!({"default": validation(json!([ca_ref("ca")]))}),
        );
        let mut w = World::new().gw(parent).ls(listener_set(
            "ns",
            "set",
            1,
            json!({"name": "gw"}),
            json!([https_listener("tls", Some("set.example.com"), "tls")]),
        ));
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert_eq!(d.server_client_auth["https"], ca_auth(cert_pem(), false));
    }

    #[test]
    fn generated_https_server_gets_the_client_ca() {
        let mut w = generating_world().gw(gateway(
            "ns",
            "gw",
            0,
            json!([{
                "name": "alt", "port": 8443, "protocol": "HTTPS",
                "tls": {"certificateRefs": [{"name": "tls"}]},
            }]),
        ));
        w.gateways = vec![Arc::new(with_frontend(
            (*w.gateways[0]).clone(),
            json!({"default": validation(json!([ca_ref("ca")]))}),
        ))];
        w.secret("ns", "tls");
        w.ca_map("ns", "ca", cert_pem());
        let d = w.run();
        assert_eq!(
            d.servers["k8s-https-8443"].client_auth,
            Some(ca_auth(cert_pem(), false))
        );
    }

    #[test]
    fn frontend_validation_is_not_claimed() {
        // Pingap applies a client CA only when it restarts, and the setting is per
        // server: the conformance tests of the feature cannot pass on shared servers.
        assert!(!SUPPORTED_FEATURES.contains(&"GatewayFrontendClientCertificateValidation"));
        assert!(
            !SUPPORTED_FEATURES
                .contains(&"GatewayFrontendClientCertificateValidationInsecureFallback")
        );
        assert!(SUPPORTED_FEATURES.windows(2).all(|p| p[0] < p[1]));
    }
}
