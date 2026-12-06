//! The extended HTTPRoute features that need more than a match or a header plugin:
//! `retry`, `timeouts`, the CORS filter and the RequestMirror filter (pure, no I/O).
//!
//! **Retries.** Pingap retries a request when the connection to the backend could not
//! be established, which is what the Gateway API asks for at least ("SHOULD retry when
//! ... the connection could not be established"), and, with `codes`, when the backend
//! answers with one of them (the location's `retry_status_codes`, Pingap 0.17.0). Each
//! retry goes to another backend where there is one. `attempts` becomes the location's
//! `max_retries` (0 disables both, the default is 1, at most 255), shared by both kinds
//! of retry, and a request timeout its `max_retry_window`. Pingap retries on a status
//! only idempotent requests (GET, HEAD, PUT, DELETE, OPTIONS, TRACE) whose body still
//! fits Pingora's retry buffer; others get the backend's response as it is. Pingap
//! retries at once, so a route with `backoff` is not accepted (`UnsupportedValue`), as
//! the Gateway API requires of implementations without backoff.
//!
//! **Timeouts.** `request` and `backendRequest` become the location's connection,
//! read and write timeouts (the shorter of the two when both are set). Pingap's read
//! and write timeouts are per I/O operation, not for the whole exchange: a backend that
//! does not start to answer in time gets a 504, one that keeps sending its body slowly
//! does not. A zero duration ("0s") disables a timeout; Pingap has no "no timeout" for
//! a location, so it gets the longest duration the Gateway API can express.
//!
//! **CORS.** The `cors` plugin with `allow_origins` patterns, so the response carries
//! the request's own `Origin` (or none for an origin that is not allowed; a preflight
//! from one gets a 204 without CORS headers). With `allowCredentials`, a `*` in
//! `allowMethods` or `allowHeaders` must echo the preflight's
//! `Access-Control-Request-Method` / `-Headers`, which the `cors` plugin cannot do: the
//! locations of the rule then come in variants that require those request headers
//! (`match_headers` without a value), each with a `response_headers` plugin that sets
//! the answer header to the request value (`$http_...`), tried before the variant that
//! requires none, which removes the answer header ([`cors_variants`]). A `*` in
//! `exposeHeaders` with `allowCredentials` sends no `Access-Control-Expose-Headers` (only
//! the CORS-safelisted response headers are exposed).
//!
//! **Mirrors.** One `mirror` plugin per RequestMirror filter, sending a copy of every
//! request (bodies up to 1 MiB) to the Service's cluster DNS name and port, where
//! kube-proxy picks one endpoint. A mirror backend that is not valid is reported in
//! `ResolvedRefs` and left out, as the Gateway API asks.

use std::net::IpAddr;
use std::sync::Arc;

use k8s_openapi::apimachinery::pkg::util::intstr::IntOrString;

use super::api::httproutes::{
    HttpRoute, HttpRouteRules, HttpRouteRulesFiltersCors, HttpRouteRulesFiltersRequestMirror,
};
use super::model::{LocationOptions, PluginEntry, RouteKey, TranslateInput};
use super::translate::{
    APP_PROTOCOLS, KIND_HTTP_ROUTE, KIND_SERVICE, granted, plugin, service_port, valid_host,
};
use crate::types::ServiceKey;

/// The longest Gateway API duration ("99999h" four times), for a timeout of zero.
pub const LONGEST_TIMEOUT_MS: u64 = 4 * 99_999 * 3_600_000;

/// Largest request body a mirror copies; a request with a larger one is not mirrored.
pub const MIRROR_MAX_BODY_SIZE: &str = "1MiB";

/// The methods of the Gateway API (`HTTPMethod`), in its order.
const METHODS: [&str; 9] = [
    "GET", "HEAD", "POST", "PUT", "DELETE", "CONNECT", "OPTIONS", "TRACE", "PATCH",
];

/// The methods a mirror copies: every method a proxied request can have.
const MIRROR_METHODS: [&str; 8] = [
    "GET", "HEAD", "POST", "PUT", "DELETE", "OPTIONS", "TRACE", "PATCH",
];

/// A Gateway API duration (GEP-2257: one to four `<1-5 digits><h|m|s|ms>`) in
/// milliseconds.
pub fn parse_duration(value: &str) -> Result<u64, String> {
    let invalid = || format!("duration {value:?} is not a Gateway API duration");
    let mut rest = value;
    let mut total: u64 = 0;
    let mut groups = 0;
    while !rest.is_empty() {
        let digits = rest.bytes().take_while(u8::is_ascii_digit).count();
        if !(1..=5).contains(&digits) {
            return Err(invalid());
        }
        let number: u64 = rest[..digits].parse().map_err(|_| invalid())?;
        rest = &rest[digits..];
        let (unit, len) = if rest.starts_with("ms") {
            (1, 2)
        } else if rest.starts_with('h') {
            (3_600_000, 1)
        } else if rest.starts_with('m') {
            (60_000, 1)
        } else if rest.starts_with('s') {
            (1_000, 1)
        } else {
            return Err(invalid());
        };
        rest = &rest[len..];
        total += number * unit;
        groups += 1;
    }
    if groups == 0 || groups > 4 {
        return Err(invalid());
    }
    Ok(total)
}

/// Why a route is not accepted as a whole: a rule with `retry.backoff`. "Implementations
/// which retry immediately with no backoff ... MUST set the Accepted Condition for the
/// Route to `status: False` with a Reason of `UnsupportedValue` when this field is set."
pub fn route_rejection(route: &HttpRoute) -> Option<String> {
    let rules: Vec<usize> = route
        .spec
        .rules
        .iter()
        .flatten()
        .enumerate()
        .filter(|(_, r)| r.retry.as_ref().is_some_and(|r| r.backoff.is_some()))
        .map(|(i, _)| i)
        .collect();
    if rules.is_empty() {
        return None;
    }
    let list: Vec<String> = rules.iter().map(|i| format!("rule {i}")).collect();
    Some(format!(
        "retry.backoff is not supported (Pingap retries at once): {}",
        list.join(", ")
    ))
}

/// The Pingap location settings of the `retry` and `timeouts` of a rule.
pub fn location_options(rule: &HttpRouteRules) -> Result<LocationOptions, String> {
    let mut out = LocationOptions::default();
    let timeouts = rule.timeouts.as_ref();
    let request = timeouts
        .and_then(|t| t.request.as_deref())
        .map(parse_duration)
        .transpose()?;
    let backend = timeouts
        .and_then(|t| t.backend_request.as_deref())
        .map(parse_duration)
        .transpose()?;
    // The tighter of the two that are set; zero disables one.
    let set: Vec<u64> = [request, backend].into_iter().flatten().collect();
    if !set.is_empty() {
        let timeout = set
            .iter()
            .copied()
            .filter(|t| *t > 0)
            .min()
            .unwrap_or(LONGEST_TIMEOUT_MS);
        out.connection_timeout = Some(timeout);
        out.read_timeout = Some(timeout);
        out.write_timeout = Some(timeout);
    }
    if let Some(retry) = rule.retry.as_ref() {
        let mut codes: Vec<u16> = Vec::new();
        for &code in retry.codes.iter().flatten() {
            // The CRD allows 400-599 only, as does Pingap.
            let code = u16::try_from(code)
                .ok()
                .filter(|c| (400..=599).contains(c))
                .ok_or_else(|| format!("retry.codes {code} is not in 400-599"))?;
            codes.push(code);
        }
        codes.sort_unstable();
        codes.dedup();
        let attempts = retry.attempts.unwrap_or(1).clamp(0, i64::from(u8::MAX));
        // Zero disables retries: no `retry_status_codes` either, which would make
        // Pingap retry once.
        if attempts > 0 {
            out.max_retries = u8::try_from(attempts).ok();
            out.max_retry_window = request.filter(|r| *r > 0);
            out.retry_status_codes = codes;
        }
    }
    Ok(out)
}

/// What a CORS filter becomes: the `cors` plugin and, when the preflight answer has to
/// echo a request header, the location variants that do it.
#[derive(Clone, Debug, PartialEq)]
pub struct Cors {
    pub plugin: (String, PluginEntry),
    /// Empty when nothing is echoed. Otherwise one location per match and variant, in
    /// this order (most required headers first); the last variant requires none.
    pub variants: Vec<CorsVariant>,
}

/// A location variant of a rule with a CORS filter: the request headers it requires
/// (present, any value) and its `response_headers` plugin, which runs after the `cors`
/// plugin, on its preflight answer as well (`always`).
#[derive(Clone, Debug, PartialEq)]
pub struct CorsVariant {
    pub present: Vec<String>,
    pub plugin: (String, PluginEntry),
}

/// A preflight request header and the answer header that echoes it.
type Echo = (&'static str, &'static str);
const ECHO_METHOD: Echo = (
    "access-control-request-method",
    "access-control-allow-methods",
);
const ECHO_HEADERS: Echo = (
    "access-control-request-headers",
    "access-control-allow-headers",
);

/// The location variants that echo `echo`: one for every subset of the request headers,
/// larger subsets first. A variant requires its request headers, sets their answer
/// headers to the request values (`$http_<name>`) and removes the answer headers of the
/// others, which a request without them must not get.
fn cors_variants(echo: &[Echo]) -> Vec<CorsVariant> {
    let full: u32 = (1 << echo.len()) - 1;
    let mut masks: Vec<u32> = (0..=full).collect();
    masks.sort_by_key(|m| (std::cmp::Reverse(m.count_ones()), std::cmp::Reverse(*m)));
    masks
        .into_iter()
        .map(|mask| {
            let mut present = Vec::new();
            let mut set = Vec::new();
            let mut remove = Vec::new();
            for (i, (request, answer)) in echo.iter().enumerate() {
                if mask & (1 << i) != 0 {
                    present.push((*request).to_string());
                    let var = request.replace('-', "_");
                    set.push(toml::Value::String(format!("{answer}:$http_{var}")));
                } else {
                    remove.push(toml::Value::String((*answer).to_string()));
                }
            }
            let mut fields = toml::Table::new();
            fields.insert("always".into(), toml::Value::Boolean(true));
            if !remove.is_empty() {
                fields.insert("remove_headers".into(), toml::Value::Array(remove));
            }
            if !set.is_empty() {
                fields.insert("set_headers".into(), toml::Value::Array(set));
            }
            CorsVariant {
                present,
                plugin: plugin("response_headers", fields),
            }
        })
        .collect()
}

/// The `cors` plugin of a CORS filter and its location variants; `None` when no origin
/// is allowed (nothing to add to any response).
pub fn cors_plugin(cors: &HttpRouteRulesFiltersCors) -> Result<Option<Cors>, String> {
    let credentials = cors.allow_credentials.unwrap_or(false);
    let origins = cors.allow_origins.as_deref().unwrap_or_default();
    if origins.is_empty() {
        return Ok(None);
    }
    let mut patterns: Vec<String> = Vec::new();
    if origins.iter().any(|o| o == "*") {
        patterns.push("~.+".into());
    } else {
        for origin in origins {
            let pattern = origin_pattern(origin)?;
            if !patterns.contains(&pattern) {
                patterns.push(pattern);
            }
        }
    }

    let mut methods: Vec<&str> = Vec::new();
    for method in cors.allow_methods.iter().flatten() {
        let method = method.as_str();
        if method != "*" && !METHODS.contains(&method) {
            return Err(format!("CORS method {method:?} is not supported"));
        }
        if !methods.contains(&method) {
            methods.push(method);
        }
    }
    let mut echo: Vec<Echo> = Vec::new();
    let allow_methods = if methods.contains(&"*") {
        // With credentials a browser takes `*` for a method named "*": the requested
        // method is echoed (the variants replace or remove this list).
        if credentials {
            echo.push(ECHO_METHOD);
            METHODS.join(", ")
        } else {
            "*".to_string()
        }
    } else if methods.is_empty() {
        // Pingap always sends the header: the CORS-safelisted methods, which are allowed
        // without it.
        "GET, HEAD, POST".to_string()
    } else {
        methods.join(", ")
    };

    // A header list, and whether it is the wildcard.
    let header_list = |names: Option<&Vec<String>>| -> Result<(String, bool), String> {
        let mut out: Vec<String> = Vec::new();
        for name in names.into_iter().flatten() {
            if name != "*" {
                super::translate::check_token(name, "CORS header name")?;
            }
            if !out.iter().any(|n| n.eq_ignore_ascii_case(name)) {
                out.push(name.clone());
            }
        }
        if out.iter().any(|n| n == "*") {
            return Ok(("*".into(), true));
        }
        Ok((out.join(", "), false))
    };
    let (mut allow_headers, any_header) = header_list(cors.allow_headers.as_ref())?;
    if any_header && credentials {
        // Echoed by the variants.
        echo.push(ECHO_HEADERS);
        allow_headers.clear();
    }
    let (mut expose_headers, expose_any) = header_list(cors.expose_headers.as_ref())?;
    if expose_any && credentials {
        // `*` must not be sent with credentials, and the names of the response headers
        // are not known in advance: only the CORS-safelisted ones are exposed.
        expose_headers.clear();
    }
    let max_age = cors.max_age.unwrap_or(5);
    if max_age < 1 {
        return Err(format!("CORS maxAge {max_age} is not supported"));
    }

    let mut fields = toml::Table::new();
    if credentials {
        fields.insert("allow_credentials".into(), toml::Value::Boolean(true));
    }
    if !allow_headers.is_empty() {
        fields.insert("allow_headers".into(), toml::Value::String(allow_headers));
    }
    fields.insert("allow_methods".into(), toml::Value::String(allow_methods));
    fields.insert(
        "allow_origins".into(),
        toml::Value::Array(patterns.into_iter().map(toml::Value::String).collect()),
    );
    if !expose_headers.is_empty() {
        fields.insert("expose_headers".into(), toml::Value::String(expose_headers));
    }
    fields.insert("max_age".into(), toml::Value::String(format!("{max_age}s")));
    let variants = if echo.is_empty() {
        Vec::new()
    } else {
        cors_variants(&echo)
    };
    Ok(Some(Cors {
        plugin: plugin("cors", fields),
        variants,
    }))
}

/// A Gateway API CORS origin (`<scheme>://<host>[:<port>]`, the host possibly `*` or
/// starting with `*.`) as a Pingap `allow_origins` pattern: `~` and a regular
/// expression Pingap matches against the whole `Origin`, ignoring case. `*` takes any
/// number of labels; a missing port and the default port of the scheme are the same.
fn origin_pattern(origin: &str) -> Result<String, String> {
    let invalid = || format!("CORS origin {origin:?} is not supported");
    let (scheme, rest) = origin.split_once("://").ok_or_else(invalid)?;
    let scheme = scheme.to_ascii_lowercase();
    let default_port = match scheme.as_str() {
        "http" => 80,
        "https" => 443,
        _ => return Err(invalid()),
    };
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port)) => {
            let port: u16 = port.parse().ok().filter(|p| *p != 0).ok_or_else(invalid)?;
            (host, port)
        }
        None => (rest, default_port),
    };
    let host = host.to_ascii_lowercase();
    let label = "[0-9a-z-]+";
    let labels = format!("{label}(\\.{label})*");
    let host_pattern = if host == "*" {
        labels
    } else {
        let (prefix, exact) = match host.strip_prefix("*.") {
            Some(rest) => (format!("{labels}\\."), rest),
            None => (String::new(), host.as_str()),
        };
        let valid = exact
            .split('.')
            .all(|l| !l.is_empty() && l.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'));
        if !valid {
            return Err(invalid());
        }
        format!("{prefix}{}", regex::escape(exact))
    };
    let port_pattern = if port == default_port {
        format!("(:{port})?")
    } else {
        format!(":{port}")
    };
    Ok(format!("~(?i){scheme}://{host_pattern}{port_pattern}"))
}

/// The share of the requests a RequestMirror filter copies, in percent: `percent`, or
/// `fraction` rounded (never 0 or 100 when it is neither), 100 by default.
pub fn mirror_percent(mirror: &HttpRouteRulesFiltersRequestMirror) -> Result<u8, String> {
    if let Some(fraction) = &mirror.fraction {
        let numerator = i64::from(fraction.numerator);
        let denominator = i64::from(fraction.denominator.unwrap_or(100));
        if denominator <= 0 || numerator < 0 || numerator > denominator {
            return Err(format!(
                "mirror fraction {numerator}/{denominator} is not valid"
            ));
        }
        if numerator == 0 || numerator == denominator {
            return Ok(if numerator == 0 { 0 } else { 100 });
        }
        let rounded = (numerator * 100 + denominator / 2) / denominator;
        return Ok(u8::try_from(rounded.clamp(1, 99)).unwrap_or(99));
    }
    match mirror.percent {
        None => Ok(100),
        Some(p) => u8::try_from(p)
            .ok()
            .filter(|p| *p <= 100)
            .ok_or_else(|| format!("mirror percent {p} is not valid")),
    }
}

/// Where the copies of a RequestMirror filter go (`http://host:port`), or the problem
/// for `ResolvedRefs`. A Service is reached by its cluster DNS name and port (a
/// headless one on its numeric target port), an `ExternalName` Service (when enabled)
/// by its external name.
pub fn mirror_target(
    input: &TranslateInput<'_>,
    route: &RouteKey,
    mirror: &HttpRouteRulesFiltersRequestMirror,
) -> Result<String, (&'static str, String)> {
    let b = &mirror.backend_ref;
    let group = b.group.as_deref().unwrap_or("");
    let kind = b.kind.as_deref().unwrap_or(KIND_SERVICE);
    if !group.is_empty() || kind != KIND_SERVICE {
        let shown = if group.is_empty() {
            kind.to_string()
        } else {
            format!("{group}/{kind}")
        };
        return Err((
            "InvalidKind",
            format!("mirror backend {} has the unsupported kind {shown}", b.name),
        ));
    }
    let namespace = b
        .namespace
        .clone()
        .unwrap_or_else(|| route.namespace.clone());
    let key = ServiceKey {
        namespace: namespace.clone(),
        name: b.name.clone(),
    };
    if namespace != route.namespace
        && !granted(
            input.grants,
            &route.namespace,
            KIND_HTTP_ROUTE,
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
            format!("mirror backend Service {key} has no port"),
        ));
    };
    let Some(service) = input.services.get(&key).map(Arc::as_ref) else {
        return Err(("BackendNotFound", format!("Service {key} does not exist")));
    };
    let spec = service.spec.as_ref();
    if spec.and_then(|s| s.type_.as_deref()) == Some("ExternalName") {
        if !input.options.external_name {
            return Err((
                "InvalidKind",
                format!("Service {key} is of type ExternalName, which is not enabled"),
            ));
        }
        let host = spec
            .and_then(|s| s.external_name.as_deref())
            .map(|h| h.trim().trim_end_matches('.').to_ascii_lowercase())
            .unwrap_or_default();
        let port = u16::try_from(port).ok().filter(|p| *p != 0);
        let authority = match (host.parse::<IpAddr>(), port) {
            (_, None) => None,
            (Ok(IpAddr::V6(ip)), Some(port)) => Some(format!("[{ip}]:{port}")),
            (Ok(IpAddr::V4(ip)), Some(port)) => Some(format!("{ip}:{port}")),
            (Err(_), Some(port)) => valid_host(&host)
                .ok()
                .filter(|_| !host.starts_with("*."))
                .map(|_| format!("{host}:{port}")),
        };
        return authority.map(|a| format!("http://{a}")).ok_or_else(|| {
            (
                "BackendNotFound",
                format!("ExternalName Service {key} has no usable externalName and port"),
            )
        });
    }
    let Some(service_port) = service_port(service, port) else {
        return Err((
            "BackendNotFound",
            format!("Service {key} has no port {port}"),
        ));
    };
    if let Some(protocol) = service_port.app_protocol.as_deref()
        && !APP_PROTOCOLS.contains(&protocol.to_ascii_lowercase().as_str())
    {
        return Err((
            "UnsupportedProtocol",
            format!("appProtocol {protocol} of Service {key} port {port} is not supported"),
        ));
    }
    // A headless Service's name resolves to the pods, which listen on the target port.
    let headless = spec.and_then(|s| s.cluster_ip.as_deref()) == Some("None");
    let port = if headless {
        match &service_port.target_port {
            None => port,
            Some(IntOrString::Int(p)) => *p,
            Some(IntOrString::String(name)) => {
                return Err((
                    "BackendNotFound",
                    format!(
                        "headless Service {key} port {port} has the named target port {name}, \
                         which a mirror cannot reach"
                    ),
                ));
            }
        }
    } else {
        port
    };
    Ok(format!(
        "http://{}.{}.svc.{}:{port}",
        key.name, key.namespace, input.options.cluster_domain
    ))
}

/// The `mirror` plugin that copies `percent` percent of the requests to `target`.
pub fn mirror_plugin(target: &str, percent: u8) -> (String, PluginEntry) {
    let mut fields = toml::Table::new();
    fields.insert(
        "max_body_size".into(),
        toml::Value::String(MIRROR_MAX_BODY_SIZE.into()),
    );
    fields.insert(
        "methods".into(),
        toml::Value::Array(
            MIRROR_METHODS
                .iter()
                .map(|m| toml::Value::String(m.to_string()))
                .collect(),
        ),
    );
    if percent < 100 {
        fields.insert(
            "percentage".into(),
            toml::Value::Integer(i64::from(percent)),
        );
    }
    fields.insert("target".into(), toml::Value::String(target.to_string()));
    plugin("mirror", fields)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn rule(value: serde_json::Value) -> HttpRouteRules {
        serde_json::from_value(value).unwrap()
    }

    fn cors(value: serde_json::Value) -> HttpRouteRulesFiltersCors {
        serde_json::from_value(value).unwrap()
    }

    fn mirror(value: serde_json::Value) -> HttpRouteRulesFiltersRequestMirror {
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn durations() {
        for (text, ms) in [
            ("0s", 0),
            ("500ms", 500),
            ("1s", 1000),
            ("1h30m", 5_400_000),
            ("2m1s5ms", 121_005),
            ("99999h", 99_999 * 3_600_000),
            ("1h1m1s1ms", 3_661_001),
        ] {
            assert_eq!(parse_duration(text), Ok(ms), "{text}");
        }
        for text in [
            "",
            "1",
            "s",
            "1.5s",
            "-1s",
            "100000s",
            "1d",
            "1h1m1s1ms1h",
            " 1s",
            "1S",
        ] {
            assert!(parse_duration(text).is_err(), "{text}");
        }
        assert_eq!(
            parse_duration("99999h99999h99999h99999h"),
            Ok(LONGEST_TIMEOUT_MS)
        );
    }

    #[test]
    fn timeouts_become_location_timeouts() {
        let options = |timeouts: serde_json::Value| {
            location_options(&rule(json!({"timeouts": timeouts}))).unwrap()
        };
        let all = |ms: u64| LocationOptions {
            connection_timeout: Some(ms),
            read_timeout: Some(ms),
            write_timeout: Some(ms),
            ..Default::default()
        };
        assert_eq!(options(json!({})), LocationOptions::default());
        assert_eq!(options(json!({"request": "500ms"})), all(500));
        assert_eq!(options(json!({"backendRequest": "2s"})), all(2000));
        assert_eq!(
            options(json!({"request": "10s", "backendRequest": "2s"})),
            all(2000)
        );
        // Zero disables one of them: the other counts, or the longest of all.
        assert_eq!(
            options(json!({"request": "10s", "backendRequest": "0s"})),
            all(10_000)
        );
        assert_eq!(
            options(json!({"request": "0s", "backendRequest": "1s"})),
            all(1000)
        );
        assert_eq!(options(json!({"request": "0s"})), all(LONGEST_TIMEOUT_MS));
        assert_eq!(
            options(json!({"backendRequest": "0ms"})),
            all(LONGEST_TIMEOUT_MS)
        );
        assert!(location_options(&rule(json!({"timeouts": {"request": "1x"}}))).is_err());
    }

    #[test]
    fn retries_become_max_retries() {
        let options = |value: serde_json::Value| location_options(&rule(value));
        let o = options(json!({"retry": {}})).unwrap();
        assert_eq!((o.max_retries, o.max_retry_window), (Some(1), None));
        let o = options(json!({"retry": {"attempts": 3}, "timeouts": {"request": "5s"}})).unwrap();
        assert_eq!((o.max_retries, o.max_retry_window), (Some(3), Some(5000)));
        let o = options(json!({"retry": {"attempts": 3}, "timeouts": {"request": "0s"}})).unwrap();
        assert_eq!((o.max_retries, o.max_retry_window), (Some(3), None));
        let o = options(json!({"retry": {"attempts": 1000}})).unwrap();
        assert_eq!(o.max_retries, Some(255));
        let o = options(json!({"retry": {"attempts": 0}, "timeouts": {"request": "5s"}})).unwrap();
        assert_eq!((o.max_retries, o.max_retry_window), (None, None));
        let o = options(json!({"retry": {"attempts": 2, "codes": []}})).unwrap();
        assert_eq!(o.max_retries, Some(2));
        assert!(o.retry_status_codes.is_empty());
    }

    #[test]
    fn retry_codes_become_retry_status_codes() {
        let options = |value: serde_json::Value| location_options(&rule(value));
        let o = options(json!({"retry": {"codes": [504, 500, 503, 429, 500]}})).unwrap();
        assert_eq!(o.max_retries, Some(1));
        assert_eq!(o.retry_status_codes, vec![429, 500, 503, 504]);
        let o = options(json!({"retry": {"attempts": 3, "codes": [400, 599]}})).unwrap();
        assert_eq!(
            (o.max_retries, o.retry_status_codes),
            (Some(3), vec![400, 599])
        );
        // Zero attempts: no retry at all, so no codes (Pingap would retry once).
        let o = options(json!({"retry": {"attempts": 0, "codes": [503]}})).unwrap();
        assert_eq!(o, LocationOptions::default());
        for bad in [399, 600, 0, -1, 70_000] {
            let e = options(json!({"retry": {"codes": [503, bad]}})).unwrap_err();
            assert!(e.contains("retry.codes"), "{bad}: {e}");
        }
    }

    #[test]
    fn backoff_rejects_the_route() {
        let route = |rules: serde_json::Value| -> HttpRoute {
            serde_json::from_value(json!({
                "apiVersion": "gateway.networking.k8s.io/v1",
                "kind": "HTTPRoute",
                "metadata": {"namespace": "ns", "name": "r"},
                "spec": {"rules": rules},
            }))
            .unwrap()
        };
        assert_eq!(
            route_rejection(&route(json!([{"retry": {"attempts": 2}}]))),
            None
        );
        let message = route_rejection(&route(json!([
            {"retry": {"attempts": 2}},
            {"retry": {"attempts": 2, "backoff": "100ms"}},
        ])))
        .unwrap();
        assert!(
            message.contains("retry.backoff") && message.ends_with("rule 1"),
            "{message}"
        );
    }

    fn origins(fields: &toml::Table) -> Vec<String> {
        fields["allow_origins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap().to_string())
            .collect()
    }

    /// Whether Pingap would let `origin` in with `pattern` (it anchors the pattern).
    fn lets_in(pattern: &str, origin: &str) -> bool {
        let pattern = pattern.strip_prefix('~').unwrap();
        regex::Regex::new(&format!("^(?:{pattern})$"))
            .unwrap()
            .is_match(origin)
    }

    #[test]
    fn cors_origins() {
        let Cors { plugin: (_, p), .. } = cors_plugin(&cors(json!({
            "allowOrigins": ["https://www.foo.com", "https://*.bar.com", "http://a.test:8080"]
        })))
        .unwrap()
        .unwrap();
        assert_eq!(p.category, "cors");
        let o = origins(&p.fields);
        assert_eq!(o.len(), 3);
        assert!(lets_in(&o[0], "https://www.foo.com"));
        assert!(lets_in(&o[0], "https://WWW.foo.com:443"));
        assert!(!lets_in(&o[0], "http://www.foo.com"));
        assert!(!lets_in(&o[0], "https://www.foo.com:8443"));
        assert!(!lets_in(&o[0], "https://wwwxfoo.com"));
        assert!(!lets_in(&o[0], "https://www.foo.com.evil.net"));
        assert!(lets_in(&o[1], "https://www.bar.com"));
        assert!(lets_in(&o[1], "https://xpto.www.bar.com"));
        assert!(!lets_in(&o[1], "https://bar.com"));
        assert!(!lets_in(&o[1], "https://foobar.com"));
        assert!(!lets_in(&o[1], "https://evil.com/.bar.com"));
        assert!(lets_in(&o[2], "http://a.test:8080"));
        assert!(!lets_in(&o[2], "http://a.test"));

        let Cors { plugin: (_, p), .. } =
            cors_plugin(&cors(json!({"allowOrigins": ["https://*"]})))
                .unwrap()
                .unwrap();
        let o = origins(&p.fields);
        assert!(lets_in(&o[0], "https://any.example"));
        assert!(!lets_in(&o[0], "http://any.example"));

        let Cors { plugin: (_, p), .. } = cors_plugin(&cors(json!({"allowOrigins": ["*"]})))
            .unwrap()
            .unwrap();
        let o = origins(&p.fields);
        assert_eq!(o, vec!["~.+"]);
        assert!(lets_in(&o[0], "https://foobar.com:12345"));

        assert_eq!(cors_plugin(&cors(json!({}))).unwrap(), None);
        for bad in [
            "ftp://a.test",
            "https://a.test:0",
            "https://a.test:x",
            "https://a..b",
            "a.test",
        ] {
            assert!(
                cors_plugin(&cors(json!({"allowOrigins": [bad]}))).is_err(),
                "{bad}"
            );
        }
    }

    #[test]
    fn cors_fields() {
        let Cors { plugin: (_, p), .. } = cors_plugin(&cors(json!({
            "allowOrigins": ["https://www.foo.com"],
            "allowMethods": ["GET", "OPTIONS"],
            "allowHeaders": ["x-header-1", "x-header-2"],
            "exposeHeaders": ["x-header-3", "x-header-4"],
            "allowCredentials": true,
            "maxAge": 3600,
        })))
        .unwrap()
        .unwrap();
        let f = &p.fields;
        assert_eq!(f["allow_methods"].as_str(), Some("GET, OPTIONS"));
        assert_eq!(f["allow_headers"].as_str(), Some("x-header-1, x-header-2"));
        assert_eq!(f["expose_headers"].as_str(), Some("x-header-3, x-header-4"));
        assert_eq!(f["allow_credentials"].as_bool(), Some(true));
        assert_eq!(f["max_age"].as_str(), Some("3600s"));

        // Defaults: safelisted methods, 5 seconds, no credentials, no header lists.
        let Cors { plugin: (_, p), .. } = cors_plugin(&cors(json!({"allowOrigins": ["*"]})))
            .unwrap()
            .unwrap();
        let f = &p.fields;
        assert_eq!(f["allow_methods"].as_str(), Some("GET, HEAD, POST"));
        assert_eq!(f["max_age"].as_str(), Some("5s"));
        assert!(!f.contains_key("allow_credentials"));
        assert!(!f.contains_key("allow_headers"));
        assert!(!f.contains_key("expose_headers"));

        // Wildcards without credentials stay wildcards.
        let Cors { plugin: (_, p), .. } = cors_plugin(&cors(json!({
            "allowOrigins": ["*"], "allowMethods": ["*"], "allowHeaders": ["*"], "exposeHeaders": ["*"],
        })))
        .unwrap()
        .unwrap();
        let f = &p.fields;
        assert_eq!(f["allow_methods"].as_str(), Some("*"));
        assert_eq!(f["allow_headers"].as_str(), Some("*"));
        assert_eq!(f["expose_headers"].as_str(), Some("*"));

        // No wildcard, or no credentials: no variants.
        for value in [
            json!({"allowOrigins": ["*"], "allowMethods": ["GET"], "allowHeaders": ["x-a"],
                   "allowCredentials": true}),
            json!({"allowOrigins": ["*"], "allowMethods": ["*"], "allowHeaders": ["*"]}),
        ] {
            assert!(
                cors_plugin(&cors(value.clone()))
                    .unwrap()
                    .unwrap()
                    .variants
                    .is_empty(),
                "{value}"
            );
        }
        assert!(cors_plugin(&cors(json!({"allowOrigins": ["*"], "maxAge": 0}))).is_err());
    }

    /// The `response_headers` plugin of a variant: (always, set_headers, remove_headers).
    fn variant_plugin(v: &CorsVariant) -> (bool, Vec<String>, Vec<String>) {
        let f = &v.plugin.1.fields;
        let list = |key: &str| -> Vec<String> {
            f.get(key)
                .and_then(toml::Value::as_array)
                .map(|a| a.iter().map(|v| v.as_str().unwrap().to_string()).collect())
                .unwrap_or_default()
        };
        assert_eq!(v.plugin.1.category, "response_headers");
        (
            f["always"].as_bool().unwrap(),
            list("set_headers"),
            list("remove_headers"),
        )
    }

    #[test]
    fn cors_wildcards_with_credentials_echo_the_request() {
        // Methods and headers: four variants, both, method, headers, none.
        let c = cors_plugin(&cors(json!({
            "allowOrigins": ["*"], "allowMethods": ["*"], "allowHeaders": ["*"],
            "exposeHeaders": ["*"], "allowCredentials": true,
        })))
        .unwrap()
        .unwrap();
        let f = &c.plugin.1.fields;
        assert_eq!(f["allow_origins"].as_array().unwrap().len(), 1);
        assert_eq!(f["allow_credentials"].as_bool(), Some(true));
        // Replaced or removed by every variant.
        assert_eq!(
            f["allow_methods"].as_str(),
            Some("GET, HEAD, POST, PUT, DELETE, CONNECT, OPTIONS, TRACE, PATCH")
        );
        assert!(!f.contains_key("allow_headers"));
        // `*` cannot be sent with credentials.
        assert!(!f.contains_key("expose_headers"));
        assert_eq!(f["max_age"].as_str(), Some("5s"));

        let method = "access-control-request-method";
        let headers = "access-control-request-headers";
        let allow_methods = "access-control-allow-methods";
        let allow_headers = "access-control-allow-headers";
        let echo_methods = format!("{allow_methods}:$http_access_control_request_method");
        let echo_headers = format!("{allow_headers}:$http_access_control_request_headers");
        let present: Vec<Vec<&str>> = c
            .variants
            .iter()
            .map(|v| v.present.iter().map(String::as_str).collect())
            .collect();
        assert_eq!(
            present,
            vec![vec![method, headers], vec![headers], vec![method], vec![]]
        );
        let plugins: Vec<_> = c.variants.iter().map(variant_plugin).collect();
        assert_eq!(
            plugins[0],
            (
                true,
                vec![echo_methods.clone(), echo_headers.clone()],
                vec![]
            )
        );
        assert_eq!(
            plugins[1],
            (true, vec![echo_headers], vec![allow_methods.to_string()])
        );
        assert_eq!(
            plugins[2],
            (true, vec![echo_methods], vec![allow_headers.to_string()])
        );
        assert_eq!(
            plugins[3],
            (
                true,
                vec![],
                vec![allow_methods.to_string(), allow_headers.to_string()]
            )
        );
        // Plugins are named after their content: four different ones.
        let names: std::collections::BTreeSet<_> =
            c.variants.iter().map(|v| v.plugin.0.clone()).collect();
        assert_eq!(names.len(), 4);

        // Headers only: the method list stays, two variants.
        let c = cors_plugin(&cors(json!({
            "allowOrigins": ["https://a.test"], "allowMethods": ["GET", "PUT"],
            "allowHeaders": ["*"], "allowCredentials": true, "maxAge": 60,
        })))
        .unwrap()
        .unwrap();
        assert_eq!(
            c.plugin.1.fields["allow_methods"].as_str(),
            Some("GET, PUT")
        );
        assert_eq!(c.plugin.1.fields["max_age"].as_str(), Some("60s"));
        assert_eq!(c.variants.len(), 2);
        assert_eq!(c.variants[0].present, vec![headers]);
        assert!(c.variants[1].present.is_empty());
        assert_eq!(
            variant_plugin(&c.variants[1]).2,
            vec![allow_headers.to_string()]
        );

        // Methods only.
        let c = cors_plugin(&cors(json!({
            "allowOrigins": ["*"], "allowMethods": ["*"], "allowCredentials": true,
        })))
        .unwrap()
        .unwrap();
        assert_eq!(c.variants.len(), 2);
        assert_eq!(c.variants[0].present, vec![method]);
        assert_eq!(
            variant_plugin(&c.variants[1]).2,
            vec![allow_methods.to_string()]
        );

        // exposeHeaders `*` alone with credentials: no header, no variants.
        let c = cors_plugin(&cors(json!({
            "allowOrigins": ["*"], "exposeHeaders": ["*"], "allowCredentials": true,
        })))
        .unwrap()
        .unwrap();
        assert!(!c.plugin.1.fields.contains_key("expose_headers"));
        assert!(c.variants.is_empty());
    }

    #[test]
    fn cors_invalid_values() {
        assert!(
            cors_plugin(&cors(
                json!({"allowOrigins": ["*"], "allowMethods": ["BREW"]})
            ))
            .is_err()
        );
        assert!(
            cors_plugin(&cors(
                json!({"allowOrigins": ["*"], "allowHeaders": ["a b"]})
            ))
            .is_err()
        );
        assert!(cors_plugin(&cors(json!({"allowOrigins": ["*"], "maxAge": 0}))).is_err());
    }

    #[test]
    fn mirror_percentages() {
        let percent = |v: serde_json::Value| {
            let mut m = json!({"backendRef": {"name": "v2", "port": 80}});
            for (k, v) in v.as_object().unwrap() {
                m[k] = v.clone();
            }
            mirror_percent(&mirror(m))
        };
        assert_eq!(percent(json!({})), Ok(100));
        assert_eq!(percent(json!({"percent": 20})), Ok(20));
        assert_eq!(percent(json!({"percent": 0})), Ok(0));
        assert_eq!(
            percent(json!({"fraction": {"numerator": 25, "denominator": 50}})),
            Ok(50)
        );
        assert_eq!(
            percent(json!({"fraction": {"numerator": 1, "denominator": 3}})),
            Ok(33)
        );
        assert_eq!(
            percent(json!({"fraction": {"numerator": 2, "denominator": 3}})),
            Ok(67)
        );
        assert_eq!(
            percent(json!({"fraction": {"numerator": 1, "denominator": 1000}})),
            Ok(1)
        );
        assert_eq!(
            percent(json!({"fraction": {"numerator": 999, "denominator": 1000}})),
            Ok(99)
        );
        assert_eq!(
            percent(json!({"fraction": {"numerator": 7, "denominator": 7}})),
            Ok(100)
        );
        assert_eq!(percent(json!({"fraction": {"numerator": 30}})), Ok(30));
        assert!(percent(json!({"percent": 101})).is_err());
        assert!(percent(json!({"fraction": {"numerator": 2, "denominator": 1}})).is_err());
        assert!(percent(json!({"fraction": {"numerator": 1, "denominator": 0}})).is_err());
    }

    #[test]
    fn mirror_plugin_fields() {
        let (name, p) = mirror_plugin("http://v2.ns.svc.cluster.local:80", 35);
        assert!(name.starts_with("k8s-mirror-"), "{name}");
        assert_eq!(p.category, "mirror");
        assert_eq!(
            p.fields["target"].as_str(),
            Some("http://v2.ns.svc.cluster.local:80")
        );
        assert_eq!(p.fields["percentage"].as_integer(), Some(35));
        assert_eq!(p.fields["max_body_size"].as_str(), Some("1MiB"));
        assert_eq!(p.fields["methods"].as_array().unwrap().len(), 8);
        let (other, p) = mirror_plugin("http://v2.ns.svc.cluster.local:80", 100);
        assert!(!p.fields.contains_key("percentage"));
        assert_ne!(name, other);
    }
}
