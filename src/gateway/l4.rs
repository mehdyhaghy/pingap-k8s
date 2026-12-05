//! TLSRoutes and TCPRoutes in the terms of the HTTPRoute translation (pure, no I/O).
//!
//! Both kinds have the parentRefs of an HTTPRoute, a TLSRoute has its hostnames too, and
//! their single rule has backendRefs of the same shape without filters. A route is
//! converted to an HTTPRoute with those, so it attaches to listeners (sectionName,
//! port, allowedRoutes, hostnames) and has its backends checked (kind, ReferenceGrant,
//! Service port) like any other route. What the translation makes of it is a Pingap
//! stream target instead of a location; see [`super::translate`].

use super::api::httproutes::{HttpRoute, HttpRouteRules, HttpRouteSpec, HttpRouteStatus};
use super::api::tcproutes::{TcpRoute, TcpRouteStatus};
use super::api::tlsroutes::{TlsRoute, TlsRouteStatus};
use super::grpc::recast;

/// A TLSRoute as an HTTPRoute: same metadata, parentRefs, hostnames and backendRefs.
pub fn tls_to_http_route(route: &TlsRoute) -> HttpRoute {
    let rules = route
        .spec
        .rules
        .iter()
        .map(|rule| HttpRouteRules {
            backend_refs: recast(&rule.backend_refs).ok(),
            name: rule.name.clone(),
            ..Default::default()
        })
        .collect();
    let spec = HttpRouteSpec {
        hostnames: Some(route.spec.hostnames.clone()),
        parent_refs: recast(&route.spec.parent_refs).unwrap_or_default(),
        rules: Some(rules),
    };
    let mut http = HttpRoute::new(&route.metadata.name.clone().unwrap_or_default(), spec);
    http.metadata = route.metadata.clone();
    http
}

/// A TCPRoute as an HTTPRoute: same metadata, parentRefs and backendRefs, no hostname.
pub fn tcp_to_http_route(route: &TcpRoute) -> HttpRoute {
    let rules = route
        .spec
        .rules
        .iter()
        .map(|rule| HttpRouteRules {
            backend_refs: recast(&rule.backend_refs).ok(),
            name: rule.name.clone(),
            ..Default::default()
        })
        .collect();
    let spec = HttpRouteSpec {
        hostnames: None,
        parent_refs: recast(&route.spec.parent_refs).unwrap_or_default(),
        rules: Some(rules),
    };
    let mut http = HttpRoute::new(&route.metadata.name.clone().unwrap_or_default(), spec);
    http.metadata = route.metadata.clone();
    http
}

/// A route status in the TLSRoute type (every route kind shares `RouteStatus`).
pub fn tls_status(status: &HttpRouteStatus) -> TlsRouteStatus {
    recast(status).unwrap_or_default()
}

/// A stored TLSRoute status in the HTTPRoute type, for the status merge.
pub fn tls_http_status(status: &TlsRouteStatus) -> HttpRouteStatus {
    recast(status).unwrap_or_default()
}

/// A route status in the TCPRoute type.
pub fn tcp_status(status: &HttpRouteStatus) -> TcpRouteStatus {
    recast(status).unwrap_or_default()
}

/// A stored TCPRoute status in the HTTPRoute type, for the status merge.
pub fn tcp_http_status(status: &TcpRouteStatus) -> HttpRouteStatus {
    recast(status).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn tls_route_converts_parents_hostnames_and_backends() {
        let route: TlsRoute = serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "TLSRoute",
            "metadata": {"namespace": "ns", "name": "t", "generation": 4},
            "spec": {
                "parentRefs": [{"name": "gw", "sectionName": "tls", "port": 443}],
                "hostnames": ["a.example.com", "*.b.example.com"],
                "rules": [{"backendRefs": [
                    {"name": "web", "port": 8443, "weight": 3},
                    {"name": "api", "namespace": "other", "port": 9443},
                ]}],
            }
        }))
        .unwrap();
        let http = tls_to_http_route(&route);
        assert_eq!(http.metadata, route.metadata);
        assert_eq!(
            http.spec.hostnames.as_deref(),
            Some(&["a.example.com".to_string(), "*.b.example.com".to_string()][..])
        );
        let parent = &http.spec.parent_refs.as_ref().unwrap()[0];
        assert_eq!(
            (
                parent.name.as_str(),
                parent.section_name.as_deref(),
                parent.port
            ),
            ("gw", Some("tls"), Some(443))
        );
        let rules = http.spec.rules.as_ref().unwrap();
        assert_eq!(rules.len(), 1);
        let backends = rules[0].backend_refs.as_ref().unwrap();
        assert_eq!(backends.len(), 2);
        assert_eq!(
            (
                backends[0].name.as_str(),
                backends[0].port,
                backends[0].weight
            ),
            ("web", Some(8443), Some(3))
        );
        assert_eq!(backends[1].namespace.as_deref(), Some("other"));
    }

    #[test]
    fn tcp_route_converts_without_hostnames() {
        let route: TcpRoute = serde_json::from_value(json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "TCPRoute",
            "metadata": {"namespace": "ns", "name": "db"},
            "spec": {
                "parentRefs": [{"name": "gw"}],
                "rules": [{"backendRefs": [{"name": "pg", "port": 5432}]}],
            }
        }))
        .unwrap();
        let http = tcp_to_http_route(&route);
        assert_eq!(http.spec.hostnames, None);
        let rules = http.spec.rules.as_ref().unwrap();
        assert_eq!(rules[0].backend_refs.as_ref().unwrap()[0].name, "pg");
    }

    #[test]
    fn statuses_convert_both_ways() {
        let status: HttpRouteStatus = serde_json::from_value(json!({
            "parents": [{
                "controllerName": "pingap.io/gateway-controller",
                "parentRef": {"name": "gw", "sectionName": "tls"},
                "conditions": [{
                    "type": "Accepted", "status": "True", "reason": "Accepted",
                    "message": "", "lastTransitionTime": "2024-01-01T00:00:00Z",
                }],
            }]
        }))
        .unwrap();
        assert_eq!(tls_http_status(&tls_status(&status)), status);
        assert_eq!(tcp_http_status(&tcp_status(&status)), status);
    }
}
