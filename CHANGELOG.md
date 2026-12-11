# Changelog

## Unreleased

- `[gateway] client_auth_hot_reload` (chart: `gateway.clientAuthHotReload`, off by default): for
  a Pingap that applies a server's `tls_client_ca` and `tls_client_auth` without a restart (a
  release after 0.17.0), HTTPS listeners with client certificate validation are `Programmed`
  without waiting for the Pingap pods to restart.
- `[gateway] client_auth_per_certificate` (chart: `gateway.clientAuthPerCertificate`, off by
  default): an HTTPS listener whose client certificate validation differs from the one of a
  shared Pingap server sets it on the certificates of its hostname instead of getting
  `ClientCertificateValidationConflict`, when no listener with another validation has an
  overlapping hostname. Needs a Pingap release after 0.17.0 built with OpenSSL.

- Release gate: a release also runs the e2e tests against Pingap's rustls build
  (`<pinned tag>-rustls-full`); day to day, CI and development use the default OpenSSL build.
  `gh workflow run ci -f rustls-gate=true` runs it by hand.
- e2e test 44 also covers `AllowInsecureFallback` (`tls_client_auth = "optional"`) and a client
  certificate of another CA.
- e2e test 18 allows 503s for a short window after a Service recreate (`target = "service"`):
  Pingap's first health check of the new ClusterIP can run before kube-proxy has set it up.
  The README now says so. Reproduced with kube-proxy `minSyncPeriod: 5s`.
- e2e test 44 prints curl's error when a request gets no answer, and the CI diagnostics keep
  3000 log lines per container (200 before).
- e2e tests copy certificate files into the client pod as a command argument and read them back.
  Sending them on `kubectl exec` stdin sometimes left an empty file, which failed tests 36 and 44
  at random.
- `scripts/conformance.sh`: `CONF_PINGAP_TAG` runs the suite against another Pingap image tag,
  e.g. `0.17.0-rustls-full`.

## 0.17.2 (2026-12-05)

- `[etcd] record_history` (chart: `etcd.recordHistory`, off by default): controller writes
  record Pingap's config history the way admin saves do, so they show in the admin's history view.

## 0.17.1 (2026-12-05)

- README: a new opening that says what problem pingap-k8s solves and lists every route kind.
- Gateway API: `HTTPRouteCORS` is a supported feature. With `allowCredentials`, a `*` in
  `allowMethods` or `allowHeaders` no longer becomes the full method list or drops the rule:
  the preflight answer echoes the requested method and headers (location variants with a
  `response_headers` plugin). A `*` in `exposeHeaders` with `allowCredentials` sends no
  `Access-Control-Expose-Headers` instead of dropping the rule.
- Gateway API: client certificate validation (`spec.tls.frontend`): the CA bundle of the
  ConfigMaps becomes the `tls_client_ca` of the listener's Pingap servers, applied when Pingap
  restarts. Validation is set on a server only when all HTTPS listeners on it ask for the same
  one; a listener that asks for none always wins, so it never takes a shared server away from
  other Gateways (README, "Client certificate validation"). The feature is not claimed in
  `supportedFeatures`: its conformance tests need the setting applied without a restart.
- Gateway API: a server group takes `server_ports` like the shared servers, so a group can
  serve TLS Passthrough and HTTPS listeners on one port; in the chart, a group port with
  `streamPort` seeds the stream, its fallback upstream and the HTTPS server behind it
  (`settings.proxy_protocol: true` keeps the client address).
- Gateway API: a free server group goes only to a Gateway it has a server or stream for every
  listener port of; the others stay on the shared servers instead of getting
  `PortUnavailable` listeners in the group.
- GitHub Releases take the version's CHANGELOG section as their notes.
- The conformance setup has four more groups (g5 to g8) with a stream on 443, which give the
  Gateways of TLSRouteHostnameIntersection an address each. The test stays skipped: a name
  without a TLSRoute reaches the HTTPS server, which answers with Pingap's (global) default
  certificate instead of refusing the connection (README, "TLSRoute and TCPRoute").

## 0.17.0 (2026-12-05)

Tested with Pingap 0.17.0 (`pingap.image.tag`). Versions still follow Pingap, now as Pingap's
patch times ten plus our own release number, which keeps every version valid semver: Pingap
0.17.0 gives 0.17.0 to 0.17.9, Pingap 0.17.1 gives 0.17.10 to 0.17.19, and Pingap 0.16.2 gave
0.16.20 to 0.16.29 as before. 0.16.21 was never released; its entries are part of this release.

- Gateway API: HTTPRoute `retry.codes` works. A rule with codes is no longer dropped; its
  location gets Pingap 0.17.0's `retry_status_codes`, so an idempotent request (GET, HEAD, PUT,
  DELETE, OPTIONS, TRACE) that gets one of those statuses is retried on another backend, up to
  `attempts` times. A POST or PATCH is not retried on a status. `HTTPRouteRetryCodes` is not
  claimed: the request timeout stops new retries but does not end one that runs past it with a
  504.
- Chart: `pingap.health.enabled` (off by default) seeds a server on port 6190 whose Pingap
  `health` plugin answers the readiness probe of the quickstart Pingap pods, and answers 503
  from SIGTERM on. With `pingap.preStopSleepSeconds: 0` and `shutdown_drain_delay` (Pingap
  0.17.0) in the seed `[basic]`, Pingap drains on its own: readiness fails at once while it
  keeps listening, so load balancers that check the pods stop sending first. The port is in no
  Service and not opened by the NetworkPolicy. The default stays the 15 s `preStop` sleep.
- Gateway API: TLSRoute and TCPRoute (Standard channel in v1.7.0) on Pingap streams
  (`[streams.*]`, new in Pingap 0.17.0), off by default: turn it on with
  `[gateway] l4_routes = true` (chart: `gateway.l4Routes`). TLS Passthrough listeners map
  TLSRoute hostnames to the stream's `sni_routes`, TLS Terminate listeners do the same on a
  stream with `global_certificates` and the listener's certificates, and a TCP listener
  forwards to its TCPRoute's backends. Listeners map onto streams by port (`[gateway] streams`
  and the groups' `streams`), and generated servers add `k8s-tls-<port>` and `k8s-tcp-<port>`
  streams. The GatewayClass then lists `TCPRoute`, `TLSRoute` and `TLSRouteModeTerminate`.
  UDPRoute stays unsupported: Pingap has no UDP listeners. Every TCPRoute a listener allows
  is accepted; the oldest one gets the traffic. TLS listeners of both modes on one port of a
  Gateway get `ProtocolConflict`.
- Gateway API: `[gateway] server_ports` (chart: `gateway.serverPorts`) serves TLS Passthrough
  and HTTPS listeners on one port: a stream on the port passes TLSRoute hostnames through and
  sends the rest to the HTTPS server on an internal port (README, "TLS Passthrough and HTTPS on
  one port").
- Gateway API: a listener of a ListenerSet that loses to a listener of its Gateway or of an
  older ListenerSet no longer conflicts the other listeners of its set, and a conflicted
  listener reports no `supportedKinds`.
- Pingap 0.17.0 is the quickstart default and the version the e2e and conformance suites run
  against. Pingap 0.17.0 runs HTTP/2 upstreams (gRPC) with up to 100 streams per connection
  instead of 1 by default.
- The minimum Rust version for building is 1.95 (kube 5.2). Updated dependencies, the Rust
  1.100 build image and the pinned GitHub Actions.
- Durations (config file, etcd URL, health checks, Pingap values) are read by the controller's
  own parser, which follows Pingap 0.17.0's: the same syntax as before (`500ms`, `1h30m`,
  `1.5s`, `1d`), without the unmaintained `humantime` crate.
- Removed the deprecated `ipv4_only` option; use `ip_family` (`"ipv4"` or `"primary"`). A
  config or chart values that still set it are rejected. The chart now sets `ip_family: primary`.
- Gateway API: editing the `locations` of a hand-made Pingap server whose array holds
  comments no longer writes broken TOML. The comment of a dropped `k8s-` name moved in front
  of a name on the same line, or of the closing `]`, and swallowed it, so Pingap could not
  load the server or lost a hand-made location. Found by fuzzing.
- `health_check` values whose host holds `%` or non-ASCII characters are rejected with a
  clear message. Such hosts reached a debug assertion in `idna` (not in release builds).
  Found by fuzzing.
- An etcd URL listing several members works when some of them do not answer: the controller
  probes every member every 2 s and keeps requests on those that answer. Before, requests
  went to every listed member, so writes failed at random while one was down, and on a
  fresh install (member names not resolvable yet) until a restart.
- Every etcd write of the leader (upstream addrs and Gateway entries) is fenced: its Txn also
  compares the create revision of the leader's election key, so a leader that was paused (a
  frozen node, a long stall) and resumes after its lease ended cannot write once more; etcd
  refuses it and the write is logged as `not_leader`. Found by the soak test.
- Soak test: `scripts/soak.sh` (and the manual `soak` workflow) runs load through Pingap for an
  hour while pods, the controller leader, etcd members, Pingap pods and nodes fail, and writes
  a report; results in [docs/soak.md](docs/soak.md).
- etcd connections use a 10 s HTTP/2 keep-alive with a 5 s timeout (was 30 s + 10 s, as in
  Pingap): a connection to an etcd member that stops answering is dropped and redialed within
  about 15 s instead of 40 s. Found by the soak test, where a paused node stalled leader
  failover for up to a minute.
- Gateway API: generated servers (`[gateway.generate_servers]`, chart
  `gateway.generateServers`, off by default). A listener port of the shared servers without a
  Pingap server gets `k8s-http-<port>` or `k8s-https-<port>`; the listener reports
  `Programmed=False` (`Pending`) until the Pingap pods have restarted onto it. Needs a
  read-only watch of the Pingap pods.
- Gateway API: session persistence (`gateway.session_persistence`, chart
  `gateway.sessionPersistence`, off by default). The Experimental-channel `sessionPersistence`
  of HTTPRoute and GRPCRoute rules with a session cookie becomes a Pingap sticky upstream
  (`algo = "sticky:<cookie>"`). Other session settings drop the rule; so does
  `sessionPersistence` while the option is off (it was ignored before).
- CI: a weekly `upstream-releases` workflow fails when a newer Gateway API or Pingap release is
  out (`scripts/check-upstream-releases.sh`).
- e2e: tests 38 (a generated server, programmed after a Pingap restart) and 39 (session
  persistence with the Experimental-channel HTTPRoute CRD).
- README: TLS certificates from cert-manager for Gateway listeners (a Certificate or the
  Gateway annotation, RBAC, renewal, ACME HTTP-01 through Pingap, key types).
- e2e: tests 36, 37 and 40 with cert-manager v1.21.3 (`E2E_CERT_MANAGER=1`, on in the
  IPv4 e2e job of CI): a CA issuer and the Gateway annotation, chained certificates, RSA and
  ECDSA keys, renewal served in under a second, ACME HTTP-01 (Pebble) through a Pingap port
  80 listener, and certificates for a ListenerSet from its annotation (cert-manager's alpha
  ListenerSet support).
- Fuzz targets (`fuzz/`, cargo-afl with AFL++) for the controller config and etcd URL, the edits of
  stored upstreams and servers, and the Gateway API translation, rendering and planning. The
  `fuzz` workflow runs them weekly.
- Error messages no longer show the etcd password when the URL writes the parameter name
  encoded (`pass%77ord=...`): the name is now decoded before it is redacted, as the parser
  reads it.

- kubectl plugin on Windows: `kubectl-pingap_<version>_windows_amd64.zip` in every release and
  in the krew manifest.
- The plugin is its own crate, `kubectl-pingap`, published on crates.io: `cargo install
  kubectl-pingap` builds it without `protoc`, and `cargo binstall kubectl-pingap` downloads the
  release binary. The repository is now a Cargo workspace; the controller is not published.
- `kubectl pingap --help` shows the command as `kubectl pingap`.

## 0.16.20 (2026-11-08)

First public release. Tested with Pingap 0.16.2 (`pingap.image.tag`) on Kubernetes 1.37, IPv4
and dual-stack. Versions follow Pingap: the Pingap version a release is tested with plus one
digit for our own releases (Pingap 0.16.2: 0.16.20 to 0.16.29). Kubernetes 1.37 or newer is
required.

Endpoint discovery:
- Watches the Services and EndpointSlices named in the config and writes the ready pod addresses
  (or, with `target = "service"`, the ClusterIP; the DNS name for a headless Service) into the
  `addrs` of Pingap upstreams in etcd. Writes are compare-and-swap and only touch `addrs`; every
  other field of an upstream stays as set in Pingap.
- Graceful drain: terminating endpoints leave `addrs` at once, and a single draining pod is kept
  until a replacement is Ready. An empty result never empties an upstream.
- Per-upstream debounce (500 ms, capped at 2 s), periodic resync, and correction of `addrs` edits
  made outside the controller. Leader election in etcd for multiple replicas.
- `ip_family = "primary" | "ipv4" | "ipv6" | "both"`; opt-in `ExternalName` Services
  (`external_name`); `alpn = "H2"` for Services whose ports all have the `appProtocol`
  `kubernetes.io/h2c` or `grpc`. Warnings for Services with `trafficDistribution` or
  `internalTrafficPolicy: Local`, which `target = "pods"` cannot honor.

Gateway API provider (off by default, `gateway.enabled`), Gateway API v1.7.0 Standard channel:
- GatewayClass, Gateway, ListenerSet, HTTPRoute, GRPCRoute, ReferenceGrant and BackendTLSPolicy
  become Pingap locations, plugins, certificates and upstreams (named `k8s-...`). Listeners map
  onto existing Pingap servers by port and TLS; locations get explicit weights for Gateway API
  precedence.
- HTTPRoute: path, exact header and query matches; header modifiers, redirects, URL rewrites,
  CORS and request mirrors; `retry.attempts` (connection failures) and timeouts; weighted and
  cross-namespace backends; h2c and WebSocket backends.
- GRPCRoute: method and exact header matches, header modifiers, weighted backends over HTTP/2.
- BackendTLSPolicy: TLS to backends with SNI and verification against `validation.hostname`, and
  a Gateway client certificate (`spec.tls.backend.clientCertificateRef`).
- Misdirected requests: with HTTP/2 connection reuse a client can send `Host: b.example.com` on a
  connection opened for `a.example.com`. Pingap 0.16.2 keeps the TLS server name (SNI) of the
  connection and, with `strict_sni = true` on the server, answers `421 Misdirected Request` when
  the `Host` belongs to another listener
  ([vicanso/pingap#279](https://github.com/vicanso/pingap/issues/279)). Each Secret and listener
  hostname gets a certificate of its own, and the default certificate (listeners without
  hostname) only the names no listener hostname takes, so every name has one certificate.
- Server groups give a Gateway Pingap servers and an address of its own; listener isolation per
  Gateway and port; status for every handled object, written by the leader.
- Conformance (v1.7.0): GATEWAY-HTTP core 40/40 and extended 47/47, GATEWAY-GRPC core 17/17 and
  extended 9/9, no failures and no skips. The supported features are in the README.
- Not supported: TCPRoute, UDPRoute and TLSRoute (Pingap is an HTTP proxy), retry codes and
  backoff, BackendTLSPolicy SAN validation, filters that differ between weighted backendRefs, and
  session persistence.

Operations:
- Metrics (Prometheus `/metrics`, optional OTLP), `/healthz` and `/readyz`, an opt-in
  localhost-only `/status`, and opt-in Kubernetes Events.
- `kubectl pingap` plugin: `status`, `explain`, `admin` (also as a krew manifest).
- Helm chart with a values schema, an optional bundled etcd (mTLS) and a quickstart Pingap; the
  chart sets `strict_sni = true` on the HTTPS servers of `gateway.groups`. Plain manifests in
  `deploy/`. Multi-arch image (`linux/amd64`, `linux/arm64`).

Security:
- Least privilege: namespaced, read-only access to Services and EndpointSlices; with the Gateway
  API provider, one ClusterRole that only reads the Gateway API resources and patches their
  status. NetworkPolicies on by default for the controller, the bundled etcd and the quickstart
  Pingap (admin port closed).
- Releases are signed with cosign (keyless, Sigstore), with SBOM and provenance attestations; the
  README shows how to verify. Base images and GitHub Actions are pinned by digest.
- CI: tests, e2e on kind, the etcd and watcher integration tests, gitleaks, `cargo audit`, and
  dependency licenses against the CNCF allowlist (`cargo deny`).
