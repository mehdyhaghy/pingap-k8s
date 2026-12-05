# Roadmap

Where pingap-k8s is going. Dates are targets, not promises; the [CHANGELOG](CHANGELOG.md) says
what has shipped. Ideas and priorities are discussed in issues: open one to propose a change.

## Now (late 2026)

- Submit the Gateway API conformance report so the project is listed as a conformant
  implementation.
- The OpenSSF Best Practices badge.

## Next (first half of 2027)

- Header-based session persistence and session timeouts, if Pingap gains them.
- Turn session persistence on by default once `sessionPersistence` reaches the Standard
  channel, and program generated servers without a Pingap restart if Pingap can bind new
  servers live.

## Done

- etcd writes fenced with the leader's election key, so a leader that was paused cannot write
  after it resumes.
- Soak test with load and pod, leader, etcd and node failures ([docs/soak.md](docs/soak.md)).
- TLS certificates issued by cert-manager for Gateways, documented and tested end to end.
- Pingap servers generated for Gateway listeners (`[gateway.generate_servers]`).
- Cookie session persistence (Experimental-channel `sessionPersistence`).
- TLSRoute (Passthrough and Terminate) and TCPRoute on Pingap streams (`[streams.*]`, Pingap
  0.17.0), behind `[gateway] l4_routes`.
- Fuzzing of the Gateway API translation and the config parsing (`fuzz/`, weekly).
- Each new Gateway API and Pingap release is flagged by the weekly `upstream-releases`
  workflow and picked up within a month.

## Later

- `l4_routes` on by default once it has run in production for a while.
- A 1.0 release once the configuration, the chart values and the Gateway API support are
  stable and the project has production adopters.

## Not planned

- The Ingress API: it is frozen, and Gateway API is its successor.
- Storage targets other than etcd.
