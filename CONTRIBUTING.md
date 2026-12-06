# Contributing

## Development

```sh
make fmt           # cargo fmt
make check         # fmt check, clippy -D warnings, tests, helm lint/template, exposure check, version check, manifests check
make manifests     # regenerate deploy/pingap-k8s.yaml from the chart
make docker        # build the image for the local platform
make docker-multiarch PLATFORMS=linux/amd64,linux/arm64
STATUS=1 scripts/smoke-local.sh          # local binary + local etcd + kind, including /status
make docker && scripts/plugin-kind.sh    # kubectl plugin against the chart on kind
```

The repository is a Cargo workspace: the controller is the root package (`src/`, not published),
the kubectl plugin is `crates/kubectl-pingap` (published on crates.io). The plugin crate also holds
the `/status` document types, which the controller uses. Both share the workspace version.

Building the controller needs `protoc` and the protobuf well-known types (Debian/Ubuntu:
`protobuf-compiler libprotobuf-dev`), used by `etcd-client`; the plugin crate does not. The Docker build cross-compiles in the
builder stage, so a multi-arch build needs no emulation.

## Tests

A change that adds or changes behavior comes with tests for it: unit tests, plus an e2e test
when it touches what Pingap or the cluster sees. A bug fix comes with a test that fails without
the fix. `make check` must pass before a pull request is merged.

| Command | What it covers | CI job |
| --- | --- | --- |
| `cargo test --workspace` | unit tests (including Kubernetes Events against a mock API server), OTLP export to an in-process receiver, the kubectl plugin against a fake `kubectl`; the plugin crate packaged alone | `rust`, `plugin-windows` (plugin unit tests on Windows) |
| `scripts/test-etcd.sh` | `tests/etcd_*.rs` against a throwaway etcd on 127.0.0.1: CAS writes, owned-key watch, compaction, leader election, the Gateway writer, redial of a silent connection | `integration` |
| `scripts/test-kind.sh` | `tests/watch_kind.rs`: the Service and EndpointSlice watchers on a throwaway kind cluster | `integration` |
| `scripts/e2e-run.sh` | the end-to-end suite with the chart, Pingap, etcd and the Gateway API CRDs on kind | `e2e` |
| `E2E_CERT_MANAGER=1 scripts/e2e-run.sh cert_manager` | also installs cert-manager (pinned, with its Gateway API integration): tests 36, 37 and 40, listener certificates from a CA issuer (on a Gateway and on a ListenerSet) and from ACME HTTP-01 (Pebble) through Pingap, and their renewal; they skip without it | `e2e` (the IPv4 job) |
| `scripts/conformance.sh` | the Gateway API conformance suite on its own kind cluster (`CONF_PROFILES`, default `GATEWAY-HTTP,GATEWAY-GRPC`); report in `target/conformance/report.yaml` | no |
| `cargo afl fuzz` (in `fuzz/`) | fuzz targets: the controller config and etcd URL (`config`), the upstream edits in etcd (`etcd_toml`), the server and location reads and edits (`server_toml`), and Gateway API translation, rendering and planning (`translate`); see [Fuzzing](#fuzzing) | `fuzz` (weekly) |
| `scripts/otel-local.sh` | the binary exporting to a real OpenTelemetry Collector (docker) | no |
| `scripts/soak.sh` | soak test (default 60 min): load through Pingap on a 4-node kind cluster while app pods, the controller leader, etcd members, Pingap pods and nodes fail; report in `target/soak/report.md`, see [docs/soak.md](docs/soak.md) | `soak` (manual, `gh workflow run soak -f duration=60m`) |
| `scripts/bench-local.sh` | the benchmarks of [docs/benchmarks.md](docs/benchmarks.md) | no |
| `cargo audit` | RustSec advisories for `Cargo.lock` | `dependencies` |
| `make deny` (`cargo deny check licenses sources`) | dependency licenses against the CNCF allowlist and crate sources, per `deny.toml` | `dependencies` |
| `gitleaks git . && gitleaks dir .` | secrets in the git history and the working tree (`.gitleaks.toml`) | `secrets` |

The `ci` workflow does not run on every push: run `make check` and the scripts above locally,
and start it by hand for a clean run (`gh workflow run ci`, or Actions > ci > Run workflow; add
`-f pingap-latest=true` to also test Pingap `latest`). The e2e job runs on kindest/node v1.37.0,
IPv4 and dual-stack. The `release` workflow runs all of it before it publishes
anything.

Pingap has two TLS backends: OpenSSL (the default build and image) and rustls (image tags
`<version>-rustls-full`). Develop and test against the pinned OpenSSL image. The release gate
runs the IPv4 e2e job once more against the rustls build of the same Pingap version
(`-f rustls-gate=true` runs it by hand). Locally: `E2E_PINGAP_TAG=0.17.0-rustls-full
scripts/e2e-run.sh`, and `CONF_PINGAP_TAG=0.17.0-rustls-full scripts/conformance.sh` for the
conformance suite.

Line coverage: `cargo llvm-cov --lib --bins` (add `--test 'etcd_*'` with `PINGAP_K8S_TEST_ETCD`
set to include the etcd tests).

### Fuzzing

`fuzz/` holds [cargo-afl](https://github.com/rust-fuzz/afl.rs) targets, run with AFL++
(Apache-2.0). It is its own crate with its own `Cargo.lock`, outside the workspace, and is
never published. It builds with a stable toolchain; AFL++ works best on Linux (on macOS, a Linux
container is simplest):

```sh
cargo install cargo-afl   # also builds AFL++
cd fuzz
cargo afl build --release
mkdir -p out
cargo afl fuzz -i seeds/translate -o out/translate -V 300 target/release/translate
```

New inputs and crashes go to `fuzz/out/<target>/default/` (ignored by git);
`target/release/<target> < fuzz/out/<target>/default/crashes/<file>` replays one. The
small seed inputs in `fuzz/seeds/` are committed. The `fuzz` workflow runs every target weekly
(10 minutes each, or the `seconds` input when started by hand) and uploads the crash inputs
when one fails: the `fuzz-artifacts-<target>` artifact holds `crash-<n>` (the input),
`crash-<n>.log` (its panic message) and `crash-<n>.name` (the AFL++ file name). A crash fixed in the source comes with a unit test, like any other bug.

## Pull requests and sign-off

Open an issue first for larger changes, so the design can be agreed before the work. Keep a
pull request to one topic, with tests (see [Tests](#tests)) and docs for what it changes.
Everyone taking part follows the [Code of Conduct](CODE_OF_CONDUCT.md); how decisions are made
is in [GOVERNANCE.md](GOVERNANCE.md).

Every commit must be signed off under the [Developer Certificate of Origin](https://developercertificate.org/)
(DCO): it certifies that you wrote the change or have the right to submit it under the
project's license. Add the line with `git commit -s`:

```
Signed-off-by: Your Name <you@example.com>
```

## Dependencies

- Rust crates are pinned in `Cargo.lock` and built with `--locked`. Add a crate only when the
  standard library or an existing dependency cannot do the job, prefer well-maintained crates,
  and turn off default features you do not use. Licenses must be Apache-2.0 or on the
  [CNCF allowlist](https://github.com/cncf/foundation/blob/main/policies-guidance/allowed-third-party-license-policy.md);
  `deny.toml` enforces it and lists the reviewed exceptions.
- `cargo audit` checks `Cargo.lock` against the RustSec advisories in CI and before every
  release; a vulnerable crate is updated (or replaced) before the next release, and in a patch
  release when the controller is affected.
- Base images are pinned by tag and digest, GitHub Actions by commit SHA. Dependabot proposes
  updates for both monthly; maintainers update the Rust crates by hand (`cargo update`) and
  review the changes.

## Following upstream releases

The `upstream-releases` workflow runs `scripts/check-upstream-releases.sh` every week and fails
when a Gateway API or Pingap release is newer than the one this repository uses; the job
summary lists the steps. A new Gateway API release is picked up within a month: regenerate the
types (`scripts/gen-gateway-api.sh <version>`), check `src/gateway/api/experimental.rs` against
the new `experimental-install.yaml`, bump `GATEWAY_API_VERSION` (`src/gateway/watch.rs`) and
the pinned CRD digests (`scripts/e2e-up.sh`, `scripts/conformance.sh`), and run the e2e and
conformance suites.

## Releasing

Versions follow Pingap: a release has the major and minor version of the Pingap version it is
tested with, and as patch that Pingap patch times ten plus our own release number for that Pingap
version (0 to 9). Releases tested with Pingap 0.16.2 are `0.16.20`, `0.16.21`, ... up to
`0.16.29`; releases for Pingap 0.17.0 are `0.17.0` to `0.17.9`, and the first release for
Pingap 0.17.1 is `0.17.10`. The Pingap version is `pingap.image.tag` in the chart values (the quickstart default). `make version-check`
(part of `make check` and CI) checks this.

1. Bump the version in three places to the same value: `[workspace.package] version` in
   `Cargo.toml` (the controller and the plugin crate), and `version` and `appVersion` in
   `charts/pingap-k8s/Chart.yaml`. For a new Pingap version, also set
   `pingap.image.tag` in `charts/pingap-k8s/values.yaml` and start again at release number 0. Run
   `cargo check` to update `Cargo.lock`, then `make manifests` and `make check`. Move the
   CHANGELOG `Unreleased` entries under the new version, `## <version> (<date>)`: that section
   becomes the release notes (`scripts/release-notes.sh <version>` prints them).
2. Commit, merge to `main`, then tag and push the tag:

   ```sh
   git tag -a v<version> -m "v<version>"
   git push origin v<version>
   ```

The `release` workflow fails if the tag does not match both files, the version does not follow
the Pingap version or the CHANGELOG has no section for it. Otherwise it runs the whole `ci` workflow and publishes nothing unless it
passes. Then it pushes the `linux/amd64` + `linux/arm64` image to
`ghcr.io/mehdyhaghy/pingap-k8s:<version>` and `:latest` (with SBOM and provenance attestations),
pushes the chart to `oci://ghcr.io/mehdyhaghy/charts/pingap-k8s`, and creates a GitHub Release
with the version's CHANGELOG section as notes, the chart package, `pingap-k8s.yaml` (plain manifests pinned to the release
image) and the kubectl plugin archives (Linux, macOS, Windows) and krew manifest, then publishes
the `kubectl-pingap` crate on crates.io with trusted publishing (no stored token; a version
already there is skipped). crates.io accepts it only after the crate exists and its settings
(Trusted Publishing) allow this repository and the workflow `release.yml`; the first version
was published by hand with `cargo publish -p kubectl-pingap`. It signs the image, the chart and the
release files with cosign keyless signing; Sigstore's public transparency log records each
signature with the repository name, workflow path and tag. To test the pipeline without
publishing, run the workflow manually with `dry-run` checked (the default).
