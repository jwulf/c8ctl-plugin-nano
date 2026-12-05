#!/usr/bin/env bash
# Download the prebuilt nano gateway binaries named by nanobpmn-binary.json and
# verify them before they are packed into the platform packages.
#
#   scripts/fetch-binaries.sh <repo> <marker.json> <out-dir>
#
# The upstream Nano BPM release (nanobpm/nano-bpm, publish-c8ctl-binaries.yml)
# uploads each version to an IMMUTABLE release `nanobpmn-v<version>` with a
# SHA256SUMS asset, and records that release in the marker's `release` field.
# Each binary also carries a Sigstore build-provenance attestation in the
# upstream repo (nanobpm/nano-bpm#2288). This script fails closed unless:
#   * every downloaded file is listed in SHA256SUMS and matches it, and
#   * every binary's build provenance verifies against nanobpm/nano-bpm.
#   * that provenance names the upstream publishing workflow and the release's
#     own tag (`v<version>`), so an older, legitimately attested binary can't
#     stand in for this version, and
#   * the binary for the runner's platform reports exactly the marker's
#     version (`--version`). Plugin 1.85.0 shipped a 0.15.0 server labelled
#     0.16.0 because packing read a stale rolling release (nanobpm/nano-bpm#2535).
# A marker without `release` or `version` is an error: there is no unverified
# fallback, because an unverified fallback is how stale binaries ship.
# Authenticates through GH_TOKEN.
set -euo pipefail

repo="$1" marker="$2" out="$3"
ATTEST_REPO="${ATTEST_REPO:-nanobpm/nano-bpm}"

release="$(jq -r '.release // empty' "$marker")"
version="$(jq -r '.version // empty' "$marker")"
SIGNER_WORKFLOW="${SIGNER_WORKFLOW:-$ATTEST_REPO/.github/workflows/publish-c8ctl-binaries.yml}"
[ -n "$release" ] || { echo "::error::$marker has no 'release'; refusing to pack unverified binaries" >&2; exit 1; }
[ -n "$version" ] || { echo "::error::$marker has no 'version'" >&2; exit 1; }
mkdir -p "$out"

echo "downloading release $release"
gh release download "$release" --repo "$repo" --dir "$out"

[ -f "$out/SHA256SUMS" ] || { echo "::error::release $release has no SHA256SUMS" >&2; exit 1; }
# sha256sum (GNU) or shasum (macOS/BSD): same input and output format.
if command -v sha256sum >/dev/null 2>&1; then sumcheck=(sha256sum --check --strict); else sumcheck=(shasum -a 256 --check --strict); fi
(cd "$out" && "${sumcheck[@]}" SHA256SUMS)

for f in "$out"/*; do
  name="$(basename "$f")"
  [ "$name" = SHA256SUMS ] && continue
  if ! awk -v n="$name" '{ f = $2; sub(/^\*/, "", f) } f == n { found = 1 } END { exit !found }' "$out/SHA256SUMS"; then
    echo "::error::$name is not listed in SHA256SUMS" >&2
    exit 1
  fi
  gh attestation verify "$f" --repo "$ATTEST_REPO" \
    --signer-workflow "$SIGNER_WORKFLOW" --source-ref "refs/tags/v$version"
done

# The packed server must BE the marker's version: run the runner's own
# platform binary. HOST_BINARY overrides the derived name (tests).
case "$(uname -s)/$(uname -m)" in
  Linux/x86_64) plat=linux-x64 ;; Linux/aarch64 | Linux/arm64) plat=linux-arm64 ;;
  Darwin/arm64) plat=darwin-arm64 ;; Darwin/x86_64) plat=darwin-x64 ;; *) plat="" ;;
esac
host_bin="${HOST_BINARY:-nanobpm-gateway-rest-server-$plat}"
[ -f "$out/$host_bin" ] || { echo "::error::no runnable binary ($host_bin) in $release to check the version" >&2; exit 1; }
chmod +x "$out/$host_bin"
got="$("$out/$host_bin" --version)"
if [ "$got" != "nanobpm-gateway-rest-server $version" ]; then
  echo "::error::$host_bin from $release reports '$got', but the marker says $version" >&2
  exit 1
fi
echo "verified $(($(ls "$out" | wc -l) - 1)) binaries from $release (version $version)"
