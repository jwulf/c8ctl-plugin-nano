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
# A marker without `release` predates #2288: fall back to the legacy rolling
# `binaries` release, which has no checksums or attestations to verify.
# Authenticates through GH_TOKEN.
set -euo pipefail

repo="$1" marker="$2" out="$3"
ATTEST_REPO="${ATTEST_REPO:-nanobpm/nano-bpm}"

release="$(jq -r '.release // empty' "$marker")"
mkdir -p "$out"

if [ -z "$release" ]; then
  echo "::warning::$marker has no 'release'; downloading the legacy rolling 'binaries' release UNVERIFIED"
  gh release download binaries --repo "$repo" --dir "$out" --clobber
  exit 0
fi

echo "downloading release $release"
gh release download "$release" --repo "$repo" --dir "$out"

[ -f "$out/SHA256SUMS" ] || { echo "::error::release $release has no SHA256SUMS" >&2; exit 1; }
(cd "$out" && sha256sum --check --strict SHA256SUMS)

for f in "$out"/*; do
  name="$(basename "$f")"
  [ "$name" = SHA256SUMS ] && continue
  if ! awk -v n="$name" '{ f = $2; sub(/^\*/, "", f) } f == n { found = 1 } END { exit !found }' "$out/SHA256SUMS"; then
    echo "::error::$name is not listed in SHA256SUMS" >&2
    exit 1
  fi
  gh attestation verify "$f" --repo "$ATTEST_REPO"
done
echo "verified $(($(ls "$out" | wc -l) - 1)) binaries from $release"
