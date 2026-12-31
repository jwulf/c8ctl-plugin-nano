#!/bin/sh
# Issue #630: build one pinned git release from its official source tarball (SHA-256 checked), so the
# broker tests run against exactly the git versions we support, not whatever a distro ships today.
#
#   scripts/build-git.sh <version> <prefix>     e.g. scripts/build-git.sh 2.43.7 "$RUNNER_TEMP/git"
#
# Needs a C compiler, make, curl, xz and the libcurl, openssl, expat and zlib headers.
# To add a version: take its line from https://www.kernel.org/pub/software/scm/git/sha256sums.asc,
# and add the version to the `git-version-matrix` job in .github/workflows/ci.yml.
set -eu
version=${1:?usage: build-git.sh <version> <prefix>}
prefix=${2:?usage: build-git.sh <version> <prefix>}
case "$version" in
  2.43.7) sha=657e2374455d9e62f6cdb3e7c55d867b6db5404d744e97e112cc5b0db687a19f ;;
  2.51.3) sha=8e6ff1adf702c26e75de1846498d00575ff7e9919305b38b4e27c5514062b13d ;;
  2.54.1) sha=ca988eb9af7d8770339df7cdc38106fec8244664ff886840767cb9be3ef0e16c ;;
  2.56.1) sha=f0b0bf89264b9bd2e1c640363e7529643989da76281600473c50745cd34a607f ;;
  *) echo "build-git: no pinned checksum for git $version" >&2; exit 2 ;;
esac
case "$prefix" in /*) ;; *) echo 'build-git: <prefix> must be an absolute path' >&2; exit 2 ;; esac
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl -fsSL --retry 5 --retry-all-errors -o "$work/git.tar.xz" "https://www.kernel.org/pub/software/scm/git/git-$version.tar.xz"
echo "$sha  $work/git.tar.xz" | sha256sum -c -
tar -xJf "$work/git.tar.xz" -C "$work"
cd "$work/git-$version"
jobs=$(getconf _NPROCESSORS_ONLN 2>/dev/null || echo 2)
# The broker needs only git and its HTTP transport; NO_RUST keeps newer releases buildable without cargo.
# The C standard is pinned: GCC 15 defaults to C23, whose `unreachable()` macro breaks git 2.43 (reflog.c).
set -- prefix="$prefix" NO_GETTEXT=1 NO_TCLTK=1 NO_PERL=1 NO_PYTHON=1 NO_RUST=1 NO_INSTALL_HARDLINKS=1 CFLAGS='-O1 -std=gnu17'
make -s -j"$jobs" "$@" all
make -s "$@" install
"$prefix/bin/git" --version
test -x "$prefix/libexec/git-core/git-remote-https"
