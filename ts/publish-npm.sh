#!/usr/bin/env bash
# Publish ONE TypeScript worker package at its current package.json version.
#
# Usage: ./ts/publish-npm.sh <worker> [--dry-run]
#
# <worker> is a workspace directory under ts/, e.g. hello, interface, lark,
# codex, pi. The release workflow verifies that the pushed tag version matches
# package.json before calling this. If that exact package version is already on
# npm it is skipped, so re-running a failed workflow is safe.

set -euo pipefail

WORKER="${1:?usage: publish-npm.sh <worker> [--dry-run]}"
DRY_RUN="${2:-}"
ROOT="$(cd "$(dirname "$0")" && pwd)"
REGISTRY="${NPM_REGISTRY:-https://registry.npmjs.org}"

cd "${ROOT}"

if [ ! -f "${WORKER}/package.json" ]; then
  echo "no TypeScript worker '${WORKER}' under ${ROOT}" >&2
  exit 1
fi

name="$(cd "${WORKER}" && node -p "require('./package.json').name")"
ver="$(cd "${WORKER}" && node -p "require('./package.json').version")"

if [ "${DRY_RUN}" = "--dry-run" ]; then
  echo "would publish ${name}@${ver} (${WORKER})"
  exit 0
fi

published() {
  npm view "$1" version --registry="${REGISTRY}" >/dev/null 2>&1
}

if published "${name}@${ver}"; then
  echo "skip ${name}@${ver} (already published)"
else
  echo "publishing ${name}@${ver} (${WORKER})"
  (cd "${WORKER}" && npm publish --access public --registry="${REGISTRY}")
fi

echo "done."
