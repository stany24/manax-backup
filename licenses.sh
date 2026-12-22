#!/usr/bin/env bash
# Writes the licenses of the dependencies to THIRD-PARTY-LICENSES, which the image carries. Run after a dependency
# change. Needs cargo-about (`cargo install cargo-about --features cli`). Configured by about.toml and about.hbs.
set -euo pipefail
cd "$(dirname "$0")"

command -v cargo-about >/dev/null || { echo "missing tool: cargo-about" >&2; exit 1; }

cargo about generate --fail -o THIRD-PARTY-LICENSES about.hbs
