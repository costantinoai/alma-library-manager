#!/usr/bin/env bash
#
# The connector's part of a release. scripts/release.sh calls these steps;
# nothing here pushes or publishes.
#
#   extension/release.sh plan BASE REF   compare the connector at REF with the
#                                        one in release BASE. Prints "reuse"
#                                        (same files: attach BASE's signed
#                                        .xpi again) or "sign" (changed, and
#                                        its version was raised). Changed
#                                        without a higher version: fails.
#   extension/release.sh sign REF        build from REF and have Mozilla sign
#                                        it, into dist/.
#   extension/release.sh offer TAG       write the update file installed
#                                        connectors read, pointing at the .xpi
#                                        attached to release TAG.
#   extension/release.sh version REF     print the connector version at REF.
#
# The connector has its own version, in extension/manifest.json, separate from
# ALMa's: Mozilla signs a version once, and most ALMa releases do not touch the
# connector. Whether the two can talk is decided by the save contract
# (CONNECTOR_API_VERSION), never by comparing versions.
#
# `sign` needs npx (Node) and a free AMO API key in ~/.config/alma/amo.env
# (chmod 600) as
#   export AMO_JWT_ISSUER=...   export AMO_JWT_SECRET=...
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

REPO="costantinoai/alma-library-manager"
CREDS="$HOME/.config/alma/amo.env"
UPDATES="docs/connector/updates.json"

# Pinned signing toolchain. A floating `npx web-ext` would run whatever npm
# published last night with the AMO key in its environment; pinning bounds
# the local supply-chain exposure to a version we've actually used.
WEB_EXT="web-ext@10.5.0"

# What goes into the add-on: the folder without its development files. `plan`
# and `sign` share this list, so a file that ships can never change unnoticed.
SHIPPED=(extension ':(exclude)extension/test' ':(exclude)extension/README.md'
         ':(exclude)extension/package.json' ':(exclude)extension/release.sh')

fail() { echo "connector: $*" >&2; exit 1; }

version_at() {
  git show "$1:extension/manifest.json" \
    | node -p 'JSON.parse(require("fs").readFileSync(0, "utf8")).version'
}

plan() {
  local base="$1" ref="$2" old new
  old="$(version_at "$base")"
  new="$(version_at "$ref")"
  if git diff --quiet "$base" "$ref" -- "${SHIPPED[@]}"; then
    echo reuse
  elif [ "$old" != "$new" ] && [ "$(printf '%s\n' "$old" "$new" | sort -V | tail -1)" = "$new" ]; then
    echo sign
  else
    fail "its files changed since $base, but its version went from $old to $new.
Raise \"version\" in extension/manifest.json above $old. Changed files:
$(git diff --name-only "$base" "$ref" -- "${SHIPPED[@]}")"
  fi
}

sign() {
  local ref="$1" xpi work
  xpi="dist/alma-connector-$(version_at "$ref").xpi"
  # shellcheck disable=SC1090
  [ -f "$CREDS" ] && . "$CREDS"
  : "${AMO_JWT_ISSUER:?set AMO_JWT_ISSUER (in $CREDS or your shell)}"
  : "${AMO_JWT_SECRET:?set AMO_JWT_SECRET (in $CREDS or your shell)}"

  # Built from `git archive`, never from the working tree, so the signed file
  # matches the tagged source. Keys go to web-ext through its environment,
  # never on the command line.
  work="$(mktemp -d)"
  # shellcheck disable=SC2064
  trap "rm -rf '$work'" EXIT
  mkdir -p "$work/src" "$work/signed" dist
  git archive "$ref" -- "${SHIPPED[@]}" | tar -x -C "$work/src" --strip-components=1

  # --self-hosted: the linter otherwise rejects `update_url`, which is only for
  # add-ons that are not listed on addons.mozilla.org.
  npx --yes "$WEB_EXT" lint --self-hosted --source-dir "$work/src"
  WEB_EXT_API_KEY="$AMO_JWT_ISSUER" WEB_EXT_API_SECRET="$AMO_JWT_SECRET" \
    npx --yes "$WEB_EXT" sign --source-dir "$work/src" --channel=unlisted --artifacts-dir "$work/signed"
  mv "$work"/signed/*.xpi "$xpi"
  echo "Signed -> $xpi"
}

offer() {
  mkdir -p "$(dirname "$UPDATES")"
  node -e '
    const fs = require("fs");
    const [tag, repo, out] = process.argv.slice(1);
    const m = JSON.parse(fs.readFileSync("extension/manifest.json", "utf8"));
    const gecko = m.browser_specific_settings.gecko;
    const update = {
      version: m.version,
      update_link: `https://github.com/${repo}/releases/download/${tag}/alma-connector-${m.version}.xpi`,
      applications: { gecko: { strict_min_version: gecko.strict_min_version } },
    };
    fs.writeFileSync(out, JSON.stringify({ addons: { [gecko.id]: { updates: [update] } } }, null, 2) + "\n");
  ' "$1" "$REPO" "$UPDATES"
  echo "$UPDATES"
}

case "${1:-}:$#" in
  plan:3) plan "$2" "$3" ;;
  sign:2) sign "$2" ;;
  offer:2) offer "$2" ;;
  version:2) version_at "$2" ;;
  *) sed -n '3,26p' "$0"; exit 2 ;;
esac
