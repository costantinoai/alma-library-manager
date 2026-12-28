#!/usr/bin/env bash
#
# ALMa release — the ONE command that cuts a release, fully local.
#
#   scripts/release.sh 0.22.0            # full release
#   scripts/release.sh 0.22.0 --check    # preflight only, no writes
#   scripts/release.sh 0.22.0 --skip-tests
#
# Replaces the extension/hooks/pre-push hook (per-clone, silent when
# missing) with an explicit, resumable pipeline:
#
#   preflight -> bump -> commit -> tag -> connector -> push ->
#   GitHub release (curated notes) -> upload
#
# The Firefox connector has its own version (extension/manifest.json). When its
# files did not change since the previous release, that release's signed .xpi is
# attached again. When they changed, its version must be higher: it is signed
# from the TAG and offered to installed connectors as an update.
#
# Trust model (deliberate):
#   - The AMO signing key lives ONLY in ~/.config/alma/amo.env (0600).
#     It is never stored with GitHub or any CI. Signing itself happens on
#     addons.mozilla.org (Mozilla issued the key — that counterparty is
#     inherent to shipping a signed Firefox add-on).
#   - GitHub only hosts the repo and the public artifacts; `gh` uses your
#     existing local auth. No repository/CI secrets exist.
#   - The signing toolchain (web-ext) is version-pinned in
#     extension/release.sh to bound local supply-chain exposure.
#
# Resumable: every step is guarded by an "already done?" probe, so
# re-running the same version after a partial failure continues where it
# stopped (AMO signs a given version exactly once — a re-run must reuse
# the signed artifact, not re-sign).
#
# Release notes are a COMMITTED file: docs/releases/v<version>.md must
# exist before you run this. That keeps notes curated, reviewed, and
# versioned instead of ad-hoc.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

REPO="costantinoai/alma-library-manager"
CREDS="$HOME/.config/alma/amo.env"

VERSION="${1:-}"
shift || true
CHECK_ONLY=0
SKIP_TESTS=0
while [ $# -gt 0 ]; do
  case "$1" in
    --check) CHECK_ONLY=1 ;;
    --skip-tests) SKIP_TESTS=1 ;;
    -h|--help) sed -n '2,37p' "$0"; exit 0 ;;
    *) echo "Unknown option: $1"; exit 2 ;;
  esac
  shift
done

[[ "$VERSION" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "Usage: scripts/release.sh X.Y.Z [--check] [--skip-tests]"; exit 2; }
TAG="v$VERSION"
NOTES="docs/releases/$TAG.md"

say()  { printf '\033[1m[release]\033[0m %s\n' "$*"; }
fail() { printf '\033[31m[release] FAIL:\033[0m %s\n' "$*" >&2; exit 1; }

# ---------------------------------------------------------------------------
# Preflight — every gate that must hold before ANY write.
# ---------------------------------------------------------------------------
say "preflight for $TAG"

current_branch="$(git rev-parse --abbrev-ref HEAD)"
[ "$current_branch" = "main" ] || fail "on '$current_branch', releases cut from main"

# Bump commit for THIS version may already exist (resume); otherwise the
# tree must be clean so the bump commit contains exactly the bump. The
# not-yet-committed notes file is the one allowed exception — it is
# committed BY the bump step together with the version files.
dirty="$(git status --porcelain | grep -v "^?? docs/releases/" || true)"
[ -z "$dirty" ] || fail "working tree not clean — commit or stash first:
$dirty"

current_version="$(grep -m1 -E '^version *= *"' pyproject.toml | sed -E 's/^version *= *"([^"]+)".*/\1/')"
if git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
  [ "$current_version" = "$VERSION" ] || fail "tag $TAG exists but pyproject says $current_version — inconsistent state"
  say "tag $TAG already exists — resume mode"
else
  [ "$current_version" != "$VERSION" ] || fail "pyproject already at $VERSION but tag $TAG missing — commit/tag by hand or pick a new version"
fi

[ -f "$NOTES" ] || fail "release notes missing: write $NOTES first (they become the GitHub release body)"
command -v gh >/dev/null || fail "gh (GitHub CLI) not installed"
gh auth status >/dev/null 2>&1 || fail "gh not authenticated"
command -v npx >/dev/null || fail "npx (Node) not installed"
command -v docker >/dev/null || say "note: docker not found — fine, GHCR build runs on GitHub"

# The frontend tests (jsdom) load ES modules through require(): an older Node
# fails them only after the whole backend suite has run.
node_major="$(node -p 'process.versions.node.split(".")[0]' 2>/dev/null || echo 0)"
[ "$SKIP_TESTS" -eq 1 ] || git rev-parse -q --verify "refs/tags/$TAG" >/dev/null || [ "$node_major" -ge 22 ] || fail "Node $node_major found; the frontend tests need Node 22 or newer (e.g. nvm use 22)"

# The connector: compare it with the previous release (in resume mode, the one
# before the tag) and check now that its signed file can be had.
REF=HEAD
BEFORE=HEAD
if git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then REF="$TAG"; BEFORE="$TAG^"; fi
BASE="$(git describe --tags --abbrev=0 --match 'v[0-9]*' "$BEFORE")" || fail "no previous release tag found"
CONNECTOR="$(extension/release.sh plan "$BASE" "$REF")" || fail "connector not ready to release"
CONNECTOR_VERSION="$(extension/release.sh version "$REF")"
XPI="dist/alma-connector-$CONNECTOR_VERSION.xpi"
if [ "$CONNECTOR" = sign ]; then
  [ -f "$CREDS" ] || fail "AMO credentials missing: $CREDS"
  say "connector $CONNECTOR_VERSION: changed since $BASE, will be signed"
else
  gh release view "$BASE" --repo "$REPO" --json assets --jq '.assets[].name' | grep -qxF "$(basename "$XPI")" \
    || fail "release $BASE has no $(basename "$XPI") to attach again"
  say "connector $CONNECTOR_VERSION: unchanged since $BASE, its signed file is attached again"
fi

say "preflight OK"
[ "$CHECK_ONLY" -eq 1 ] && { say "--check: stopping before any writes"; exit 0; }

# ---------------------------------------------------------------------------
# Tests — the release gate. Full backend suite + frontend typecheck/tests.
# ---------------------------------------------------------------------------
if [ "$SKIP_TESTS" -eq 1 ]; then
  say "SKIPPING tests (--skip-tests)"
elif git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
  say "resume mode — tests already gated this version, skipping"
else
  say "backend suite (four local test processes)…"
  .venv/bin/python scripts/test_local.py full --workers 4 || fail "backend suite red"
  say "frontend typecheck + tests…"
  # `npm run typecheck`, NOT bare `npx tsc --noEmit`: tsconfig.json is a
  # references-only project ("files": []), so the bare form type-checks NOTHING
  # and exits 0. This gate was vacuous until 2026-07-28 — see CLAUDE.md
  # "Verification Before Done".
  (cd frontend && npm run typecheck && npx vitest run) || fail "frontend red"
fi

# ---------------------------------------------------------------------------
# Bump + commit + tag (skipped entirely in resume mode).
# ---------------------------------------------------------------------------
if ! git rev-parse -q --verify "refs/tags/$TAG" >/dev/null; then
  say "bumping to $VERSION"
  sed -i -E "s/^version = \"[^\"]+\"/version = \"$VERSION\"/" pyproject.toml
  git add pyproject.toml "$NOTES"
  # A new connector is offered to installed ones through the docs site, which
  # the push of main publishes.
  if [ "$CONNECTOR" = sign ]; then git add "$(extension/release.sh offer "$TAG")"; fi
  git commit -m "chore(release): $TAG"
  git tag "$TAG"
  say "committed + tagged $TAG"
fi

# ---------------------------------------------------------------------------
# Connector — signed FROM THE TAG when it changed, else the file users already
# have. A signed file already in dist/ is reused on resume (AMO refuses to sign
# a version twice).
# ---------------------------------------------------------------------------
if [ "$CONNECTOR" = reuse ]; then
  say "fetching connector $CONNECTOR_VERSION from $BASE"
  gh release download "$BASE" --repo "$REPO" --pattern "$(basename "$XPI")" --dir dist --clobber \
    || fail "could not download the signed connector from $BASE"
elif [ -f "$XPI" ]; then
  say "signed connector already present: $XPI (resume)"
else
  say "building + signing connector $CONNECTOR_VERSION from $TAG"
  extension/release.sh sign "$TAG" || fail "connector build/sign failed"
fi
[ -f "$XPI" ] || fail "expected artifact missing: $XPI"

# ---------------------------------------------------------------------------
# Publish — push, then release + artifact. Each step no-ops when done.
# ---------------------------------------------------------------------------
say "pushing main + $TAG (triggers the GHCR image build)"
git push origin main "$TAG"

if gh release view "$TAG" --repo "$REPO" >/dev/null 2>&1; then
  say "release $TAG exists — syncing notes + artifact"
  gh release edit "$TAG" --repo "$REPO" --notes-file "$NOTES"
else
  gh release create "$TAG" --repo "$REPO" --title "$TAG" --notes-file "$NOTES"
fi
gh release upload "$TAG" "$XPI" --repo "$REPO" --clobber

say "done: https://github.com/$REPO/releases/tag/$TAG"
say "next: watch the GHCR build (gh run list --workflow=docker-publish.yml),"
say "      then deploy with scripts/deploy-prod.sh $VERSION"
