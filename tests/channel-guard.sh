#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
sha=743d3d4716f1a27a23cfc444283f5b05b097c76d
stamp=2026-12-06T15:14:19Z
probe() (
 source ./install.sh
 parse_args upgrade "$1"
 NODE_DOWNLOADED=1; CLI_DOWNLOADED=1
 NODE_BUILD="xboard-node $2 (built ${4:-$stamp})"; CLI_BUILD="xbctl ${3:-$2} (built ${4:-$stamp})"
 TMP_DIR=$(mktemp -d)
 run_staged(){ echo "  xbctl menu"; }
 curl(){ [[ $2 == "https://raw.githubusercontent.com/devilsx-cli/Xboard-Node/$sha/install.sh" ]] || exit 91; cp ./install.sh "$4"; }
 stage_release_menu
 if [[ $1 == dev ]]; then cmp ./install.sh "$TMP_DIR/menu.sh"; else [[ ! -e $TMP_DIR/menu.sh ]]; fi
)
reject(){ if probe "$@"; then echo "accepted wrong pair: $1" >&2; exit 1; fi; }
reject dev "$sha"
reject stable "$sha-dev"
reject dev broken-dev
reject stable "${sha%?}e"
reject stable "$sha" "$sha" 2000-01-01T00:00:00Z
reject dev "$sha-dev" "$sha"
probe stable "$sha"
probe dev "$sha-dev"
# Wrong files must not reach their version commands, let alone stop a service.
for target in stage_binary stage_xbctl; do
 rc=0; sentinel=$(mktemp -d); marker=$sentinel/executed
 (
  source ./install.sh
  parse_args upgrade stable
  ARCH=amd64; TMP_DIR=$(mktemp -d)
  curl(){ echo invalid > "$4"; }
  run_staged(){ touch "$marker"; exit 92; }
  "$target"
 ) || rc=$?
 [[ $rc == 1 && ! -e $marker ]] || { echo "untrusted asset reached execution: $target ($rc)" >&2; exit 1; }
 rmdir "$sentinel"
done
# Never dispatch the old publishing workflow, even for a matching release tag.
workflow=.github/workflows/ci.yml
grep -Eq "^  workflow_dispatch:" "$workflow"
grep -Eq "^  contents: read$" "$workflow"
if grep -Eiq "(^[[:space:]]*(push:|pull_request:|release:|tags:)|: write|docker|ghcr|action-gh-release|gh release|git push|upload-artifact|tag_name|make_latest)" "$workflow"; then
 echo "preview CI may publish or run on push" >&2; exit 1
fi
printf "release guard OK\n"
