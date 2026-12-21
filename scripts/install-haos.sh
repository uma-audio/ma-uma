#!/usr/bin/env bash
set -euo pipefail

usage() {
    echo "Usage: $0 [--restart] [-p PORT] [USER@]HOST"
    echo "Pin Music Assistant DEV SERVER to the public GitHub commit checked out here."
}

ssh_options=(-T)
restart=false
while (( $# )); do
    case "$1" in
        --restart) restart=true ;;
        -p)
            if [[ ! ${2:-} =~ ^[0-9]{1,5}$ ]] || (( 10#$2 < 1 || 10#$2 > 65535 )); then
                usage >&2
                exit 2
            fi
            ssh_options+=(-p "$2")
            shift
            ;;
        -h|--help) usage; exit 0 ;;
        -*) usage >&2; exit 2 ;;
        *) break ;;
    esac
    shift
done
[[ $# == 1 && -n $1 ]] || { usage >&2; exit 2; }

cd "$(dirname "$0")/.."
commit=$(git rev-parse --verify HEAD)
changes=$(git status --porcelain --untracked-files=all -- uma/)
if [[ -n $changes ]]; then
    echo "Local changes in uma/. Commit and push them before installing." >&2
    exit 1
fi

origin=$(git remote get-url origin)
if [[ ! $origin =~ ^(https://github\.com/|git@github\.com:|ssh://git@github\.com/)([a-zA-Z0-9-]+/[a-zA-Z0-9._-]+)$ ]]; then
    echo "Expected a GitHub origin for this checkout." >&2
    exit 1
fi
repo=${BASH_REMATCH[2]%.git}
# The app fetches public GitHub sources on startup. Check without local credentials.
url="https://raw.githubusercontent.com/$repo/$commit/uma/manifest.json"
if ! status=$(curl -qfsS --max-time 20 -o /dev/null -w '%{http_code}' "$url") || [[ $status != 200 ]]; then
    echo "Cannot read uma/manifest.json at $repo@$commit. Check that the commit is public." >&2
    exit 1
fi

ssh "${ssh_options[@]}" -- "$1" bashio /dev/stdin "$repo@$commit" "$restart" <<'REMOTE'
set -euo pipefail
provider=$1
restart=$2

# Terminal & SSH includes Bashio. Keep the Supervisor connection on the HAOS host.
apps=$(bashio::api.supervisor GET /addons)
slug=$(jq -er '
    [.addons[] | .slug | select(endswith("_music_assistant_dev"))]
    | if length == 1 then .[0] else error("Expected one installed Music Assistant DEV SERVER app") end
' <<<"$apps")
if "$restart" && jq -e 'any(.addons[];
    (.slug | test("_music_assistant(_beta|_nightly)?$")) and .state == "started"
)' <<<"$apps" >/dev/null; then
    echo "Stop the other Music Assistant app before starting DEV SERVER." >&2
    exit 1
fi

info=$(bashio::api.supervisor GET "/addons/$slug/info")
body=$(jq -ec --arg provider "$provider" '
    .options
    | if type != "object" or length == 0 then error("Cannot read DEV SERVER options")
      elif .safe_mode then error("Disable safe mode in DEV SERVER to load providers")
      else {options: (. + {provider_repo: $provider})} end
' <<<"$info")
bashio::api.supervisor POST "/addons/$slug/options" "$body" >/dev/null
echo "DEV SERVER provider repository set to $provider"
if "$restart"; then
    if [[ $(jq -r .state <<<"$info") == stopped ]]; then
        ha apps start "$slug"
    else
        ha apps restart "$slug"
    fi
else
    echo "Start or restart Music Assistant DEV SERVER to fetch this commit."
fi
REMOTE
