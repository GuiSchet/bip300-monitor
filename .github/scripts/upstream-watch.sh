#!/usr/bin/env bash
# Report upstream releases newer than a lock's pins, which Dependabot cannot
# read: the eCash node (newest ecash-v* tag), the enforcer (latest GitHub
# release), and the Postgres and NATS images (newest tag in the locked line).
# Prints one Markdown list item per finding and nothing when the lock is
# current. Needs git, curl, jq and an authenticated gh.
# The backticks in the printf formats are Markdown, not command substitution.
# shellcheck disable=SC2016
set -euo pipefail
REPOSITORY_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)"
readonly REPOSITORY_ROOT
lock="${1:-${REPOSITORY_ROOT}/deployments/ecash/VERSIONS.mainnet.lock.example}"
[[ -r "${lock}" ]] || { echo "cannot read ${lock}" >&2; exit 1; }

# Read KEY=value without sourcing the lock.
lock_value() {
    local value
    value="$(sed -n "s/^$1=//p" "${lock}" | tail -n 1)"
    [[ -n "${value}" ]] || { echo "${lock}: $1 is missing" >&2; exit 1; }
    printf '%s\n' "${value}"
}

# Commit a tag points to, peeled through an annotated tag.
tag_commit() {
    git ls-remote --tags "$1" "refs/tags/$2" "refs/tags/$2^{}" |
        sort -k2 | tail -n 1 | cut -f1
}

# Newest Docker Hub tag of an official image whose name matches a regex.
newest_hub_tag() {
    curl --fail --silent --show-error --max-time 30 \
        "https://hub.docker.com/v2/namespaces/library/repositories/$1/tags?name=$2&page_size=100" |
        jq -r '.results[].name' | grep -E "$3" | sort -V | tail -n 1
}

node_repo="$(lock_value ECASH_NODE_REPO)"
node_commit="$(lock_value ECASH_NODE_COMMIT)"
node_tag="$(git ls-remote --tags --refs "${node_repo}" 'refs/tags/ecash-v*' |
    sed 's|.*refs/tags/||' | sort -V | tail -n 1)"
[[ -n "${node_tag}" ]] || { echo "no ecash-v* tag in ${node_repo}" >&2; exit 1; }
node_tag_commit="$(tag_commit "${node_repo}" "${node_tag}")"
if [[ "${node_tag_commit}" != "${node_commit}" ]]; then
    node_slug="${node_repo#https://github.com/}"
    node_slug="${node_slug%.git}"
    # eCash ships consensus changes, with an activation height, as ordinary
    # releases: ecash-v1.3.0 set a hard fork 11 days ahead.
    consensus="$(gh api "repos/${node_slug}/compare/${node_commit}...${node_tag_commit}" \
        --jq '.commits[] | select(.commit.message | test("^consensus"; "i"))
              | "  - `\(.sha[0:8])` \(.commit.message | split("\n")[0])"')"
    if [[ -n "${consensus}" ]]; then
        printf -- '- ⚠️ **eCash node, consensus change**: newest tag `%s` is `%s`; the lock pins `%s`. Check each activation height against the tip: https://github.com/%s/compare/%s...%s\n%s\n' \
            "${node_tag}" "${node_tag_commit:0:12}" "${node_commit:0:12}" \
            "${node_slug}" "${node_commit:0:12}" "${node_tag_commit:0:12}" "${consensus}"
    else
        printf -- '- **eCash node**: newest tag `%s` is `%s`; the lock pins `%s`.\n' \
            "${node_tag}" "${node_tag_commit:0:12}" "${node_commit:0:12}"
    fi
fi

enforcer_repo="$(lock_value ENFORCER_REPO)"
enforcer_commit="$(lock_value ENFORCER_COMMIT)"
enforcer_slug="${enforcer_repo#https://github.com/}"
enforcer_slug="${enforcer_slug%.git}"
enforcer_tag="$(gh api "repos/${enforcer_slug}/releases/latest" --jq .tag_name)"
enforcer_tag_commit="$(tag_commit "${enforcer_repo}" "${enforcer_tag}")"
if [[ "${enforcer_tag_commit}" != "${enforcer_commit}" ]]; then
    printf -- '- **Enforcer**: latest release `%s` is `%s`; the lock pins `%s`.\n' \
        "${enforcer_tag}" "${enforcer_tag_commit:0:12}" "${enforcer_commit:0:12}"
    # The release notes say when an upgrade needs a resync.
    gh api "repos/${enforcer_slug}/releases/tags/${enforcer_tag}" --jq '.body' |
        tr -d '\r' | grep -i '^upgrading' | sed 's/^/  - /' || true
fi

# POSTGRES_IMAGE=docker.io/library/postgres:18.7-alpine@sha256:...
postgres_tag="$(lock_value POSTGRES_IMAGE | sed -E 's/^[^:]+:([^@]+)@.*/\1/')"
postgres_major="${postgres_tag%%.*}"
postgres_newest="$(newest_hub_tag postgres "${postgres_major}." "^${postgres_major}\.[0-9]+-alpine$")"
if [[ -n "${postgres_newest}" && "${postgres_newest}" != "${postgres_tag}" ]]; then
    printf -- '- **Postgres**: `postgres:%s` is out; the lock pins `%s`.\n' \
        "${postgres_newest}" "${postgres_tag}"
fi

# NATS_IMAGE=docker.io/library/nats:2.14.10-alpine@sha256:...
nats_tag="$(lock_value NATS_IMAGE | sed -E 's/^[^:]+:([^@]+)@.*/\1/')"
nats_major="${nats_tag%%.*}"
nats_newest="$(newest_hub_tag nats "${nats_major}." "^${nats_major}\.[0-9]+\.[0-9]+-alpine$")"
if [[ -n "${nats_newest}" && "${nats_newest}" != "${nats_tag}" ]]; then
    printf -- '- **NATS**: `nats:%s` is out; the lock pins `%s`.\n' \
        "${nats_newest}" "${nats_tag}"
fi
# A patch of the pinned minor line, so it is not missed behind a newer minor.
nats_minor="$(sed -E 's/^([0-9]+\.[0-9]+)\..*/\1/' <<<"${nats_tag}")"
nats_patch="$(newest_hub_tag nats "${nats_minor}." "^${nats_minor//./\\.}\.[0-9]+-alpine$")"
if [[ -n "${nats_patch}" && "${nats_patch}" != "${nats_tag}" && "${nats_patch}" != "${nats_newest}" ]]; then
    printf -- '- **NATS**: patch `nats:%s` is out for the pinned `%s` line; the lock pins `%s`.\n' \
        "${nats_patch}" "${nats_minor}" "${nats_tag}"
fi
