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
    range="repos/${node_slug}/compare/${node_commit}...${node_tag_commit}"
    compare_url="https://github.com/${node_slug}/compare/${node_commit:0:12}...${node_tag_commit:0:12}"
    # eCash ships consensus changes, with an activation height, as ordinary
    # releases: ecash-v1.3.0 set a hard fork 11 days ahead. Flag a release
    # that touches consensus code, or whose commit subjects name a consensus
    # change; v1.2.0's rules had no `consensus:` prefix.
    jq_meta='[.status, (.total_commits | tostring), ((.files // []) | length | tostring),
        ([(.files // [])[].filename
          | select(test("^src/(consensus/|pow\\.(cpp|h)$|validation\\.cpp$|(kernel/)?chainparams\\.cpp$|script/interpreter\\.cpp$|deploymentinfo\\.cpp$)"))]
         | join(", "))] | @tsv'
    jq_commits='.commits[] | (.commit.message | split("\n")[0]) as $subject
        | select($subject | test("consensus|hard ?fork|soft ?fork|retarget|difficulty|activat|asert|maturity|replay|fork height"; "i"))
        | "  - `\(.sha[0:8])` \($subject)"'
    flagged=()
    if meta="$(gh api "${range}?per_page=1" --jq "${jq_meta}" 2>&1)" &&
        commits="$(gh api --paginate "${range}?per_page=100" --jq "${jq_commits}" 2>&1)"; then
        IFS=$'\t' read -r status total file_count files <<<"${meta}"
        if [[ "${status}" == diverged ]]; then
            flagged+=("  - not a descendant of the pin (a rebase, ${total} commits): read the release notes")
        fi
        if [[ -n "${files}" ]]; then
            flagged+=("  - touches consensus code: ${files}")
        elif ((file_count >= 300)); then
            flagged+=("  - changes ${file_count}+ files, more than the compare lists: check consensus code by hand")
        fi
        if [[ -n "${commits}" ]]; then
            # Newest first: on a rebase, the node's own commits sit on top of Core's.
            mapfile -t subjects < <(tac <<<"${commits}")
            flagged+=("${subjects[@]:0:12}")
            if ((${#subjects[@]} > 12)); then
                flagged+=("  (and $((${#subjects[@]} - 12)) more matching commits in the compare)")
            fi
        fi
    else
        error="$(grep -o 'gh: .*' <<<"${meta:-} ${commits:-}" | tail -n 1 || true)"
        flagged+=("  - commits of \`${node_tag}\` not checked: the comparison failed (${error:-no answer}); read them by hand")
    fi
    if ((${#flagged[@]} > 0)); then
        printf -- '- ⚠️ **eCash node, consensus change**: newest tag `%s` is `%s`; the lock pins `%s`. Check each activation height against the tip: %s\n' \
            "${node_tag}" "${node_tag_commit:0:12}" "${node_commit:0:12}" "${compare_url}"
        printf '%s\n' "${flagged[@]}"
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
    # The release notes say when an upgrade needs a resync. Collect them from
    # every release after the pinned commit, not only the latest, so a skipped
    # release's resync is not lost.
    pinned_date="$(gh api "repos/${enforcer_slug}/commits/${enforcer_commit}" --jq .commit.committer.date 2>/dev/null || true)"
    pinned_tags="$(git ls-remote --tags "${enforcer_repo}" |
        awk -v c="${enforcer_commit}" '$1 == c { sub("refs/tags/", "", $2); sub("\\^\\{\\}$", "", $2); print $2 }' |
        jq -R . | jq -sc . || echo '[]')"
    jq_upgrading='.[] | select(.draft | not)
        | select(.published_at > "'"${pinned_date:-9999}"'" or .tag_name == "'"${enforcer_tag}"'")
        | select(.tag_name as $t | '"${pinned_tags:-[]}"' | index([$t]) | not)
        | .tag_name as $t | (.body // "") | gsub("\r"; "") | split("\n")[]
        | select(test("^[#*[:space:]]*upgrading"; "i")) | "  - `\($t)`: \(.)"'
    gh api --paginate "repos/${enforcer_slug}/releases?per_page=100" --jq "${jq_upgrading}" 2>/dev/null || true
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
