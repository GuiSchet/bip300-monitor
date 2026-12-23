#!/usr/bin/env bash
# Check that the eCash mainnet monitor follows the network, from outside: the
# public Observatory's tip, the node tip it saw, its tip's block time, and a
# public Esplora explorer. Prints `STATE=ok|alert|hold`, then one Markdown list
# item per problem, then `NOTE: ...` lines for what could not be checked.
#   alert: a problem below; the workflow opens or updates its issue.
#   ok:    every check ran and each lag is at most CLEAR_THRESHOLD blocks; the
#          workflow closes the issue.
#   hold:  in between, or a check could not run; nothing changes.
# Problems:
#   - the node or the Observatory more than LAG_THRESHOLD blocks behind the
#     explorer, or the Observatory that far behind the node;
#   - the node's tip not on the explorer's chain;
#   - the tip mined more than TIP_AGE_LIMIT seconds ago, which needs no
#     explorer: a node stuck at a consensus change, or a stalled network;
#   - an Observatory API that does not answer, or answers without a tip.
# Needs curl, jq and GNU date.
# The backticks in the printf formats are Markdown, not command substitution.
# shellcheck disable=SC2016
set -euo pipefail

api="${OBSERVATORY_API:-https://api-mainnet.drivechain-observatory.xyz}"
explorer_api="${EXPLORER_API:-https://explorer.ecash.ninja/api}"
lag_threshold="${LAG_THRESHOLD:-6}"
clear_threshold="${CLEAR_THRESHOLD:-2}"
tip_age_limit="${TIP_AGE_LIMIT:-10800}"
# Decimal only: Bash reads a leading zero as octal.
for value in "${lag_threshold}" "${clear_threshold}" "${tip_age_limit}"; do
    [[ "${value}" =~ ^-?(0|[1-9][0-9]*)$ ]] || {
        echo "LAG_THRESHOLD, CLEAR_THRESHOLD and TIP_AGE_LIMIT must be decimal integers" >&2
        exit 1
    }
done

error_file="$(mktemp)"
trap 'rm -f "${error_file}"' EXIT

# The body on stdout, curl's messages in error_file: a retry that succeeds
# still leaves the failed attempts' messages there, not in the body.
fetch() {
    curl --fail --silent --show-error --max-time 30 --retry 2 --retry-delay 5 "$1" 2>"${error_file}"
}
last_error() { tail -n 1 "${error_file}"; }
# A JSON field, or nothing when the body is not JSON or lacks it.
field() { jq -r "$1 // empty" 2>/dev/null <<<"$2" || true; }

state=ok
problems=()
notes=()
alert() {
    state=alert
    problems+=("$1")
}
hold() {
    [[ "${state}" != ok ]] || state=hold
    notes+=("$1")
}
# Alert above LAG_THRESHOLD, hold above CLEAR_THRESHOLD.
lag() { # blocks message
    if (($1 > lag_threshold)); then
        alert "$2"
    elif (($1 > clear_threshold)); then
        hold "a lag of $1 blocks is between the thresholds: ${2#- }"
    fi
}
report() {
    echo "STATE=${state}"
    if ((${#problems[@]} > 0)); then printf '%s\n' "${problems[@]}"; fi
    if ((${#notes[@]} > 0)); then printf 'NOTE: %s\n' "${notes[@]}"; fi
}

if ! info="$(fetch "${api}/api/v1/chain-info")"; then
    alert "- **Observatory API down**: \`${api}/api/v1/chain-info\` did not answer: $(last_error)"
    report
    exit 0
fi
tip="$(field '.context.branch.tip_height' "${info}")"
node="$(field '.context.branch.node_tip_height' "${info}")"
node_hash="$(field '.context.branch.node_tip_hash' "${info}")"
if [[ ! "${tip}" =~ ^[0-9]+$ ]]; then
    alert "- **Observatory API down**: \`${api}/api/v1/chain-info\` answered without a tip height."
    report
    exit 0
fi
[[ "${node}" =~ ^[0-9]+$ ]] || {
    node=""
    hold "chain-info reports no node tip."
}
[[ "${node_hash}" =~ ^[0-9a-f]{64}$ ]] || node_hash=""

# The tip's age needs no explorer, so it still catches a node stuck at a fork
# when the explorer is down or stuck there too.
tip_time=""
if network="$(fetch "${api}/api/v1/network")"; then
    tip_time="$(date -u -d "$(field '.tip.block_time' "${network}")" +%s 2>/dev/null || true)"
fi
if [[ "${tip_time}" =~ ^[0-9]+$ ]]; then
    age=$(($(date -u +%s) - tip_time))
    if ((age > tip_age_limit)); then
        alert "- **Tip not advancing**: the Observatory's tip, block ${tip}, was mined $((age / 3600)) h $((age % 3600 / 60)) min ago. Either the node is stuck (a consensus change in a newer \`ecash-v*\` tag, or no peers) or the whole network has stalled: compare with the explorer."
    fi
else
    hold "could not read the tip's block time from \`${api}/api/v1/network\`."
fi

explorer="$(fetch "${explorer_api}/blocks/tip/height")" || explorer=""
[[ "${explorer}" =~ ^[0-9]+$ ]] || explorer=""
if [[ -z "${explorer}" ]]; then
    hold "the explorer \`${explorer_api}\` did not answer: only the tip age and the Observatory against its node were checked."
elif [[ -n "${node}" ]] && ((lag_threshold > 0 && node - explorer > lag_threshold)); then
    hold "the explorer is at ${explorer}, $((node - explorer)) blocks behind the node: it may be stuck, so it was not used."
    explorer=""
fi

if [[ -n "${explorer}" ]]; then
    lag $((explorer - tip)) "- **Observatory behind the network**: its tip is ${tip} and the explorer is at ${explorer}, $((explorer - tip)) blocks ahead."
    if [[ -n "${node}" ]]; then
        lag $((explorer - node)) "- **Node behind the network**: the node is at ${node} and the explorer at ${explorer}, $((explorer - node)) blocks ahead. Check for a consensus change in a newer \`ecash-v*\` tag, and the node's peers and logs."
    fi
fi
if [[ -n "${node}" ]]; then
    lag $((node - tip)) "- **Observatory behind its node**: the node is at ${node} and the Observatory at ${tip}, $((node - tip)) blocks behind. Check the enforcer, the extractor and the Observatory sync."
fi

# Same height, different block: the node follows another chain. A block race
# at the tip resolves within a block, so alert once the explorer has built two
# blocks on its own.
if [[ -n "${explorer}" && -n "${node}" && -n "${node_hash}" ]] && ((explorer >= node)); then
    explorer_hash="$(fetch "${explorer_api}/block-height/${node}")" || explorer_hash=""
    if [[ ! "${explorer_hash}" =~ ^[0-9a-f]{64}$ ]]; then
        hold "could not read the explorer's block ${node} to compare chains."
    elif [[ "${explorer_hash}" != "${node_hash}" ]]; then
        if ((explorer - node >= 2)); then
            alert "- **Node on another chain**: at height ${node} the node has \`${node_hash}\` and the explorer \`${explorer_hash}\`. Check for a consensus change in a newer \`ecash-v*\` tag."
        else
            hold "at height ${node} the node and the explorer have different blocks; a block race resolves within a block."
        fi
    fi
fi

report
echo "Observatory ${tip}, node ${node:-unknown}, explorer ${explorer:-unknown}, tip time ${tip_time:-unknown}." >&2
