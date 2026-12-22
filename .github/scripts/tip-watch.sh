#!/usr/bin/env bash
# Compare the mainnet tip the public Observatory reports, and the node tip it saw,
# with a public explorer. Prints one line `STATE=ok|alert|hold`, then a Markdown
# list of findings:
#   alert: the node or the Observatory is more than LAG_THRESHOLD blocks behind,
#          or the Observatory API did not answer;
#   ok:    every lag that could be measured is at most CLEAR_THRESHOLD blocks;
#   hold:  in between, or the explorer did not answer, so nothing changes.
# Needs curl and jq.
# The backticks in the printf formats are Markdown, not command substitution.
# shellcheck disable=SC2016
set -euo pipefail

api="${OBSERVATORY_API:-https://api-mainnet.drivechain-observatory.xyz}"
explorer_url="${EXPLORER_TIP_URL:-https://explorer.ecash.ninja/api/blocks/tip/height}"
lag_threshold="${LAG_THRESHOLD:-6}"
clear_threshold="${CLEAR_THRESHOLD:-2}"
[[ "${lag_threshold}" =~ ^-?[0-9]+$ && "${clear_threshold}" =~ ^-?[0-9]+$ ]] ||
    { echo "LAG_THRESHOLD and CLEAR_THRESHOLD must be integers" >&2; exit 1; }

fetch() {
    curl --fail --silent --show-error --max-time 30 --retry 2 --retry-delay 5 "$1"
}

if ! info="$(fetch "${api}/api/v1/chain-info" 2>&1)"; then
    printf 'STATE=alert\n- **Observatory API**: `%s/api/v1/chain-info` did not answer: %s\n' "${api}" "${info}"
    exit 0
fi
tip="$(jq -r '.context.branch.tip_height // empty' <<<"${info}")"
node="$(jq -r '.context.branch.node_tip_height // empty' <<<"${info}")"
if [[ ! "${tip}" =~ ^[0-9]+$ ]]; then
    printf 'STATE=alert\n- **Observatory API**: `chain-info` answered without a tip height.\n'
    exit 0
fi
[[ "${node}" =~ ^[0-9]+$ ]] || node=""
explorer="$(fetch "${explorer_url}" 2>/dev/null || true)"
[[ "${explorer}" =~ ^[0-9]+$ ]] || explorer=""

state=ok
findings=()
consider() { # name lag message
    if ((${2} > lag_threshold)); then
        state=alert
        findings+=("${3}")
    elif ((${2} > clear_threshold)) && [[ "${state}" == ok ]]; then
        state=hold
    fi
}
if [[ -n "${explorer}" && -n "${node}" ]]; then
    consider node $((explorer - node)) "- **Node behind the network**: the node is at ${node} and \`${explorer_url}\` at ${explorer}, $((explorer - node)) blocks ahead. Check for a consensus change in a newer \`ecash-v*\` tag and the node's peers and logs."
elif [[ -n "${explorer}" ]]; then
    consider observatory $((explorer - tip)) "- **Observatory behind the network**: its tip is ${tip} and \`${explorer_url}\` is at ${explorer}; it reports no node tip."
fi
if [[ -n "${node}" ]]; then
    consider pipeline $((node - tip)) "- **Observatory behind its node**: the node is at ${node} and the Observatory at ${tip}, $((node - tip)) blocks behind. Check the enforcer, the extractor and the Observatory sync."
fi
if [[ -z "${explorer}" && "${state}" == ok ]]; then
    state=hold
fi

echo "STATE=${state}"
if ((${#findings[@]} > 0)); then
    printf '%s\n' "${findings[@]}"
fi
echo "Observatory ${tip}, node ${node:-unknown}, explorer ${explorer:-unknown}." >&2
