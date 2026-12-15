#!/bin/sh
set -eu

cd /xk6

# SCENARIO picks the script: scenario.js (write fleet, default) or
# query-scenario.js (T6 read load, doc/soak-runs.md).
SCENARIO="${SCENARIO:-scenario.js}"

# WORKLOAD_PROFILE names a file in profiles/ that sets every workload knob of
# the scenario (docs/design/load-generator-deployment.md §6). A knob already
# set in the environment wins over the profile. Without a profile, the
# environment must set every knob itself; the scenario refuses to start on a
# missing one either way.
if [ -n "${WORKLOAD_PROFILE:-}" ]; then
    case "${WORKLOAD_PROFILE}" in
    *[!a-z0-9-]*)
        echo "WORKLOAD_PROFILE=${WORKLOAD_PROFILE}: names use lowercase letters, digits, and hyphens" >&2
        exit 2
        ;;
    esac
    profile="profiles/${WORKLOAD_PROFILE}.env"
    if [ ! -f "${profile}" ]; then
        echo "WORKLOAD_PROFILE=${WORKLOAD_PROFILE} does not exist; known profiles:" >&2
        ls profiles | sed -n 's/\.env$//p' >&2
        exit 2
    fi
    cr=$(printf '\r')
    while IFS= read -r line || [ -n "${line}" ]; do
        line="${line%"${cr}"}"
        case "${line}" in
        '' | '#'*) continue ;;
        esac
        key="${line%%=*}"
        value="${line#*=}"
        case "${key}" in
        '' | [!A-Z]* | *[!A-Z0-9_]*)
            echo "${profile}: not a KEY=VALUE line: ${line}" >&2
            exit 2
            ;;
        esac
        # The key matched [A-Z][A-Z0-9_]* above, so eval sees a plain name.
        eval "current=\${${key}:-}"
        if [ -z "${current}" ]; then
            export "${key}=${value}"
        fi
    done <"${profile}"
fi

echo "k6 REST API on :6565; scenario ${SCENARIO}; mode ${MODE:-controlled}; profile ${WORKLOAD_PROFILE:-none}"
echo "PODS_PER_VU=${PODS_PER_VU:-unset} VUS=${VUS:-1} MAX_VUS=${MAX_VUS:-600} DURATION=${DURATION:-2h} TESTID=${TESTID:-dev}"

# shellcheck disable=SC2086 # the remote-write flag is intentionally word-split
exec ./k6 run --address 0.0.0.0:6565 \
    ${K6_PROMETHEUS_RW_SERVER_URL:+-o experimental-prometheus-rw} \
    --summary-mode=full "scripts/${SCENARIO}"
