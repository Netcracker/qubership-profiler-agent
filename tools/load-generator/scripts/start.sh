#!/bin/sh
set -eu

# XK6_DIR lets the entrypoint test run the script outside the image.
cd "${XK6_DIR:-/xk6}"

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
        # A knob set to an empty string stays empty, so the scenario rejects
        # it instead of the profile filling it in.
        eval "current=\${${key}+set}"
        if [ -z "${current}" ]; then
            export "${key}=${value}"
        fi
    done <"${profile}"
fi

echo "k6 REST API on :6565; scenario ${SCENARIO}; profile ${WORKLOAD_PROFILE:-none}; DURATION=${DURATION:-2h} TESTID=${TESTID:-dev}"
# The query scenario sizes its own VUs; MODE and the fleet apply to scenario.js.
if [ "${SCENARIO}" = scenario.js ]; then
    case "${MODE:-controlled}" in
    constant) fleet="${VUS:-1} fleets from the start" ;;
    *) fleet="0 fleets until the orchestrator scales them, at most ${MAX_VUS:-600}" ;;
    esac
    echo "mode ${MODE:-controlled}: ${fleet}; PODS_PER_VU=${PODS_PER_VU:-unset}"
fi

# shellcheck disable=SC2086 # the remote-write flag is intentionally word-split
exec ./k6 run --address 0.0.0.0:6565 \
    ${K6_PROMETHEUS_RW_SERVER_URL:+-o experimental-prometheus-rw} \
    --summary-mode=full "scripts/${SCENARIO}"
