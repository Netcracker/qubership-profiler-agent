#!/bin/sh
# follow-job.sh NAMESPACE JOB: streams the logs of a Job's pod and exits with
# the Job's outcome: 0 when it completes, 1 when it fails. The Job controller
# creates the pod after helm install returns, and a short run can finish
# before anyone looks, so wait for the pod to leave Pending, not to be Ready.
set -eu
ns="$1"
job="$2"
poll_interval="${FOLLOW_POLL_INTERVAL:-2}"
status_timeout="${FOLLOW_STATUS_TIMEOUT:-300}"
k() { kubectl --namespace "${ns}" "$@"; }
# kubectl waits forever for an API reply by default; a stalled lookup would
# outlive the deadline below. The log stream gets no limit, since it lasts as
# long as the run.
kq() { k --request-timeout=10s "$@"; }

deadline=$(($(date +%s) + 300))
phase=""
while :; do
    # An empty list is the Job controller not having created the pod yet; a
    # failed lookup (no access, no API server) will not fix itself. kubectl
    # writes its diagnostics, warnings included, to stderr, outside the list.
    if ! phases=$(kq get pods -l "job-name=${job}" -o jsonpath='{.items[*].status.phase}'); then
        echo "job/${job}: cannot list its pods" >&2
        exit 1
    fi
    phase=${phases%% *}
    case "${phase}" in
    Running | Succeeded | Failed) break ;;
    esac
    if [ "$(date +%s)" -ge "${deadline}" ]; then
        echo "job/${job}: no pod left Pending in 5 minutes (phase: ${phase:-none})" >&2
        kq describe "job/${job}" >&2 || true
        exit 1
    fi
    sleep "${poll_interval}"
done

# logs -f ends when the container exits OR when the stream drops (for example
# on a VPN reconnect during a 24 h soak). Request Kubernetes log timestamps and
# resume from the last received line's server timestamp so delayed delivery,
# buffered replay, clock skew, or a failed reconnect never skips unseen output.
tsfile=$(mktemp)
trap 'rm -f "${tsfile}"' EXIT
since=""
while :; do
    if [ -n "${since}" ]; then
        k logs -f --timestamps "--since-time=${since}" "job/${job}"
    else
        k logs -f --timestamps "job/${job}"
    fi | while IFS= read -r line || [ -n "${line}" ]; do
        ts=${line%% *}
        case "${ts}" in
        [0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T*)
            printf '%s\n' "${ts}" > "${tsfile}"
            if [ "${ts}" = "${line}" ]; then
                printf '\n'
            else
                printf '%s\n' "${line#* }"
            fi
            ;;
        *)
            printf '%s\n' "${line}"
            ;;
        esac
    done || true
    if [ -s "${tsfile}" ]; then
        since=$(cat "${tsfile}")
    fi

    fail_since=""
    while :; do
        if status=$(kq get "job/${job}" -o jsonpath='{range .status.conditions[?(@.status=="True")]}{.type}{" "}{end}'); then
            fail_since=""
            case " ${status}" in
            *" Complete "*) exit 0 ;;
            *" Failed "*)
                echo "job/${job} failed" >&2
                exit 1
                ;;
            esac
            # Still running: reattach to the log stream.
            sleep "${poll_interval}"
            break
        fi
        now=$(date +%s)
        if [ -z "${fail_since}" ]; then
            fail_since="${now}"
        elif [ "$((now - fail_since))" -ge "${status_timeout}" ]; then
            echo "job/${job}: status lookup failed for ${status_timeout}s; the Job may still be running" >&2
            exit 1
        fi
        sleep "${poll_interval}"
    done
done
