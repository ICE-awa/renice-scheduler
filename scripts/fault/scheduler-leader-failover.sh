#!/usr/bin/env bash
set -Eeuo pipefail

# Git Bash 会把以 / 开头的 etcd key 当作 Windows 路径改写。
# Linux 会忽略这个 MSYS 专用变量，因此可以在两种环境共用同一脚本。
export MSYS_NO_PATHCONV=1

NAMESPACE="${NAMESPACE:-renice-scheduler}"
API_BASE_URL="${API_BASE_URL:-}"
LOCAL_PORT="${LOCAL_PORT:-18080}"
ADMIN_API_KEY="${ADMIN_API_KEY:-}"
TARGET_URL="${TARGET_URL:-}"
CONFIRM_SCHEDULER_DELETE="${CONFIRM_SCHEDULER_DELETE:-}"
TASK_TIMEOUT_SECONDS="${TASK_TIMEOUT_SECONDS:-20}"
RETRY_BACKOFF_SECONDS="${RETRY_BACKOFF_SECONDS:-1}"
WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-180}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-1}"
API_QUERY_TIMEOUT_SECONDS="${API_QUERY_TIMEOUT_SECONDS:-5}"
ETCD_POD="${ETCD_POD:-}"
ELECTION_PREFIX="${ELECTION_PREFIX:-/election/scheduler/}"
OUTPUT_ROOT="${OUTPUT_ROOT:-tmp/fault-scheduler-failover}"

PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""
AUTO_PORT_FORWARD="false"
CONTROL_API_POD=""
FAULT_INJECTED="false"
FAILURE_HANDLING="false"
POD_DELETE_CONFIRMED="false"
POD_DELETE_STATE="not_requested"
POD_DELETE_ERROR=""

execution_id=""
idempotency_key=""
output_dir=""
OLD_LEADER_ID=""
OLD_LEADER_UID=""
NEW_LEADER_ID=""
NEW_LEADER_UID=""
NEW_LEADER_OBSERVED_AT=""
FIRST_ATTEMPT_ID=""
FIRST_WORKER_ID=""
FIRST_FENCING_TOKEN=""
BEFORE_DETAIL=""
FINAL_DETAIL=""
FINAL_STATUS=""
ATOMIC_WRITE_ERROR=""

log() {
	printf '[%s] %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*"
}

fail() {
	if [[ "$FAULT_INJECTED" == "true" ]]; then
		fail_after_injection "$*"
	fi
	printf 'ERROR: %s\n' "$*" >&2
	exit 1
}

require_command() {
	command -v "$1" >/dev/null 2>&1 || fail "missing required command: $1"
}

require_positive_integer() {
	local name="$1"
	local value="$2"
	[[ "$value" =~ ^[1-9][0-9]*$ ]] ||
		fail "${name} must be a positive integer, got ${value}"
}

stop_port_forward() {
	if [[ -n "$PORT_FORWARD_PID" ]]; then
		kill "$PORT_FORWARD_PID" >/dev/null 2>&1 || true
		wait "$PORT_FORWARD_PID" >/dev/null 2>&1 || true
		PORT_FORWARD_PID=""
	fi
	if [[ -n "$PORT_FORWARD_LOG" ]]; then
		rm -f "$PORT_FORWARD_LOG"
		PORT_FORWARD_LOG=""
	fi
}

cleanup() {
	local exit_code=$?
	trap - ERR
	trap '' INT TERM
	set +Ee
	stop_port_forward
	exit "$exit_code"
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

for command_name in curl jq kubectl date mktemp mv rm; do
	require_command "$command_name"
done

[[ -n "$ADMIN_API_KEY" ]] || fail "ADMIN_API_KEY is required"
[[ -n "$TARGET_URL" ]] || fail "TARGET_URL is required"
[[ "$CONFIRM_SCHEDULER_DELETE" == "yes" ]] ||
	fail "set CONFIRM_SCHEDULER_DELETE=yes to allow deleting the elected Scheduler Pod"
case "$TARGET_URL" in
	http://* | https://*) ;;
	*) fail "TARGET_URL must start with http:// or https://" ;;
esac

require_positive_integer "LOCAL_PORT" "$LOCAL_PORT"
require_positive_integer "TASK_TIMEOUT_SECONDS" "$TASK_TIMEOUT_SECONDS"
require_positive_integer "RETRY_BACKOFF_SECONDS" "$RETRY_BACKOFF_SECONDS"
require_positive_integer "WAIT_TIMEOUT_SECONDS" "$WAIT_TIMEOUT_SECONDS"
require_positive_integer "POLL_INTERVAL_SECONDS" "$POLL_INTERVAL_SECONDS"
require_positive_integer "API_QUERY_TIMEOUT_SECONDS" "$API_QUERY_TIMEOUT_SECONDS"

date -u -d '1970-01-01T00:00:00Z' +'%s%3N' >/dev/null 2>&1 ||
	fail "GNU date is required"

start_api_port_forward() {
	local resource="$1"

	stop_port_forward
	PORT_FORWARD_LOG="$(mktemp)"
	kubectl -n "$NAMESPACE" port-forward \
		"$resource" "${LOCAL_PORT}:8080" \
		>"$PORT_FORWARD_LOG" 2>&1 &
	PORT_FORWARD_PID=$!
	API_BASE_URL="http://127.0.0.1:${LOCAL_PORT}"

	for ((attempt = 1; attempt <= 30; attempt++)); do
		if curl --silent --fail \
			--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
			--max-time "$API_QUERY_TIMEOUT_SECONDS" \
			"${API_BASE_URL}/livez" >/dev/null 2>&1; then
			log "control API port-forward is ready through ${resource}"
			return
		fi
		if ! kill -0 "$PORT_FORWARD_PID" >/dev/null 2>&1; then
			cat "$PORT_FORWARD_LOG" >&2
			fail "control API port-forward exited before becoming ready"
		fi
		sleep 1
	done

	cat "$PORT_FORWARD_LOG" >&2
	fail "timed out waiting for control API port-forward"
}

if [[ -z "$API_BASE_URL" ]]; then
	AUTO_PORT_FORWARD="true"
	start_api_port_forward service/renice-scheduler-api
else
	API_BASE_URL="${API_BASE_URL%/}"
	curl --silent --show-error --fail \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		"${API_BASE_URL}/livez" >/dev/null ||
		fail "control API is not reachable at ${API_BASE_URL}"
fi

api_get() {
	local path="$1"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		"${API_BASE_URL}${path}"
}

api_post_json() {
	local path="$1"
	local body="$2"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		--request POST \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		--header 'Content-Type: application/json' \
		--data "$body" \
		"${API_BASE_URL}${path}"
}

trigger_execution() {
	local task_id="$1"
	local key="$2"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		--request POST \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		--header "Idempotency-Key: ${key}" \
		"${API_BASE_URL}/api/v1/tasks/${task_id}/executions"
}

ready_pod_count() {
	local selector="$1"
	kubectl get pods -n "$NAMESPACE" --selector "$selector" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" |
		jq '[
			.items[]
			| select(.metadata.deletionTimestamp == null)
			| select(.status.phase == "Running")
			| select(any(.status.containerStatuses[]?; .ready == true))
		] | length'
}

[[ "$(kubectl auth can-i delete pods -n "$NAMESPACE" \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
	fail "current Kubernetes identity cannot delete Pods in namespace ${NAMESPACE}"

scheduler_ready_count="$(ready_pod_count app=renice-scheduler-scheduler)"
((scheduler_ready_count >= 2)) ||
	fail "need at least 2 Ready Scheduler Pods, found ${scheduler_ready_count}"

worker_ready_count="$(ready_pod_count app=renice-scheduler-worker)"
((worker_ready_count >= 1)) ||
	fail "need at least 1 Ready Worker Pod, found ${worker_ready_count}"

if [[ -z "$ETCD_POD" ]]; then
	ETCD_POD="$(kubectl get pods -n "$NAMESPACE" \
		--selector app=renice-scheduler-etcd -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" |
		jq -er '[
			.items[]
			| select(.metadata.deletionTimestamp == null)
			| select(.status.phase == "Running")
		] | first | .metadata.name')"
fi

kubectl -n "$NAMESPACE" exec "$ETCD_POD" \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" -- \
	env ETCDCTL_API=3 etcdctl \
	--endpoints=http://127.0.0.1:2379 \
	--command-timeout=5s endpoint health >/dev/null ||
	fail "etcdctl is not available in Pod ${ETCD_POD}"

get_election_snapshot() {
	kubectl -n "$NAMESPACE" exec "$ETCD_POD" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" -- \
		env ETCDCTL_API=3 etcdctl \
		--endpoints=http://127.0.0.1:2379 \
		--command-timeout=5s \
		get "$ELECTION_PREFIX" --prefix --write-out=json
}

leader_from_snapshot() {
	local snapshot="$1"
	jq -er '
		(.kvs // [])
		| sort_by(.create_revision | tonumber)
		| if length == 0 then empty else first end
		| .value
		| select(type == "string" and length > 0)
		| @base64d
		| select(type == "string" and length > 0)
	' <<<"$snapshot"
}

write_election_snapshot() {
	local snapshot="$1"
	local observed_at="$2"
	local path="$3"
	local normalized=""

	if ! normalized="$(jq --arg observed_at "$observed_at" '
		((.kvs // []) | sort_by(.create_revision | tonumber)) as $candidates
		| {
			observed_at: $observed_at,
			etcd_revision: (.header.revision // null),
			leader_id: (
				if ($candidates | length) == 0 then null
				else ($candidates[0].value | @base64d)
				end
			),
			candidate_count: ($candidates | length),
			candidates: [
				$candidates[] | {
					key: (.key | @base64d),
					scheduler_id: (.value | @base64d),
					create_revision,
					mod_revision,
					lease
				}
			]
		}
	' <<<"$snapshot" 2>&1)"; then
		ATOMIC_WRITE_ERROR="$normalized"
		return 1
	fi

	write_json_atomically "$path" "$normalized"
}

write_json_atomically() {
	local path="$1"
	local value="$2"
	local temp_path=""
	local error_path="${path}.error.$$"

	ATOMIC_WRITE_ERROR=""
	rm -f "$error_path"
	if ! temp_path="$(mktemp "${path}.tmp.XXXXXX" 2>&1)"; then
		ATOMIC_WRITE_ERROR="failed to create temporary file for ${path}: ${temp_path}"
		return 1
	fi

	if ! printf '%s\n' "$value" | jq . >"$temp_path" 2>"$error_path"; then
		ATOMIC_WRITE_ERROR="failed to generate ${path}: $(<"$error_path")"
		rm -f "$temp_path" "$error_path"
		return 1
	fi
	if ! mv -f "$temp_path" "$path" 2>"$error_path"; then
		ATOMIC_WRITE_ERROR="failed to replace ${path}: $(<"$error_path")"
		rm -f "$temp_path" "$error_path"
		return 1
	fi

	rm -f "$error_path"
	return 0
}

pod_uid() {
	local pod_name="$1"
	kubectl get pod -n "$NAMESPACE" "$pod_name" \
		-o jsonpath='{.metadata.uid}' \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s"
}

pod_is_ready() {
	local pod_name="$1"
	kubectl get pod -n "$NAMESPACE" "$pod_name" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>/dev/null |
		jq -e '
			.metadata.deletionTimestamp == null
			and .status.phase == "Running"
			and any(.status.containerStatuses[]?; .ready == true)
		' >/dev/null
}

wait_for_first_running_attempt() {
	local id="$1"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local detail status

	while ((SECONDS < deadline)); do
		detail="$(api_get "/api/v1/executions/${id}")"
		status="$(jq -r '.status' <<<"$detail")"

		if jq -e '
			any(.attempts[]?; .attempt_no == 1 and .status == "running")
		' >/dev/null <<<"$detail"; then
			FIRST_ATTEMPT_ID="$(jq -er '
				.attempts[]
				| select(.attempt_no == 1 and .status == "running")
				| .id
			' <<<"$detail")"
			FIRST_WORKER_ID="$(jq -er '
				.attempts[]
				| select(.attempt_no == 1 and .status == "running")
				| .worker_id
			' <<<"$detail")"
			FIRST_FENCING_TOKEN="$(jq -er '
				.attempts[]
				| select(.attempt_no == 1 and .status == "running")
				| .fencing_token
			' <<<"$detail")"
			[[ "$FIRST_FENCING_TOKEN" =~ ^[1-9][0-9]*$ ]] ||
				fail "attempt 1 has invalid fencing token: ${FIRST_FENCING_TOKEN}"
			BEFORE_DETAIL="$detail"
			return
		fi

		case "$status" in
			success | failed | timeout | cancelled)
				fail "execution became ${status} before Leader fault injection; TARGET_URL is probably not slow enough"
				;;
		esac
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for execution ${id} to enter running"
}

wait_for_terminal_state() {
	local id="$1"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local detail status last_observation="" observation
	local temporary_failures=0

	while ((SECONDS < deadline)); do
		if ! detail="$(api_get "/api/v1/executions/${id}" 2>&1)"; then
			((temporary_failures += 1))
			log "execution query failed temporarily (${temporary_failures}); retrying"
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi
		if ! jq -e 'type == "object"' >/dev/null 2>&1 <<<"$detail"; then
			((temporary_failures += 1))
			log "execution query returned invalid JSON (${temporary_failures}); retrying"
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		temporary_failures=0
		FINAL_DETAIL="$detail"
		status="$(jq -r '.status' <<<"$detail")"
		observation="$(jq -r '[
			.status,
			(.attempts | length),
			([.attempts[].status] | join(","))
		] | @tsv' <<<"$detail")"
		if [[ "$observation" != "$last_observation" ]]; then
			log "execution state: ${observation}"
			last_observation="$observation"
		fi

		case "$status" in
			success | failed | timeout | cancelled)
				FINAL_STATUS="$status"
				return
				;;
		esac
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for execution ${id} to finish after Leader failover"
}

wait_for_new_leader() {
	local old_leader="$1"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local snapshot leader observed_at

	while ((SECONDS < deadline)); do
		if snapshot="$(get_election_snapshot 2>/dev/null)" &&
			leader="$(leader_from_snapshot "$snapshot" 2>/dev/null)" &&
			[[ "$leader" != "$old_leader" ]] &&
			pod_is_ready "$leader"; then
			observed_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
			NEW_LEADER_ID="$leader"
			NEW_LEADER_UID="$(pod_uid "$leader")"
			NEW_LEADER_OBSERVED_AT="$observed_at"
			write_election_snapshot \
				"$snapshot" "$observed_at" "${output_dir}/election-after.json"
			return
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for a new Scheduler Leader after deleting ${old_leader}"
}

assert_event_actor() {
	local detail="$1"
	local event_type="$2"
	local actor_id="$3"
	local attempt_id="${4:-}"
	local result count all_match

	result="$(jq -c \
		--arg event_type "$event_type" \
		--arg actor_id "$actor_id" \
		--arg attempt_id "$attempt_id" '
		[
			.events[]
			| select(.event_type == $event_type)
			| select($attempt_id == "" or .attempt_id == $attempt_id)
		] as $events
		| {
			count: ($events | length),
			all_match: all($events[]; .actor_id == $actor_id),
			observed_actor_ids: ([$events[].actor_id] | unique)
		}
	' <<<"$detail")"
	count="$(jq -r '.count' <<<"$result")"
	all_match="$(jq -r '.all_match' <<<"$result")"
	((count > 0)) || fail "missing expected event: ${event_type}"
	[[ "$all_match" == "true" ]] ||
		fail "event ${event_type} was not written by ${actor_id}: ${result}"
}

write_failure_summary() {
	local reason="$1"
	local detail="$2"
	local detail_unavailable="$3"
	local detail_source="$4"
	local detail_error="$5"
	local summary_path="${output_dir}/summary.json"
	local summary_json="" generation_error=""

	if [[ -n "$detail" ]]; then
		if summary_json="$(jq \
			--arg reason "$reason" \
			--arg execution_id "$execution_id" \
			--arg old_leader_id "$OLD_LEADER_ID" \
			--arg old_leader_uid "$OLD_LEADER_UID" \
			--arg new_leader_id "$NEW_LEADER_ID" \
			--arg new_leader_uid "$NEW_LEADER_UID" \
			--arg pod_delete_state "$POD_DELETE_STATE" \
			--arg pod_delete_error "$POD_DELETE_ERROR" \
			--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
			--argjson detail_unavailable "$detail_unavailable" \
			--arg detail_source "$detail_source" \
			--arg detail_error "$detail_error" '
			{
				outcome: "failed",
				failure_reason: $reason,
				execution_id: $execution_id,
				old_leader: {id: $old_leader_id, uid: $old_leader_uid},
				new_leader: {id: $new_leader_id, uid: $new_leader_uid},
				pod_delete_confirmed: $pod_delete_confirmed,
				pod_delete_state: $pod_delete_state,
				pod_delete_error: (
					if $pod_delete_error == "" then null else $pod_delete_error end
				),
				detail_unavailable: $detail_unavailable,
				detail_source: $detail_source,
				detail_error: (
					if $detail_error == "" then null else $detail_error end
				),
				last_observed_status: (.status // null),
				attempts: [
					(.attempts // [])[] | {
						attempt_no,
						worker_id,
						status,
						fencing_token,
						started_at,
						finished_at,
						error_message
					}
				],
				recovery_events: [
					(.events // [])[]
					| select(
						.event_type == "attempt_execution_timeout"
						or .event_type == "execution_retry_scheduled"
						or .event_type == "attempt_created"
						or .event_type == "attempt_started"
					)
					| {
						event_type,
						attempt_id,
						actor_id,
						from_status,
						to_status,
						created_at
					}
				]
			}' <<<"$detail" 2>&1)"; then
			if write_json_atomically "$summary_path" "$summary_json"; then
				return 0
			fi
			generation_error="$ATOMIC_WRITE_ERROR"
		else
			generation_error="failed to generate detailed summary: ${summary_json}"
		fi
	else
		generation_error="execution detail was unavailable for detailed summary"
	fi

	if ! summary_json="$(jq -n \
		--arg reason "$reason" \
		--arg execution_id "$execution_id" \
		--arg old_leader_id "$OLD_LEADER_ID" \
		--arg new_leader_id "$NEW_LEADER_ID" \
		--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
		--arg pod_delete_state "$POD_DELETE_STATE" \
		--argjson detail_unavailable "$detail_unavailable" \
		--arg detail_source "$detail_source" \
		--arg detail_error "$detail_error" \
		--arg summary_generation_error "$generation_error" '
		{
			outcome: "failed",
			failure_reason: $reason,
			execution_id: $execution_id,
			old_leader_id: $old_leader_id,
			new_leader_id: $new_leader_id,
			pod_delete_confirmed: $pod_delete_confirmed,
			pod_delete_state: $pod_delete_state,
			detail_unavailable: $detail_unavailable,
			detail_source: $detail_source,
			detail_error: (
				if $detail_error == "" then null else $detail_error end
			),
			summary_fallback: true,
			summary_generation_error: $summary_generation_error
		}' 2>&1)"; then
		printf 'ERROR: failed to generate minimal failure summary: %s\n' "$summary_json" >&2
		return 1
	fi

	write_json_atomically "$summary_path" "$summary_json"
}

write_failure_evidence() {
	local reason="$1"
	local latest_detail="" detail="" detail_error=""
	local detail_unavailable="true" detail_source="none"
	local latest_election="" election_error="" observed_at="" placeholder=""

	if [[ -z "$execution_id" ]]; then
		detail_error="execution id was not available"
	elif latest_detail="$(api_get "/api/v1/executions/${execution_id}" 2>&1)"; then
		if jq -e 'type == "object"' >/dev/null 2>&1 <<<"$latest_detail"; then
			FINAL_DETAIL="$latest_detail"
			detail="$latest_detail"
			detail_unavailable="false"
			detail_source="control_api_refresh"
		else
			detail_error="control API returned invalid JSON while collecting failure evidence"
		fi
	else
		detail_error="$latest_detail"
	fi

	if [[ "$detail_unavailable" == "false" ]]; then
		if ! write_json_atomically "${output_dir}/execution-final.json" "$detail"; then
			detail_unavailable="true"
			detail_error="failed to persist refreshed execution detail: ${ATOMIC_WRITE_ERROR}"
		fi
	else
		if [[ -n "$FINAL_DETAIL" ]] &&
			jq -e 'type == "object"' >/dev/null 2>&1 <<<"$FINAL_DETAIL"; then
			detail="$FINAL_DETAIL"
			detail_source="last_observed_snapshot"
			write_json_atomically \
				"${output_dir}/execution-last-observed.json" "$detail" ||
				detail_error="${detail_error}; failed to persist last observed detail: ${ATOMIC_WRITE_ERROR}"
		elif [[ -n "$BEFORE_DETAIL" ]] &&
			jq -e 'type == "object"' >/dev/null 2>&1 <<<"$BEFORE_DETAIL"; then
			detail="$BEFORE_DETAIL"
			detail_source="pre_injection_snapshot"
		fi
	fi

	if [[ "$detail_unavailable" == "true" ]]; then
		if ! placeholder="$(jq -n \
			--arg execution_id "$execution_id" \
			--arg detail_source "$detail_source" \
			--arg detail_error "$detail_error" '
			{
				execution_id: $execution_id,
				detail_unavailable: true,
				detail_source: $detail_source,
				detail_error: (
					if $detail_error == "" then "execution detail was not available"
					else $detail_error
					end
				)
			}' 2>&1)" ||
			! write_json_atomically "${output_dir}/execution-final.json" "$placeholder"; then
			printf 'ERROR: failed to write execution detail placeholder: %s %s\n' \
				"$placeholder" "$ATOMIC_WRITE_ERROR" >&2
		fi
	fi

	if latest_election="$(get_election_snapshot 2>&1)"; then
		observed_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
		if ! write_election_snapshot \
			"$latest_election" "$observed_at" "${output_dir}/election-last.json"; then
			printf 'ERROR: failed to write last election snapshot: %s\n' \
				"$ATOMIC_WRITE_ERROR" >&2
		fi
	else
		election_error="$latest_election"
		if placeholder="$(jq -n --arg error "$election_error" '
			{
				snapshot_unavailable: true,
				snapshot_error: $error
			}' 2>&1)"; then
			write_json_atomically \
				"${output_dir}/election-last.json" "$placeholder" || true
		fi
	fi

	if ! write_failure_summary \
		"$reason" "$detail" "$detail_unavailable" "$detail_source" "$detail_error"; then
		printf 'ERROR: failed to write post-injection summary: %s\n' \
			"$ATOMIC_WRITE_ERROR" >&2
	fi
}

classify_pod_delete_after_error() {
	local delete_error="$1"
	local pod_json="" observed_uid="" deletion_timestamp=""

	POD_DELETE_ERROR="$delete_error"
	if ! pod_json="$(kubectl get pod -n "$NAMESPACE" "$OLD_LEADER_ID" \
		--ignore-not-found -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>&1)"; then
		POD_DELETE_STATE="unknown"
		POD_DELETE_ERROR="${delete_error}; failed to confirm Pod state: ${pod_json}"
		return
	fi

	if [[ -z "$pod_json" ]]; then
		POD_DELETE_CONFIRMED="true"
		POD_DELETE_STATE="confirmed_absent"
		return
	fi
	if ! observed_uid="$(jq -er \
		'.metadata.uid | select(type == "string" and length > 0)' \
		<<<"$pod_json" 2>&1)"; then
		POD_DELETE_STATE="unknown"
		POD_DELETE_ERROR="${delete_error}; failed to read observed Pod UID: ${observed_uid}"
		return
	fi
	if ! deletion_timestamp="$(jq -r '.metadata.deletionTimestamp // empty' \
		<<<"$pod_json" 2>&1)"; then
		POD_DELETE_STATE="unknown"
		POD_DELETE_ERROR="${delete_error}; failed to read Pod deletionTimestamp: ${deletion_timestamp}"
		return
	fi

	if [[ "$observed_uid" != "$OLD_LEADER_UID" ]]; then
		POD_DELETE_CONFIRMED="true"
		POD_DELETE_STATE="confirmed_replaced"
	elif [[ -n "$deletion_timestamp" ]]; then
		POD_DELETE_CONFIRMED="true"
		POD_DELETE_STATE="confirmed_terminating"
	else
		POD_DELETE_STATE="not_deleted"
	fi
}

fail_after_injection() {
	local reason="$1"
	local exit_code="${2:-1}"

	if [[ "$FAILURE_HANDLING" == "true" ]]; then
		printf 'ERROR: %s\n' "$reason" >&2
		exit "$exit_code"
	fi
	FAILURE_HANDLING="true"
	trap - ERR
	trap '' INT TERM
	set +Ee
	write_failure_evidence "$reason"
	printf 'ERROR: %s\n' "$reason" >&2
	log "failure evidence saved under ${output_dir}"
	exit "$exit_code"
}

handle_unexpected_error() {
	local exit_code="$1"
	local line_no="$2"
	local failed_command="$3"
	if ((BASH_SUBSHELL > 0)); then
		return "$exit_code"
	fi
	fail_after_injection \
		"unexpected command failure at line ${line_no}: ${failed_command}" \
		"$exit_code"
}

arm_post_injection_failure_handling() {
	FAULT_INJECTED="true"
	trap 'handle_unexpected_error "$?" "$LINENO" "$BASH_COMMAND"' ERR
	trap 'fail_after_injection "interrupted by SIGINT after fault injection" 130' INT
	trap 'fail_after_injection "terminated by SIGTERM after fault injection" 143' TERM
}

run_id="$(date -u +'%Y%m%dT%H%M%SZ')-$$"
idempotency_key="scheduler-failover-${run_id}"
output_dir="${OUTPUT_ROOT}/${run_id}"
mkdir -p "$output_dir"

task_body="$(jq -n \
	--arg name "scheduler Leader failover ${run_id}" \
	--arg target_url "$TARGET_URL" \
	--argjson timeout_seconds "$TASK_TIMEOUT_SECONDS" \
	--argjson retry_backoff_seconds "$RETRY_BACKOFF_SECONDS" '
	{
		name: $name,
		description: "fault injection: delete the elected Scheduler Pod",
		task_type: "http",
		payload: {
			url: $target_url,
			method: "GET"
		},
		timeout_seconds: $timeout_seconds,
		max_attempts: 2,
		retry_backoff_seconds: $retry_backoff_seconds
	}'
)"

log "creating HTTP task"
task_json="$(api_post_json '/api/v1/tasks' "$task_body")"
task_id="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$task_json")"
printf '%s\n' "$task_json" | jq . >"${output_dir}/task.json"

log "triggering execution with idempotency key ${idempotency_key}"
execution_json="$(trigger_execution "$task_id" "$idempotency_key")"
execution_id="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$execution_json")"
[[ "$(jq -r '.created' <<<"$execution_json")" == "true" ]] ||
	fail "initial trigger did not create a new execution"
printf '%s\n' "$execution_json" | jq . >"${output_dir}/execution-created.json"

log "waiting for attempt 1 to enter running"
wait_for_first_running_attempt "$execution_id"
printf '%s\n' "$BEFORE_DETAIL" | jq . >"${output_dir}/execution-before-failover.json"

election_before_raw="$(get_election_snapshot)"
election_before_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
OLD_LEADER_ID="$(leader_from_snapshot "$election_before_raw")"
write_election_snapshot \
	"$election_before_raw" "$election_before_at" "${output_dir}/election-before.json"

old_leader_app="$(kubectl get pod -n "$NAMESPACE" "$OLD_LEADER_ID" \
	-o jsonpath='{.metadata.labels.app}' \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>/dev/null || true)"
[[ "$old_leader_app" == "renice-scheduler-scheduler" ]] ||
	fail "election value ${OLD_LEADER_ID} is not a Scheduler Pod; rebuild and redeploy the instance-aware Scheduler image"
pod_is_ready "$OLD_LEADER_ID" || fail "elected Scheduler Pod ${OLD_LEADER_ID} is not Ready"
OLD_LEADER_UID="$(pod_uid "$OLD_LEADER_ID")"

assert_event_actor "$BEFORE_DETAIL" "attempt_started" "$OLD_LEADER_ID" "$FIRST_ATTEMPT_ID"

if [[ "$AUTO_PORT_FORWARD" == "true" ]]; then
	CONTROL_API_POD="$(kubectl get pods -n "$NAMESPACE" \
		--selector app=renice-scheduler-scheduler -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" |
		jq -er --arg old_leader "$OLD_LEADER_ID" '[
			.items[]
			| select(.metadata.name != $old_leader)
			| select(.metadata.deletionTimestamp == null)
			| select(.status.phase == "Running")
			| select(any(.status.containerStatuses[]?; .ready == true))
		] | first | .metadata.name')"
	log "rebinding control API port-forward to follower ${CONTROL_API_POD}"
	start_api_port_forward "pod/${CONTROL_API_POD}"
fi

# port-forward 重绑后再读一次选举和 execution，缩短确认与删除之间的竞态窗口。
election_confirm_raw="$(get_election_snapshot)"
election_confirm_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
confirmed_leader="$(leader_from_snapshot "$election_confirm_raw")"
[[ "$confirmed_leader" == "$OLD_LEADER_ID" ]] ||
	fail "Leader changed before fault injection: ${OLD_LEADER_ID} -> ${confirmed_leader}"
[[ "$(pod_uid "$OLD_LEADER_ID")" == "$OLD_LEADER_UID" ]] ||
	fail "Leader Pod UID changed before fault injection"
write_election_snapshot \
	"$election_confirm_raw" "$election_confirm_at" \
	"${output_dir}/election-confirmed-before-delete.json"

BEFORE_DETAIL="$(api_get "/api/v1/executions/${execution_id}")"
jq -e --arg attempt_id "$FIRST_ATTEMPT_ID" '
	.status == "running"
	and any(.attempts[]?; .id == $attempt_id and .status == "running")
' >/dev/null <<<"$BEFORE_DETAIL" ||
	fail "attempt 1 stopped running before Leader fault injection"
printf '%s\n' "$BEFORE_DETAIL" | jq . >"${output_dir}/execution-before-delete.json"

delete_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
delete_epoch_ms="$(date -u +'%s%3N')"
log "force deleting Scheduler Leader ${OLD_LEADER_ID} (${OLD_LEADER_UID})"
arm_post_injection_failure_handling

delete_output=""
if delete_output="$(kubectl delete pod -n "$NAMESPACE" "$OLD_LEADER_ID" \
	--grace-period=0 --force --wait=false \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>&1)"; then
	POD_DELETE_CONFIRMED="true"
	POD_DELETE_STATE="delete_accepted"
	printf '%s\n' "$delete_output"
else
	delete_exit_code=$?
	classify_pod_delete_after_error "$delete_output"
	if [[ "$POD_DELETE_CONFIRMED" == "true" ]]; then
		log "delete command failed, but Pod deletion was confirmed as ${POD_DELETE_STATE}; continuing recovery observation"
	else
		fail_after_injection \
			"Scheduler Pod delete command failed (${POD_DELETE_STATE}): ${POD_DELETE_ERROR}" \
			"$delete_exit_code"
	fi
fi

log "waiting for a different Scheduler to become Leader"
wait_for_new_leader "$OLD_LEADER_ID"
log "Leader changed from ${OLD_LEADER_ID} to ${NEW_LEADER_ID}"

log "waiting for attempt recovery and retry"
wait_for_terminal_state "$execution_id"
printf '%s\n' "$FINAL_DETAIL" | jq . >"${output_dir}/execution-final.json"

[[ "$FINAL_STATUS" == "success" ]] ||
	fail "execution reached terminal status ${FINAL_STATUS}, want success after retry"

attempt_count="$(jq '.attempts | length' <<<"$FINAL_DETAIL")"
[[ "$attempt_count" == "2" ]] || fail "attempt count is ${attempt_count}, want 2"

first_status="$(jq -er '.attempts[] | select(.attempt_no == 1) | .status' <<<"$FINAL_DETAIL")"
second_attempt_id="$(jq -er '.attempts[] | select(.attempt_no == 2) | .id' <<<"$FINAL_DETAIL")"
second_status="$(jq -er '.attempts[] | select(.attempt_no == 2) | .status' <<<"$FINAL_DETAIL")"
second_worker_id="$(jq -er '.attempts[] | select(.attempt_no == 2) | .worker_id' <<<"$FINAL_DETAIL")"
second_fencing_token="$(jq -er '.attempts[] | select(.attempt_no == 2) | .fencing_token' <<<"$FINAL_DETAIL")"

[[ "$first_status" == "timeout" ]] || fail "attempt 1 status is ${first_status}, want timeout"
[[ "$second_status" == "success" ]] || fail "attempt 2 status is ${second_status}, want success"
[[ "$second_fencing_token" =~ ^[1-9][0-9]*$ ]] ||
	fail "attempt 2 has invalid fencing token: ${second_fencing_token}"
((second_fencing_token > FIRST_FENCING_TOKEN)) ||
	fail "fencing token did not increase: ${FIRST_FENCING_TOKEN} -> ${second_fencing_token}"

assert_event_actor "$FINAL_DETAIL" "attempt_execution_timeout" "$NEW_LEADER_ID" "$FIRST_ATTEMPT_ID"
assert_event_actor "$FINAL_DETAIL" "execution_retry_scheduled" "$NEW_LEADER_ID"
assert_event_actor "$FINAL_DETAIL" "attempt_created" "$NEW_LEADER_ID" "$second_attempt_id"
assert_event_actor "$FINAL_DETAIL" "attempt_started" "$NEW_LEADER_ID" "$second_attempt_id"

log "replaying the same Idempotency-Key to verify execution deduplication"
replay_json="$(trigger_execution "$task_id" "$idempotency_key")"
[[ "$(jq -r '.id' <<<"$replay_json")" == "$execution_id" ]] ||
	fail "idempotent replay returned a different execution"
[[ "$(jq -r '.created' <<<"$replay_json")" == "false" ]] ||
	fail "idempotent replay unexpectedly created another execution"
printf '%s\n' "$replay_json" | jq . >"${output_dir}/execution-replay.json"

recovery_at="$(jq -er --arg attempt_id "$FIRST_ATTEMPT_ID" '
	[
		.events[]
		| select(.event_type == "attempt_execution_timeout" and .attempt_id == $attempt_id)
	] | first | .created_at
' <<<"$FINAL_DETAIL")"
second_started_at="$(jq -er '.attempts[] | select(.attempt_no == 2) | .started_at' <<<"$FINAL_DETAIL")"
finished_at="$(jq -er '.finished_at' <<<"$FINAL_DETAIL")"

leader_failover_ms="unavailable"
recovery_latency_ms="unavailable"
redispatch_latency_ms="unavailable"
total_recovery_ms="unavailable"
if new_leader_epoch_ms="$(date -u -d "$NEW_LEADER_OBSERVED_AT" +'%s%3N' 2>/dev/null)" &&
	recovery_epoch_ms="$(date -u -d "$recovery_at" +'%s%3N' 2>/dev/null)" &&
	second_started_epoch_ms="$(date -u -d "$second_started_at" +'%s%3N' 2>/dev/null)" &&
	finished_epoch_ms="$(date -u -d "$finished_at" +'%s%3N' 2>/dev/null)"; then
	leader_failover_ms="$((new_leader_epoch_ms - delete_epoch_ms))"
	recovery_latency_ms="$((recovery_epoch_ms - delete_epoch_ms))"
	redispatch_latency_ms="$((second_started_epoch_ms - recovery_epoch_ms))"
	total_recovery_ms="$((finished_epoch_ms - delete_epoch_ms))"
fi

jq -n \
	--arg execution_id "$execution_id" \
	--arg idempotency_key "$idempotency_key" \
	--arg old_leader_id "$OLD_LEADER_ID" \
	--arg old_leader_uid "$OLD_LEADER_UID" \
	--arg new_leader_id "$NEW_LEADER_ID" \
	--arg new_leader_uid "$NEW_LEADER_UID" \
	--arg control_api_pod "$CONTROL_API_POD" \
	--arg delete_at "$delete_at" \
	--arg new_leader_observed_at "$NEW_LEADER_OBSERVED_AT" \
	--arg recovery_at "$recovery_at" \
	--arg second_started_at "$second_started_at" \
	--arg finished_at "$finished_at" \
	--arg first_worker_id "$FIRST_WORKER_ID" \
	--arg second_worker_id "$second_worker_id" \
	--arg first_fencing_token "$FIRST_FENCING_TOKEN" \
	--arg second_fencing_token "$second_fencing_token" \
	--arg leader_failover_ms "$leader_failover_ms" \
	--arg recovery_latency_ms "$recovery_latency_ms" \
	--arg redispatch_latency_ms "$redispatch_latency_ms" \
	--arg total_recovery_ms "$total_recovery_ms" \
	--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
	--arg pod_delete_state "$POD_DELETE_STATE" '
	{
		outcome: "passed",
		execution_id: $execution_id,
		idempotency_key: $idempotency_key,
		old_leader: {id: $old_leader_id, uid: $old_leader_uid},
		new_leader: {id: $new_leader_id, uid: $new_leader_uid},
		control_api_pod: (
			if $control_api_pod == "" then null else $control_api_pod end
		),
		pod_delete_confirmed: $pod_delete_confirmed,
		pod_delete_state: $pod_delete_state,
		workers: {attempt_1: $first_worker_id, attempt_2: $second_worker_id},
		fencing_token: {
			attempt_1: $first_fencing_token,
			attempt_2: $second_fencing_token
		},
		timeline: {
			leader_delete_at: $delete_at,
			new_leader_observed_at: $new_leader_observed_at,
			recovered_at: $recovery_at,
			attempt_2_started_at: $second_started_at,
			finished_at: $finished_at
		},
		latency_ms: {
			leader_delete_to_new_leader_observed: $leader_failover_ms,
			leader_delete_to_recovery: $recovery_latency_ms,
			recovery_to_redispatch: $redispatch_latency_ms,
			leader_delete_to_success: $total_recovery_ms
		},
		assertions: {
			leader_changed: true,
			attempt_1_started_by_old_leader: true,
			attempt_1_timeout: true,
			attempt_2_success: true,
			fencing_token_increased: true,
			recovery_written_by_new_leader: true,
			attempt_2_written_by_new_leader: true,
			idempotent_replay_reused_execution: true
		}
	}' >"${output_dir}/summary.json"

log "Scheduler Leader failover experiment passed"
jq . "${output_dir}/summary.json"
log "evidence saved under ${output_dir}"
