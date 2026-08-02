#!/usr/bin/env bash
set -Eeuo pipefail

NAMESPACE="${NAMESPACE:-renice-scheduler}"
API_BASE_URL="${API_BASE_URL:-}"
LOCAL_PORT="${LOCAL_PORT:-18080}"
ADMIN_API_KEY="${ADMIN_API_KEY:-}"
TARGET_URL="${TARGET_URL:-}"
CONFIRM_WORKER_DELETE="${CONFIRM_WORKER_DELETE:-}"
TASK_TIMEOUT_SECONDS="${TASK_TIMEOUT_SECONDS:-20}"
RETRY_BACKOFF_SECONDS="${RETRY_BACKOFF_SECONDS:-1}"
WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-180}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-1}"
API_QUERY_TIMEOUT_SECONDS="${API_QUERY_TIMEOUT_SECONDS:-5}"
OUTPUT_ROOT="${OUTPUT_ROOT:-tmp/fault-worker-recovery}"

PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""
FIRST_ATTEMPT_NO=""
FIRST_WORKER_ID=""
FIRST_WORKER_UID=""
FIRST_FENCING_TOKEN=""
FIRST_DETAIL=""
FINAL_DETAIL=""
FINAL_STATUS=""
FAULT_INJECTED="false"
FAILURE_HANDLING="false"
POD_DELETE_CONFIRMED="false"
POD_DELETE_STATE="not_requested"
POD_DELETE_ERROR=""
LAST_API_ERROR=""
execution_id=""
idempotency_key=""
output_dir=""
kill_at=""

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
	[[ "$value" =~ ^[1-9][0-9]*$ ]] || fail "${name} must be a positive integer, got ${value}"
}

cleanup() {
	local exit_code=$?
	# cleanup 中的尽力而为操作不能再次触发业务失败取证。
	trap - ERR
	trap '' INT TERM
	set +Ee
	if [[ -n "$PORT_FORWARD_PID" ]]; then
		kill "$PORT_FORWARD_PID" >/dev/null 2>&1
		wait "$PORT_FORWARD_PID" >/dev/null 2>&1
	fi
	if [[ -n "$PORT_FORWARD_LOG" ]]; then
		rm -f "$PORT_FORWARD_LOG"
	fi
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
[[ "$CONFIRM_WORKER_DELETE" == "yes" ]] ||
	fail "set CONFIRM_WORKER_DELETE=yes to allow deleting the selected Worker Pod"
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
	PORT_FORWARD_LOG="$(mktemp)"
	kubectl -n "$NAMESPACE" port-forward \
		service/renice-scheduler-api "${LOCAL_PORT}:8080" \
		>"$PORT_FORWARD_LOG" 2>&1 &
	PORT_FORWARD_PID=$!
	API_BASE_URL="http://127.0.0.1:${LOCAL_PORT}"

	for ((attempt = 1; attempt <= 30; attempt++)); do
		if curl --silent --fail \
			--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
			--max-time "$API_QUERY_TIMEOUT_SECONDS" \
			"${API_BASE_URL}/livez" >/dev/null 2>&1; then
			log "control API port-forward is ready at ${API_BASE_URL}"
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
	start_api_port_forward
else
	API_BASE_URL="${API_BASE_URL%/}"
	curl --silent --show-error --fail \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		"${API_BASE_URL}/livez" >/dev/null ||
		fail "control API is not reachable at ${API_BASE_URL}"
fi

[[ "$(kubectl auth can-i delete pods -n "$NAMESPACE")" == "yes" ]] ||
	fail "current Kubernetes identity cannot delete Pods in namespace ${NAMESPACE}"

worker_pods_json="$(kubectl get pods -n "$NAMESPACE" \
	--selector app=renice-scheduler-worker -o json)"
ready_worker_count="$(jq '
	[
		.items[]
		| select(.metadata.deletionTimestamp == null)
		| select(.status.phase == "Running")
		| select(any(.status.containerStatuses[]?; .ready == true))
	] | length
' <<<"$worker_pods_json")"
((ready_worker_count >= 2)) ||
	fail "need at least 2 Ready Worker Pods, found ${ready_worker_count}"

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
	local idempotency_key="$2"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		--request POST \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		--header "Idempotency-Key: ${idempotency_key}" \
		"${API_BASE_URL}/api/v1/tasks/${task_id}/executions"
}

wait_for_first_running_attempt() {
	local execution_id="$1"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local detail status running

	while ((SECONDS < deadline)); do
		detail="$(api_get "/api/v1/executions/${execution_id}")"
		status="$(jq -r '.status' <<<"$detail")"
		running="$(jq -r '
			.attempts
			| map(select(.status == "running"))
			| sort_by(.attempt_no)
			| if length == 0 then empty
			  else last | [.attempt_no, .worker_id, .fencing_token] | @tsv
			  end
		' <<<"$detail")"

		if [[ -n "$running" ]]; then
			IFS=$'\t' read -r FIRST_ATTEMPT_NO FIRST_WORKER_ID FIRST_FENCING_TOKEN <<<"$running"
			[[ "$FIRST_ATTEMPT_NO" == "1" ]] ||
				fail "first observed running attempt is ${FIRST_ATTEMPT_NO}, want 1"
			[[ -n "$FIRST_WORKER_ID" && "$FIRST_WORKER_ID" != "null" ]] ||
				fail "running attempt does not contain worker_id"
			[[ "$FIRST_FENCING_TOKEN" =~ ^[1-9][0-9]*$ ]] ||
				fail "running attempt has invalid fencing token: ${FIRST_FENCING_TOKEN}"
			FIRST_DETAIL="$detail"
			return
		fi

		case "$status" in
			success | failed | timeout | cancelled)
				fail "execution became ${status} before a running attempt could be killed; TARGET_URL is probably not slow enough"
				;;
		esac
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for execution ${execution_id} to enter running"
}

wait_for_terminal_state() {
	local execution_id="$1"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local detail status observation last_observation=""
	local consecutive_api_failures=0

	while ((SECONDS < deadline)); do
		if ! detail="$(api_get "/api/v1/executions/${execution_id}" 2>&1)"; then
			LAST_API_ERROR="$detail"
			((consecutive_api_failures += 1))
			log "execution query failed temporarily (attempt ${consecutive_api_failures}); retrying until the overall deadline"
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		if ! jq -e 'type == "object"' >/dev/null 2>&1 <<<"$detail"; then
			LAST_API_ERROR="control API returned a non-object JSON response"
			((consecutive_api_failures += 1))
			log "execution query returned invalid JSON (attempt ${consecutive_api_failures}); retrying until the overall deadline"
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		if ((consecutive_api_failures > 0)); then
			log "execution query recovered after ${consecutive_api_failures} temporary failure(s)"
			consecutive_api_failures=0
			LAST_API_ERROR=""
		fi

		# 始终保留最近一次快照，等待超时时也能生成诊断证据。
		FINAL_DETAIL="$detail"
		status="$(jq -r '.status' <<<"$detail")"
		observation="$(jq -r '
			[
				.status,
				(.attempts | length),
				([.attempts[].status] | join(","))
			] | @tsv
		' <<<"$detail")"
		if [[ "$observation" != "$last_observation" ]]; then
			log "execution state: ${observation}"
			last_observation="$observation"
		fi

		case "$status" in
			success | failed | timeout | cancelled)
			FINAL_STATUS="$status"
			return 0
			;;
		esac
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for execution ${execution_id} to recover"
}

event_count() {
	local detail="$1"
	local event_type="$2"
	jq --arg event_type "$event_type" \
		'[.events[] | select(.event_type == $event_type)] | length' \
		<<<"$detail"
}

assert_event_exists() {
	local detail="$1"
	local event_type="$2"
	local count
	count="$(event_count "$detail" "$event_type")"
	((count > 0)) || fail "missing expected event: ${event_type}"
}

write_failure_summary() {
	local failure_reason="$1"
	local detail_available="$2"
	local detail_refresh_error="$3"
	local summary_path="${output_dir}/summary.json"
	local summary_tmp="${summary_path}.tmp.$$"
	local summary_error="${summary_path}.error.$$"
	local generation_error=""

	rm -f "$summary_tmp" "$summary_error"

	if [[ "$detail_available" == "true" ]]; then
		if jq \
			--arg failure_reason "$failure_reason" \
			--arg execution_id "$execution_id" \
			--arg idempotency_key "$idempotency_key" \
			--arg killed_worker_id "$FIRST_WORKER_ID" \
			--arg killed_worker_uid "$FIRST_WORKER_UID" \
			--arg kill_at "$kill_at" \
			--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
			--arg pod_delete_state "$POD_DELETE_STATE" \
			--arg pod_delete_error "$POD_DELETE_ERROR" \
			--arg detail_refresh_error "$detail_refresh_error" \
			'{
				outcome: "failed",
				failure_reason: $failure_reason,
				execution_id: $execution_id,
				idempotency_key: $idempotency_key,
				killed_worker: {
					id: $killed_worker_id,
					uid: $killed_worker_uid
				},
				kill_at: $kill_at,
				pod_delete_confirmed: $pod_delete_confirmed,
				pod_delete_state: $pod_delete_state,
				pod_delete_error: (
					if $pod_delete_error == "" then null else $pod_delete_error end
				),
				detail_unavailable: false,
				detail_refresh_error: (
					if $detail_refresh_error == "" then null else $detail_refresh_error end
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
						or .event_type == "execution_finished"
					)
					| {
						event_type,
						from_status,
						to_status,
						created_at
					}
				]
			}' <<<"$FINAL_DETAIL" >"$summary_tmp" 2>"$summary_error" &&
			mv -f "$summary_tmp" "$summary_path" 2>>"$summary_error"; then
			rm -f "$summary_error"
			return 0
		fi
	else
		if jq -n \
			--arg failure_reason "$failure_reason" \
			--arg execution_id "$execution_id" \
			--arg idempotency_key "$idempotency_key" \
			--arg killed_worker_id "$FIRST_WORKER_ID" \
			--arg killed_worker_uid "$FIRST_WORKER_UID" \
			--arg kill_at "$kill_at" \
			--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
			--arg pod_delete_state "$POD_DELETE_STATE" \
			--arg pod_delete_error "$POD_DELETE_ERROR" \
			--arg detail_error "$detail_refresh_error" \
			'{
				outcome: "failed",
				failure_reason: $failure_reason,
				execution_id: $execution_id,
				idempotency_key: $idempotency_key,
				killed_worker: {
					id: $killed_worker_id,
					uid: $killed_worker_uid
				},
				kill_at: $kill_at,
				pod_delete_confirmed: $pod_delete_confirmed,
				pod_delete_state: $pod_delete_state,
				pod_delete_error: (
					if $pod_delete_error == "" then null else $pod_delete_error end
				),
				detail_unavailable: true,
				detail_error: (
					if $detail_error == "" then "execution detail was not available" else $detail_error end
				),
				last_observed_status: null,
				attempts: [],
				recovery_events: []
			}' >"$summary_tmp" 2>"$summary_error" &&
			mv -f "$summary_tmp" "$summary_path" 2>>"$summary_error"; then
			rm -f "$summary_error"
			return 0
		fi
	fi

	if [[ -s "$summary_error" ]]; then
		generation_error="$(<"$summary_error")"
	else
		generation_error="failed to generate or replace the detailed failure summary"
	fi
	rm -f "$summary_tmp" "$summary_error"

	# 详细摘要失败时只依赖已知标量生成最小证据，避免留下空的 summary.json。
	if ! jq -n \
		--arg failure_reason "$failure_reason" \
		--arg execution_id "$execution_id" \
		--arg idempotency_key "$idempotency_key" \
		--arg kill_at "$kill_at" \
		--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
		--arg pod_delete_state "$POD_DELETE_STATE" \
		--arg pod_delete_error "$POD_DELETE_ERROR" \
		--argjson detail_available "$detail_available" \
		--arg detail_error "$detail_refresh_error" \
		--arg summary_generation_error "$generation_error" \
		'{
			outcome: "failed",
			failure_reason: $failure_reason,
			execution_id: $execution_id,
			idempotency_key: $idempotency_key,
			kill_at: $kill_at,
			pod_delete_confirmed: $pod_delete_confirmed,
			pod_delete_state: $pod_delete_state,
			pod_delete_error: (
				if $pod_delete_error == "" then null else $pod_delete_error end
			),
			detail_unavailable: ($detail_available | not),
			detail_error: (
				if $detail_available then null
				elif $detail_error == "" then "execution detail was not available"
				else $detail_error
				end
			),
			summary_fallback: true,
			summary_generation_error: $summary_generation_error
		}' >"$summary_tmp"; then
		rm -f "$summary_tmp"
		return 1
	fi

	if ! mv -f "$summary_tmp" "$summary_path"; then
		rm -f "$summary_tmp"
		return 1
	fi
	return 0
}

classify_pod_delete_after_error() {
	local delete_error="$1"
	local pod_json="" observed_uid="" deletion_timestamp=""

	POD_DELETE_ERROR="$delete_error"
	if ! pod_json="$(kubectl get pod -n "$NAMESPACE" "$FIRST_WORKER_ID" \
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

	if ! observed_uid="$(jq -er '.metadata.uid | select(type == "string" and length > 0)' \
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

	if [[ "$observed_uid" != "$FIRST_WORKER_UID" ]]; then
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
	local failure_reason="$1"
	local exit_code="${2:-1}"
	local latest_detail="" detail_refresh_error="$LAST_API_ERROR"
	local detail_available="false"

	if [[ "$FAILURE_HANDLING" == "true" ]]; then
		printf 'ERROR: failure while collecting post-injection evidence: %s\n' "$failure_reason" >&2
		exit "$exit_code"
	fi

	FAILURE_HANDLING="true"
	# 取证过程必须尽力而为，不能再被 errexit 或信号中途打断。
	trap - ERR
	trap '' INT TERM
	set +Ee

	if [[ -n "$execution_id" ]]; then
		if latest_detail="$(api_get "/api/v1/executions/${execution_id}" 2>&1)"; then
			if jq -e 'type == "object"' >/dev/null 2>&1 <<<"$latest_detail"; then
				FINAL_DETAIL="$latest_detail"
				detail_refresh_error=""
			else
				detail_refresh_error="control API returned invalid JSON while collecting failure evidence"
			fi
		else
			detail_refresh_error="$latest_detail"
		fi
	fi

	if [[ -n "$FINAL_DETAIL" ]] &&
		jq -e 'type == "object"' >/dev/null 2>&1 <<<"$FINAL_DETAIL"; then
		if printf '%s\n' "$FINAL_DETAIL" | jq . >"${output_dir}/execution-final.json"; then
			detail_available="true"
		else
			detail_refresh_error="failed to write execution-final.json; ${detail_refresh_error}"
		fi
	fi

	if [[ "$detail_available" != "true" ]]; then
		jq -n \
			--arg execution_id "$execution_id" \
			--arg detail_error "$detail_refresh_error" \
			'{
				execution_id: $execution_id,
				detail_unavailable: true,
				detail_error: (
					if $detail_error == "" then "execution detail was not available" else $detail_error end
				)
			}' >"${output_dir}/execution-final.json"
	fi

	if ! write_failure_summary "$failure_reason" "$detail_available" "$detail_refresh_error"; then
		printf 'ERROR: failed to write post-injection summary under %s\n' "$output_dir" >&2
	fi

	printf 'ERROR: %s\n' "$failure_reason" >&2
	log "failure evidence saved under ${output_dir}"
	if [[ -f "${output_dir}/summary.json" ]]; then
		jq . "${output_dir}/summary.json" || true
	fi
	exit "$exit_code"
}

handle_unexpected_error() {
	local exit_code="$1"
	local line_no="$2"
	local failed_command="$3"

	# errtrace 会把 ERR trap 继承进 command substitution；子 shell 只传递失败，
	# 避免它与父 shell 对同一错误重复写证据文件。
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
idempotency_key="worker-kill-${run_id}"
output_dir="${OUTPUT_ROOT}/${run_id}"
mkdir -p "$output_dir"

task_body="$(jq -n \
	--arg name "worker crash recovery ${run_id}" \
	--arg target_url "$TARGET_URL" \
	--argjson timeout_seconds "$TASK_TIMEOUT_SECONDS" \
	--argjson retry_backoff_seconds "$RETRY_BACKOFF_SECONDS" \
	'{
		name: $name,
		description: "fault injection: kill the running Worker Pod",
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
printf '%s\n' "$FIRST_DETAIL" | jq . >"${output_dir}/execution-before-kill.json"

pod_app="$(kubectl get pod -n "$NAMESPACE" "$FIRST_WORKER_ID" -o jsonpath='{.metadata.labels.app}')"
[[ "$pod_app" == "renice-scheduler-worker" ]] ||
	fail "refusing to delete Pod ${FIRST_WORKER_ID}: app label is ${pod_app}, want renice-scheduler-worker"
FIRST_WORKER_UID="$(kubectl get pod -n "$NAMESPACE" "$FIRST_WORKER_ID" -o jsonpath='{.metadata.uid}')"

kill_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
kill_epoch_ms="$(date -u +'%s%3N')"
log "force deleting Worker Pod ${FIRST_WORKER_ID} (${FIRST_WORKER_UID})"
# 从发出删除请求开始，任何退出都必须留下故障注入后的诊断证据。
arm_post_injection_failure_handling
delete_output=""
if delete_output="$(kubectl delete pod -n "$NAMESPACE" "$FIRST_WORKER_ID" \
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
			"Worker Pod delete command failed (${POD_DELETE_STATE}): ${delete_output}" \
			"$delete_exit_code"
	fi
fi

log "waiting for attempt recovery and retry"
wait_for_terminal_state "$execution_id"

# 成功进入终态后先保存快照；其他退出路径由 fail_after_injection 统一取证。
printf '%s\n' "$FINAL_DETAIL" | jq . >"${output_dir}/execution-final.json"

if [[ "$FINAL_STATUS" != "success" ]]; then
	fail "execution reached terminal status ${FINAL_STATUS}, want success after retry"
fi

attempt_count="$(jq '.attempts | length' <<<"$FINAL_DETAIL")"
[[ "$attempt_count" == "2" ]] || fail "attempt count is ${attempt_count}, want 2"

first_status="$(jq -er '.attempts[] | select(.attempt_no == 1) | .status' <<<"$FINAL_DETAIL")"
second_status="$(jq -er '.attempts[] | select(.attempt_no == 2) | .status' <<<"$FINAL_DETAIL")"
second_worker_id="$(jq -er '.attempts[] | select(.attempt_no == 2) | .worker_id' <<<"$FINAL_DETAIL")"
second_fencing_token="$(jq -er '.attempts[] | select(.attempt_no == 2) | .fencing_token' <<<"$FINAL_DETAIL")"

[[ "$first_status" == "timeout" ]] || fail "attempt 1 status is ${first_status}, want timeout"
[[ "$second_status" == "success" ]] || fail "attempt 2 status is ${second_status}, want success"
[[ "$second_worker_id" != "$FIRST_WORKER_ID" ]] ||
	fail "attempt 2 was assigned to the deleted Worker ID ${FIRST_WORKER_ID}"
[[ "$second_fencing_token" =~ ^[1-9][0-9]*$ ]] ||
	fail "attempt 2 has invalid fencing token: ${second_fencing_token}"
((second_fencing_token > FIRST_FENCING_TOKEN)) ||
	fail "fencing token did not increase: ${FIRST_FENCING_TOKEN} -> ${second_fencing_token}"

assert_event_exists "$FINAL_DETAIL" "attempt_execution_timeout"
assert_event_exists "$FINAL_DETAIL" "execution_retry_scheduled"
assert_event_exists "$FINAL_DETAIL" "execution_finished"

log "replaying the same Idempotency-Key to verify execution deduplication"
replay_json="$(trigger_execution "$task_id" "$idempotency_key")"
[[ "$(jq -r '.id' <<<"$replay_json")" == "$execution_id" ]] ||
	fail "idempotent replay returned a different execution"
[[ "$(jq -r '.created' <<<"$replay_json")" == "false" ]] ||
	fail "idempotent replay unexpectedly created another execution"
printf '%s\n' "$replay_json" | jq . >"${output_dir}/execution-replay.json"

recovery_at="$(jq -er '[.events[] | select(.event_type == "attempt_execution_timeout")] | first | .created_at' <<<"$FINAL_DETAIL")"
second_started_at="$(jq -er '.attempts[] | select(.attempt_no == 2) | .started_at' <<<"$FINAL_DETAIL")"
finished_at="$(jq -er '.finished_at' <<<"$FINAL_DETAIL")"

recovery_latency_ms="unavailable"
redispatch_latency_ms="unavailable"
total_recovery_ms="unavailable"
if recovery_epoch_ms="$(date -u -d "$recovery_at" +'%s%3N' 2>/dev/null)" &&
	second_started_epoch_ms="$(date -u -d "$second_started_at" +'%s%3N' 2>/dev/null)" &&
	finished_epoch_ms="$(date -u -d "$finished_at" +'%s%3N' 2>/dev/null)"; then
	recovery_latency_ms="$((recovery_epoch_ms - kill_epoch_ms))"
	redispatch_latency_ms="$((second_started_epoch_ms - recovery_epoch_ms))"
	total_recovery_ms="$((finished_epoch_ms - kill_epoch_ms))"
fi

jq -n \
	--arg execution_id "$execution_id" \
	--arg idempotency_key "$idempotency_key" \
	--arg killed_worker_id "$FIRST_WORKER_ID" \
	--arg killed_worker_uid "$FIRST_WORKER_UID" \
	--arg retry_worker_id "$second_worker_id" \
	--arg kill_at "$kill_at" \
	--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
	--arg pod_delete_state "$POD_DELETE_STATE" \
	--arg pod_delete_error "$POD_DELETE_ERROR" \
	--arg recovery_at "$recovery_at" \
	--arg second_started_at "$second_started_at" \
	--arg finished_at "$finished_at" \
	--arg first_fencing_token "$FIRST_FENCING_TOKEN" \
	--arg second_fencing_token "$second_fencing_token" \
	--arg recovery_latency_ms "$recovery_latency_ms" \
	--arg redispatch_latency_ms "$redispatch_latency_ms" \
	--arg total_recovery_ms "$total_recovery_ms" \
	'{
		execution_id: $execution_id,
		idempotency_key: $idempotency_key,
		killed_worker: {id: $killed_worker_id, uid: $killed_worker_uid},
		retry_worker_id: $retry_worker_id,
		pod_delete_confirmed: $pod_delete_confirmed,
		pod_delete_state: $pod_delete_state,
		pod_delete_error: (
			if $pod_delete_error == "" then null else $pod_delete_error end
		),
		fencing_token: {attempt_1: $first_fencing_token, attempt_2: $second_fencing_token},
		timeline: {
			kill_at: $kill_at,
			recovered_at: $recovery_at,
			attempt_2_started_at: $second_started_at,
			finished_at: $finished_at
		},
		latency_ms: {
			kill_to_recovery: $recovery_latency_ms,
			recovery_to_redispatch: $redispatch_latency_ms,
			kill_to_success: $total_recovery_ms
		},
		assertions: {
			attempt_1_timeout: true,
			attempt_2_success: true,
			fencing_token_increased: true,
			idempotent_replay_reused_execution: true
		}
	}' >"${output_dir}/summary.json"

log "worker crash recovery experiment passed"
jq . "${output_dir}/summary.json"
log "evidence saved under ${output_dir}"
