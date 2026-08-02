#!/usr/bin/env bash
set -Eeuo pipefail

NAMESPACE="${NAMESPACE:-renice-scheduler}"
SCHEDULER_SELECTOR="${SCHEDULER_SELECTOR:-app=renice-scheduler-scheduler}"
WORKER_SELECTOR="${WORKER_SELECTOR:-app=renice-scheduler-worker}"
WORKER_DEPLOYMENT="${WORKER_DEPLOYMENT:-renice-scheduler-worker}"

API_BASE_URL="${API_BASE_URL:-}"
PROMETHEUS_BASE_URL="${PROMETHEUS_BASE_URL:-}"
API_LOCAL_PORT="${API_LOCAL_PORT:-18080}"
PROMETHEUS_LOCAL_PORT="${PROMETHEUS_LOCAL_PORT:-19090}"

ADMIN_API_KEY="${ADMIN_API_KEY:-}"
SUCCESS_TARGET_URL="${SUCCESS_TARGET_URL:-}"
FAILED_TARGET_URL="${FAILED_TARGET_URL:-}"
TIMEOUT_TARGET_URL="${TIMEOUT_TARGET_URL:-}"
CONFIRM_WORKER_SCALE="${CONFIRM_WORKER_SCALE:-}"
CONFIRM_ISOLATED_TASK_TRAFFIC="${CONFIRM_ISOLATED_TASK_TRAFFIC:-}"

EXPECTED_SCHEDULERS="${EXPECTED_SCHEDULERS:-3}"
EXPECTED_WORKERS="${EXPECTED_WORKERS:-3}"
NORMAL_TASK_TIMEOUT_SECONDS="${NORMAL_TASK_TIMEOUT_SECONDS:-15}"
TIMEOUT_TASK_SECONDS="${TIMEOUT_TASK_SECONDS:-2}"
WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-180}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-2}"
QUERY_TIMEOUT_SECONDS="${QUERY_TIMEOUT_SECONDS:-5}"
RANGE_STEP_SECONDS="${RANGE_STEP_SECONDS:-5}"
OUTPUT_ROOT="${OUTPUT_ROOT:-tmp/observability-validation}"

API_PORT_FORWARD_PID=""
PROMETHEUS_PORT_FORWARD_PID=""
API_PORT_FORWARD_LOG=""
PROMETHEUS_PORT_FORWARD_LOG=""
OUTPUT_DIR=""
RUN_ID=""
STARTED_AT=""
OBSERVATION_START_EPOCH=""
PHASE="preflight"
FAILURE_REASON=""
LAST_PROMETHEUS_VALUE=""
LAST_WORKER_COUNTERS=""
LAST_EXECUTION_DETAIL=""
LEADER_RANGE_EXPECTED_SAMPLES=""
ORIGINAL_WORKER_REPLICAS=""
WORKER_REPLICAS_CHANGED="false"
CLEANUP_RESTORE_RESULT="not_needed"
CLEANUP_RESTORE_ERROR=""
TEMP_FILES=()

LEADER_QUERY='sum(renice_scheduler_leader) or vector(0)'
REGISTERED_WORKERS_QUERY='max(renice_scheduler_registered_workers * on(namespace, pod) renice_scheduler_leader) or vector(0)'

log() {
	printf '[%s] %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*"
}

register_temp_file() {
	TEMP_FILES+=("$1")
}

require_command() {
	command -v "$1" >/dev/null 2>&1 || fail "missing required command: $1"
}

require_positive_integer() {
	local name="$1"
	local value="$2"
	[[ "$value" =~ ^[1-9][0-9]*$ ]] ||
		fail "$name must be a positive integer, got $value"
}

require_http_url() {
	local name="$1"
	local value="$2"
	case "$value" in
		http://* | https://*) ;;
		*) fail "$name must start with http:// or https://" ;;
	esac
}

write_json_atomically() {
	local path="$1"
	local temporary="${path}.tmp.$$"
	register_temp_file "$temporary"

	if ! jq . >"$temporary"; then
		rm -f "$temporary"
		return 1
	fi
	if ! mv -f "$temporary" "$path"; then
		rm -f "$temporary"
		return 1
	fi
}

write_failure_summary() {
	[[ -n "$OUTPUT_DIR" ]] || return 0

	local summary
	summary="$(jq -n \
		--arg reason "$FAILURE_REASON" \
		--arg phase "$PHASE" \
		--arg started_at "$STARTED_AT" \
		--arg failed_at "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" \
		--arg cleanup_restore_result "$CLEANUP_RESTORE_RESULT" \
		--arg cleanup_restore_error "$CLEANUP_RESTORE_ERROR" \
		--arg original_worker_replicas "$ORIGINAL_WORKER_REPLICAS" \
		'{
			outcome: "failed",
			failure_reason: (
				if $reason == "" then "unexpected command failure" else $reason end
			),
			failed_phase: $phase,
			started_at: (if $started_at == "" then null else $started_at end),
			failed_at: $failed_at,
			cleanup: {
				worker_replicas_restore: $cleanup_restore_result,
				worker_replicas_restore_error: (
					if $cleanup_restore_error == "" then null else $cleanup_restore_error end
				),
				original_worker_replicas: (
					if $original_worker_replicas == "" then null
					else ($original_worker_replicas | tonumber)
					end
				)
			},
			artifacts_may_be_partial: true
		}'
	)" || return 1
	printf '%s\n' "$summary" | write_json_atomically "${OUTPUT_DIR}/summary.json"
}

stop_port_forward() {
	local pid="$1"
	if [[ -n "$pid" ]]; then
		kill "$pid" >/dev/null 2>&1 || true
		wait "$pid" >/dev/null 2>&1 || true
	fi
}

restore_worker_replicas() {
	[[ "$WORKER_REPLICAS_CHANGED" == "true" ]] || return 0
	[[ "$ORIGINAL_WORKER_REPLICAS" =~ ^[1-9][0-9]*$ ]] || {
		CLEANUP_RESTORE_RESULT="failed"
		CLEANUP_RESTORE_ERROR="original replica count is unavailable"
		return 1
	}

	local output
	if output="$(kubectl scale deployment -n "$NAMESPACE" "$WORKER_DEPLOYMENT" \
		--replicas="$ORIGINAL_WORKER_REPLICAS" \
		--request-timeout="${QUERY_TIMEOUT_SECONDS}s" 2>&1)"; then
		CLEANUP_RESTORE_RESULT="restored"
		WORKER_REPLICAS_CHANGED="false"
		return 0
	fi

	CLEANUP_RESTORE_RESULT="failed"
	CLEANUP_RESTORE_ERROR="$output"
	return 1
}

cleanup() {
	local exit_code=$?
	trap - EXIT ERR INT TERM
	set +Ee

	restore_worker_replicas || true
	stop_port_forward "$API_PORT_FORWARD_PID"
	stop_port_forward "$PROMETHEUS_PORT_FORWARD_PID"

	if ((exit_code != 0)); then
		write_failure_summary || true
	fi

	local temporary
	for temporary in "${TEMP_FILES[@]}"; do
		rm -f "$temporary"
	done
	exit "$exit_code"
}

handle_error() {
	local exit_code="$1"
	local line="$2"
	local command="$3"
	if [[ -z "$FAILURE_REASON" ]]; then
		FAILURE_REASON="unexpected command failure at line ${line}: ${command}"
	fi
	return "$exit_code"
}

fail() {
	FAILURE_REASON="$*"
	printf 'ERROR: %s\n' "$FAILURE_REASON" >&2
	exit 1
}

trap cleanup EXIT
trap 'handle_error "$?" "$LINENO" "$BASH_COMMAND"' ERR
trap 'FAILURE_REASON="interrupted by SIGINT"; exit 130' INT
trap 'FAILURE_REASON="terminated by SIGTERM"; exit 143' TERM

# 先确认生成失败证据所需的基础工具，再建立本次运行目录。后续 preflight
# 失败也能由 EXIT trap 写入 summary.json。
for command_name in jq date mkdir mv rm; do
	require_command "$command_name"
done

STARTED_AT="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
RUN_ID="$(date -u +'%Y%m%dT%H%M%SZ')-$$"
OUTPUT_DIR="${OUTPUT_ROOT}/${RUN_ID}"
mkdir -p "$OUTPUT_DIR"
: >"${OUTPUT_DIR}/leader-observations.ndjson"

for command_name in curl kubectl mktemp sleep; do
	require_command "$command_name"
done

for integer_setting in \
	API_LOCAL_PORT \
	PROMETHEUS_LOCAL_PORT \
	EXPECTED_SCHEDULERS \
	EXPECTED_WORKERS \
	NORMAL_TASK_TIMEOUT_SECONDS \
	TIMEOUT_TASK_SECONDS \
	WAIT_TIMEOUT_SECONDS \
	POLL_INTERVAL_SECONDS \
	QUERY_TIMEOUT_SECONDS \
	RANGE_STEP_SECONDS; do
	require_positive_integer "$integer_setting" "${!integer_setting}"
done

((EXPECTED_WORKERS >= 2)) || fail "EXPECTED_WORKERS must be at least 2"
[[ -n "$ADMIN_API_KEY" ]] || fail "ADMIN_API_KEY is required"
[[ "$CONFIRM_WORKER_SCALE" == "yes" ]] ||
	fail "set CONFIRM_WORKER_SCALE=yes to allow scaling the Worker Deployment down by one replica"
[[ "$CONFIRM_ISOLATED_TASK_TRAFFIC" == "yes" ]] ||
	fail "set CONFIRM_ISOLATED_TASK_TRAFFIC=yes after stopping other task traffic during validation"
[[ -n "$SUCCESS_TARGET_URL" ]] || fail "SUCCESS_TARGET_URL is required"
[[ -n "$FAILED_TARGET_URL" ]] || fail "FAILED_TARGET_URL is required"
[[ -n "$TIMEOUT_TARGET_URL" ]] || fail "TIMEOUT_TARGET_URL is required"
require_http_url "SUCCESS_TARGET_URL" "$SUCCESS_TARGET_URL"
require_http_url "FAILED_TARGET_URL" "$FAILED_TARGET_URL"
require_http_url "TIMEOUT_TARGET_URL" "$TIMEOUT_TARGET_URL"

start_api_port_forward() {
	API_PORT_FORWARD_LOG="$(mktemp)"
	register_temp_file "$API_PORT_FORWARD_LOG"
	kubectl port-forward -n "$NAMESPACE" service/renice-scheduler-api \
		"${API_LOCAL_PORT}:8080" >"$API_PORT_FORWARD_LOG" 2>&1 &
	API_PORT_FORWARD_PID=$!
	API_BASE_URL="http://127.0.0.1:${API_LOCAL_PORT}"
}

start_prometheus_port_forward() {
	PROMETHEUS_PORT_FORWARD_LOG="$(mktemp)"
	register_temp_file "$PROMETHEUS_PORT_FORWARD_LOG"
	kubectl port-forward -n "$NAMESPACE" service/renice-scheduler-prometheus \
		"${PROMETHEUS_LOCAL_PORT}:9090" >"$PROMETHEUS_PORT_FORWARD_LOG" 2>&1 &
	PROMETHEUS_PORT_FORWARD_PID=$!
	PROMETHEUS_BASE_URL="http://127.0.0.1:${PROMETHEUS_LOCAL_PORT}"
}

wait_for_http_endpoint() {
	local name="$1"
	local url="$2"
	local pid="$3"
	local log_path="$4"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))

	while ((SECONDS < deadline)); do
		if curl --silent --fail \
			--connect-timeout "$QUERY_TIMEOUT_SECONDS" \
			--max-time "$QUERY_TIMEOUT_SECONDS" \
			"$url" >/dev/null 2>&1; then
			log "${name} is ready at ${url}"
			return 0
		fi
		if [[ -n "$pid" ]] && ! kill -0 "$pid" >/dev/null 2>&1; then
			[[ -f "$log_path" ]] && cat "$log_path" >&2
			fail "${name} port-forward exited before becoming ready"
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done

	[[ -f "$log_path" ]] && cat "$log_path" >&2
	fail "timed out waiting for ${name} at ${url}"
}

api_get() {
	local path="$1"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$QUERY_TIMEOUT_SECONDS" \
		--max-time "$QUERY_TIMEOUT_SECONDS" \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		"${API_BASE_URL}${path}"
}

api_post_json() {
	local path="$1"
	local body="$2"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$QUERY_TIMEOUT_SECONDS" \
		--max-time "$QUERY_TIMEOUT_SECONDS" \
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
		--connect-timeout "$QUERY_TIMEOUT_SECONDS" \
		--max-time "$QUERY_TIMEOUT_SECONDS" \
		--request POST \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		--header "Idempotency-Key: ${idempotency_key}" \
		"${API_BASE_URL}/api/v1/tasks/${task_id}/executions"
}

# Docker Desktop 的 port-forward 偶尔会让 Windows curl 在完整响应体已经落盘后仍以 28
# 退出。这里只在 Prometheus 成功 envelope 可被完整解析时接纳该超时；调用方仍会继续
# 校验 resultType、时序数量、标签和值，空响应或截断 JSON 不会通过。
prometheus_get_json() {
	local output_path="$1"
	shift
	local stderr_path="${output_path}.curl.stderr.tmp.$$"
	local curl_exit=0
	register_temp_file "$stderr_path"

	: >"$output_path"
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$QUERY_TIMEOUT_SECONDS" \
		--max-time "$QUERY_TIMEOUT_SECONDS" \
		--get \
		"$@" \
		--output "$output_path" 2>"$stderr_path" || curl_exit=$?

	if ((curl_exit != 0)); then
		if ((curl_exit == 28)) && jq -e '
			type == "object"
			and .status == "success"
			and (.data | type == "object")
		' "$output_path" >/dev/null 2>&1; then
			rm -f "$stderr_path"
			return 0
		fi

		cat "$stderr_path" >&2
		rm -f "$stderr_path"
		return "$curl_exit"
	fi

	rm -f "$stderr_path"
	jq -e '
		type == "object"
		and .status == "success"
		and (.data | type == "object")
	' "$output_path" >/dev/null 2>&1
}

prometheus_query_scalar() {
	local query="$1"
	local response_file
	response_file="$(mktemp)"
	register_temp_file "$response_file"

	if ! prometheus_get_json "$response_file" \
		--data-urlencode "query=${query}" \
		"${PROMETHEUS_BASE_URL}/api/v1/query"; then
		rm -f "$response_file"
		return 1
	fi

	if ! LAST_PROMETHEUS_VALUE="$(jq -er '
		select(.status == "success")
		| select(.data.resultType == "vector")
		| select((.data.result | length) == 1)
		| .data.result[0].value[1]
		| tonumber
	' "$response_file")"; then
		rm -f "$response_file"
		return 1
	fi
	rm -f "$response_file"
}

prometheus_query_worker_outcomes() {
	local response_file
	response_file="$(mktemp)"
	register_temp_file "$response_file"

	if ! prometheus_get_json "$response_file" \
		--data-urlencode 'query=sum by (outcome) (renice_worker_tasks_total)' \
		"${PROMETHEUS_BASE_URL}/api/v1/query"; then
		rm -f "$response_file"
		return 1
	fi

	# 一次查询同时读取四类 Counter，避免逐个查询产生跨 scrape 的时间偏差。
	if ! LAST_WORKER_COUNTERS="$(jq -ce '
		select(.status == "success")
		| select(.data.resultType == "vector")
		| .data.result as $result
		| select(all($result[];
			.metric.outcome == "completed"
			or .metric.outcome == "failed"
			or .metric.outcome == "timeout"
			or .metric.outcome == "cancelled"
		))
		| select(([$result[].metric.outcome] | unique | length) == ($result | length))
		| reduce $result[] as $series (
			{completed: 0, failed: 0, timeout: 0, cancelled: 0};
			.[$series.metric.outcome] = ($series.value[1] | tonumber)
		)
	' "$response_file")"; then
		rm -f "$response_file"
		return 1
	fi
	rm -f "$response_file"
}

number_equals() {
	local actual="$1"
	local expected="$2"
	jq -en \
		--arg actual "$actual" \
		--argjson expected "$expected" \
		'($actual | tonumber) == $expected' >/dev/null
}

capture_pods() {
	local selector="$1"
	local path="$2"
	local temporary="${path}.raw.tmp.$$"
	register_temp_file "$temporary"

	if ! kubectl get pods -n "$NAMESPACE" --selector "$selector" -o json \
		--request-timeout="${QUERY_TIMEOUT_SECONDS}s" >"$temporary"; then
		return 1
	fi
	jq . "$temporary" | write_json_atomically "$path"
}

ready_pod_count() {
	local path="$1"
	jq -r '
		[
			.items[]
			| select(.metadata.deletionTimestamp == null)
			| select(.status.phase == "Running")
			| select(any(.status.containerStatuses[]?; .ready == true))
		] | length
	' "$path"
}

wait_for_ready_pods() {
	local description="$1"
	local selector="$2"
	local expected="$3"
	local path="$4"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local count=""

	while ((SECONDS < deadline)); do
		if capture_pods "$selector" "$path"; then
			count="$(ready_pod_count "$path")"
			if number_equals "$count" "$expected"; then
				log "${description}: ${count} Ready Pod(s)"
				return 0
			fi
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for ${description} to have ${expected} Ready Pod(s); last count=${count:-unknown}"
}

capture_prometheus_targets() {
	local path="$1"
	local temporary="${path}.raw.tmp.$$"
	register_temp_file "$temporary"

	if ! prometheus_get_json "$temporary" \
		--data-urlencode 'query=up{job=~"renice-scheduler-(scheduler|worker)"}' \
		"${PROMETHEUS_BASE_URL}/api/v1/query"; then
		return 1
	fi
	jq . "$temporary" | write_json_atomically "$path"
}

targets_are_up() {
	local path="$1"
	local expected_schedulers="$2"
	local expected_workers="$3"

	jq -e \
		--argjson expected_schedulers "$expected_schedulers" \
		--argjson expected_workers "$expected_workers" '
		select(.status == "success")
		| select(.data.resultType == "vector")
		| .data.result as $targets
		| [$targets[] | select(.metric.job == "renice-scheduler-scheduler")] as $schedulers
		| [$targets[] | select(.metric.job == "renice-scheduler-worker")] as $workers
		| ($schedulers | length) == $expected_schedulers
		and ($workers | length) == $expected_workers
		and all($schedulers[]; (.["value"][1] | tonumber) == 1)
		and all($workers[]; (.["value"][1] | tonumber) == 1)
	' "$path" >/dev/null
}

wait_for_targets_up() {
	local expected_schedulers="$1"
	local expected_workers="$2"
	local path="$3"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))

	while ((SECONDS < deadline)); do
		if capture_prometheus_targets "$path" &&
			targets_are_up "$path" "$expected_schedulers" "$expected_workers"; then
			log "Prometheus targets are UP: scheduler=${expected_schedulers}, worker=${expected_workers}"
			return 0
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for all Scheduler and Worker Prometheus targets to become UP"
}

wait_for_metric_value() {
	local description="$1"
	local query="$2"
	local expected="$3"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local last_value=""

	while ((SECONDS < deadline)); do
		if prometheus_query_scalar "$query"; then
			last_value="$LAST_PROMETHEUS_VALUE"
			if number_equals "$last_value" "$expected"; then
				log "${description}: ${last_value}"
				return 0
			fi
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for ${description}=${expected}; last value=${last_value:-unknown}"
}

record_leader_observation() {
	local stage="$1"
	if ! prometheus_query_scalar "$LEADER_QUERY"; then
		fail "failed to query active Leader count at stage ${stage}"
	fi
	number_equals "$LAST_PROMETHEUS_VALUE" 1 ||
		fail "active Leader count at stage ${stage} is ${LAST_PROMETHEUS_VALUE}, want 1"

	jq -nc \
		--arg observed_at "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" \
		--arg stage "$stage" \
		--arg value "$LAST_PROMETHEUS_VALUE" \
		'{observed_at: $observed_at, stage: $stage, value: ($value | tonumber)}' \
		>>"${OUTPUT_DIR}/leader-observations.ndjson"
}

wait_for_execution_terminal() {
	local execution_id="$1"
	local expected_status="$2"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local detail status

	while ((SECONDS < deadline)); do
		if detail="$(api_get "/api/v1/executions/${execution_id}" 2>/dev/null)" &&
			jq -e 'type == "object"' >/dev/null 2>&1 <<<"$detail"; then
			status="$(jq -r '.status // empty' <<<"$detail")"
			case "$status" in
				success | failed | timeout | cancelled)
					[[ "$status" == "$expected_status" ]] ||
						fail "execution ${execution_id} finished as ${status}, want ${expected_status}"
					LAST_EXECUTION_DETAIL="$detail"
					return 0
					;;
			esac
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for execution ${execution_id} to finish as ${expected_status}"
}

counter_snapshot_has_expected_delta() {
	local label="$1"
	local baseline="$2"
	local current="$3"

	jq -en \
		--arg outcome_label "$label" \
		--argjson baseline "$baseline" \
		--argjson current "$current" '
		["completed", "failed", "timeout", "cancelled"] as $labels
		| all($labels[];
			($current[.] - $baseline[.]) ==
			(if . == $outcome_label then 1 else 0 end)
		)
	' >/dev/null
}

counter_snapshot_has_impossible_delta() {
	local label="$1"
	local baseline="$2"
	local current="$3"

	jq -en \
		--arg outcome_label "$label" \
		--argjson baseline "$baseline" \
		--argjson current "$current" '
		["completed", "failed", "timeout", "cancelled"] as $labels
		| any($labels[];
			($current[.] - $baseline[.]) < 0
			or ($current[.] - $baseline[.]) >
				(if . == $outcome_label then 1 else 0 end)
		)
	' >/dev/null
}

wait_for_counter_delta() {
	local label="$1"
	local baseline="$2"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local last_snapshot=""

	while ((SECONDS < deadline)); do
		if prometheus_query_worker_outcomes; then
			last_snapshot="$LAST_WORKER_COUNTERS"
			if counter_snapshot_has_expected_delta "$label" "$baseline" "$last_snapshot"; then
				return 0
			fi
			if counter_snapshot_has_impossible_delta "$label" "$baseline" "$last_snapshot"; then
				fail "worker outcome counters were contaminated; label=${label}, baseline=${baseline}, current=${last_snapshot}"
			fi
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "worker outcome counter ${label} did not increase exactly once; baseline=${baseline}, last=${last_snapshot:-unknown}"
}

run_outcome_scenario() {
	local name="$1"
	local expected_status="$2"
	local outcome_label="$3"
	local target_url="$4"
	local timeout_seconds="$5"
	local counter_before task_body task_json task_id execution_json execution_id idempotency_key counter_after

	PHASE="${name} outcome metric"
	prometheus_query_worker_outcomes ||
		fail "failed to query baseline Worker outcome counters"
	counter_before="$LAST_WORKER_COUNTERS"

	task_body="$(jq -n \
		--arg name "observability ${name} ${RUN_ID}" \
		--arg target_url "$target_url" \
		--argjson timeout_seconds "$timeout_seconds" \
		'{
			name: $name,
			description: "observability runtime validation",
			task_type: "http",
			payload: {url: $target_url, method: "GET"},
			timeout_seconds: $timeout_seconds,
			max_attempts: 1,
			retry_backoff_seconds: 0,
			enabled: true
		}'
	)"

	log "creating ${name} validation task"
	task_json="$(api_post_json '/api/v1/tasks' "$task_body")"
	task_id="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$task_json")"
	printf '%s\n' "$task_json" | write_json_atomically "${OUTPUT_DIR}/${name}-task.json"

	idempotency_key="observability-${RUN_ID}-${name}"
	execution_json="$(trigger_execution "$task_id" "$idempotency_key")"
	execution_id="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$execution_json")"
	[[ "$(jq -r '.created' <<<"$execution_json")" == "true" ]] ||
		fail "${name} validation trigger did not create a new execution"
	printf '%s\n' "$execution_json" |
		write_json_atomically "${OUTPUT_DIR}/${name}-execution-created.json"

	wait_for_execution_terminal "$execution_id" "$expected_status"
	jq -e \
		--arg expected_status "$expected_status" '
		.status == $expected_status
		and (.attempts | length) == 1
		and .attempts[0].status == $expected_status
	' >/dev/null <<<"$LAST_EXECUTION_DETAIL" ||
		fail "${name} execution detail does not contain exactly one ${expected_status} attempt"
	printf '%s\n' "$LAST_EXECUTION_DETAIL" |
		write_json_atomically "${OUTPUT_DIR}/${name}-execution-final.json"

	wait_for_counter_delta "$outcome_label" "$counter_before"
	counter_after="$LAST_WORKER_COUNTERS"

	jq -n \
		--arg name "$name" \
		--arg task_id "$task_id" \
		--arg execution_id "$execution_id" \
		--arg execution_status "$expected_status" \
		--arg outcome_label "$outcome_label" \
		--argjson counter_before "$counter_before" \
		--argjson counter_after "$counter_after" '
		{
			name: $name,
			task_id: $task_id,
			execution_id: $execution_id,
			execution_status: $execution_status,
			outcome_label: $outcome_label,
			counter_before: $counter_before,
			counter_after: $counter_after,
			counter_delta: {
				completed: ($counter_after.completed - $counter_before.completed),
				failed: ($counter_after.failed - $counter_before.failed),
				timeout: ($counter_after.timeout - $counter_before.timeout),
				cancelled: ($counter_after.cancelled - $counter_before.cancelled)
			},
			assertions: {
				execution_reached_expected_terminal_status: true,
				target_outcome_counter_increased_exactly_once: true,
				other_outcome_counters_unchanged: true,
				isolated_task_traffic_confirmed: true
			}
		}' | write_json_atomically "${OUTPUT_DIR}/${name}-scenario.json"

	record_leader_observation "after-${name}-scenario"
}

capture_leader_range() {
	local end_epoch expected_sample_count path temporary
	end_epoch="$(date -u +'%s')"
	((end_epoch >= OBSERVATION_START_EPOCH)) ||
		fail "Leader range end precedes observation start"
	expected_sample_count=$(((end_epoch - OBSERVATION_START_EPOCH) / RANGE_STEP_SECONDS + 1))
	((expected_sample_count >= 2)) ||
		fail "Leader range is too short to contain two samples"
	LEADER_RANGE_EXPECTED_SAMPLES="$expected_sample_count"
	path="${OUTPUT_DIR}/leader-range.json"
	temporary="${path}.raw.tmp.$$"
	register_temp_file "$temporary"

	if ! prometheus_get_json "$temporary" \
		--data-urlencode "query=${LEADER_QUERY}" \
		--data-urlencode "start=${OBSERVATION_START_EPOCH}" \
		--data-urlencode "end=${end_epoch}" \
		--data-urlencode "step=${RANGE_STEP_SECONDS}" \
		"${PROMETHEUS_BASE_URL}/api/v1/query_range"; then
		fail "failed to query the Leader range from Prometheus"
	fi
	jq . "$temporary" | write_json_atomically "$path"

	jq -e \
		--argjson expected_sample_count "$expected_sample_count" '
		.status == "success"
		and .data.resultType == "matrix"
		and (.data.result | length) == 1
		and (.data.result[0].values | length) == $expected_sample_count
		and all(.data.result[0].values[]; (.[1] | tonumber) == 1)
	' "$path" >/dev/null ||
		fail "Leader range has missing samples or contains a value other than 1; expected_samples=${expected_sample_count}"
}

PHASE="Kubernetes permissions"
for permission in \
	"get pods" \
	"list pods" \
	"get deployments.apps" \
	"get deployments.apps/scale" \
	"update deployments.apps/scale"; do
	read -r verb resource <<<"$permission"
	[[ "$(kubectl auth can-i "$verb" "$resource" -n "$NAMESPACE" \
		--request-timeout="${QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
		fail "current Kubernetes identity cannot ${verb} ${resource} in namespace ${NAMESPACE}"
done
if [[ -z "$API_BASE_URL" || -z "$PROMETHEUS_BASE_URL" ]]; then
	for permission in "get services" "create pods/portforward"; do
		read -r verb resource <<<"$permission"
		[[ "$(kubectl auth can-i "$verb" "$resource" -n "$NAMESPACE" \
			--request-timeout="${QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
			fail "current Kubernetes identity cannot ${verb} ${resource} in namespace ${NAMESPACE}"
	done
fi

PHASE="runtime endpoints"
if [[ -z "$API_BASE_URL" ]]; then
	start_api_port_forward
else
	API_BASE_URL="${API_BASE_URL%/}"
fi
if [[ -z "$PROMETHEUS_BASE_URL" ]]; then
	start_prometheus_port_forward
else
	PROMETHEUS_BASE_URL="${PROMETHEUS_BASE_URL%/}"
fi
wait_for_http_endpoint "control API" "${API_BASE_URL}/livez" \
	"$API_PORT_FORWARD_PID" "$API_PORT_FORWARD_LOG"
wait_for_http_endpoint "Prometheus" "${PROMETHEUS_BASE_URL}/-/ready" \
	"$PROMETHEUS_PORT_FORWARD_PID" "$PROMETHEUS_PORT_FORWARD_LOG"

kubectl version -o json --request-timeout="${QUERY_TIMEOUT_SECONDS}s" |
	write_json_atomically "${OUTPUT_DIR}/kubernetes-version.json"

PHASE="initial topology"
ORIGINAL_WORKER_REPLICAS="$(kubectl get deployment -n "$NAMESPACE" "$WORKER_DEPLOYMENT" \
	-o jsonpath='{.spec.replicas}' --request-timeout="${QUERY_TIMEOUT_SECONDS}s")"
[[ "$ORIGINAL_WORKER_REPLICAS" =~ ^[1-9][0-9]*$ ]] ||
	fail "Worker Deployment has an invalid replica count: ${ORIGINAL_WORKER_REPLICAS}"
number_equals "$ORIGINAL_WORKER_REPLICAS" "$EXPECTED_WORKERS" ||
	fail "Worker Deployment replicas=${ORIGINAL_WORKER_REPLICAS}, want EXPECTED_WORKERS=${EXPECTED_WORKERS}"

wait_for_ready_pods "Scheduler" "$SCHEDULER_SELECTOR" "$EXPECTED_SCHEDULERS" \
	"${OUTPUT_DIR}/scheduler-pods-before.json"
wait_for_ready_pods "Worker" "$WORKER_SELECTOR" "$EXPECTED_WORKERS" \
	"${OUTPUT_DIR}/worker-pods-before.json"
wait_for_targets_up "$EXPECTED_SCHEDULERS" "$EXPECTED_WORKERS" \
	"${OUTPUT_DIR}/targets-before.json"
wait_for_metric_value "active Leader count" "$LEADER_QUERY" 1
wait_for_metric_value "registered Worker count" "$REGISTERED_WORKERS_QUERY" "$EXPECTED_WORKERS"
record_leader_observation "initial"
OBSERVATION_START_EPOCH="$(date -u +'%s')"

run_outcome_scenario "success" "success" "completed" \
	"$SUCCESS_TARGET_URL" "$NORMAL_TASK_TIMEOUT_SECONDS"
run_outcome_scenario "failed" "failed" "failed" \
	"$FAILED_TARGET_URL" "$NORMAL_TASK_TIMEOUT_SECONDS"
run_outcome_scenario "timeout" "timeout" "timeout" \
	"$TIMEOUT_TARGET_URL" "$TIMEOUT_TASK_SECONDS"

PHASE="Worker connection transition"
record_leader_observation "before-worker-scale-down"
prometheus_query_scalar "$REGISTERED_WORKERS_QUERY" ||
	fail "failed to query registered Worker count before scale-down"
worker_count_before="$LAST_PROMETHEUS_VALUE"
number_equals "$worker_count_before" "$EXPECTED_WORKERS" ||
	fail "registered Worker count before scale-down is ${worker_count_before}, want ${EXPECTED_WORKERS}"

worker_count_down_expected=$((EXPECTED_WORKERS - 1))
worker_scaled_down_at="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
WORKER_REPLICAS_CHANGED="true"
log "scaling Worker Deployment ${EXPECTED_WORKERS} -> ${worker_count_down_expected}"
kubectl scale deployment -n "$NAMESPACE" "$WORKER_DEPLOYMENT" \
	--replicas="$worker_count_down_expected" \
	--request-timeout="${QUERY_TIMEOUT_SECONDS}s"

wait_for_ready_pods "scaled-down Worker" "$WORKER_SELECTOR" "$worker_count_down_expected" \
	"${OUTPUT_DIR}/worker-pods-down.json"
wait_for_metric_value "registered Worker count after scale-down" \
	"$REGISTERED_WORKERS_QUERY" "$worker_count_down_expected"
worker_count_down="$LAST_PROMETHEUS_VALUE"
wait_for_targets_up "$EXPECTED_SCHEDULERS" "$worker_count_down_expected" \
	"${OUTPUT_DIR}/targets-worker-down.json"
record_leader_observation "worker-scaled-down"

log "restoring Worker Deployment ${worker_count_down_expected} -> ${ORIGINAL_WORKER_REPLICAS}"
kubectl scale deployment -n "$NAMESPACE" "$WORKER_DEPLOYMENT" \
	--replicas="$ORIGINAL_WORKER_REPLICAS" \
	--request-timeout="${QUERY_TIMEOUT_SECONDS}s"
wait_for_ready_pods "restored Worker" "$WORKER_SELECTOR" "$EXPECTED_WORKERS" \
	"${OUTPUT_DIR}/worker-pods-restored.json"
wait_for_metric_value "registered Worker count after restore" \
	"$REGISTERED_WORKERS_QUERY" "$EXPECTED_WORKERS"
worker_count_restored="$LAST_PROMETHEUS_VALUE"
wait_for_targets_up "$EXPECTED_SCHEDULERS" "$EXPECTED_WORKERS" \
	"${OUTPUT_DIR}/targets-restored.json"
WORKER_REPLICAS_CHANGED="false"
CLEANUP_RESTORE_RESULT="restored_during_test"
worker_restored_at="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"
record_leader_observation "worker-restored"

jq -n \
	--arg scaled_down_at "$worker_scaled_down_at" \
	--arg restored_at "$worker_restored_at" \
	--arg before "$worker_count_before" \
	--arg down "$worker_count_down" \
	--arg restored "$worker_count_restored" '
	{
		scaled_down_at: $scaled_down_at,
		restored_at: $restored_at,
		registered_workers: {
			before: ($before | tonumber),
			down: ($down | tonumber),
			restored: ($restored | tonumber)
		},
		assertions: {
			observed_expected_transition: true,
			deployment_restored: true
		}
	}' | write_json_atomically "${OUTPUT_DIR}/worker-transition.json"

PHASE="Leader range validation"
capture_leader_range
record_leader_observation "final"

leader_observations="$(jq -s . "${OUTPUT_DIR}/leader-observations.ndjson")"
leader_range_summary="$(jq \
	--argjson expected_sample_count "$LEADER_RANGE_EXPECTED_SAMPLES" '
	.data.result[0].values as $values
	| {
		expected_sample_count: $expected_sample_count,
		sample_count: ($values | length),
		minimum: ([$values[][1] | tonumber] | min),
		maximum: ([$values[][1] | tonumber] | max)
	}
' "${OUTPUT_DIR}/leader-range.json")"
completed_at="$(date -u +'%Y-%m-%dT%H:%M:%SZ')"

summary="$(jq -n \
	--arg namespace "$NAMESPACE" \
	--arg started_at "$STARTED_AT" \
	--arg completed_at "$completed_at" \
	--argjson expected_schedulers "$EXPECTED_SCHEDULERS" \
	--argjson expected_workers "$EXPECTED_WORKERS" \
	--slurpfile success "${OUTPUT_DIR}/success-scenario.json" \
	--slurpfile failed "${OUTPUT_DIR}/failed-scenario.json" \
	--slurpfile timeout "${OUTPUT_DIR}/timeout-scenario.json" \
	--slurpfile worker_transition "${OUTPUT_DIR}/worker-transition.json" \
	--argjson leader_observations "$leader_observations" \
	--argjson leader_range "$leader_range_summary" '
	{
		outcome: "passed",
		namespace: $namespace,
		started_at: $started_at,
		completed_at: $completed_at,
		expected_topology: {
			schedulers: $expected_schedulers,
			workers: $expected_workers
		},
		outcome_scenarios: [$success[0], $failed[0], $timeout[0]],
		worker_transition: $worker_transition[0],
		leader_evidence: {
			point_observations: $leader_observations,
			range: $leader_range
		},
		assertions: {
			all_scheduler_targets_up: true,
			all_worker_targets_up: true,
			active_leader_remained_one_at_sampled_points: true,
			completed_outcome_counter_increased_exactly_once: true,
			failed_outcome_counter_increased_exactly_once: true,
			timeout_outcome_counter_increased_exactly_once: true,
			registered_worker_transition_was_observed: true,
			worker_deployment_was_restored: true
		}
	}'
)"
printf '%s\n' "$summary" | write_json_atomically "${OUTPUT_DIR}/summary.json"

PHASE="completed"
log "observability runtime validation passed"
jq . "${OUTPUT_DIR}/summary.json"
log "evidence saved under ${OUTPUT_DIR}"
