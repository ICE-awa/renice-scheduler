#!/usr/bin/env bash
set -Eeuo pipefail

NAMESPACE="${NAMESPACE:-renice-scheduler}"
POSTGRES_CLUSTER="${POSTGRES_CLUSTER:-renice-scheduler-postgres}"
SCHEDULER_SELECTOR="${SCHEDULER_SELECTOR:-app=renice-scheduler-scheduler}"
WORKER_SELECTOR="${WORKER_SELECTOR:-app=renice-scheduler-worker}"
SCHEDULER_CONTAINER="${SCHEDULER_CONTAINER:-scheduler}"
WORKER_CONTAINER="${WORKER_CONTAINER:-worker}"
API_BASE_URL="${API_BASE_URL:-}"
LOCAL_PORT="${LOCAL_PORT:-18080}"
ADMIN_API_KEY="${ADMIN_API_KEY:-}"
TARGET_URL="${TARGET_URL:-}"
CONFIRM_POSTGRES_PRIMARY_DELETE="${CONFIRM_POSTGRES_PRIMARY_DELETE:-}"
TASK_TIMEOUT_SECONDS="${TASK_TIMEOUT_SECONDS:-30}"
WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-300}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-1}"
API_QUERY_TIMEOUT_SECONDS="${API_QUERY_TIMEOUT_SECONDS:-5}"
OUTPUT_ROOT="${OUTPUT_ROOT:-tmp/fault-postgres-primary-failover}"

PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""
OUTPUT_DIR=""
PHASE="preflight"
FAILURE_REASON=""
LAST_API_ERROR=""

OLD_PRIMARY_POD=""
OLD_PRIMARY_UID=""
NEW_PRIMARY_POD=""
NEW_PRIMARY_UID=""
REPLACEMENT_PRIMARY_UID=""

DELETE_AT=""
DELETE_EPOCH_MS=""
NEW_PRIMARY_OBSERVED_AT=""
NEW_PRIMARY_OBSERVED_EPOCH_MS=""
READYZ_RECOVERED_AT=""
READYZ_RECOVERED_EPOCH_MS=""
CLUSTER_RECOVERED_AT=""
CLUSTER_RECOVERED_EPOCH_MS=""
READYZ_FAILED_POLLS=0

POD_DELETE_CONFIRMED="false"
POD_DELETE_STATE="not_requested"
POD_DELETE_ERROR=""

BEFORE_APP_PODS='{}'
AFTER_APP_PODS='{}'
RECOVERED_APP_PODS='{}'
BEFORE_SNAPSHOT='{}'
AFTER_SNAPSHOT='{}'
RECOVERED_SNAPSHOT='{}'

BUSINESS_TASK_ID=""
BUSINESS_EXECUTION_ID=""
BUSINESS_EXECUTION_FINAL='{}'
BEFORE_TASK_ID=""
BEFORE_EXECUTION_ID=""
AFTER_TASK_ID=""
AFTER_EXECUTION_ID=""

log() {
	printf '[%s] %s\n' "$(date -u +'%Y-%m-%dT%H:%M:%SZ')" "$*"
}

require_command() {
	command -v "$1" >/dev/null 2>&1 || {
		printf 'ERROR: missing required command: %s\n' "$1" >&2
		exit 1
	}
}

require_positive_integer() {
	local name="$1"
	local value="$2"
	[[ "$value" =~ ^[1-9][0-9]*$ ]] || {
		printf 'ERROR: %s must be a positive integer, got %s\n' "$name" "$value" >&2
		exit 1
	}
}

write_json_atomically() {
	local path="$1"
	local value="$2"
	local temporary

	temporary="$(mktemp "${path}.tmp.XXXXXX")"
	if ! printf '%s\n' "$value" | jq . >"$temporary"; then
		rm -f "$temporary"
		return 1
	fi
	mv -f "$temporary" "$path"
}

write_failure_summary() {
	[[ -n "$OUTPUT_DIR" ]] || return 0
	if [[ -f "${OUTPUT_DIR}/summary.json" ]] &&
		[[ "$(jq -r '.outcome // empty' "${OUTPUT_DIR}/summary.json" 2>/dev/null)" == "passed" ]]; then
		return 0
	fi

	local summary
	local before_exists="false"
	local after_exists="false"
	local recovered_exists="false"
	[[ -f "${OUTPUT_DIR}/before.json" ]] && before_exists="true"
	[[ -f "${OUTPUT_DIR}/after.json" ]] && after_exists="true"
	[[ -f "${OUTPUT_DIR}/recovered.json" ]] && recovered_exists="true"

	summary="$(jq -n \
		--arg reason "$FAILURE_REASON" \
		--arg phase "$PHASE" \
		--arg old_primary_pod "$OLD_PRIMARY_POD" \
		--arg old_primary_uid "$OLD_PRIMARY_UID" \
		--arg new_primary_pod "$NEW_PRIMARY_POD" \
		--arg new_primary_uid "$NEW_PRIMARY_UID" \
		--arg delete_at "$DELETE_AT" \
		--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
		--arg pod_delete_state "$POD_DELETE_STATE" \
		--arg pod_delete_error "$POD_DELETE_ERROR" \
		--arg before_execution_id "$BEFORE_EXECUTION_ID" \
		--arg after_execution_id "$AFTER_EXECUTION_ID" \
		--argjson before_exists "$before_exists" \
		--argjson after_exists "$after_exists" \
		--argjson recovered_exists "$recovered_exists" '
		{
			outcome: "failed",
			failure_reason: (
				if $reason == "" then "unexpected command failure" else $reason end
			),
			failed_phase: $phase,
			old_primary: {
				pod: (if $old_primary_pod == "" then null else $old_primary_pod end),
				uid: (if $old_primary_uid == "" then null else $old_primary_uid end)
			},
			new_primary: {
				pod: (if $new_primary_pod == "" then null else $new_primary_pod end),
				uid: (if $new_primary_uid == "" then null else $new_primary_uid end)
			},
			fault_injection: {
				delete_at: (if $delete_at == "" then null else $delete_at end),
				pod_delete_confirmed: $pod_delete_confirmed,
				pod_delete_state: $pod_delete_state,
				pod_delete_error: (
					if $pod_delete_error == "" then null else $pod_delete_error end
				)
			},
			business_evidence: {
				before_execution_id: (
					if $before_execution_id == "" then null else $before_execution_id end
				),
				after_execution_id: (
					if $after_execution_id == "" then null else $after_execution_id end
				)
			},
			artifacts: {
				before: $before_exists,
				after: $after_exists,
				recovered: $recovered_exists
			}
		}'
	)"
	write_json_atomically "${OUTPUT_DIR}/summary.json" "$summary" || true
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
	trap - EXIT ERR INT TERM
	set +Ee
	stop_port_forward
	if ((exit_code != 0)); then
		write_failure_summary
	fi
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

for command_name in curl jq kubectl date mktemp mkdir mv rm; do
	require_command "$command_name"
done

require_positive_integer "LOCAL_PORT" "$LOCAL_PORT"
require_positive_integer "TASK_TIMEOUT_SECONDS" "$TASK_TIMEOUT_SECONDS"
require_positive_integer "WAIT_TIMEOUT_SECONDS" "$WAIT_TIMEOUT_SECONDS"
require_positive_integer "POLL_INTERVAL_SECONDS" "$POLL_INTERVAL_SECONDS"
require_positive_integer "API_QUERY_TIMEOUT_SECONDS" "$API_QUERY_TIMEOUT_SECONDS"
date -u -d '1970-01-01T00:00:00Z' +'%s%3N' >/dev/null 2>&1 ||
	fail "GNU date is required"

[[ -n "$ADMIN_API_KEY" ]] || fail "ADMIN_API_KEY is required"
[[ -n "$TARGET_URL" ]] || fail "TARGET_URL is required"
[[ "$CONFIRM_POSTGRES_PRIMARY_DELETE" == "yes" ]] ||
	fail "set CONFIRM_POSTGRES_PRIMARY_DELETE=yes to allow deleting the current PostgreSQL Primary Pod"
case "$TARGET_URL" in
	http://* | https://*) ;;
	*) fail "TARGET_URL must start with http:// or https://" ;;
esac

run_id="$(date -u +'%Y%m%dT%H%M%SZ')-$$"
OUTPUT_DIR="${OUTPUT_ROOT}/${run_id}"
mkdir -p "$OUTPUT_DIR"

collect_cnpg_snapshot() {
	local cluster_file pods_file endpoint_slices_file observed_at snapshot
	cluster_file="$(mktemp "${OUTPUT_DIR}/cnpg-cluster.XXXXXX")"
	pods_file="$(mktemp "${OUTPUT_DIR}/cnpg-pods.XXXXXX")"
	endpoint_slices_file="$(mktemp "${OUTPUT_DIR}/cnpg-endpoints.XXXXXX")"

	if ! kubectl get cluster.postgresql.cnpg.io -n "$NAMESPACE" \
		"$POSTGRES_CLUSTER" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" >"$cluster_file"; then
		rm -f "$cluster_file" "$pods_file" "$endpoint_slices_file"
		return 1
	fi
	if ! kubectl get pods -n "$NAMESPACE" \
		--selector "cnpg.io/cluster=${POSTGRES_CLUSTER}" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" >"$pods_file"; then
		rm -f "$cluster_file" "$pods_file" "$endpoint_slices_file"
		return 1
	fi
	if ! kubectl get endpointslices.discovery.k8s.io -n "$NAMESPACE" \
		--selector "kubernetes.io/service-name=${POSTGRES_CLUSTER}-rw" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" >"$endpoint_slices_file"; then
		rm -f "$cluster_file" "$pods_file" "$endpoint_slices_file"
		return 1
	fi
	observed_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"

	if ! snapshot="$(jq -n \
		--arg observed_at "$observed_at" \
		--slurpfile cluster_documents "$cluster_file" \
		--slurpfile pod_documents "$pods_file" \
		--slurpfile endpoint_slice_documents "$endpoint_slices_file" '
		($cluster_documents[0]) as $cluster
		| ($pod_documents[0]) as $pods
		| ($endpoint_slice_documents[0]) as $endpoint_slices
		|
		{
			observed_at: $observed_at,
			cluster: {
				name: $cluster.metadata.name,
				generation: $cluster.metadata.generation,
				observed_generation: ($cluster.status.observedGeneration // null),
				spec_instances: $cluster.spec.instances,
				ready_instances: ($cluster.status.readyInstances // 0),
				phase: ($cluster.status.phase // null),
				current_primary: ($cluster.status.currentPrimary // null),
				target_primary: ($cluster.status.targetPrimary // null),
				healthy_instances: (($cluster.status.instancesStatus.healthy // []) | sort),
				failed_instances: (($cluster.status.instancesStatus.failed // []) | sort),
				synchronous: {
					method: ($cluster.spec.postgresql.synchronous.method // null),
					number: ($cluster.spec.postgresql.synchronous.number // null),
					data_durability: ($cluster.spec.postgresql.synchronous.dataDurability // null)
				}
			},
			pods: [
				$pods.items[] | {
					name: .metadata.name,
					uid: .metadata.uid,
					role: (.metadata.labels["cnpg.io/instanceRole"] // null),
					phase: .status.phase,
					ready: any(.status.containerStatuses[]?; .name == "postgres" and .ready == true),
					deletion_timestamp: (.metadata.deletionTimestamp // null),
					pod_ip: (.status.podIP // null),
					node_name: (.spec.nodeName // null)
				}
			] | sort_by(.name),
			rw_service: {
				name: ($cluster.metadata.name + "-rw"),
				ready_targets: [
					$endpoint_slices.items[].endpoints[]?
					| select(.targetRef.kind == "Pod")
					| select(.conditions.ready != false)
					| {
						pod: .targetRef.name,
						uid: .targetRef.uid,
						addresses: .addresses,
						serving: (.conditions.serving // null),
						terminating: (.conditions.terminating // null)
					}
				] | sort_by(.pod)
			}
		}'
	)"; then
		rm -f "$cluster_file" "$pods_file" "$endpoint_slices_file"
		return 1
	fi

	rm -f "$cluster_file" "$pods_file" "$endpoint_slices_file"
	printf '%s' "$snapshot"
}

snapshot_is_three_of_three_healthy() {
	jq -e '
		.cluster.spec_instances == 3
		and .cluster.ready_instances == 3
		and .cluster.phase == "Cluster in healthy state"
		and (.cluster.healthy_instances | length) == 3
		and (.cluster.failed_instances | length) == 0
		and ([.pods[] | select(
			.deletion_timestamp == null
			and .phase == "Running"
			and .ready
		)] | length) == 3
	' >/dev/null <<<"$1"
}

resolve_primary_identity() {
	jq -er '
		.cluster.current_primary as $reported
		| [.pods[] | select(
			.role == "primary"
			and .deletion_timestamp == null
			and .phase == "Running"
			and .ready
		)] as $primary_pods
		| [.rw_service.ready_targets[] | select(.pod != null and .uid != null)] as $rw_targets
		| if (
			$reported != null
			and ($primary_pods | length) == 1
			and ($rw_targets | length) == 1
			and $primary_pods[0].name == $reported
			and $rw_targets[0].pod == $reported
			and $rw_targets[0].uid == $primary_pods[0].uid
		) then
			[$reported, $primary_pods[0].uid] | @tsv
		else
			empty
		end
	' <<<"$1"
}

query_replication() {
	local primary_pod="$1"
	local output

	output="$(kubectl exec -n "$NAMESPACE" "$primary_pod" -c postgres \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" -- \
		psql -U postgres -d postgres -XAtq -c \
		"SELECT COALESCE(json_agg(row_to_json(replication) ORDER BY application_name), '[]'::json) FROM (SELECT application_name, state, sync_state FROM pg_stat_replication) AS replication;")" ||
		return 1
	printf '%s\n' "$output" | jq -ce 'select(type == "array")'
}

replication_has_synchronous_standby() {
	jq -e '
		[
			.[] | select(
				.state == "streaming"
				and (.sync_state == "sync" or .sync_state == "quorum")
			)
		] | length >= 1
	' >/dev/null <<<"$1"
}

normalize_application_pods() {
	local container_name="$1"
	jq --arg container_name "$container_name" '[
		.items[]
		| ([.status.containerStatuses[]? | select(.name == $container_name)]) as $containers
		| {
			name: .metadata.name,
			uid: .metadata.uid,
			container_name: $container_name,
			container_id: (
				if ($containers | length) == 1
				then ($containers[0].containerID // null)
				else null
				end
			),
			restart_count: (
				if ($containers | length) == 1
				then ($containers[0].restartCount // null)
				else null
				end
			),
			ready: (
				.metadata.deletionTimestamp == null
				and .status.phase == "Running"
				and ($containers | length) == 1
				and $containers[0].ready == true
				and (($containers[0].containerID // "") | length) > 0
			)
		}
	] | sort_by(.name)'
}

collect_application_pods() {
	local scheduler_json worker_json scheduler_pods worker_pods
	scheduler_json="$(kubectl get pods -n "$NAMESPACE" --selector "$SCHEDULER_SELECTOR" \
		-o json --request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
	worker_json="$(kubectl get pods -n "$NAMESPACE" --selector "$WORKER_SELECTOR" \
		-o json --request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
	scheduler_pods="$(normalize_application_pods "$SCHEDULER_CONTAINER" <<<"$scheduler_json")"
	worker_pods="$(normalize_application_pods "$WORKER_CONTAINER" <<<"$worker_json")"
	jq -n --argjson scheduler "$scheduler_pods" --argjson worker "$worker_pods" \
		'{scheduler: $scheduler, worker: $worker}'
}

application_pods_are_ready() {
	jq -e '
		(.scheduler | length) > 0
		and (.worker | length) > 0
		and all(.scheduler[]; .ready)
		and all(.worker[]; .ready)
	' >/dev/null <<<"$1"
}

application_process_identities_equal() {
	local before="$1"
	local after="$2"
	jq -n -e --argjson before "$before" --argjson after "$after" '
		([
			$before.scheduler[]
			| {name, uid, container_name, container_id, restart_count}
		] == [
			$after.scheduler[]
			| {name, uid, container_name, container_id, restart_count}
		])
		and ([
			$before.worker[]
			| {name, uid, container_name, container_id, restart_count}
		] == [
			$after.worker[]
			| {name, uid, container_name, container_id, restart_count}
		])
	' >/dev/null
}

start_api_port_forward() {
	PORT_FORWARD_LOG="$(mktemp)"
	kubectl port-forward -n "$NAMESPACE" service/renice-scheduler-api \
		"${LOCAL_PORT}:8080" >"$PORT_FORWARD_LOG" 2>&1 &
	PORT_FORWARD_PID=$!
	API_BASE_URL="http://127.0.0.1:${LOCAL_PORT}"

	for ((attempt = 1; attempt <= 30; attempt++)); do
		if curl --silent --fail \
			--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
			--max-time "$API_QUERY_TIMEOUT_SECONDS" \
			"${API_BASE_URL}/livez" >/dev/null 2>&1; then
			log "control API port-forward is ready at ${API_BASE_URL}"
			return 0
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

api_health_ready() {
	curl --silent --fail \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		"${API_BASE_URL}/readyz" >/dev/null 2>&1
}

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

wait_for_execution_success() {
	local execution_id="$1"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local detail status observation last_observation=""
	local consecutive_failures=0

	while ((SECONDS < deadline)); do
		if ! detail="$(api_get "/api/v1/executions/${execution_id}" 2>&1)"; then
			LAST_API_ERROR="$detail"
			((consecutive_failures += 1))
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi
		if ! jq -e 'type == "object"' >/dev/null 2>&1 <<<"$detail"; then
			LAST_API_ERROR="control API returned invalid JSON"
			((consecutive_failures += 1))
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		if ((consecutive_failures > 0)); then
			log "execution query recovered after ${consecutive_failures} temporary failure(s)"
			consecutive_failures=0
			LAST_API_ERROR=""
		fi
		status="$(jq -r '.status' <<<"$detail")"
		observation="$(jq -r '[.status, (.attempts | length)] | @tsv' <<<"$detail")"
		if [[ "$observation" != "$last_observation" ]]; then
			log "execution ${execution_id} state: ${observation}"
			last_observation="$observation"
		fi
		case "$status" in
			success)
				BUSINESS_EXECUTION_FINAL="$detail"
				return 0
				;;
			failed | timeout | cancelled)
				fail "execution ${execution_id} reached ${status}, want success"
				;;
		esac
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for execution ${execution_id} to succeed; last API error: ${LAST_API_ERROR}"
}

run_business_execution() {
	local label="$1"
	local task_body task_json execution_json idempotency_key

	idempotency_key="postgres-primary-failover-${label}-${run_id}"
	task_body="$(jq -n \
		--arg name "postgres failover ${label} ${run_id}" \
		--arg target_url "$TARGET_URL" \
		--argjson timeout_seconds "$TASK_TIMEOUT_SECONDS" '
		{
			name: $name,
			description: "CloudNativePG Primary failover business probe",
			task_type: "http",
			payload: {url: $target_url, method: "GET"},
			timeout_seconds: $timeout_seconds,
			max_attempts: 1,
			retry_backoff_seconds: 1
		}'
	)"

	# POST 不自动重试。超时可能代表响应丢失而写入已成功，盲目重试会扩大歧义。
	task_json="$(api_post_json '/api/v1/tasks' "$task_body")"
	BUSINESS_TASK_ID="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$task_json")"
	write_json_atomically "${OUTPUT_DIR}/${label}-task.json" "$task_json"

	execution_json="$(trigger_execution "$BUSINESS_TASK_ID" "$idempotency_key")"
	BUSINESS_EXECUTION_ID="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$execution_json")"
	[[ "$(jq -r '.created' <<<"$execution_json")" == "true" ]] ||
		fail "${label} trigger did not create a new execution"
	write_json_atomically "${OUTPUT_DIR}/${label}-execution-created.json" "$execution_json"

	wait_for_execution_success "$BUSINESS_EXECUTION_ID"
	[[ "$(jq -r '.id' <<<"$BUSINESS_EXECUTION_FINAL")" == "$BUSINESS_EXECUTION_ID" ]] ||
		fail "${label} execution detail returned a different id"
	jq -e '
		.status == "success"
		and ([.attempts[] | select(.status == "success")] | length) >= 1
	' >/dev/null <<<"$BUSINESS_EXECUTION_FINAL" ||
		fail "${label} execution has no successful attempt"
	write_json_atomically "${OUTPUT_DIR}/${label}-execution-final.json" "$BUSINESS_EXECUTION_FINAL"
}

wait_for_new_primary() {
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local snapshot identity candidate_pod candidate_uid

	while ((SECONDS < deadline)); do
		if snapshot="$(collect_cnpg_snapshot 2>/dev/null)" &&
			identity="$(resolve_primary_identity "$snapshot" 2>/dev/null)"; then
			IFS=$'\t' read -r candidate_pod candidate_uid <<<"$identity"
			if [[ -n "$candidate_pod" && "$candidate_pod" != "$OLD_PRIMARY_POD" ]]; then
				NEW_PRIMARY_POD="$candidate_pod"
				NEW_PRIMARY_UID="$candidate_uid"
				NEW_PRIMARY_OBSERVED_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
				NEW_PRIMARY_OBSERVED_EPOCH_MS="$(date -u +'%s%3N')"
				AFTER_SNAPSHOT="$snapshot"
				return 0
			fi
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for a different PostgreSQL Primary and rw Service endpoint"
}

wait_for_readyz_recovery() {
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))

	while ((SECONDS < deadline)); do
		if api_health_ready; then
			READYZ_RECOVERED_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
			READYZ_RECOVERED_EPOCH_MS="$(date -u +'%s%3N')"
			return 0
		fi
		((READYZ_FAILED_POLLS += 1))
		sleep "$POLL_INTERVAL_SECONDS"
	done

	fail "timed out waiting for control API /readyz to recover"
}

wait_for_cluster_recovery() {
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local snapshot identity primary_pod primary_uid old_replacement_uid replication

	while ((SECONDS < deadline)); do
		if ! snapshot="$(collect_cnpg_snapshot 2>/dev/null)"; then
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi
		if ! identity="$(resolve_primary_identity "$snapshot" 2>/dev/null)"; then
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi
		IFS=$'\t' read -r primary_pod primary_uid <<<"$identity"
		if [[ "$primary_pod" != "$NEW_PRIMARY_POD" || "$primary_uid" != "$NEW_PRIMARY_UID" ]]; then
			fail "Primary changed again during recovery: ${NEW_PRIMARY_POD}/${NEW_PRIMARY_UID} -> ${primary_pod}/${primary_uid}"
		fi
		if ! snapshot_is_three_of_three_healthy "$snapshot"; then
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		old_replacement_uid="$(jq -r --arg pod "$OLD_PRIMARY_POD" \
			'[.pods[] | select(.name == $pod) | .uid] | first // empty' <<<"$snapshot")"
		if [[ -z "$old_replacement_uid" || "$old_replacement_uid" == "$OLD_PRIMARY_UID" ]]; then
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi
		if ! replication="$(query_replication "$NEW_PRIMARY_POD" 2>/dev/null)" ||
			! replication_has_synchronous_standby "$replication"; then
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		REPLACEMENT_PRIMARY_UID="$old_replacement_uid"
		CLUSTER_RECOVERED_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
		CLUSTER_RECOVERED_EPOCH_MS="$(date -u +'%s%3N')"
		RECOVERED_SNAPSHOT="$(jq --argjson replication "$replication" \
			'. + {replication: $replication}' <<<"$snapshot")"
		return 0
	done

	fail "timed out waiting for CloudNativePG to return to 3/3 healthy with synchronous replication"
}

classify_primary_delete_after_error() {
	local delete_error="$1"
	local pod_json observed_uid deletion_timestamp

	POD_DELETE_ERROR="$delete_error"
	if ! pod_json="$(kubectl get pod -n "$NAMESPACE" "$OLD_PRIMARY_POD" \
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
		POD_DELETE_ERROR="${delete_error}; failed to read Pod UID: ${observed_uid}"
		return
	fi
	if ! deletion_timestamp="$(jq -r '.metadata.deletionTimestamp // empty' \
		<<<"$pod_json" 2>&1)"; then
		POD_DELETE_STATE="unknown"
		POD_DELETE_ERROR="${delete_error}; failed to read deletionTimestamp: ${deletion_timestamp}"
		return
	fi

	if [[ "$observed_uid" != "$OLD_PRIMARY_UID" ]]; then
		POD_DELETE_CONFIRMED="true"
		POD_DELETE_STATE="confirmed_replaced"
	elif [[ -n "$deletion_timestamp" ]]; then
		POD_DELETE_CONFIRMED="true"
		POD_DELETE_STATE="confirmed_terminating"
	else
		POD_DELETE_STATE="not_deleted"
	fi
}

PHASE="permission checks"
for permission in \
	"get pods" \
	"list pods" \
	"delete pods" \
	"create pods/exec" \
	"get clusters.postgresql.cnpg.io" \
	"list endpointslices.discovery.k8s.io"; do
	read -r verb resource <<<"$permission"
	[[ "$(kubectl auth can-i "$verb" "$resource" -n "$NAMESPACE" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
		fail "current Kubernetes identity cannot ${verb} ${resource} in namespace ${NAMESPACE}"
done
if [[ -z "$API_BASE_URL" ]]; then
	for permission in "get services" "create pods/portforward"; do
		read -r verb resource <<<"$permission"
		[[ "$(kubectl auth can-i "$verb" "$resource" -n "$NAMESPACE" \
			--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
			fail "current Kubernetes identity cannot ${verb} ${resource} in namespace ${NAMESPACE}"
	done
fi

PHASE="control API preflight"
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
api_health_ready || fail "control API /readyz is not healthy before fault injection"

PHASE="CloudNativePG preflight"
raw_before_snapshot="$(collect_cnpg_snapshot)"
snapshot_is_three_of_three_healthy "$raw_before_snapshot" ||
	fail "CloudNativePG cluster must be 3/3 healthy before fault injection"
jq -e '
	.cluster.synchronous.method == "any"
	and .cluster.synchronous.number == 1
	and .cluster.synchronous.data_durability == "required"
' >/dev/null <<<"$raw_before_snapshot" ||
	fail "expected synchronous method=any, number=1 and dataDurability=required"

primary_identity="$(resolve_primary_identity "$raw_before_snapshot")" ||
	fail "cluster status, Primary Pod label and rw Service endpoint do not identify the same Primary"
IFS=$'\t' read -r OLD_PRIMARY_POD OLD_PRIMARY_UID <<<"$primary_identity"
[[ -n "$OLD_PRIMARY_POD" && -n "$OLD_PRIMARY_UID" ]] ||
	fail "failed to resolve the current PostgreSQL Primary identity"

before_replication="$(query_replication "$OLD_PRIMARY_POD")" ||
	fail "failed to query pg_stat_replication on ${OLD_PRIMARY_POD}"
replication_has_synchronous_standby "$before_replication" ||
	fail "Primary ${OLD_PRIMARY_POD} has no streaming synchronous/quorum Replica"

BEFORE_APP_PODS="$(collect_application_pods)"
application_pods_are_ready "$BEFORE_APP_PODS" ||
	fail "all Scheduler and Worker business containers must be Ready before fault injection"

PHASE="before-fault business execution"
log "creating and completing the before-fault HTTP execution"
run_business_execution "before"
BEFORE_TASK_ID="$BUSINESS_TASK_ID"
BEFORE_EXECUTION_ID="$BUSINESS_EXECUTION_ID"

# 业务探针可能执行数秒。真正删除前重新核对 Primary、rw endpoint 和同步复制，
# 避免这段窗口内发生了无关切换，脚本却按旧快照误删一个 Replica。
PHASE="pre-delete Primary revalidation"
raw_before_snapshot="$(collect_cnpg_snapshot)"
snapshot_is_three_of_three_healthy "$raw_before_snapshot" ||
	fail "CloudNativePG cluster changed before fault injection; refusing to delete a Pod"
pre_delete_primary_identity="$(resolve_primary_identity "$raw_before_snapshot")" ||
	fail "cannot consistently identify the Primary immediately before deletion"
IFS=$'\t' read -r pre_delete_primary_pod pre_delete_primary_uid <<<"$pre_delete_primary_identity"
[[ "$pre_delete_primary_pod" == "$OLD_PRIMARY_POD" &&
	"$pre_delete_primary_uid" == "$OLD_PRIMARY_UID" ]] ||
	fail "Primary changed during the before-fault business probe; refusing to delete ${OLD_PRIMARY_POD}"
before_replication="$(query_replication "$OLD_PRIMARY_POD")" ||
	fail "failed to recheck pg_stat_replication on ${OLD_PRIMARY_POD}"
replication_has_synchronous_standby "$before_replication" ||
	fail "Primary ${OLD_PRIMARY_POD} lost its synchronous Replica before deletion"
BEFORE_APP_PODS="$(collect_application_pods)"
application_pods_are_ready "$BEFORE_APP_PODS" ||
	fail "Scheduler or Worker business-container readiness changed before fault injection"

BEFORE_SNAPSHOT="$(jq -n \
	--argjson cnpg "$raw_before_snapshot" \
	--argjson replication "$before_replication" \
	--argjson application_pods "$BEFORE_APP_PODS" \
	--arg task_id "$BEFORE_TASK_ID" \
	--arg execution_id "$BEFORE_EXECUTION_ID" '
	{
		cnpg: ($cnpg + {replication: $replication}),
		application_pods: $application_pods,
		business_probe: {task_id: $task_id, execution_id: $execution_id, status: "success"}
	}'
)"
write_json_atomically "${OUTPUT_DIR}/before.json" "$BEFORE_SNAPSHOT"

PHASE="Primary Pod deletion"
DELETE_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
DELETE_EPOCH_MS="$(date -u +'%s%3N')"
log "force deleting PostgreSQL Primary Pod ${OLD_PRIMARY_POD} (${OLD_PRIMARY_UID})"
delete_output=""
if delete_output="$(kubectl delete pod -n "$NAMESPACE" "$OLD_PRIMARY_POD" \
	--grace-period=0 --force --wait=false \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>&1)"; then
	POD_DELETE_CONFIRMED="true"
	POD_DELETE_STATE="delete_accepted"
	printf '%s\n' "$delete_output"
else
	delete_exit_code=$?
	classify_primary_delete_after_error "$delete_output"
	if [[ "$POD_DELETE_CONFIRMED" == "true" ]]; then
		log "delete command failed, but deletion was confirmed as ${POD_DELETE_STATE}; continuing"
	else
		fail "Primary Pod delete failed (${POD_DELETE_STATE}, exit ${delete_exit_code}): ${POD_DELETE_ERROR}"
	fi
fi

PHASE="new Primary observation"
log "waiting for a different Primary and rw Service endpoint"
wait_for_new_primary
AFTER_APP_PODS="$(collect_application_pods)"
AFTER_SNAPSHOT="$(jq -n \
	--argjson cnpg "$AFTER_SNAPSHOT" \
	--argjson application_pods "$AFTER_APP_PODS" '
	{cnpg: $cnpg, application_pods: $application_pods}'
)"
write_json_atomically "${OUTPUT_DIR}/after.json" "$AFTER_SNAPSHOT"
log "new Primary observed: ${OLD_PRIMARY_POD} -> ${NEW_PRIMARY_POD}"

PHASE="control API readiness recovery"
wait_for_readyz_recovery

PHASE="pre-fault data verification"
wait_for_execution_success "$BEFORE_EXECUTION_ID"
pre_fault_after_failover="$BUSINESS_EXECUTION_FINAL"
jq -e --arg execution_id "$BEFORE_EXECUTION_ID" '
	.id == $execution_id
	and .status == "success"
	and ([.attempts[] | select(.status == "success")] | length) >= 1
' >/dev/null <<<"$pre_fault_after_failover" ||
	fail "before-fault execution is missing or changed after failover"
write_json_atomically "${OUTPUT_DIR}/before-execution-after-failover.json" "$pre_fault_after_failover"

PHASE="after-fault business execution"
log "creating and completing the after-fault HTTP execution"
run_business_execution "after"
AFTER_TASK_ID="$BUSINESS_TASK_ID"
AFTER_EXECUTION_ID="$BUSINESS_EXECUTION_ID"

PHASE="full cluster recovery"
log "waiting for CloudNativePG to return to 3/3 healthy"
wait_for_cluster_recovery
RECOVERED_APP_PODS="$(collect_application_pods)"
application_pods_are_ready "$RECOVERED_APP_PODS" ||
	fail "Scheduler or Worker business containers are not Ready after PostgreSQL recovery"
application_process_identities_equal "$BEFORE_APP_PODS" "$RECOVERED_APP_PODS" ||
	fail "Scheduler or Worker Pod/container process identity changed during PostgreSQL failover"

RECOVERED_SNAPSHOT="$(jq -n \
	--argjson cnpg "$RECOVERED_SNAPSHOT" \
	--argjson application_pods "$RECOVERED_APP_PODS" \
	--arg task_id "$AFTER_TASK_ID" \
	--arg execution_id "$AFTER_EXECUTION_ID" '
	{
		cnpg: $cnpg,
		application_pods: $application_pods,
		business_probe: {task_id: $task_id, execution_id: $execution_id, status: "success"}
	}'
)"
write_json_atomically "${OUTPUT_DIR}/recovered.json" "$RECOVERED_SNAPSHOT"

primary_failover_ms="$((NEW_PRIMARY_OBSERVED_EPOCH_MS - DELETE_EPOCH_MS))"
readyz_recovery_ms="$((READYZ_RECOVERED_EPOCH_MS - DELETE_EPOCH_MS))"
full_recovery_ms="$((CLUSTER_RECOVERED_EPOCH_MS - DELETE_EPOCH_MS))"

summary="$(jq -n \
	--arg namespace "$NAMESPACE" \
	--arg cluster "$POSTGRES_CLUSTER" \
	--arg old_primary_pod "$OLD_PRIMARY_POD" \
	--arg old_primary_uid "$OLD_PRIMARY_UID" \
	--arg new_primary_pod "$NEW_PRIMARY_POD" \
	--arg new_primary_uid "$NEW_PRIMARY_UID" \
	--arg old_primary_replacement_uid "$REPLACEMENT_PRIMARY_UID" \
	--arg delete_at "$DELETE_AT" \
	--arg new_primary_observed_at "$NEW_PRIMARY_OBSERVED_AT" \
	--arg readyz_recovered_at "$READYZ_RECOVERED_AT" \
	--arg cluster_recovered_at "$CLUSTER_RECOVERED_AT" \
	--argjson pod_delete_confirmed "$POD_DELETE_CONFIRMED" \
	--arg pod_delete_state "$POD_DELETE_STATE" \
	--arg pod_delete_error "$POD_DELETE_ERROR" \
	--arg before_task_id "$BEFORE_TASK_ID" \
	--arg before_execution_id "$BEFORE_EXECUTION_ID" \
	--arg after_task_id "$AFTER_TASK_ID" \
	--arg after_execution_id "$AFTER_EXECUTION_ID" \
	--argjson primary_failover_ms "$primary_failover_ms" \
	--argjson readyz_recovery_ms "$readyz_recovery_ms" \
	--argjson full_recovery_ms "$full_recovery_ms" \
	--argjson readyz_failed_polls "$READYZ_FAILED_POLLS" '
	{
		outcome: "passed",
		namespace: $namespace,
		cluster: $cluster,
		old_primary: {pod: $old_primary_pod, uid: $old_primary_uid},
		new_primary: {pod: $new_primary_pod, uid: $new_primary_uid},
		old_primary_replacement: {
			pod: $old_primary_pod,
			uid: $old_primary_replacement_uid
		},
		fault_injection: {
			delete_at: $delete_at,
			pod_delete_confirmed: $pod_delete_confirmed,
			pod_delete_state: $pod_delete_state,
			pod_delete_error: (
				if $pod_delete_error == "" then null else $pod_delete_error end
			)
		},
		timeline: {
			new_primary_observed_at: $new_primary_observed_at,
			readyz_recovered_at: $readyz_recovered_at,
			cluster_recovered_at: $cluster_recovered_at
		},
		poll_observation_ms: {
			delete_to_new_primary: $primary_failover_ms,
			delete_to_readyz: $readyz_recovery_ms,
			delete_to_three_of_three_healthy: $full_recovery_ms,
			readyz_failed_polls_after_new_primary: $readyz_failed_polls
		},
		business_evidence: {
			before: {task_id: $before_task_id, execution_id: $before_execution_id},
			after: {task_id: $after_task_id, execution_id: $after_execution_id}
		},
		assertions: {
			before_fault_execution_succeeded: true,
			primary_changed: true,
			rw_service_points_to_new_primary: true,
			control_api_ready_after_failover: true,
			before_fault_execution_remained_readable: true,
			after_fault_execution_succeeded: true,
			cluster_returned_three_of_three_healthy: true,
			old_primary_pod_uid_changed: true,
			synchronous_replica_restored: true,
			scheduler_worker_processes_unchanged: true
		}
	}'
)"
write_json_atomically "${OUTPUT_DIR}/summary.json" "$summary"

PHASE="completed"
log "CloudNativePG Primary failover experiment passed"
jq . "${OUTPUT_DIR}/summary.json"
log "evidence saved under ${OUTPUT_DIR}"
