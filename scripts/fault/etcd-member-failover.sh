#!/usr/bin/env bash
set -Eeuo pipefail

# Git Bash 会把以 / 开头的 etcd key 当作 Windows 路径改写。
export MSYS_NO_PATHCONV=1

NAMESPACE="${NAMESPACE:-renice-scheduler}"
ETCD_STATEFULSET="${ETCD_STATEFULSET:-renice-scheduler-etcd}"
ETCD_SELECTOR="${ETCD_SELECTOR:-app=renice-scheduler-etcd}"
ETCD_PEER_SERVICE="${ETCD_PEER_SERVICE:-renice-scheduler-etcd-peer}"
SCHEDULER_ELECTION_PREFIX="${SCHEDULER_ELECTION_PREFIX:-/election/scheduler/}"
WORKER_PREFIX="${WORKER_PREFIX:-/workers/}"
API_BASE_URL="${API_BASE_URL:-}"
LOCAL_PORT="${LOCAL_PORT:-18080}"
ADMIN_API_KEY="${ADMIN_API_KEY:-}"
TARGET_URL="${TARGET_URL:-}"
CONFIRM_ETCD_LEADER_DELETE="${CONFIRM_ETCD_LEADER_DELETE:-}"
WAIT_TIMEOUT_SECONDS="${WAIT_TIMEOUT_SECONDS:-180}"
POLL_INTERVAL_SECONDS="${POLL_INTERVAL_SECONDS:-1}"
API_QUERY_TIMEOUT_SECONDS="${API_QUERY_TIMEOUT_SECONDS:-5}"
TASK_TIMEOUT_SECONDS="${TASK_TIMEOUT_SECONDS:-30}"
OUTPUT_ROOT="${OUTPUT_ROOT:-tmp/fault-etcd-member-failover}"
HOLD_FINALIZER="fault.renice.cc/hold-etcd-replacement"

PORT_FORWARD_PID=""
PORT_FORWARD_LOG=""
HOLD_POD=""
HOLD_APPLIED="false"
TEMP_KEY=""
TEMP_VALUE=""
OUTPUT_DIR=""
PHASE="preflight"
FAILURE_REASON=""

OLD_LEADER_POD=""
OLD_LEADER_UID=""
OLD_LEADER_MEMBER_ID=""
OLD_LEADER_PVC=""
OLD_LEADER_PVC_UID=""
NEW_LEADER_POD=""
NEW_LEADER_MEMBER_ID=""
DELETE_AT=""
NEW_LEADER_OBSERVED_AT=""
RECOVERED_AT=""
AFTER_JSON=""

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
	[[ -f "${OUTPUT_DIR}/summary.json" ]] &&
		[[ "$(jq -r '.outcome // empty' "${OUTPUT_DIR}/summary.json" 2>/dev/null)" == "passed" ]] &&
		return 0

	local summary
	summary="$(jq -n \
		--arg reason "$FAILURE_REASON" \
		--arg phase "$PHASE" \
		--arg old_leader_pod "$OLD_LEADER_POD" \
		--arg old_leader_member_id "$OLD_LEADER_MEMBER_ID" \
		--arg new_leader_pod "$NEW_LEADER_POD" \
		--arg new_leader_member_id "$NEW_LEADER_MEMBER_ID" '
		{
			outcome: "failed",
			failure_reason: (
				if $reason == "" then "unexpected command failure" else $reason end
			),
			failed_phase: $phase,
			old_raft_leader: {
				pod: (if $old_leader_pod == "" then null else $old_leader_pod end),
				member_id: (if $old_leader_member_id == "" then null else $old_leader_member_id end)
			},
			new_raft_leader: {
				pod: (if $new_leader_pod == "" then null else $new_leader_pod end),
				member_id: (if $new_leader_member_id == "" then null else $new_leader_member_id end)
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

# 只删除本脚本添加的 finalizer，不覆盖 Pod 上可能存在的其他 finalizer。
release_replacement_hold() {
	[[ "$HOLD_APPLIED" == "true" ]] || return 0
	local attempt pod_json index patch

	for ((attempt = 1; attempt <= 10; attempt++)); do
		if ! pod_json="$(kubectl get pod -n "$NAMESPACE" "$HOLD_POD" \
			--ignore-not-found -o json \
			--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>/dev/null)"; then
			# API Server 超时或断连不等于 Pod 已消失，保留清理责任并重试。
			sleep 1
			continue
		fi

		# --ignore-not-found 成功但没有输出，才表示 Pod 已经不存在。
		if [[ -z "$pod_json" ]]; then
			HOLD_APPLIED="false"
			return 0
		fi

		if ! index="$(jq -r --arg finalizer "$HOLD_FINALIZER" '
			(.metadata.finalizers // [])
			| to_entries[]
			| select(.value == $finalizer)
			| .key
		' <<<"$pod_json" 2>/dev/null | jq -s -r 'first // empty')"; then
			# 响应不是有效 JSON 时也不能假定 finalizer 已被移除。
			sleep 1
			continue
		fi
		if [[ -z "$index" ]]; then
			HOLD_APPLIED="false"
			return 0
		fi

		patch="$(jq -nc \
			--arg finalizer "$HOLD_FINALIZER" \
			--arg index "$index" '
			[
				{
					op: "test",
					path: ("/metadata/finalizers/" + $index),
					value: $finalizer
				},
				{
					op: "remove",
					path: ("/metadata/finalizers/" + $index)
				}
			]
		')"
		if kubectl patch pod -n "$NAMESPACE" "$HOLD_POD" \
			--type=json -p "$patch" \
			--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" >/dev/null 2>&1; then
			HOLD_APPLIED="false"
			return 0
		fi
		sleep 1
	done

	printf 'ERROR: failed to remove replacement hold from Pod %s\n' "$HOLD_POD" >&2
	return 1
}

cleanup() {
	local exit_code=$?
	trap - EXIT ERR INT TERM
	set +Ee

	if [[ "$HOLD_APPLIED" == "true" ]]; then
		log "releasing replacement hold during cleanup"
		release_replacement_hold || exit_code=1
	fi
	if [[ -n "$TEMP_KEY" && "$PHASE" != "preflight" ]] &&
		command -v pick_ready_etcd_pod >/dev/null 2>&1 &&
		command -v etcd_exec >/dev/null 2>&1; then
		local cleanup_pod=""
		cleanup_pod="$(pick_ready_etcd_pod 2>/dev/null || true)"
		if [[ -n "$cleanup_pod" ]]; then
			etcd_exec "$cleanup_pod" "http://127.0.0.1:2379" \
				del "$TEMP_KEY" >/dev/null 2>&1 || true
		fi
	fi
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

for command_name in curl jq kubectl date mktemp mv rm; do
	require_command "$command_name"
done

require_positive_integer "LOCAL_PORT" "$LOCAL_PORT"
require_positive_integer "WAIT_TIMEOUT_SECONDS" "$WAIT_TIMEOUT_SECONDS"
require_positive_integer "POLL_INTERVAL_SECONDS" "$POLL_INTERVAL_SECONDS"
require_positive_integer "API_QUERY_TIMEOUT_SECONDS" "$API_QUERY_TIMEOUT_SECONDS"
require_positive_integer "TASK_TIMEOUT_SECONDS" "$TASK_TIMEOUT_SECONDS"
date -u -d '1970-01-01T00:00:00Z' +'%s%3N' >/dev/null 2>&1 ||
	fail "GNU date is required"

[[ -n "$ADMIN_API_KEY" ]] || fail "ADMIN_API_KEY is required for the post-recovery business check"
[[ -n "$TARGET_URL" ]] || fail "TARGET_URL is required for the post-recovery business check"
[[ "$CONFIRM_ETCD_LEADER_DELETE" == "yes" ]] ||
	fail "set CONFIRM_ETCD_LEADER_DELETE=yes to allow deleting the elected etcd Leader Pod"
case "$TARGET_URL" in
	http://* | https://*) ;;
	*) fail "TARGET_URL must start with http:// or https://" ;;
esac

run_id="$(date -u +'%Y%m%dT%H%M%SZ')-$$"
OUTPUT_DIR="${OUTPUT_ROOT}/${run_id}"
TEMP_KEY="/fault/etcd-member-failover/${run_id}"
TEMP_VALUE="quorum-write-${run_id}"
mkdir -p "$OUTPUT_DIR"

etcd_endpoint_for_pod() {
	printf 'http://%s.%s:2379' "$1" "$ETCD_PEER_SERVICE"
}

all_etcd_endpoints() {
	printf '%s,%s,%s' \
		"$(etcd_endpoint_for_pod "${ETCD_STATEFULSET}-0")" \
		"$(etcd_endpoint_for_pod "${ETCD_STATEFULSET}-1")" \
		"$(etcd_endpoint_for_pod "${ETCD_STATEFULSET}-2")"
}

survivor_endpoints() {
	local excluded="$1"
	local endpoints="" pod
	for pod in "${ETCD_STATEFULSET}-0" "${ETCD_STATEFULSET}-1" "${ETCD_STATEFULSET}-2"; do
		[[ "$pod" == "$excluded" ]] && continue
		if [[ -n "$endpoints" ]]; then
			endpoints+=","
		fi
		endpoints+="$(etcd_endpoint_for_pod "$pod")"
	done
	printf '%s' "$endpoints"
}

etcd_exec() {
	local pod="$1"
	local endpoints="$2"
	shift 2
	kubectl exec -n "$NAMESPACE" "$pod" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" -- \
		/usr/local/bin/etcdctl \
		--endpoints="$endpoints" \
		--dial-timeout="${API_QUERY_TIMEOUT_SECONDS}s" \
		--command-timeout="${API_QUERY_TIMEOUT_SECONDS}s" \
		"$@"
}

pod_is_ready() {
	local pod="$1"
	kubectl get pod -n "$NAMESPACE" "$pod" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>/dev/null |
		jq -e '
			.metadata.deletionTimestamp == null
			and .status.phase == "Running"
			and any(.status.containerStatuses[]?; .ready == true)
		' >/dev/null
}

ready_etcd_pods_json() {
	kubectl get pods -n "$NAMESPACE" --selector "$ETCD_SELECTOR" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" |
		jq '[
			.items[]
			| select(.metadata.deletionTimestamp == null)
			| select(.status.phase == "Running")
			| select(any(.status.containerStatuses[]?; .ready == true))
			| .metadata.name
		] | sort'
}

pick_ready_etcd_pod() {
	local excluded="${1:-}"
	ready_etcd_pods_json |
		jq -er --arg excluded "$excluded" '
			[.[] | select(. != $excluded)]
			| if length == 0 then empty else first end
		'
}

trim_whitespace() {
	local value="$1"
	value="${value#"${value%%[![:space:]]*}"}"
	value="${value%"${value##*[![:space:]]}"}"
	printf '%s' "$value"
}

# etcd 的 member ID 是 uint64。etcdctl JSON 把它输出成 JSON number，而 jq
# 使用 IEEE-754 double，可能丢失低位。fields 输出会保留完整十进制文本，
# 再通过 endpoint 中的 Pod 名与 member list 的精确十六进制 ID 建立映射。
#
# 不再解析 simple 的固定列位置：etcd 3.6 在 3.4 的输出中间新增了
# StorageVersion、DBSizeInUse、Quota 等列，依赖列序会把 DB size 误当成 Leader。
parse_endpoint_status_fields() {
	local input="$1"
	local items='[]' line item
	local endpoint="" member_id_decimal="" leader_decimal=""
	local version="" db_size="" is_leader="" is_learner=""
	local raft_term="" raft_index="" raft_applied_index="" errors='[]'

	# 末尾补一个空行，让最后一个 endpoint 也走统一的 flush 分支。
	while IFS= read -r line; do
		if [[ -n "$line" ]]; then
			case "$line" in
				'"MemberID" : '*)
					member_id_decimal="$(trim_whitespace "${line#* : }")"
					;;
				'"Leader" : '*)
					leader_decimal="$(trim_whitespace "${line#* : }")"
					;;
				'"Version" : '*)
					version="$(jq -er 'select(type == "string")' <<<"${line#* : }")"
					;;
				'"DBSize" : '*)
					db_size="$(trim_whitespace "${line#* : }")"
					;;
				'"IsLearner" : '*)
					is_learner="$(trim_whitespace "${line#* : }")"
					;;
				'"RaftTerm" : '*)
					raft_term="$(trim_whitespace "${line#* : }")"
					;;
				'"RaftIndex" : '*)
					raft_index="$(trim_whitespace "${line#* : }")"
					;;
				'"RaftAppliedIndex" : '*)
					raft_applied_index="$(trim_whitespace "${line#* : }")"
					;;
				'"Errors" : '*)
					errors="$(trim_whitespace "${line#* : }")"
					;;
				'"Endpoint" : '*)
					endpoint="$(jq -er 'select(type == "string")' <<<"${line#* : }")"
					;;
			esac
			continue
		fi

		# fields 以空行分隔 endpoint；连续空行不产生空记录。
		[[ -n "$endpoint" ]] || continue
		[[ "$member_id_decimal" =~ ^[0-9]+$ ]] ||
			fail "invalid member ID in endpoint status: ${member_id_decimal}"
		[[ "$leader_decimal" =~ ^[0-9]+$ ]] ||
			fail "invalid Leader ID in endpoint status: ${leader_decimal}"
		[[ "$db_size" =~ ^[0-9]+$ ]] ||
			fail "invalid DB size in endpoint status: ${db_size}"
		[[ "$is_learner" == "true" || "$is_learner" == "false" ]] ||
			fail "invalid is_learner value in endpoint status: ${is_learner}"
		[[ "$raft_term" =~ ^[0-9]+$ && "$raft_index" =~ ^[0-9]+$ &&
			"$raft_applied_index" =~ ^[0-9]+$ ]] ||
			fail "invalid Raft counters in endpoint status"
		jq -e 'type == "array"' >/dev/null <<<"$errors" ||
			fail "invalid errors value in endpoint status: ${errors}"

		is_leader="false"
		[[ "$member_id_decimal" == "$leader_decimal" ]] && is_leader="true"

		item="$(jq -n \
			--arg endpoint "$endpoint" \
			--arg member_id_decimal "$member_id_decimal" \
			--arg leader_decimal "$leader_decimal" \
			--arg version "$version" \
			--argjson db_size "$db_size" \
			--argjson is_leader "$is_leader" \
			--argjson is_learner "$is_learner" \
			--argjson raft_term "$raft_term" \
			--argjson raft_index "$raft_index" \
			--argjson raft_applied_index "$raft_applied_index" \
			--argjson errors "$errors" '
			{
				endpoint: $endpoint,
				member_id_decimal: $member_id_decimal,
				leader_decimal: $leader_decimal,
				version: $version,
				db_size: $db_size,
				is_leader: $is_leader,
				is_learner: $is_learner,
				raft_term: $raft_term,
				raft_index: $raft_index,
				raft_applied_index: $raft_applied_index,
				errors: $errors
			}
		')"
		items="$(jq --argjson item "$item" '. + [$item]' <<<"$items")"

		endpoint=""
		member_id_decimal=""
		leader_decimal=""
		version=""
		db_size=""
		is_leader=""
		is_learner=""
		raft_term=""
		raft_index=""
		raft_applied_index=""
		errors='[]'
	done < <(printf '%s\n\n' "$input")

	jq -e 'length > 0' >/dev/null <<<"$items" ||
		fail "endpoint status returned no rows"
	printf '%s' "$items"
}

parse_member_list_simple() {
	local input="$1"
	local members='[]' line member
	local id status name peer_url client_url is_learner

	while IFS= read -r line; do
		[[ -n "$line" ]] || continue
		IFS=',' read -r id status name peer_url client_url is_learner <<<"$line"

		id="$(trim_whitespace "$id")"
		status="$(trim_whitespace "$status")"
		name="$(trim_whitespace "$name")"
		peer_url="$(trim_whitespace "$peer_url")"
		client_url="$(trim_whitespace "$client_url")"
		is_learner="$(trim_whitespace "$is_learner")"

		[[ "$id" =~ ^[0-9a-fA-F]+$ ]] ||
			fail "invalid member ID in member list: ${id}"
		[[ -n "$name" ]] || fail "member list contains an empty member name"
		[[ "$is_learner" == "true" || "$is_learner" == "false" ]] ||
			fail "invalid is_learner value in member list: ${is_learner}"

		member="$(jq -n \
			--arg id "${id,,}" \
			--arg status "$status" \
			--arg name "$name" \
			--arg peer_url "$peer_url" \
			--arg client_url "$client_url" \
			--argjson is_learner "$is_learner" '
			{
				id: $id,
				status: $status,
				name: $name,
				peer_url: $peer_url,
				client_url: $client_url,
				is_learner: $is_learner
			}
		')"
		members="$(jq --argjson member "$member" '. + [$member]' <<<"$members")"
	done <<<"$input"

	jq -e 'length > 0' >/dev/null <<<"$members" ||
		fail "member list returned no rows"
	printf '%s' "$members"
}

parse_cluster_id_fields() {
	local input="$1"
	local line cluster_id=""
	while IFS= read -r line; do
		case "$line" in
			'"ClusterID" : '*)
				cluster_id="$(trim_whitespace "${line#* : }")"
				break
				;;
		esac
	done <<<"$input"

	[[ "$cluster_id" =~ ^[0-9]+$ ]] ||
		fail "failed to parse exact cluster ID from etcdctl fields output"
	printf '%s' "$cluster_id"
}

# etcd 的 lease ID 也是 uint64，etcdctl JSON -> jq 可能发生低位舍入。本实验只需要
# candidate/worker 的身份和数量来证明注册仍可观察，因此证据中不输出不可靠的 lease 数字。
normalize_election() {
	jq '
		((.kvs // []) | sort_by(.create_revision | tonumber)) as $candidates
		| {
			revision: (.header.revision // null),
			candidate_count: ($candidates | length),
			leader_id: (
				if ($candidates | length) == 0 then null
				else ($candidates[0].value | @base64d)
				end
			),
			candidates: [
				$candidates[] | {
					key: (.key | @base64d),
					scheduler_id: (.value | @base64d),
					create_revision
				}
			]
		}
	'
}

normalize_workers() {
	jq '
		{
			revision: (.header.revision // null),
			registered_count: ((.kvs // []) | length),
			workers: [
				(.kvs // [])[] | {
					key: (.key | @base64d),
					address: (.value | @base64d)
				}
			]
		}
	'
}

collect_snapshot() {
	local executor_pod="$1"
	local endpoints="$2"
	local status_fields members_simple member_fields
	local status members cluster_id pods election workers observed_at

	status_fields="$(etcd_exec "$executor_pod" "$endpoints" endpoint status --write-out=fields)"
	members_simple="$(etcd_exec "$executor_pod" "$endpoints" member list --write-out=simple)"
	member_fields="$(etcd_exec "$executor_pod" "$endpoints" member list --write-out=fields)"
	members="$(parse_member_list_simple "$members_simple")"
	status="$(parse_endpoint_status_fields "$status_fields")"
	status="$(jq --argjson members "$members" '
		map(
			. as $status
			| ($status.endpoint | capture("^https?://(?<pod>[^.:/]+)").pod) as $pod
			| ([$members[] | select(.name == $pod) | .id][0]
				// error("endpoint has no matching member: " + $status.endpoint)) as $member_id
			| . + {member_id: $member_id}
		)
	' <<<"$status")"
	cluster_id="$(parse_cluster_id_fields "$member_fields")"
	# Windows 对单个进程的命令行长度有限。完整 Pod JSON 包含容器状态、镜像等大量
	# 无关字段，直接作为 jq --argjson 参数会触发 "Argument list too long"；先裁剪为
	# 实验真正需要的身份与健康字段，也让证据文件更容易阅读。
	pods="$(kubectl get pods -n "$NAMESPACE" --selector "$ETCD_SELECTOR" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" | jq '[
			.items[] | {
				name: .metadata.name,
				uid: .metadata.uid,
				deletion_timestamp: (.metadata.deletionTimestamp // null),
				phase: .status.phase,
				ready: any(.status.containerStatuses[]?; .ready == true),
				containers_terminated: (
					(.status.containerStatuses // []) as $statuses
					| ($statuses | length) > 0
					and all($statuses[]; .state.terminated != null)
				)
			}
		] | sort_by(.name)')"
	election="$(etcd_exec "$executor_pod" "$endpoints" \
		get "$SCHEDULER_ELECTION_PREFIX" --prefix --write-out=json | normalize_election)"
	workers="$(etcd_exec "$executor_pod" "$endpoints" \
		get "$WORKER_PREFIX" --prefix --write-out=json | normalize_workers)"
	observed_at="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"

	jq -n \
		--arg observed_at "$observed_at" \
		--arg executor_pod "$executor_pod" \
		--arg endpoints "$endpoints" \
		--arg cluster_id "$cluster_id" \
		--argjson endpoint_status "$status" \
		--argjson members "$members" \
		--argjson pods "$pods" \
		--argjson scheduler_election "$election" \
		--argjson worker_registry "$workers" '
		{
			observed_at: $observed_at,
			executor_pod: $executor_pod,
			queried_endpoints: ($endpoints | split(",")),
			raft: {
				cluster_ids: [$cluster_id],
				reachable_endpoint_count: ($endpoint_status | length),
				reachable_member_ids: ([$endpoint_status[].member_id] | unique),
				leader_member_ids: ([
					$endpoint_status[]
					| select(.is_leader)
					| .member_id
				] | unique),
				leader_pods: ([
					$endpoint_status[]
					| select(.is_leader)
					| .endpoint
					| capture("^https?://(?<pod>[^.:/]+)").pod
				] | unique)
			},
			member_list: {
				cluster_id: $cluster_id,
				members: $members
			},
			endpoint_status: $endpoint_status,
			pods: $pods,
			scheduler_election: $scheduler_election,
			worker_registry: $worker_registry
		}
	'
}

assert_cluster_snapshot() {
	local snapshot="$1"
	local reachable="$2"
	local phase="$3"

	jq -e \
		--argjson reachable "$reachable" \
		--arg statefulset "$ETCD_STATEFULSET" '
		(.raft.cluster_ids | length) == 1
		and .raft.reachable_endpoint_count == $reachable
		and (.raft.reachable_member_ids | length) == $reachable
		and (.raft.leader_member_ids | length) == 1
		and (.raft.leader_pods | length) == 1
		and (.member_list.members | length) == 3
		and (
			.member_list.members
			| map(.id)
			| unique
			| length
		) == 3
		and (
			[.endpoint_status[].member_id]
			- [.member_list.members[].id]
			| length
		) == 0
		and (
			.member_list.members
			| map(.name)
			| sort
		) == [
			($statefulset + "-0"),
			($statefulset + "-1"),
			($statefulset + "-2")
		]
		and .scheduler_election.candidate_count >= 1
		and (.scheduler_election.leader_id | type == "string" and length > 0)
		and .worker_registry.registered_count >= 1
	' >/dev/null <<<"$snapshot" ||
		fail "${phase} snapshot does not satisfy cluster, election, or worker-registry invariants"
}

assert_old_leader_stopped_snapshot() {
	local snapshot="$1"

	jq -e \
		--arg pod "$OLD_LEADER_POD" \
		--arg uid "$OLD_LEADER_UID" '
		any(
			.pods[];
			.name == $pod
			and .uid == $uid
			and .deletion_timestamp != null
			and .ready == false
			and (
				.phase == "Succeeded"
				or .phase == "Failed"
				or .containers_terminated == true
			)
		)
	' >/dev/null <<<"$snapshot" ||
		fail "degraded snapshot does not prove that the old Leader process stopped"
}

member_id_for_pod() {
	local snapshot="$1"
	local pod="$2"
	jq -er --arg pod "$pod" '
		.member_list.members[]
		| select(.name == $pod)
		| .id
	' <<<"$snapshot"
}

add_replacement_hold() {
	local pod="$1"
	local pod_json patch
	pod_json="$(kubectl get pod -n "$NAMESPACE" "$pod" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
	if jq -e --arg finalizer "$HOLD_FINALIZER" '
		any(.metadata.finalizers[]?; . == $finalizer)
	' >/dev/null <<<"$pod_json"; then
		fail "Pod ${pod} already contains the experiment finalizer"
	fi

	if jq -e '.metadata.finalizers == null' >/dev/null <<<"$pod_json"; then
		patch="$(jq -nc --arg finalizer "$HOLD_FINALIZER" '
			[{op: "add", path: "/metadata/finalizers", value: [$finalizer]}]
		')"
	else
		patch="$(jq -nc --arg finalizer "$HOLD_FINALIZER" '
			[{op: "add", path: "/metadata/finalizers/-", value: $finalizer}]
		')"
	fi

	# 先登记清理责任，再发送 patch。即使 API Server 已写入 finalizer、客户端却因
	# 响应超时返回失败，EXIT cleanup 仍会检查并移除这个 finalizer。
	HOLD_POD="$pod"
	HOLD_APPLIED="true"
	kubectl patch pod -n "$NAMESPACE" "$pod" --type=json -p "$patch" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" >/dev/null
}

old_leader_process_stopped() {
	local pod_json
	if ! pod_json="$(kubectl get pod -n "$NAMESPACE" "$OLD_LEADER_POD" -o json \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s" 2>/dev/null)"; then
		return 1
	fi

	jq -e \
		--arg uid "$OLD_LEADER_UID" '
		.metadata.uid == $uid
		and .metadata.deletionTimestamp != null
		and (
			.status.phase == "Succeeded"
			or .status.phase == "Failed"
			or (
				((.status.containerStatuses // []) | length) > 0
				and all(.status.containerStatuses[]; .state.terminated != null)
			)
		)
	' >/dev/null 2>&1 <<<"$pod_json"
}

wait_for_two_survivors() {
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local ready_pods ready_count executor_pod
	local old_endpoint
	old_endpoint="$(etcd_endpoint_for_pod "$OLD_LEADER_POD")"
	while ((SECONDS < deadline)); do
		if ! ready_pods="$(ready_etcd_pods_json 2>/dev/null)" ||
			! ready_count="$(jq -er 'length' <<<"$ready_pods" 2>/dev/null)"; then
			sleep "$POLL_INTERVAL_SECONDS"
			continue
		fi

		if [[ "$ready_count" == "2" ]] && old_leader_process_stopped; then
			if ! executor_pod="$(jq -r --arg old "$OLD_LEADER_POD" '
				[.[] | select(. != $old)] | first // empty
			' <<<"$ready_pods" 2>/dev/null)"; then
				sleep "$POLL_INTERVAL_SECONDS"
				continue
			fi

			# 先证明 kubectl exec 和 survivor 本地 endpoint 正常，再要求旧 endpoint 失败；
			# 避免把 API Server 的瞬时断连误判成旧 Leader 已不可达。
			if [[ -n "$executor_pod" ]] &&
				etcd_exec "$executor_pod" "$(etcd_endpoint_for_pod "$executor_pod")" \
					endpoint health >/dev/null 2>&1 &&
				! etcd_exec "$executor_pod" "$old_endpoint" \
					endpoint health >/dev/null 2>&1; then
				return 0
			fi
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for the old Leader process and endpoint to stop while two survivors stay Ready"
}

wait_for_new_raft_leader() {
	local executor_pod="$1"
	local endpoints="$2"
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local snapshot leader_id leader_pod

	while ((SECONDS < deadline)); do
		if etcd_exec "$executor_pod" "$endpoints" endpoint health >/dev/null 2>&1 &&
			snapshot="$(collect_snapshot "$executor_pod" "$endpoints" 2>/dev/null)" &&
			leader_id="$(jq -er '.raft.leader_member_ids[0]' <<<"$snapshot" 2>/dev/null)" &&
			leader_pod="$(jq -er '.raft.leader_pods[0]' <<<"$snapshot" 2>/dev/null)" &&
			[[ "$leader_id" != "$OLD_LEADER_MEMBER_ID" ]] &&
			[[ "$leader_pod" != "$OLD_LEADER_POD" ]] &&
			jq -e '
				.raft.reachable_endpoint_count == 2
				and (.member_list.members | length) == 3
				and .scheduler_election.candidate_count >= 1
				and .worker_registry.registered_count >= 1
			' >/dev/null <<<"$snapshot"; then
			NEW_LEADER_MEMBER_ID="$leader_id"
			NEW_LEADER_POD="$leader_pod"
			NEW_LEADER_OBSERVED_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
			AFTER_JSON="$snapshot"
			return 0
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for two surviving etcd members to elect a new Raft Leader"
}

wait_for_replacement_ready() {
	local deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
	local uid
	while ((SECONDS < deadline)); do
		if pod_is_ready "$OLD_LEADER_POD"; then
			uid="$(kubectl get pod -n "$NAMESPACE" "$OLD_LEADER_POD" \
				-o jsonpath='{.metadata.uid}' \
				--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
			if [[ -n "$uid" && "$uid" != "$OLD_LEADER_UID" ]]; then
				return 0
			fi
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for replacement Pod ${OLD_LEADER_POD} to become Ready"
}

start_api_port_forward() {
	stop_port_forward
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
			return 0
		fi
		if ! kill -0 "$PORT_FORWARD_PID" >/dev/null 2>&1; then
			cat "$PORT_FORWARD_LOG" >&2
			fail "control API port-forward exited before becoming ready"
		fi
		sleep 1
	done
	fail "timed out waiting for control API port-forward"
}

api_get() {
	curl --silent --show-error --fail-with-body \
		--connect-timeout "$API_QUERY_TIMEOUT_SECONDS" \
		--max-time "$API_QUERY_TIMEOUT_SECONDS" \
		--header "Authorization: Bearer ${ADMIN_API_KEY}" \
		"${API_BASE_URL}$1"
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
	local detail status
	while ((SECONDS < deadline)); do
		if detail="$(api_get "/api/v1/executions/${execution_id}" 2>/dev/null)"; then
			status="$(jq -r '.status' <<<"$detail")"
			case "$status" in
				success)
					printf '%s' "$detail"
					return 0
					;;
				failed | timeout | cancelled)
					fail "post-recovery execution reached ${status}, want success"
					;;
			esac
		fi
		sleep "$POLL_INTERVAL_SECONDS"
	done
	fail "timed out waiting for post-recovery execution to succeed"
}

PHASE="preflight"
for verb in get list delete patch; do
	[[ "$(kubectl auth can-i "$verb" pods -n "$NAMESPACE" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
		fail "current Kubernetes identity cannot ${verb} Pods in namespace ${NAMESPACE}"
done
for permission in \
	"get statefulsets.apps" \
	"get persistentvolumeclaims" \
	"create pods/exec"; do
	read -r verb resource <<<"$permission"
	[[ "$(kubectl auth can-i "$verb" "$resource" -n "$NAMESPACE" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
		fail "current Kubernetes identity cannot ${verb} ${resource} in namespace ${NAMESPACE}"
done
if [[ -z "$API_BASE_URL" ]]; then
	[[ "$(kubectl auth can-i get services -n "$NAMESPACE" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
		fail "current Kubernetes identity cannot get Services in namespace ${NAMESPACE}"
	[[ "$(kubectl auth can-i create pods/portforward -n "$NAMESPACE" \
		--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")" == "yes" ]] ||
		fail "current Kubernetes identity cannot create pods/portforward in namespace ${NAMESPACE}"
fi

replicas="$(kubectl get statefulset -n "$NAMESPACE" "$ETCD_STATEFULSET" \
	-o jsonpath='{.spec.replicas}' \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
[[ "$replicas" == "3" ]] || fail "etcd StatefulSet replicas is ${replicas}, want 3"

ready_pods="$(ready_etcd_pods_json)"
jq -e --arg statefulset "$ETCD_STATEFULSET" '
	. == [
		($statefulset + "-0"),
		($statefulset + "-1"),
		($statefulset + "-2")
	]
' >/dev/null <<<"$ready_pods" ||
	fail "need exactly 3 Ready etcd Pods, got ${ready_pods}"

executor_pod="$(pick_ready_etcd_pod)"
all_endpoints="$(all_etcd_endpoints)"
etcd_exec "$executor_pod" "$all_endpoints" endpoint health >/dev/null ||
	fail "three-member etcd cluster is not healthy before fault injection"

before_json="$(collect_snapshot "$executor_pod" "$all_endpoints")"
assert_cluster_snapshot "$before_json" 3 "before-fault"
write_json_atomically "${OUTPUT_DIR}/before.json" "$before_json"

OLD_LEADER_POD="$(jq -er '.raft.leader_pods[0]' <<<"$before_json")"
OLD_LEADER_MEMBER_ID="$(jq -er '.raft.leader_member_ids[0]' <<<"$before_json")"
OLD_LEADER_UID="$(kubectl get pod -n "$NAMESPACE" "$OLD_LEADER_POD" \
	-o jsonpath='{.metadata.uid}' \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
OLD_LEADER_PVC="etcd-data-${OLD_LEADER_POD}"
OLD_LEADER_PVC_UID="$(kubectl get pvc -n "$NAMESPACE" "$OLD_LEADER_PVC" \
	-o jsonpath='{.metadata.uid}' \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"

log "Raft Leader is ${OLD_LEADER_POD} (member ${OLD_LEADER_MEMBER_ID})"
log "adding a temporary finalizer so the replacement waits while quorum is tested"
add_replacement_hold "$OLD_LEADER_POD"

# finalizer 写入后再次确认 Leader，避免在两次观察之间发生自然换主而删到 Follower。
confirmed_before_json="$(collect_snapshot "$executor_pod" "$all_endpoints")"
assert_cluster_snapshot "$confirmed_before_json" 3 "confirmed-before-delete"
confirmed_leader_pod="$(jq -er '.raft.leader_pods[0]' <<<"$confirmed_before_json")"
confirmed_leader_member_id="$(jq -er '.raft.leader_member_ids[0]' <<<"$confirmed_before_json")"
[[ "$confirmed_leader_pod" == "$OLD_LEADER_POD" ]] ||
	fail "Raft Leader changed before fault injection: ${OLD_LEADER_POD} -> ${confirmed_leader_pod}"
[[ "$confirmed_leader_member_id" == "$OLD_LEADER_MEMBER_ID" ]] ||
	fail "Raft Leader member ID changed before fault injection"
write_json_atomically "${OUTPUT_DIR}/confirmed-before-delete.json" "$confirmed_before_json"

PHASE="fault-injected"
DELETE_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"
delete_epoch_ms="$(date -u -d "$DELETE_AT" +'%s%3N')"
kubectl delete pod -n "$NAMESPACE" "$OLD_LEADER_POD" \
	--grace-period=1 --wait=false \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s"

wait_for_two_survivors
executor_pod="$(pick_ready_etcd_pod "$OLD_LEADER_POD")"
survivors="$(survivor_endpoints "$OLD_LEADER_POD")"

PHASE="two-member-quorum"
log "waiting for the two surviving members to elect a different Raft Leader"
wait_for_new_raft_leader "$executor_pod" "$survivors"
after_json="$AFTER_JSON"
assert_cluster_snapshot "$after_json" 2 "degraded"
assert_old_leader_stopped_snapshot "$after_json"

log "verifying a linearizable write and read while one member is unavailable"
etcd_exec "$executor_pod" "$survivors" put "$TEMP_KEY" "$TEMP_VALUE" >/dev/null
observed_value="$(etcd_exec "$executor_pod" "$survivors" get "$TEMP_KEY" --print-value-only)"
[[ "$observed_value" == "$TEMP_VALUE" ]] ||
	fail "degraded quorum read returned ${observed_value}, want ${TEMP_VALUE}"

after_json="$(jq \
	--arg delete_at "$DELETE_AT" \
	--arg new_leader_observed_at "$NEW_LEADER_OBSERVED_AT" \
	--arg temporary_key "$TEMP_KEY" \
	--arg temporary_value "$TEMP_VALUE" \
	--arg old_leader_endpoint "$(etcd_endpoint_for_pod "$OLD_LEADER_POD")" '
	.degraded_check = {
		delete_at: $delete_at,
		new_leader_observed_at: $new_leader_observed_at,
		old_leader_process_stopped: true,
		old_leader_endpoint: $old_leader_endpoint,
		old_leader_endpoint_unreachable: true,
		temporary_key: $temporary_key,
		temporary_value: $temporary_value,
		linearizable_write_read_succeeded: true
	}
' <<<"$after_json")"
write_json_atomically "${OUTPUT_DIR}/after.json" "$after_json"

PHASE="replacement-recovery"
log "releasing the hold so StatefulSet can recreate ${OLD_LEADER_POD}"
release_replacement_hold
wait_for_replacement_ready

replacement_uid="$(kubectl get pod -n "$NAMESPACE" "$OLD_LEADER_POD" \
	-o jsonpath='{.metadata.uid}' \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
replacement_pvc_uid="$(kubectl get pvc -n "$NAMESPACE" "$OLD_LEADER_PVC" \
	-o jsonpath='{.metadata.uid}' \
	--request-timeout="${API_QUERY_TIMEOUT_SECONDS}s")"
[[ "$replacement_uid" != "$OLD_LEADER_UID" ]] ||
	fail "replacement Pod reused the old Pod UID"
[[ "$replacement_pvc_uid" == "$OLD_LEADER_PVC_UID" ]] ||
	fail "replacement Pod did not reuse PVC ${OLD_LEADER_PVC}"

executor_pod="$(pick_ready_etcd_pod)"
deadline=$((SECONDS + WAIT_TIMEOUT_SECONDS))
while ! etcd_exec "$executor_pod" "$all_endpoints" endpoint health >/dev/null 2>&1; do
	((SECONDS < deadline)) || fail "timed out waiting for all three etcd endpoints to become healthy"
	sleep "$POLL_INTERVAL_SECONDS"
done

recovered_json="$(collect_snapshot "$executor_pod" "$all_endpoints")"
assert_cluster_snapshot "$recovered_json" 3 "recovered"
recovered_member_id="$(member_id_for_pod "$recovered_json" "$OLD_LEADER_POD")"
[[ "$recovered_member_id" == "$OLD_LEADER_MEMBER_ID" ]] ||
	fail "replacement member ID is ${recovered_member_id}, want original ${OLD_LEADER_MEMBER_ID}"
RECOVERED_AT="$(date -u +'%Y-%m-%dT%H:%M:%S.%3NZ')"

recovered_json="$(jq \
	--arg recovered_at "$RECOVERED_AT" \
	--arg old_pod_uid "$OLD_LEADER_UID" \
	--arg replacement_pod_uid "$replacement_uid" \
	--arg pvc_name "$OLD_LEADER_PVC" \
	--arg pvc_uid "$replacement_pvc_uid" \
	--arg member_id "$recovered_member_id" '
	.replacement = {
		recovered_at: $recovered_at,
		old_pod_uid: $old_pod_uid,
		replacement_pod_uid: $replacement_pod_uid,
		pvc_name: $pvc_name,
		pvc_uid: $pvc_uid,
		member_id: $member_id,
		pvc_reused: true,
		member_id_preserved: true
	}
' <<<"$recovered_json")"
write_json_atomically "${OUTPUT_DIR}/recovered.json" "$recovered_json"

etcd_exec "$executor_pod" "$all_endpoints" del "$TEMP_KEY" >/dev/null

PHASE="business-check"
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

task_body="$(jq -n \
	--arg name "etcd failover verification ${run_id}" \
	--arg target_url "$TARGET_URL" \
	--argjson timeout_seconds "$TASK_TIMEOUT_SECONDS" '
	{
		name: $name,
		description: "post-recovery business verification after etcd member failover",
		task_type: "http",
		payload: {url: $target_url, method: "GET"},
		timeout_seconds: $timeout_seconds,
		max_attempts: 1,
		retry_backoff_seconds: 1
	}
')"
task_json="$(api_post_json '/api/v1/tasks' "$task_body")"
task_id="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$task_json")"
idempotency_key="etcd-failover-${run_id}"
execution_json="$(trigger_execution "$task_id" "$idempotency_key")"
execution_id="$(jq -er '.id | select(type == "string" and length > 0)' <<<"$execution_json")"
[[ "$(jq -r '.created' <<<"$execution_json")" == "true" ]] ||
	fail "post-recovery trigger did not create a new execution"
final_execution="$(wait_for_execution_success "$execution_id")"

write_json_atomically "${OUTPUT_DIR}/task.json" "$task_json"
write_json_atomically "${OUTPUT_DIR}/execution-created.json" "$execution_json"
write_json_atomically "${OUTPUT_DIR}/execution-final.json" "$final_execution"

new_leader_epoch_ms="$(date -u -d "$NEW_LEADER_OBSERVED_AT" +'%s%3N')"
recovered_epoch_ms="$(date -u -d "$RECOVERED_AT" +'%s%3N')"
leader_failover_ms="$((new_leader_epoch_ms - delete_epoch_ms))"
member_recovery_ms="$((recovered_epoch_ms - delete_epoch_ms))"

summary="$(jq -n \
	--arg old_leader_pod "$OLD_LEADER_POD" \
	--arg old_leader_member_id "$OLD_LEADER_MEMBER_ID" \
	--arg new_leader_pod "$NEW_LEADER_POD" \
	--arg new_leader_member_id "$NEW_LEADER_MEMBER_ID" \
	--arg delete_at "$DELETE_AT" \
	--arg new_leader_observed_at "$NEW_LEADER_OBSERVED_AT" \
	--arg recovered_at "$RECOVERED_AT" \
	--argjson leader_failover_ms "$leader_failover_ms" \
	--argjson member_recovery_ms "$member_recovery_ms" \
	--arg replacement_pod_uid "$replacement_uid" \
	--arg pvc_name "$OLD_LEADER_PVC" \
	--arg pvc_uid "$replacement_pvc_uid" \
	--arg execution_id "$execution_id" '
	{
		outcome: "passed",
		old_raft_leader: {pod: $old_leader_pod, member_id: $old_leader_member_id},
		new_raft_leader: {pod: $new_leader_pod, member_id: $new_leader_member_id},
		timeline: {
			leader_delete_at: $delete_at,
			new_leader_observed_at: $new_leader_observed_at,
			three_members_recovered_at: $recovered_at
		},
		latency_ms: {
			delete_to_new_raft_leader_observed: $leader_failover_ms,
			delete_to_three_members_healthy: $member_recovery_ms
		},
		replacement: {
			pod_uid: $replacement_pod_uid,
			pvc_name: $pvc_name,
			pvc_uid: $pvc_uid
		},
		business_execution_id: $execution_id,
		assertions: {
			three_distinct_members_before_fault: true,
			old_leader_process_and_endpoint_unavailable: true,
			two_member_quorum_remained_available: true,
			new_raft_leader_elected: true,
			degraded_linearizable_write_read_succeeded: true,
			scheduler_election_remained_observable: true,
			worker_registry_remained_observable: true,
			replacement_reused_pvc_and_member_id: true,
			three_members_recovered_healthy: true,
			post_recovery_execution_succeeded: true
		}
	}
')"
write_json_atomically "${OUTPUT_DIR}/summary.json" "$summary"

PHASE="completed"
log "etcd member failover experiment passed"
jq . "${OUTPUT_DIR}/summary.json"
log "evidence saved under ${OUTPUT_DIR}"
