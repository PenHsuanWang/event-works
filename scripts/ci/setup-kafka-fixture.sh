#!/usr/bin/env bash
# Provisions isolated, disposable, run-owned Apache Kafka 3.9.0 KRaft containers
# bound strictly to loopback for CIH-PR01 Kafka integration tests (CIH-F02 & CIH-F05):
#   1. Primary broker:
#      - INTERNAL://127.0.0.1:29092 (advertised INTERNAL://127.0.0.1:29092) for
#        container-local administration (`kafka-topics.sh`, `kafka-acls.sh`)
#      - CONTROLLER://127.0.0.1:9093 (advertised CONTROLLER://127.0.0.1:9093) so
#        Kafka 3.9.0 KRaft StorageTool/KafkaConfig never inherits 0.0.0.0 as a
#        nonroutable advertised controller address
#      - EXTERNAL://0.0.0.0:${PRIMARY_PORT} (advertised EXTERNAL://127.0.0.1:${PRIMARY_PORT},
#        matching host port 127.0.0.1:${PRIMARY_PORT}) for runner-host Go tests
#      - auto.create.topics.enable=false, pre-created synthetic topic `eventworks.test.ci.v1`
#   2. ACL-enforced broker (when EW_CI_KAFKA_SKIP_ACL != "1"):
#      - Same dual-listener architecture on EXTERNAL 127.0.0.1:${ACL_PORT}
#      - StandardAuthorizer + explicit DENY WRITE ACL on `eventworks.test.acl.denied.v1`
#
# Uses run-owned labeled containers; refuses to delete unrelated pre-existing containers.
# Records observed image digest metadata into EW_CI_KAFKA_META_FILE when set.
set -euo pipefail

RUN_SUFFIX="${GITHUB_RUN_ID:-local}-${GITHUB_RUN_ATTEMPT:-1}"
KAFKA_IMAGE="${EW_CI_KAFKA_IMAGE:-apache/kafka:3.9.0}"
PRIMARY_CONTAINER="${EW_CI_KAFKA_CONTAINER:-ew-ci-kafka-${RUN_SUFFIX}}"
ACL_CONTAINER="${EW_CI_KAFKA_ACL_CONTAINER:-ew-ci-kafka-acl-${RUN_SUFFIX}}"
PRIMARY_PORT="${EW_CI_KAFKA_PORT:-19092}"
ACL_PORT="${EW_CI_KAFKA_ACL_PORT:-19094}"
TEST_TOPIC="${EW_CI_KAFKA_TOPIC:-eventworks.test.ci.v1}"
ACL_DENIED_TOPIC="${EW_CI_KAFKA_ACL_DENIED_TOPIC:-eventworks.test.acl.denied.v1}"
PERSISTENT_DATA_DIR="${EW_CI_KAFKA_PERSISTENT_DIR:-}"
SKIP_ACL="${EW_CI_KAFKA_SKIP_ACL:-0}"
META_FILE="${EW_CI_KAFKA_META_FILE:-}"

safe_remove_owned_container() {
  local cname="$1"
  if docker inspect "${cname}" >/dev/null 2>&1; then
    local owned
    owned="$(docker inspect --format='{{index .Config.Labels "eventworks.ci.owned"}}' "${cname}" 2>/dev/null || echo '')"
    if [[ "${owned}" == "true" ]]; then
      docker rm -f "${cname}" >/dev/null 2>&1 || true
    else
      echo "ERROR: refusing to remove pre-existing non-CI container '${cname}'" >&2
      exit 1
    fi
  fi
}

dump_kafka_failure_diagnostics() {
  local label="$1"
  local cname="$2"
  local state
  state="$(docker inspect --format='status={{.State.Status}} running={{.State.Running}} exit_code={{.State.ExitCode}} oom_killed={{.State.OOMKilled}}' "${cname}" 2>/dev/null || echo 'status=unknown')"
  echo "DIAGNOSTIC[${label}]: container=${cname} ${state}" >&2
  echo "DIAGNOSTIC[${label}]: last 40 container log lines:" >&2
  docker logs --tail 40 "${cname}" 2>&1 | sed "s/^/  [${label}] /" >&2 || true
}

wait_for_kafka_internal_listener() {
  local label="$1"
  local cname="$2"
  for i in $(seq 1 60); do
    local status
    status="$(docker inspect --format='{{.State.Status}}' "${cname}" 2>/dev/null || echo 'missing')"
    if [[ "${status}" != "running" && "${status}" != "created" ]]; then
      echo "ERROR: ${label} Kafka KRaft fixture exited before INTERNAL listener became ready (status=${status})" >&2
      dump_kafka_failure_diagnostics "${label}" "${cname}"
      exit 1
    fi
    if docker exec "${cname}" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:29092 --list >/dev/null 2>&1; then
      return 0
    fi
    if [[ "$i" -eq 60 ]]; then
      echo "ERROR: ${label} Kafka KRaft fixture INTERNAL listener failed to become ready" >&2
      dump_kafka_failure_diagnostics "${label}" "${cname}"
      exit 1
    fi
    sleep 1
  done
}

safe_remove_owned_container "${PRIMARY_CONTAINER}"
if [[ "${SKIP_ACL}" != "1" ]]; then
  safe_remove_owned_container "${ACL_CONTAINER}"
fi

PRIMARY_EXTRA_ARGS=()
if [[ -n "${PERSISTENT_DATA_DIR}" ]]; then
  mkdir -p "${PERSISTENT_DATA_DIR}"
  chmod 777 "${PERSISTENT_DATA_DIR}"
  PRIMARY_EXTRA_ARGS+=(-v "${PERSISTENT_DATA_DIR}:/var/lib/kafka/data" -e "KAFKA_LOG_DIRS=/var/lib/kafka/data")
fi

# 1. Primary isolated KRaft broker with matching EXTERNAL port + dedicated INTERNAL admin listener.
PRIMARY_CMD=(
  docker run -d
  --name "${PRIMARY_CONTAINER}"
  --label "eventworks.ci.owned=true"
  --label "eventworks.ci.run=${RUN_SUFFIX}"
  -p "127.0.0.1:${PRIMARY_PORT}:${PRIMARY_PORT}"
  -e "KAFKA_NODE_ID=1"
  -e "KAFKA_PROCESS_ROLES=broker,controller"
  -e "KAFKA_LISTENERS=INTERNAL://127.0.0.1:29092,EXTERNAL://0.0.0.0:${PRIMARY_PORT},CONTROLLER://127.0.0.1:9093"
  -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://127.0.0.1:29092,EXTERNAL://127.0.0.1:${PRIMARY_PORT},CONTROLLER://127.0.0.1:9093"
  -e "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL"
  -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER"
  -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT"
  -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093"
  -e "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1"
  -e "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1"
  -e "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1"
  -e "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false"
  -e "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0"
  -e "KAFKA_HEAP_OPTS=-Xms256m -Xmx512m"
)
if [[ ${#PRIMARY_EXTRA_ARGS[@]} -gt 0 ]]; then
  PRIMARY_CMD+=("${PRIMARY_EXTRA_ARGS[@]}")
fi
PRIMARY_CMD+=("${KAFKA_IMAGE}")
"${PRIMARY_CMD[@]}" >/dev/null

# 2. ACL-enforced isolated KRaft broker (StandardAuthorizer + explicit DENY WRITE ACL).
if [[ "${SKIP_ACL}" != "1" ]]; then
  docker run -d \
    --name "${ACL_CONTAINER}" \
    --label "eventworks.ci.owned=true" \
    --label "eventworks.ci.run=${RUN_SUFFIX}" \
    -p "127.0.0.1:${ACL_PORT}:${ACL_PORT}" \
    -e "KAFKA_NODE_ID=1" \
    -e "KAFKA_PROCESS_ROLES=broker,controller" \
    -e "KAFKA_LISTENERS=INTERNAL://127.0.0.1:29092,EXTERNAL://0.0.0.0:${ACL_PORT},CONTROLLER://127.0.0.1:9093" \
    -e "KAFKA_ADVERTISED_LISTENERS=INTERNAL://127.0.0.1:29092,EXTERNAL://127.0.0.1:${ACL_PORT},CONTROLLER://127.0.0.1:9093" \
    -e "KAFKA_INTER_BROKER_LISTENER_NAME=INTERNAL" \
    -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER" \
    -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,INTERNAL:PLAINTEXT,EXTERNAL:PLAINTEXT" \
    -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093" \
    -e "KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer" \
    -e "KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=true" \
    -e "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1" \
    -e "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1" \
    -e "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1" \
    -e "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false" \
    -e "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0" \
    -e "KAFKA_HEAP_OPTS=-Xms256m -Xmx384m" \
    "${KAFKA_IMAGE}" >/dev/null
fi

# Wait for primary broker INTERNAL listener readiness and pre-create synthetic test topic.
wait_for_kafka_internal_listener "primary" "${PRIMARY_CONTAINER}"

docker exec "${PRIMARY_CONTAINER}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:29092 \
  --create --if-not-exists \
  --topic "${TEST_TOPIC}" \
  --partitions 1 \
  --replication-factor 1 >/dev/null

# Verify host-side EXTERNAL listener reachability.
for i in $(seq 1 15); do
  if (echo >/dev/tcp/127.0.0.1/"${PRIMARY_PORT}") >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 15 ]]; then
    echo "ERROR: primary Kafka EXTERNAL listener 127.0.0.1:${PRIMARY_PORT} unreachable" >&2
    dump_kafka_failure_diagnostics "primary" "${PRIMARY_CONTAINER}"
    exit 1
  fi
  sleep 1
done

# Wait for ACL-enforced broker INTERNAL listener, create denied topic, and apply DENY WRITE ACL.
if [[ "${SKIP_ACL}" != "1" ]]; then
  wait_for_kafka_internal_listener "ACL-enforced" "${ACL_CONTAINER}"

  docker exec "${ACL_CONTAINER}" /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server 127.0.0.1:29092 \
    --create --if-not-exists \
    --topic "${ACL_DENIED_TOPIC}" \
    --partitions 1 \
    --replication-factor 1 >/dev/null

  docker exec "${ACL_CONTAINER}" /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server 127.0.0.1:29092 \
    --add \
    --deny-principal "User:*" \
    --operation WRITE \
    --topic "${ACL_DENIED_TOPIC}" >/dev/null

  for i in $(seq 1 15); do
    if (echo >/dev/tcp/127.0.0.1/"${ACL_PORT}") >/dev/null 2>&1; then
      break
    fi
    if [[ "$i" -eq 15 ]]; then
      echo "ERROR: ACL Kafka EXTERNAL listener 127.0.0.1:${ACL_PORT} unreachable" >&2
      dump_kafka_failure_diagnostics "ACL-enforced" "${ACL_CONTAINER}"
      exit 1
    fi
    sleep 1
  done
fi

INSPECTED_DIGEST="$(docker inspect --format='{{index .RepoDigests 0}}' "${KAFKA_IMAGE}" 2>/dev/null || echo "${KAFKA_IMAGE}")"
if [[ -n "${META_FILE}" ]]; then
  mkdir -p "$(dirname "${META_FILE}")"
  cat > "${META_FILE}" <<EOF
KAFKA_PRIMARY_CONTAINER=${PRIMARY_CONTAINER}
KAFKA_ACL_CONTAINER=${ACL_CONTAINER}
KAFKA_FIXTURE_IMAGE=${INSPECTED_DIGEST}
EOF
fi

echo "Isolated Kafka KRaft fixtures ready: image=${INSPECTED_DIGEST} primary=${PRIMARY_CONTAINER}(127.0.0.1:${PRIMARY_PORT}) topic=${TEST_TOPIC} acl=${ACL_CONTAINER}(127.0.0.1:${ACL_PORT}) denied_topic=${ACL_DENIED_TOPIC}"
