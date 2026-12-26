#!/usr/bin/env bash
# Provisions isolated, disposable, job-owned Apache Kafka 3.9.0 KRaft containers
# bound strictly to loopback for CIH-PR01 Kafka integration tests:
#   1. Primary broker on 127.0.0.1:19092 (auto.create.topics.enable=false)
#      with pre-created synthetic test topic `eventworks.test.ci.v1`
#   2. ACL-enforced broker on 127.0.0.1:19094 (StandardAuthorizer,
#      allow.everyone.if.no.acl.found=false) for real broker ACL denial tests
set -euo pipefail

KAFKA_IMAGE="${EW_CI_KAFKA_IMAGE:-apache/kafka:3.9.0}"
PRIMARY_CONTAINER="${EW_CI_KAFKA_CONTAINER:-ew-ci-kafka}"
ACL_CONTAINER="${EW_CI_KAFKA_ACL_CONTAINER:-ew-ci-kafka-acl}"
PRIMARY_PORT="${EW_CI_KAFKA_PORT:-19092}"
ACL_PORT="${EW_CI_KAFKA_ACL_PORT:-19094}"
TEST_TOPIC="${EW_CI_KAFKA_TOPIC:-eventworks.test.ci.v1}"

docker rm -f "${PRIMARY_CONTAINER}" "${ACL_CONTAINER}" >/dev/null 2>&1 || true

# 1. Primary isolated KRaft broker (no auto-create topics; loopback advertised listener).
docker run -d \
  --name "${PRIMARY_CONTAINER}" \
  -p "127.0.0.1:${PRIMARY_PORT}:9092" \
  -e "KAFKA_NODE_ID=1" \
  -e "KAFKA_PROCESS_ROLES=broker,controller" \
  -e "KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093" \
  -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:${PRIMARY_PORT}" \
  -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER" \
  -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT" \
  -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093" \
  -e "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1" \
  -e "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1" \
  -e "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1" \
  -e "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false" \
  -e "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0" \
  -e "KAFKA_HEAP_OPTS=-Xms256m -Xmx512m" \
  "${KAFKA_IMAGE}" >/dev/null

# 2. ACL-enforced isolated KRaft broker (StandardAuthorizer denies unauthorized produce).
docker run -d \
  --name "${ACL_CONTAINER}" \
  -p "127.0.0.1:${ACL_PORT}:9092" \
  -e "KAFKA_NODE_ID=1" \
  -e "KAFKA_PROCESS_ROLES=broker,controller" \
  -e "KAFKA_LISTENERS=PLAINTEXT://0.0.0.0:9092,CONTROLLER://0.0.0.0:9093" \
  -e "KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://127.0.0.1:${ACL_PORT}" \
  -e "KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER" \
  -e "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT" \
  -e "KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093" \
  -e "KAFKA_AUTHORIZER_CLASS_NAME=org.apache.kafka.metadata.authorizer.StandardAuthorizer" \
  -e "KAFKA_ALLOW_EVERYONE_IF_NO_ACL_FOUND=false" \
  -e "KAFKA_SUPER_USERS=User:admin" \
  -e "KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1" \
  -e "KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR=1" \
  -e "KAFKA_TRANSACTION_STATE_LOG_MIN_ISR=1" \
  -e "KAFKA_AUTO_CREATE_TOPICS_ENABLE=false" \
  -e "KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS=0" \
  -e "KAFKA_HEAP_OPTS=-Xms256m -Xmx384m" \
  "${KAFKA_IMAGE}" >/dev/null

# Wait for primary broker readiness and pre-create synthetic test topic.
for i in $(seq 1 60); do
  if docker exec "${PRIMARY_CONTAINER}" /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --list >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "ERROR: primary Kafka KRaft fixture failed to become ready" >&2
    exit 1
  fi
  sleep 1
done

docker exec "${PRIMARY_CONTAINER}" /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists \
  --topic "${TEST_TOPIC}" \
  --partitions 1 \
  --replication-factor 1 >/dev/null

# Wait for ACL-enforced broker TCP listener readiness.
for i in $(seq 1 60); do
  if (echo >/dev/tcp/127.0.0.1/"${ACL_PORT}") >/dev/null 2>&1; then
    break
  fi
  if [[ "$i" -eq 60 ]]; then
    echo "ERROR: ACL-enforced Kafka KRaft fixture failed to accept connections" >&2
    exit 1
  fi
  sleep 1
done

echo "Isolated Kafka KRaft fixtures ready: image=${KAFKA_IMAGE} primary=127.0.0.1:${PRIMARY_PORT} topic=${TEST_TOPIC} acl=127.0.0.1:${ACL_PORT}"
