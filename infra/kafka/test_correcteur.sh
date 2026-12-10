#!/bin/sh
set -u

user="${1:-${KAFKA_CORRECTEUR_USER:-correcteur}}"
password="${2:-${KAFKA_CORRECTEUR_PASSWORD:-}}"
topic="${3:-${KAFKA_TOPIC:-datapulse_events}}"
props=/tmp/correcteur.properties

if [ -z "$password" ]; then
    echo "KAFKA_CORRECTEUR_PASSWORD_MISSING" >&2
    exit 2
fi

cat > "$props" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-256
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$user" password="$password";
group.id=$user
enable.idempotence=false
acks=1
EOF

if /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9094 \
    --topic "$topic" --command-config "$props" >/tmp/correcteur-offsets.txt 2>&1; then
    echo "KAFKA_CORRECTEUR_DESCRIBE=OK"
else
    echo "KAFKA_CORRECTEUR_DESCRIBE=FAILED" >&2
    grep -Ei 'Exception|Caused by|Denied|Failed|ERROR' /tmp/correcteur-offsets.txt >&2 || head -20 /tmp/correcteur-offsets.txt >&2
fi

/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9094 \
    --topic "$topic" --group "$user" --max-messages 1 --timeout-ms 5000 \
    --consumer.config "$props" >/dev/null 2>/tmp/correcteur-read-errors.txt
if grep -qi 'Authorization\|Denied' /tmp/correcteur-read-errors.txt; then
    echo "KAFKA_CORRECTEUR_READ_BLOCKED" >&2
elif ! grep -qi 'Exception\|ERROR' /tmp/correcteur-read-errors.txt; then
    echo "KAFKA_CORRECTEUR_READ_ALLOWED"
else
    echo "KAFKA_CORRECTEUR_READ_CHECK_FAILED" >&2
    grep -Ei 'Exception|Caused by|Failed|ERROR' /tmp/correcteur-read-errors.txt >&2 || true
fi

printf 'acl-test\n' | /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9094 \
    --topic "$topic" --producer.config "$props" >/tmp/correcteur-write-output.txt 2>&1
if grep -qi 'Authorization' /tmp/correcteur-write-output.txt; then
    echo "KAFKA_CORRECTEUR_WRITE_BLOCKED=OK"
elif ! grep -qi 'Exception\|ERROR' /tmp/correcteur-write-output.txt; then
    echo "KAFKA_CORRECTEUR_WRITE_ALLOWED=UNEXPECTED" >&2
else
    echo "KAFKA_CORRECTEUR_WRITE_CHECK_FAILED" >&2
    grep -Ei 'Exception|Caused by|Denied|Failed|ERROR' /tmp/correcteur-write-output.txt >&2 || true
fi

rm -f "$props" /tmp/correcteur-offsets.txt /tmp/correcteur-read-errors.txt /tmp/correcteur-write-output.txt
