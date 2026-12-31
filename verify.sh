#!/usr/bin/env bash
set -u
export MSYS_NO_PATHCONV=1

VERIFY_TIMEOUT_SECONDS="${VERIFY_TIMEOUT_SECONDS:-110}"
case "$VERIFY_TIMEOUT_SECONDS" in
    ''|*[!0-9]*) VERIFY_TIMEOUT_SECONDS=110 ;;
esac
if (( VERIFY_TIMEOUT_SECONDS > 110 )); then
    VERIFY_TIMEOUT_SECONDS=110
fi
if (( VERIFY_TIMEOUT_SECONDS < 10 )); then
    VERIFY_TIMEOUT_SECONDS=10
fi
export VERIFY_TIMEOUT_SECONDS

if [[ "${VERIFY_TIMEOUT_WRAPPED:-}" != "1" ]] && command -v timeout >/dev/null 2>&1; then
    export VERIFY_TIMEOUT_WRAPPED=1
    exec timeout --kill-after=5s "${VERIFY_TIMEOUT_SECONDS:-110}s" bash "$0" "$@"
fi

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT_DIR" || exit 1

START_EPOCH="$(date +%s)"
KAFKA_TOPIC="${KAFKA_TOPIC:-${DATAPULSE_KAFKA_TOPIC:-datapulse_events}}"
AIRFLOW_DAG_ID="${AIRFLOW_DAG_ID:-${DATAPULSE_DAG_ID:-}}"
SERVING_DB="${SERVING_DB:-${MONGO_SERVING_DB:-datapulse}}"
SERVING_COLLECTION="${SERVING_COLLECTION:-${MONGO_SERVING_COLLECTION:-indicateurs}}"
SERVING_FRESHNESS_FIELD="${SERVING_FRESHNESS_FIELD:-updated_at}"
SERVING_LIVE_IDS="${SERVING_LIVE_IDS:-ca_derniere_heure,commandes_par_minute,panier_moyen_direct,top_categories_direct,conversion_categorie_direct,ca_derniere_heure_vs_historique,conversion_categorie_direct_vs_historique}"
SERVING_BATCH_EXPECTED="${SERVING_BATCH_EXPECTED:-44}"
FRESHNESS_MAX_SECONDS="${FRESHNESS_MAX_SECONDS:-300}"
SPARK_VERIFY_CONTAINER="${SPARK_VERIFY_CONTAINER:-spark-master}"
SPARK_VERIFY_SCRIPT=""
SPARK_VERIFY_SCRIPT_IN_CONTAINER="/tmp/datapulse_verify_counts.py"

section() {
    printf '\n--- %s ---\n' "$1"
}

note() {
    printf '%s\n' "$1"
}

cleanup() {
    if [[ -n "$SPARK_VERIFY_SCRIPT" && -f "$SPARK_VERIFY_SCRIPT" ]]; then
        rm -f "$SPARK_VERIFY_SCRIPT"
    fi
    if [[ -n "$SPARK_VERIFY_SCRIPT" ]] && command -v docker >/dev/null 2>&1; then
        docker exec "$SPARK_VERIFY_CONTAINER" rm -f "$SPARK_VERIFY_SCRIPT_IN_CONTAINER" >/dev/null 2>&1 || true
    fi
}

trap cleanup EXIT

run_limited() {
    local seconds="$1"
    shift
    if command -v timeout >/dev/null 2>&1; then
        timeout --kill-after=1s "${seconds}s" "$@"
    else
        "$@"
    fi
}

count_lines() {
    local value="${1:-}"
    if [[ -z "$value" ]]; then
        printf '0'
    else
        printf '%s\n' "$value" | sed '/^[[:space:]]*$/d' | wc -l | tr -d ' '
    fi
}

dag_listed() {
    local dag_output="${1:-}"
    local dag_id="${2:-}"
    printf '%s\n' "$dag_output" | awk '{print $1}' | sed '/^[[:space:]]*$/d' | grep -Fx "$dag_id" >/dev/null 2>&1
}

scrub_kafka_output() {
    local raw_output="${1:-}"
    local python_bin="${PYTHON_BIN:-}"
    if [[ -z "$python_bin" ]]; then
        if command -v python3 >/dev/null 2>&1 && python3 -c 'import json' >/dev/null 2>&1; then
            python_bin="python3"
        elif command -v python >/dev/null 2>&1 && python -c 'import json' >/dev/null 2>&1; then
            python_bin="python"
        fi
    fi
    if [[ -z "$python_bin" ]]; then
        note "Kafka message recu ; affichage masque car aucun nettoyage Python n'est disponible."
        return 0
    fi
    printf '%s\n' "$raw_output" | "$python_bin" -c '
import json
import re
import sys

SENSITIVE = {
    "customer_id", "customer_unique_id", "customer_id_hash", "customer_unique_id_hash", "customer",
    "customerid", "client_id", "clientid", "client", "user_id", "userid", "user", "username",
    "email", "name", "nom", "nom_client", "first_name", "last_name", "prenom", "nom_famille",
    "address", "adresse", "phone", "telephone", "session_id", "sessionid", "password", "pass",
    "secret", "token", "api_key", "key", "access_token", "refresh_token", "client_secret", "client_id",
    "credentials", "credential", "private_key", "user_email",
}
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def sensitive_key(key):
    normalized = re.sub(r"(?<!^)(?=[A-Z])", "_", key).lower().replace("-", "_")
    if normalized in SENSITIVE:
        return True
    return any(marker in normalized for marker in ("password", "secret", "token", "api_key", "private_key", "credential"))


def scrub(value):
    if isinstance(value, dict):
        return {k: ("[REDACTED]" if sensitive_key(k) else scrub(v)) for k, v in value.items()}
    if isinstance(value, list):
        return [scrub(item) for item in value]
    if isinstance(value, str):
        return EMAIL_RE.sub("[REDACTED]", value)
    return value


def scrub_payload(payload):
    try:
        return json.dumps(scrub(json.loads(payload)), ensure_ascii=False, separators=(",", ":"))
    except json.JSONDecodeError:
        lowered = payload.lower()
        markers = ("customer", "client", "user", "email", "name", "nom", "session", "password", "secret", "token", "phone", "address", "key")
        if any(marker in lowered for marker in markers):
            return "[payload contenant champs sensibles masques]"
        return EMAIL_RE.sub("[REDACTED]", payload)


def scrub_line(line):
    parts = line.split("\t")
    if len(parts) < 2:
        return scrub_payload(line)
    prefix = "\t".join(parts[:-1]) + "\t"
    return prefix + scrub_payload(parts[-1])


for line in sys.stdin.read().splitlines():
    print(scrub_line(line))
' 2>/dev/null || note "Kafka message recu ; affichage masque car le nettoyage a echoue."
}

DOCKER_COMPOSE_OK=0
if command -v docker >/dev/null 2>&1 && run_limited 3 docker compose version >/dev/null 2>&1; then
    DOCKER_COMPOSE_OK=1
fi

section "1. Services actifs - $(date -u +%FT%TZ)"
note "DataPulse verification started at $(date -u +%FT%TZ)"
note "SERVICES_CONFIGURED=$(if [[ "$DOCKER_COMPOSE_OK" == "1" ]]; then count_lines "$(run_limited 3 docker compose config --services 2>/dev/null || true)"; else printf 'UNKNOWN'; fi)"
note "SERVICES_RUNNING=$(if [[ "$DOCKER_COMPOSE_OK" == "1" ]]; then count_lines "$(run_limited 3 docker compose ps --services 2>/dev/null || true)"; else printf 'UNKNOWN'; fi)"

if [[ "$DOCKER_COMPOSE_OK" == "1" ]]; then
    run_limited 4 docker compose ps 2>&1 || true
else
    note "Docker Compose indisponible ou daemon inaccessible."
fi

section "2. Dernier message Kafka"
note "KAFKA_TOPIC=$KAFKA_TOPIC"
KAFKA_UP=0
if command -v docker >/dev/null 2>&1 && run_limited 3 docker exec kafka true >/dev/null 2>&1; then
    KAFKA_UP=1
fi

if [[ "$KAFKA_UP" != "1" ]]; then
    note "KAFKA_STATUS=UNAVAILABLE"
elif ! run_limited 3 docker exec kafka test -x /opt/kafka/bin/kafka-topics.sh >/dev/null 2>&1; then
    note "KAFKA_STATUS=KAFKA_TOOLS_UNAVAILABLE"
else
        TOPICS="$(run_limited 12 docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list 2>/dev/null || true)"
    if printf '%s\n' "$TOPICS" | sed '/^[[:space:]]*$/d' | grep -Fx "$KAFKA_TOPIC" >/dev/null 2>&1; then
        note "KAFKA_STATUS=TOPIC_EXISTS"
        OFFSETS="$(run_limited 12 docker exec kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server kafka:9092 --topic "$KAFKA_TOPIC" 2>/dev/null || true)"
        LAST_FOUND=0
        LAST_BLOCK=""
        while IFS= read -r offset_line; do
            [[ -z "$offset_line" ]] && continue
            rest="${offset_line#*:}"
            [[ "$rest" == "$offset_line" ]] && continue
            partition="${rest%%:*}"
            end_offset="${rest##*:}"
            [[ "$partition" =~ ^[0-9]+$ ]] || continue
            [[ "$end_offset" =~ ^[0-9]+$ ]] || continue
            if (( end_offset > 0 )); then
                consumer_output="$(run_limited 8 docker exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
                    --bootstrap-server kafka:9092 \
                    --topic "$KAFKA_TOPIC" \
                    --partition "$partition" \
                    --offset "$((end_offset - 1))" \
                    --max-messages 1 \
                    --timeout-ms 5000 \
                    --property print.timestamp=true \
                    --property print.partition=true 2>/dev/null || true)"
                if [[ -n "$consumer_output" ]]; then
                    LAST_FOUND=1
                    LAST_BLOCK+="PARTITION=$partition OFFSET=$((end_offset - 1))"$'\n'"$(scrub_kafka_output "$consumer_output")"$'\n'
                fi
            fi
        done <<< "$OFFSETS"

        if [[ "$LAST_FOUND" == "1" ]]; then
            note "KAFKA_LAST_MESSAGE_STATUS=OK"
            printf '%s' "$LAST_BLOCK"
        else
            note "KAFKA_LAST_MESSAGE_STATUS=EMPTY"
            note "AUCUN MESSAGE KAFKA pour le topic $KAFKA_TOPIC."
        fi
    else
        note "KAFKA_STATUS=TOPIC_MISSING"
        note "AUCUN TOPIC KAFKA nomme $KAFKA_TOPIC."
    fi
fi

section "3. Lignes par zone Iceberg (bronze / silver / gold)"
SPARK_UP=0
if command -v docker >/dev/null 2>&1 && run_limited 3 docker exec "$SPARK_VERIFY_CONTAINER" true >/dev/null 2>&1; then
    SPARK_UP=1
fi

if [[ "$SPARK_UP" != "1" ]]; then
    note "SPARK_STATUS=UNAVAILABLE"
    note "BRONZE_TOTAL=UNKNOWN"
    note "SILVER_TOTAL=UNKNOWN"
    note "GOLD_TOTAL=UNKNOWN"
else
    SPARK_VERIFY_SCRIPT="$(mktemp)"
    SPARK_VERIFY_SCRIPT_HOST="$SPARK_VERIFY_SCRIPT"
    if [[ "${OS:-}" == "Windows_NT" ]] && command -v cygpath >/dev/null 2>&1; then
        SPARK_VERIFY_SCRIPT_HOST="$(cygpath -w "$SPARK_VERIFY_SCRIPT")"
    fi
    cat > "$SPARK_VERIFY_SCRIPT" <<'PY'
from pyspark.sql import SparkSession

CATALOG = "lakehouse"

spark = SparkSession.builder.appName("datapulse-verify").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
try:
    for zone in ("bronze", "silver", "gold"):
        namespace = f"{CATALOG}.{zone}"
        try:
            rows = spark.sql(f"SHOW TABLES IN {namespace}").collect()
        except Exception as exc:
            print(f"VERIFY_ZONE={zone} STATUS=UNAVAILABLE ERROR={exc.__class__.__name__}", flush=True)
            print(f"VERIFY_ZONE_TOTAL zone={zone} tables=0 rows=UNKNOWN status=UNAVAILABLE", flush=True)
            print(f"{zone.upper()}_TOTAL=UNKNOWN", flush=True)
            print("SPARK_STATUS=ERROR", flush=True)
            continue

        tables = sorted(
            row.tableName
            for row in rows
            if not getattr(row, "isTemporary", False)
        )
        total = 0
        printed = 0
        failed = 0
        for table in tables:
            full_name = f"{namespace}.{table}"
            try:
                snapshot_rows = spark.sql(
                    f"SELECT CAST(summary['total-records'] AS BIGINT) AS total "
                    f"FROM {full_name}.snapshots ORDER BY committed_at DESC LIMIT 1"
                ).collect()
                latest_total = snapshot_rows[0]["total"] if snapshot_rows else None
                count = int(latest_total) if latest_total is not None else 0
            except Exception:
                try:
                    count = spark.table(full_name).count()
                except Exception as exc:
                    failed += 1
                    print(
                        f"VERIFY_ZONE_TABLE zone={zone} table={table} status=ERROR error={exc.__class__.__name__}",
                        flush=True,
                    )
                    continue
            total += count
            printed += 1
            print(f"VERIFY_ZONE_TABLE zone={zone} table={table} rows={count}", flush=True)
        if failed:
            print(
                f"VERIFY_ZONE_TOTAL zone={zone} tables={printed} tables_failed={failed} rows=UNKNOWN status=PARTIAL",
                flush=True,
            )
            print(f"{zone.upper()}_TOTAL=UNKNOWN", flush=True)
            print("SPARK_STATUS=ERROR", flush=True)
        else:
            print(f"VERIFY_ZONE_TOTAL zone={zone} tables={printed} rows={total}", flush=True)
            print(f"{zone.upper()}_TOTAL={total}", flush=True)
finally:
    spark.stop()
PY
    chmod 644 "$SPARK_VERIFY_SCRIPT"
    if run_limited 3 docker cp "$SPARK_VERIFY_SCRIPT_HOST" "$SPARK_VERIFY_CONTAINER:$SPARK_VERIFY_SCRIPT_IN_CONTAINER" >/dev/null 2>&1; then
        if SPARK_OUTPUT="$(run_limited 60 docker exec "$SPARK_VERIFY_CONTAINER" /opt/spark/bin/spark-submit \
            --master "local[1]" \
            --driver-memory 512m \
            "$SPARK_VERIFY_SCRIPT_IN_CONTAINER" 2>&1)"; then
            SPARK_RC=0
        else
            SPARK_RC=$?
        fi
        printf '%s\n' "$SPARK_OUTPUT" | grep -E '^(VERIFY_|BRONZE_TOTAL=|SILVER_TOTAL=|GOLD_TOTAL=)' || true
        if [[ "$SPARK_RC" != "0" ]]; then
            note "SPARK_STATUS=ERROR"
            note "SPARK_ERROR_RC=$SPARK_RC"
            if [[ -n "$SPARK_OUTPUT" ]]; then
                printf '%s\n' "$SPARK_OUTPUT" | tail -30
            else
                note "SPARK_ERROR_OUTPUT=EMPTY"
            fi
        fi
    else
        note "SPARK_STATUS=COPY_ERROR"
        note "BRONZE_TOTAL=UNKNOWN"
        note "SILVER_TOTAL=UNKNOWN"
        note "GOLD_TOTAL=UNKNOWN"
    fi
fi

section "4. Dernier run Airflow"
AIRFLOW_UP=0
if command -v docker >/dev/null 2>&1 && run_limited 3 docker exec airflow-scheduler true >/dev/null 2>&1; then
    AIRFLOW_UP=1
fi

if [[ "$AIRFLOW_UP" != "1" ]]; then
    note "AIRFLOW_STATUS=UNAVAILABLE"
else
    DAGS="$(run_limited 25 docker exec airflow-scheduler airflow dags list -o plain 2>/dev/null || true)"
    DAG_ID="$AIRFLOW_DAG_ID"
    if [[ -z "$DAG_ID" ]]; then
        if dag_listed "$DAGS" "datapulse_daily"; then
            DAG_ID="datapulse_daily"
        elif dag_listed "$DAGS" "hello_datapulse"; then
            DAG_ID="hello_datapulse"
        else
            DAG_ID="datapulse_daily"
        fi
    fi
    note "AIRFLOW_DAG_ID=$DAG_ID"
    if dag_listed "$DAGS" "$DAG_ID"; then
        RUNS_JSON="$(run_limited 25 docker exec airflow-scheduler airflow dags list-runs -d "$DAG_ID" -o json 2>/dev/null || true)"
        LAST_RUN=""
        PYTHON_BIN=""
        if command -v python3 >/dev/null 2>&1 && python3 -c 'import json' >/dev/null 2>&1; then
            PYTHON_BIN="python3"
        elif command -v python >/dev/null 2>&1 && python -c 'import json' >/dev/null 2>&1; then
            PYTHON_BIN="python"
        fi
        if [[ -n "$RUNS_JSON" ]] && [[ -n "$PYTHON_BIN" ]]; then
            LAST_RUN="$(printf '%s' "$RUNS_JSON" | "$PYTHON_BIN" -c '
import json
import sys
raw = sys.stdin.read()
start = raw.find("[")
if start < 0:
    sys.exit(0)
try:
    runs = json.loads(raw[start:])
except json.JSONDecodeError:
    sys.exit(0)
if runs:
    runs.sort(key=lambda run: run.get("start_date") or run.get("execution_date") or run.get("run_id") or "")
    last_run = runs[-1]
    print(json.dumps(last_run, ensure_ascii=False, sort_keys=True))
    print("AIRFLOW_LAST_RUN_STATE=" + str(last_run.get("state") or "unknown"))
' 2>/dev/null || true)"
        elif [[ -n "$RUNS_JSON" ]]; then
            LAST_RUN="Airflow runs recus ; details masques car aucun nettoyage Python n'est disponible."
        fi
        if [[ -n "$LAST_RUN" && "$LAST_RUN" != "[]" ]]; then
            note "AIRFLOW_LAST_RUN_STATUS=OK"
            printf '%s\n' "$LAST_RUN"
        else
            note "AIRFLOW_LAST_RUN_STATUS=NO_RUN"
            note "AUCUN RUN AIRFLOW pour $DAG_ID."
        fi
    else
        note "AIRFLOW_STATUS=DAG_MISSING"
        note "DAG $DAG_ID introuvable."
    fi
fi

section "5. Fraicheur de la restitution"
note "SERVING_DB=$SERVING_DB"
note "SERVING_COLLECTION=$SERVING_COLLECTION"
note "SERVING_FRESHNESS_FIELD=$SERVING_FRESHNESS_FIELD"
note "SERVING_LIVE_IDS=$SERVING_LIVE_IDS"
note "SERVING_BATCH_EXPECTED=$SERVING_BATCH_EXPECTED"
note "FRESHNESS_MAX_SECONDS=$FRESHNESS_MAX_SECONDS"

MONGO_UP=0
if command -v docker >/dev/null 2>&1 && run_limited 3 docker exec mongo true >/dev/null 2>&1; then
    MONGO_UP=1
fi

if [[ "$MONGO_UP" != "1" ]]; then
    note "SERVING_STATUS=UNAVAILABLE"
elif ! run_limited 3 docker exec mongo sh -c 'command -v mongosh >/dev/null 2>&1 || command -v mongo >/dev/null 2>&1' >/dev/null 2>&1; then
    note "SERVING_STATUS=MONGO_SHELL_UNAVAILABLE"
else
    MONGO_JS="$(
        cat <<'JS'
const collectionName = process.env.SERVING_COLLECTION || "indicateurs";
const field = process.env.SERVING_FRESHNESS_FIELD || "updated_at";
const maxAgeSeconds = Number(process.env.FRESHNESS_MAX_SECONDS || "300");
const liveIds = (process.env.SERVING_LIVE_IDS || "")
    .split(",")
    .map((value) => value.trim())
    .filter(Boolean);
const batchIds = ["ca_par_categorie", "commandes_par_heure"];
const batchExpected = Number(process.env.SERVING_BATCH_EXPECTED || "44");
const collection = db.getCollection(collectionName);
const total = collection.countDocuments({});
print("SERVING_DOCUMENT_COUNT=" + total);

const liveFilter = { indicateur_id: { $in: liveIds } };
const liveCount = collection.countDocuments(liveFilter);
const livePresent = collection.distinct("indicateur_id", liveFilter).sort();
const liveMissing = liveIds.filter((id) => !livePresent.includes(id));
print("SERVING_LIVE_DOCUMENT_COUNT=" + liveCount);
print("SERVING_LIVE_INDICATORS=" + livePresent.length);
print("SERVING_LIVE_MISSING=" + (liveMissing.length ? liveMissing.join(",") : "none"));
print("SERVING_LIVE_STATUS=" + (liveMissing.length ? "PARTIAL" : "OK"));

const batchFilter = { indicateur_id: { $in: batchIds } };
const batchCount = collection.countDocuments(batchFilter);
const batchPresent = collection.distinct("indicateur_id", batchFilter).sort();
print("SERVING_BATCH_DOCUMENT_COUNT=" + batchCount);
print("SERVING_BATCH_INDICATORS=" + (batchPresent.length ? batchPresent.join(",") : "none"));
print("SERVING_BATCH_EXPECTED=" + batchExpected);
print("SERVING_BATCH_STATUS=" + (batchPresent.length === batchIds.length && batchCount >= batchExpected ? "OK" : "PARTIAL"));

if (liveCount === 0) {
    print("SERVING_FRESHNESS_STATUS=EMPTY");
    print("SERVING_FRESH=false");
} else {
    const latest = collection.find(liveFilter).sort({ [field]: -1 }).limit(1).toArray()[0];
    if (!latest || latest[field] === undefined || latest[field] === null) {
        print("SERVING_FRESHNESS_STATUS=MISSING_FIELD");
        print("SERVING_FRESH=false");
    } else {
        const raw = latest[field];
        const date = raw instanceof Date ? raw : new Date(raw);
        const validDate = !Number.isNaN(date.getTime());
        const ageSeconds = validDate ? Math.floor((Date.now() - date.getTime()) / 1000) : null;
        let freshnessStatus = "OK";
        if (!validDate) {
            freshnessStatus = "INVALID_DATE";
        } else if (ageSeconds < 0) {
            freshnessStatus = "FUTURE_TIMESTAMP";
        } else if (ageSeconds > maxAgeSeconds) {
            freshnessStatus = "STALE";
        }
        print("SERVING_FRESHNESS_STATUS=" + freshnessStatus);
        print("SERVING_LATEST_INDICATEUR=" + (latest.indicateur_id || latest.indicateur || "unknown"));
        print("SERVING_LATEST_VALUE=" + (typeof latest.valeur === "number" && Number.isFinite(latest.valeur) ? latest.valeur : "UNKNOWN"));
        print("SERVING_LATEST_AT=" + (validDate ? date.toISOString() : "UNKNOWN"));
        print("SERVING_AGE_SECONDS=" + (ageSeconds === null ? "UNKNOWN" : ageSeconds));
        print("SERVING_FRESH=" + (liveMissing.length === 0 && ageSeconds !== null && ageSeconds >= 0 && ageSeconds <= maxAgeSeconds));
    }
}
JS
    )"
    SHELL_BIN="mongosh"
    if ! run_limited 3 docker exec mongo sh -c 'command -v mongosh >/dev/null 2>&1' >/dev/null 2>&1; then
        SHELL_BIN="mongo"
    fi
    run_limited 7 docker exec \
        -e SERVING_DB="$SERVING_DB" \
        -e SERVING_COLLECTION="$SERVING_COLLECTION" \
        -e SERVING_FRESHNESS_FIELD="$SERVING_FRESHNESS_FIELD" \
        -e SERVING_LIVE_IDS="$SERVING_LIVE_IDS" \
        -e SERVING_BATCH_EXPECTED="$SERVING_BATCH_EXPECTED" \
        -e FRESHNESS_MAX_SECONDS="$FRESHNESS_MAX_SECONDS" \
        -e MONGO_JS="$MONGO_JS" \
        -e SHELL_BIN="$SHELL_BIN" \
        mongo sh -c '
            user="${MONGO_INITDB_ROOT_USERNAME:-}"
            password="${MONGO_INITDB_ROOT_PASSWORD:-}"
            set -- --quiet --host 127.0.0.1 --port 27017
            if [ -n "$user" ]; then
                set -- "$@" --username "$user" --authenticationDatabase admin
                if [ -n "$password" ]; then
                    set -- "$@" --password "$password"
                fi
            fi
            if [ "$SHELL_BIN" = "mongosh" ]; then
                mongosh "$@" "$SERVING_DB" --eval "$MONGO_JS"
            else
                mongo "$@" "$SERVING_DB" --eval "$MONGO_JS"
            fi
        ' 2>&1 || note "SERVING_STATUS=ERROR"
fi

END_EPOCH="$(date +%s)"
note ""
note "VERIFY_DURATION_SECONDS=$((END_EPOCH - START_EPOCH))"
note "VERIFY_TIMEOUT_SECONDS=${VERIFY_TIMEOUT_SECONDS:-110}"
note "=== DataPulse verification terminee $(date -u +%FT%TZ) ==="
