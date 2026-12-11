#!/usr/bin/env bash
set -euo pipefail

SERVING_DB="${SERVING_DB:-datapulse}"
SERVING_COLLECTION="${SERVING_COLLECTION:-indicateurs}"
FRESHNESS_MAX_SECONDS="${FRESHNESS_MAX_SECONDS:-300}"
STREAMING_CONTAINER="${STREAMING_CONTAINER:-spark-streaming}"
STREAMING_LIVE_IDS="${STREAMING_LIVE_IDS:-ca_derniere_heure,commandes_par_minute,panier_moyen_direct,top_categories_direct,conversion_categorie_direct,ca_derniere_heure_vs_historique,conversion_categorie_direct_vs_historique}"

if ! command -v docker >/dev/null 2>&1; then
    printf 'STREAMING_STATUS=DOCKER_UNAVAILABLE\n'
    exit 1
fi

if ! docker exec "$STREAMING_CONTAINER" true >/dev/null 2>&1; then
    printf 'STREAMING_CONTAINER=DOWN\n'
    printf 'STREAMING_STATUS=CONTAINER_DOWN\n'
    exit 1
fi
printf 'STREAMING_CONTAINER=UP\n'

if ! docker exec mongo sh -c 'command -v mongosh >/dev/null 2>&1' >/dev/null 2>&1; then
    printf 'STREAMING_STATUS=MONGO_SHELL_UNAVAILABLE\n'
    exit 1
fi

CHECK_JS="$(cat <<'JS'
const collectionName = process.env.SERVING_COLLECTION || "indicateurs";
const maxAgeSeconds = Number(process.env.FRESHNESS_MAX_SECONDS || "300");
const liveIds = (process.env.STREAMING_LIVE_IDS || "")
    .split(",")
    .map((value) => value.trim())
    .filter(Boolean);
const collection = db.getCollection(collectionName);
const filter = { indicateur_id: { $in: liveIds } };
const count = collection.countDocuments(filter);
const present = collection.distinct("indicateur_id", filter).sort();
const missing = liveIds.filter((id) => !present.includes(id));

print("STREAMING_LIVE_DOCUMENT_COUNT=" + count);
print("STREAMING_LIVE_INDICATORS=" + present.length);
print("STREAMING_LIVE_MISSING=" + (missing.length ? missing.join(",") : "none"));

if (count === 0) {
    print("STREAMING_STATUS=EMPTY");
    print("STREAMING_FRESH=false");
    quit(1);
}

if (missing.length) {
    print("STREAMING_STATUS=MISSING_INDICATORS");
    print("STREAMING_FRESH=false");
    quit(1);
}

const latest = collection.find(filter).sort({ updated_at: -1 }).limit(1).toArray()[0];
const raw = latest ? latest.updated_at : null;
if (latest) {
    print("STREAMING_LATEST_INDICATEUR=" + (latest.indicateur_id || "unknown"));
}
if (raw === null || raw === undefined) {
    print("STREAMING_STATUS=MISSING_FIELD");
    print("STREAMING_FRESH=false");
    quit(1);
}

const date = raw instanceof Date ? raw : new Date(raw);
const validDate = !Number.isNaN(date.getTime());
const ageSeconds = validDate ? Math.floor((Date.now() - date.getTime()) / 1000) : null;
let status = "OK";
if (!validDate) {
    status = "INVALID_DATE";
} else if (ageSeconds < 0) {
    status = "FUTURE_TIMESTAMP";
} else if (ageSeconds > maxAgeSeconds) {
    status = "STALE";
}
const fresh = validDate && ageSeconds >= 0 && ageSeconds <= maxAgeSeconds;

print("STREAMING_LATEST_AT=" + (validDate ? date.toISOString() : "UNKNOWN"));
print("STREAMING_AGE_SECONDS=" + (ageSeconds === null ? "UNKNOWN" : ageSeconds));
print("STREAMING_FRESH=" + fresh);
print("STREAMING_STATUS=" + status);
quit(fresh ? 0 : 1);
JS
)"

docker exec -i \
    -e SERVING_DB="$SERVING_DB" \
    -e SERVING_COLLECTION="$SERVING_COLLECTION" \
    -e FRESHNESS_MAX_SECONDS="$FRESHNESS_MAX_SECONDS" \
    -e STREAMING_LIVE_IDS="$STREAMING_LIVE_IDS" \
    -e CHECK_JS="$CHECK_JS" \
    mongo sh -c '
        mongosh --quiet --host 127.0.0.1 --port 27017 \
            --username "$MONGO_INITDB_ROOT_USERNAME" \
            --password "$MONGO_INITDB_ROOT_PASSWORD" \
            --authenticationDatabase admin "$SERVING_DB" --eval "$CHECK_JS"
    '
