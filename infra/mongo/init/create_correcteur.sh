#!/bin/sh
set -eu

: "${MONGO_INITDB_ROOT_USERNAME:?MONGO_INITDB_ROOT_USERNAME manquant}"
: "${MONGO_INITDB_ROOT_PASSWORD:?MONGO_INITDB_ROOT_PASSWORD manquant}"
: "${MONGO_CORRECTEUR_PASSWORD:?MONGO_CORRECTEUR_PASSWORD manquant}"

MONGO_CORRECTEUR_USER="${MONGO_CORRECTEUR_USER:-correcteur}"
MONGO_CORRECTEUR_DB="${MONGO_CORRECTEUR_DB:-datapulse}"

mongosh \
    --host mongo \
    --port 27017 \
    --username "$MONGO_INITDB_ROOT_USERNAME" \
    --password "$MONGO_INITDB_ROOT_PASSWORD" \
    --authenticationDatabase admin \
    --quiet \
    --eval '
const dbName = process.env.MONGO_CORRECTEUR_DB;
const username = process.env.MONGO_CORRECTEUR_USER;
const password = process.env.MONGO_CORRECTEUR_PASSWORD;
const target = db.getSiblingDB(dbName);
const roles = [{ role: "read", db: dbName }];
if (target.getUser(username)) {
    target.updateUser(username, { pwd: password, roles: roles });
    print(`MONGO_CORRECTEUR=UPDATED user=${username} db=${dbName}`);
} else {
    target.createUser({ user: username, pwd: password, roles: roles });
    print(`MONGO_CORRECTEUR=CREATED user=${username} db=${dbName}`);
}
'
