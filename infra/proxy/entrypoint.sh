#!/bin/sh
set -eu

: "${PROXY_ADMIN_PASSWORD:?PROXY_ADMIN_PASSWORD manquant}"
: "${PROXY_CORRECTEUR_PASSWORD:?PROXY_CORRECTEUR_PASSWORD manquant}"

mode="${CADDY_MODE:-local}"
case "$mode" in
    local)
        template="/etc/caddy/Caddyfile.local.template"
        ;;
    prod)
        : "${DOMAIN:?DOMAIN manquant pour CADDY_MODE=prod}"
        : "${ACME_EMAIL:?ACME_EMAIL manquant pour CADDY_MODE=prod}"
        template="/etc/caddy/Caddyfile.prod.template"
        ;;
    *)
        echo "CADDY_MODE invalide: $mode (attendu: local ou prod)" >&2
        exit 2
        ;;
esac

admin_hash="$(caddy hash-password --plaintext "$PROXY_ADMIN_PASSWORD")"
correcteur_hash="$(caddy hash-password --plaintext "$PROXY_CORRECTEUR_PASSWORD")"

sed \
    -e "s|__ADMIN_HASH__|$admin_hash|g" \
    -e "s|__CORRECTEUR_HASH__|$correcteur_hash|g" \
    "$template" > /etc/caddy/Caddyfile

exec caddy run --config /etc/caddy/Caddyfile --adapter caddyfile
