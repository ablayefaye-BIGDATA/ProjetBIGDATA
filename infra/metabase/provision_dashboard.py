from __future__ import annotations

import argparse
import json
import os
import re
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]
DEFAULT_EXPORT = ROOT / "dashboard" / "datapulse_t4_metabase_dashboard.json"

INDICATORS: list[dict[str, str]] = [
    {
        "id": "ca_derniere_heure",
        "name": "CA de la derniere heure",
        "description": "Chiffre d'affaires des commandes de la derniere heure.",
        "type": "temps_reel",
        "unit": "R$",
    },
    {
        "id": "ca_derniere_heure_vs_historique",
        "name": "CA derniere heure vs historique",
        "description": "CA de la derniere heure compare a la moyenne historique de la meme heure.",
        "type": "croise",
        "unit": "%",
    },
    {
        "id": "conversion_categorie_direct_vs_historique",
        "name": "Conversion par categorie vs historique",
        "description": "Taux de conversion en direct par categorie compare a l'historique Olist.",
        "type": "croise",
        "unit": "%",
    },
    {
        "id": "commandes_par_minute",
        "name": "Commandes par minute",
        "description": "Nombre de commandes creees dans la derniere minute.",
        "type": "temps_reel",
        "unit": "commandes/min",
    },
    {
        "id": "panier_moyen_direct",
        "name": "Panier moyen en direct",
        "description": "Valeur moyenne des paniers observes dans la fenetre temps reel.",
        "type": "temps_reel",
        "unit": "R$",
    },
    {
        "id": "top_categories_direct",
        "name": "Top categories en direct",
        "description": "Categories les plus actives dans la derniere heure.",
        "type": "temps_reel",
        "unit": "evenements",
    },
    {
        "id": "ca_par_categorie",
        "name": "CA par categorie",
        "description": "Chiffre d'affaires historique par categorie.",
        "type": "batch",
        "unit": "R$",
    },
    {
        "id": "commandes_par_heure",
        "name": "Commandes par heure",
        "description": "Profil historique du nombre de commandes par heure.",
        "type": "batch",
        "unit": "commandes",
    },
]

SECRET_MARKERS = ("PASSWORD", "PASS", "SECRET", "KEY", "TOKEN")
LOCAL_HOSTS = {"localhost", "127.0.0.1", "::1"}
EMAIL_RE = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")


def env(name: str, default: str = "") -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def env_bool(name: str, default: bool = False) -> bool:
    value = os.environ.get(name)
    if value in (None, ""):
        return default
    return value.strip().lower() in ("1", "true", "yes", "on")


def secret_values() -> list[str]:
    values = []
    for key, value in os.environ.items():
        if value and any(marker in key.upper() for marker in SECRET_MARKERS):
            values.append(value)
    return values


def scrub(text: str) -> str:
    cleaned = text
    for value in secret_values():
        cleaned = cleaned.replace(value, "***")
    return EMAIL_RE.sub("***", cleaned)


def validate_base_url(base_url: str) -> str:
    parsed = urllib.parse.urlparse(base_url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        raise RuntimeError("METABASE_URL invalide : une URL http(s) avec hote est requise.")
    if parsed.scheme == "http" and parsed.hostname not in LOCAL_HOSTS:
        raise RuntimeError("METABASE_URL doit utiliser HTTPS hors localhost.")
    return base_url.rstrip("/")


def request(
    method: str,
    path: str,
    payload: dict[str, Any] | None = None,
    token: str | None = None,
    base_url: str | None = None,
) -> Any:
    base = validate_base_url(base_url or env("METABASE_URL", "http://localhost:3000"))
    url = base + path
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if token:
        headers["X-Metabase-Session"] = token
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=20) as response:
            body = response.read().decode("utf-8")
            return json.loads(body) if body else None
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        message = scrub(f"{method} {path} -> HTTP {exc.code}: {body[:1200]}")
        raise RuntimeError(message) from None
    except urllib.error.URLError as exc:
        raise RuntimeError(scrub(f"{method} {path} -> {exc.reason}")) from None


def login(email: str, password: str, base_url: str) -> str:
    response = request(
        "POST",
        "/api/session",
        {"username": email, "password": password},
        base_url=base_url,
    )
    token = (response or {}).get("id") or (response or {}).get("token")
    if not token:
        raise RuntimeError("Connexion Metabase impossible : session id absente.")
    return str(token)


def setup_if_needed(email: str, password: str, base_url: str) -> None:
    props = request("GET", "/api/session/properties", base_url=base_url) or {}
    if props.get("has-user-setup"):
        return

    token = props.get("setup-token") or env("METABASE_SETUP_TOKEN")
    if not token:
        raise RuntimeError("Metabase n'est pas initialise et aucun setup token n'est disponible.")

    payload = {
        "token": token,
        "user": {
            "email": email,
            "password": password,
            "first_name": env("METABASE_ADMIN_FIRST_NAME", "Admin"),
            "last_name": env("METABASE_ADMIN_LAST_NAME", "DataPulse"),
        },
        "prefs": {
            "site_name": env("METABASE_SITE_NAME", "DataPulse"),
            "site_locale": env("METABASE_SITE_LOCALE", "fr"),
            "allow_tracking": False,
        },
    }
    request("POST", "/api/setup", payload, base_url=base_url)


def database_details() -> dict[str, Any]:
    details: dict[str, Any] = {
        "host": env("MONGO_HOST", "mongo"),
        "port": int(env("MONGO_PORT", "27017")),
        "dbname": env("SERVING_DB", env("MONGO_SERVING_DB", "datapulse")),
        "ssl": env_bool("MONGO_SSL", False),
    }
    user = env("MONGO_METABASE_USER", env("MONGO_CORRECTEUR_USER", "correcteur"))
    password = env("MONGO_METABASE_PASSWORD", env("MONGO_CORRECTEUR_PASSWORD", ""))
    if not user or not password:
        raise SystemExit(
            "MONGO_METABASE_USER/MONGO_METABASE_PASSWORD (ou MONGO_CORRECTEUR_*) sont requis."
        )
    details["user"] = user
    details["pass"] = password
    details["authdb"] = env("MONGO_AUTHDB", details["dbname"])
    return details


def get_database(token: str, name: str, base_url: str) -> dict[str, Any]:
    response = request("GET", "/api/database", token=token, base_url=base_url) or {}
    if isinstance(response, list):
        databases = response
    elif isinstance(response, dict):
        databases = response.get("data", [])
    else:
        databases = []
    for database in databases:
        if database.get("name") == name:
            return database
    return {}


def ensure_database(token: str, name: str, base_url: str) -> int:
    existing = get_database(token, name, base_url)
    if existing:
        database_id = int(existing["id"])
    else:
        created = request(
            "POST",
            "/api/database",
            {
                "name": name,
                "engine": "mongo",
                "details": database_details(),
                "is_full_sync": True,
                "is_on_demand": False,
            },
            token=token,
            base_url=base_url,
        )
        database_id = int(created["id"])
    try:
        request("POST", f"/api/database/{database_id}/sync_schema", {}, token=token, base_url=base_url)
    except RuntimeError:
        request("POST", f"/api/database/{database_id}/sync", {}, token=token, base_url=base_url)
    return database_id


def indicator_pipeline(indicator_id: str) -> list[dict[str, Any]]:
    projection = {
        "_id": 0,
        "indicateur_id": 1,
        "nom": 1,
        "valeur": 1,
        "unite": 1,
        "type": 1,
        "categorie": 1,
        "category": 1,
        "periode": 1,
        "window_end": 1,
        "updated_at": 1,
        "source": 1,
    }
    match = {"$match": {"indicateur_id": indicator_id}}
    if indicator_id == "top_categories_direct":
        return [
            match,
            {"$sort": {"valeur": -1}},
            {"$limit": 10},
            {"$project": projection},
        ]
    if indicator_id == "ca_par_categorie":
        return [
            match,
            {"$sort": {"valeur": -1}},
            {"$limit": 20},
            {"$project": projection},
        ]
    if indicator_id == "commandes_par_heure":
        return [
            match,
            {"$sort": {"periode": 1}},
            {"$limit": 24},
            {"$project": projection},
        ]
    if indicator_id == "conversion_categorie_direct_vs_historique":
        return [
            match,
            {"$sort": {"valeur": -1}},
            {"$limit": 20},
            {"$project": projection},
        ]
    return [match, {"$sort": {"updated_at": -1}}, {"$limit": 1}, {"$project": projection}]


def sanitize_dashboard_export(value: Any) -> Any:
    pii_metadata_keys = {
        "creator",
        "creator-id",
        "creator_id",
        "creator-name",
        "creator_name",
        "creator-email",
        "creator_email",
        "last-edit-info",
        "last_edit_info",
        "last-editor",
        "last_editor",
        "created_by",
        "created-by",
        "updated_by",
        "updated-by",
    }
    if isinstance(value, dict):
        return {
            key: sanitize_dashboard_export(item)
            for key, item in value.items()
            if key not in pii_metadata_keys
        }
    if isinstance(value, list):
        return [sanitize_dashboard_export(item) for item in value]
    return value


def query_for(database_id: int, indicator_id: str, collection: str) -> dict[str, Any]:
    native = {
        "query": json.dumps(indicator_pipeline(indicator_id), ensure_ascii=False),
        "collection": collection,
    }
    return {"database": database_id, "type": "native", "native": native}


def create_card(token: str, database_id: int, indicator: dict[str, str], collection: str, base_url: str) -> int:
    breakdown = indicator["id"] in {
        "conversion_categorie_direct_vs_historique",
        "top_categories_direct",
        "ca_par_categorie",
        "commandes_par_heure",
    }
    visualization_settings = (
        {"column_settings": {}}
        if breakdown
        else {"scalar.field": "valeur", "scalar.label": indicator["name"], "column_settings": {}}
    )
    payload = {
        "name": indicator["name"],
        "description": indicator["description"],
        "display": "table" if breakdown else "scalar",
        "dataset_query": query_for(database_id, indicator["id"], collection),
        "visualization_settings": visualization_settings,
    }
    created = request("POST", "/api/card", payload, token=token, base_url=base_url)
    return int(created["id"])


def get_dashboard(token: str, dashboard_id: int, base_url: str) -> dict[str, Any]:
    return request("GET", f"/api/dashboard/{dashboard_id}", token=token, base_url=base_url) or {}


def find_dashboard(token: str, name: str, base_url: str) -> dict[str, Any]:
    response = request("GET", "/api/dashboard", token=token, base_url=base_url) or []
    if isinstance(response, list):
        dashboards = response
    elif isinstance(response, dict):
        dashboards = response.get("data", [])
    else:
        dashboards = []
    for dashboard in dashboards:
        if dashboard.get("name") == name:
            return dashboard
    return {}


def provision_dashboard(token: str, base_url: str, export_path: Path | None = None) -> dict[str, Any]:
    database_name = env("METABASE_DATABASE_NAME", "DataPulse MongoDB")
    dashboard_name = env("DASHBOARD_NAME", "DataPulse T4 - Commerce en ligne")
    collection = env("SERVING_COLLECTION", env("MONGO_SERVING_COLLECTION", "indicateurs"))
    database_id = ensure_database(token, database_name, base_url)

    existing = find_dashboard(token, dashboard_name, base_url)
    if existing:
        dashboard_id = int(existing["id"])
    else:
        created = request(
            "POST",
            "/api/dashboard",
            {
                "name": dashboard_name,
                "description": "8 indicateurs T4 dont 4 temps reel, 2 croises historique + flux, 2 batch.",
                "collection_id": None,
            },
            token=token,
            base_url=base_url,
        )
        dashboard_id = int(created["id"])

    existing_dashcards = get_dashboard(token, dashboard_id, base_url).get("dashcards", [])
    script_card_names = {indicator["name"] for indicator in INDICATORS}
    owned_dashcards = [
        dashcard
        for dashcard in existing_dashcards
        if (dashcard.get("card") or {}).get("name") in script_card_names
    ]
    for dashcard in owned_dashcards:
        card_id = dashcard.get("card_id")
        if card_id:
            request("DELETE", f"/api/card/{card_id}", token=token, base_url=base_url)

    preserved_dashcards = []
    preserved_keys = (
        "id",
        "card_id",
        "row",
        "col",
        "size_x",
        "size_y",
        "parameter_mappings",
        "visualization_settings",
        "dashboard_tab_id",
    )
    for dashcard in existing_dashcards:
        if dashcard in owned_dashcards or not dashcard.get("card_id"):
            continue
        preserved_dashcards.append({key: dashcard[key] for key in preserved_keys if key in dashcard})

    dashcards: list[dict[str, Any]] = list(preserved_dashcards)
    for index, indicator in enumerate(INDICATORS):
        card_id = create_card(token, database_id, indicator, collection, base_url)
        dashcards.append(
            {
                "id": -(index + 1),
                "card_id": card_id,
                "row": (index // 2) * 4,
                "col": (index % 2) * 12,
                "size_x": 12,
                "size_y": 4,
                "parameter_mappings": [],
                "visualization_settings": {},
            }
        )

    request(
        "PUT",
        f"/api/dashboard/{dashboard_id}",
        {
            "name": dashboard_name,
            "description": "8 indicateurs T4 dont 4 temps reel, 2 croises historique + flux, 2 batch.",
            "dashcards": dashcards,
        },
        token=token,
        base_url=base_url,
    )

    dashboard = get_dashboard(token, dashboard_id, base_url)
    managed_dashcards = [
        dashcard
        for dashcard in dashboard.get("dashcards", [])
        if (dashcard.get("card") or {}).get("name") in script_card_names
    ]
    if len(managed_dashcards) != len(INDICATORS):
        raise RuntimeError(
            f"Dashboard incomplet : {len(managed_dashcards)} cartes gerees sur {len(INDICATORS)} attendues."
        )
    if export_path:
        export_path.parent.mkdir(parents=True, exist_ok=True)
        sanitized = sanitize_dashboard_export(dashboard)
        export_path.write_text(json.dumps(sanitized, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
    return dashboard


def main() -> None:
    parser = argparse.ArgumentParser(description="Provisionne le tableau de bord Metabase DataPulse T4.")
    parser.add_argument("--base-url", default=env("METABASE_URL", "http://localhost:3000"))
    parser.add_argument("--email", default=env("METABASE_ADMIN_EMAIL", env("METABASE_USERNAME", "")))
    parser.add_argument("--password-env", default="METABASE_ADMIN_PASSWORD")
    parser.add_argument("--export-path", type=Path, default=DEFAULT_EXPORT)
    parser.add_argument("--no-export", action="store_true")
    args = parser.parse_args()

    if not args.email:
        raise SystemExit("METABASE_ADMIN_EMAIL ou --email est requis.")
    password = os.environ.get(args.password_env) or env("METABASE_ADMIN_PASSWORD", env("METABASE_PASSWORD", ""))
    if not password:
        raise SystemExit(f"{args.password_env} ou METABASE_ADMIN_PASSWORD est requis.")

    base_url = args.base_url.rstrip("/")
    setup_if_needed(args.email, password, base_url)
    token = login(args.email, password, base_url)
    dashboard = provision_dashboard(token, base_url, None if args.no_export else args.export_path)
    print(f"Dashboard provisionne : {dashboard.get('name', '?')} (id={dashboard.get('id', '?')})")
    print(f"Indicateurs attendus : {len(INDICATORS)} ; vue live 60 s : dashboard/live.html")


if __name__ == "__main__":
    main()
