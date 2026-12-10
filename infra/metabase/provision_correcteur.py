from __future__ import annotations

import argparse
import os
from typing import Any

from provision_dashboard import env, find_dashboard, login, request, setup_if_needed


def all_users_permissions_read_only(token: str, base_url: str) -> None:
    collection_graph = request("GET", "/api/collection/graph", token=token, base_url=base_url) or {}
    groups = collection_graph.setdefault("groups", {})
    all_users = groups.setdefault("1", {})
    for collection_id in list(all_users):
        all_users[collection_id] = "read"
    all_users["root"] = "read"
    request(
        "PUT",
        "/api/collection/graph",
        {"groups": groups, "revision": collection_graph.get("revision", 0)},
        token=token,
        base_url=base_url,
    )

    databases = request("GET", "/api/database", token=token, base_url=base_url) or []
    if isinstance(databases, dict):
        databases = databases.get("data", [])
    database_ids = [str(database["id"]) for database in databases if database.get("id") is not None]

    data_graph = request("GET", "/api/permissions/graph", token=token, base_url=base_url) or {}
    data_groups = data_graph.setdefault("groups", {})
    data_all_users = data_groups.setdefault("1", {})
    for database_id in database_ids:
        data_all_users[database_id] = {
            "create-queries": "no",
            "download": {"schemas": "none"},
            "view-data": "unrestricted",
        }
    request(
        "PUT",
        "/api/permissions/graph",
        {"groups": data_groups, "revision": data_graph.get("revision", 0)},
        token=token,
        base_url=base_url,
    )


def find_user(token: str, email: str, base_url: str) -> dict[str, Any]:
    response = request("GET", "/api/user?status=all", token=token, base_url=base_url) or []
    users = response if isinstance(response, list) else response.get("data", [])
    for user in users:
        if str(user.get("email", "")).lower() == email.lower():
            return user
    return {}


def ensure_user(token: str, email: str, password: str, first_name: str, last_name: str, base_url: str) -> dict[str, Any]:
    user = find_user(token, email, base_url)
    if user:
        return user
    created = request(
        "POST",
        "/api/user",
        {
            "first_name": first_name,
            "last_name": last_name,
            "email": email,
            "password": password,
        },
        token=token,
        base_url=base_url,
    )
    return created or {}


def expect_forbidden(method: str, path: str, payload: dict[str, Any], token: str, base_url: str) -> None:
    try:
        request(method, path, payload, token=token, base_url=base_url)
    except RuntimeError as exc:
        if "HTTP 403" in str(exc):
            return
        raise
    raise RuntimeError(f"Droit d'ecriture inattendu pour correcteur sur {method} {path}.")


def verify_correcteur(email: str, password: str, base_url: str, admin_token: str) -> None:
    user_token = login(email, password, base_url)
    current = request("GET", "/api/user/current", token=user_token, base_url=base_url) or {}
    if current.get("is_superuser"):
        raise RuntimeError("Le compte correcteur est administrateur.")

    dashboard = find_dashboard(admin_token, env("DASHBOARD_NAME", "DataPulse T4 - Commerce en ligne"), base_url)
    if not dashboard:
        raise RuntimeError("Dashboard DataPulse introuvable pour le test correcteur.")
    dashboard_id = dashboard["id"]
    request("GET", f"/api/dashboard/{dashboard_id}", token=user_token, base_url=base_url)
    expect_forbidden(
        "PUT",
        f"/api/dashboard/{dashboard_id}",
        {"name": dashboard.get("name", "DataPulse T4 - Commerce en ligne")},
        user_token,
        base_url,
    )
    print(f"CORRECTEUR_DASHBOARD_READ=OK id={dashboard_id}")
    print("CORRECTEUR_WRITE_BLOCKED=OK")
    print("CORRECTEUR_IS_SUPERUSER=false")


def main() -> None:
    parser = argparse.ArgumentParser(description="Cree le compte Metabase correcteur en lecture seule.")
    parser.add_argument("--base-url", default=env("METABASE_URL", "http://localhost:3000"))
    parser.add_argument("--admin-email", default=env("METABASE_ADMIN_EMAIL", env("METABASE_USERNAME", "")))
    parser.add_argument("--admin-password-env", default="METABASE_ADMIN_PASSWORD")
    parser.add_argument("--email", default=env("METABASE_CORRECTEUR_EMAIL", ""))
    parser.add_argument("--password-env", default="METABASE_CORRECTEUR_PASSWORD")
    parser.add_argument("--first-name", default="Correcteur")
    parser.add_argument("--last-name", default="DataPulse")
    args = parser.parse_args()

    admin_password = os.environ.get(args.admin_password_env) or env("METABASE_ADMIN_PASSWORD", "")
    correcteur_password = os.environ.get(args.password_env) or env("METABASE_CORRECTEUR_PASSWORD", "")
    if not args.admin_email or not admin_password:
        raise SystemExit("METABASE_ADMIN_EMAIL et METABASE_ADMIN_PASSWORD sont requis.")
    if not args.email:
        raise SystemExit("METABASE_CORRECTEUR_EMAIL est requis, sans valeur par defaut.")
    if not correcteur_password or correcteur_password.strip().lower() in {"change_me", "changeme", "password"}:
        raise SystemExit(f"{args.password_env} est requis, sans valeur par defaut.")

    base_url = args.base_url.rstrip("/")
    setup_if_needed(args.admin_email, admin_password, base_url)
    admin_token = login(args.admin_email, admin_password, base_url)
    all_users_permissions_read_only(admin_token, base_url)
    user = ensure_user(admin_token, args.email, correcteur_password, args.first_name, args.last_name, base_url)
    if not user.get("id"):
        raise RuntimeError("Creation du compte correcteur impossible.")
    verify_correcteur(args.email, correcteur_password, base_url, admin_token)
    print(f"CORRECTEUR_EMAIL_OK={args.email}")
    print("CORRECTEUR_PROVISIONED=OK")


if __name__ == "__main__":
    main()
