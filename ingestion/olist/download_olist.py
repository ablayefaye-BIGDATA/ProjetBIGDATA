"""Ingestion batch, étape 1 : téléchargement automatique d'Olist et dépôt brut dans HDFS.

Ce script :
  1. télécharge l'archive publique « Brazilian E-Commerce Public Dataset by Olist » (Kaggle,
     licence CC BY-NC-SA 4.0) ;
  2. extrait les 9 fichiers CSV dans un dossier local de transit et calcule un manifeste
     (taille et empreinte SHA-256 de chaque fichier) ;
  3. dépose les fichiers tels quels, sans transformation, dans HDFS sous
     /datalake/bronze/olist/date=AAAA-MM-JJ/ via l'API REST WebHDFS.

Idempotence : le manifeste est écrit en dernier dans HDFS et sert de marqueur de fin.
Si le manifeste déjà présent pour la date est identique, rien n'est refait. Sinon le dossier
de la date est supprimé puis entièrement réécrit : une relance ne duplique jamais de fichier.

Le script n'utilise que la bibliothèque standard de Python, pour tourner tel quel dans le
conteneur Airflow. Il doit s'exécuter dans le réseau Docker (namenode et datanode doivent être
résolubles), par exemple :

    docker exec airflow-scheduler python /opt/airflow/ingestion/olist/download_olist.py --date 2026-12-07

Variables d'environnement facultatives : KAGGLE_USERNAME et KAGGLE_KEY (authentification
Kaggle si le téléchargement anonyme est refusé), WEBHDFS_URL, HDFS_USER.
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import hashlib
import json
import os
import shutil
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

OLIST_URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
SOURCE = "olist"
MANIFEST_NAME = "_MANIFEST.json"

# Les 9 fichiers attendus dans l'archive Olist.
EXPECTED_FILES = (
    "olist_customers_dataset.csv",
    "olist_geolocation_dataset.csv",
    "olist_order_items_dataset.csv",
    "olist_order_payments_dataset.csv",
    "olist_order_reviews_dataset.csv",
    "olist_orders_dataset.csv",
    "olist_products_dataset.csv",
    "olist_sellers_dataset.csv",
    "product_category_name_translation.csv",
)


def log(message: str) -> None:
    print(f"[{dt.datetime.now():%Y-%m-%d %H:%M:%S}] {message}", flush=True)


def parse_date(value: str) -> str:
    """Valide une date AAAA-MM-JJ (date d'exécution Airflow {{ ds }})."""
    try:
        return dt.date.fromisoformat(value).isoformat()
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"date invalide : {value!r} (format AAAA-MM-JJ)") from exc


def bronze_dir(ingest_date: str, base: str = "/datalake/bronze") -> str:
    return f"{base.rstrip('/')}/{SOURCE}/date={ingest_date}"


# --------------------------------------------------------------------------- téléchargement

def download(url: str, dest: Path, retries: int = 3, timeout: int = 120) -> Path:
    """Télécharge `url` dans `dest` (écriture dans un .part puis renommage atomique)."""
    dest.parent.mkdir(parents=True, exist_ok=True)
    headers = {"User-Agent": "datapulse-ingestion/1.0"}
    user, key = os.environ.get("KAGGLE_USERNAME"), os.environ.get("KAGGLE_KEY")
    if user and key:
        token = base64.b64encode(f"{user}:{key}".encode()).decode()
        headers["Authorization"] = f"Basic {token}"

    part = dest.with_suffix(dest.suffix + ".part")
    for attempt in range(1, retries + 1):
        try:
            request = urllib.request.Request(url, headers=headers)
            with urllib.request.urlopen(request, timeout=timeout) as response, open(part, "wb") as out:
                shutil.copyfileobj(response, out, length=1024 * 1024)
            part.replace(dest)
            log(f"Téléchargé {dest.name} ({dest.stat().st_size / 1e6:.1f} Mo)")
            return dest
        except (urllib.error.URLError, TimeoutError, ConnectionError) as exc:
            log(f"Échec du téléchargement (tentative {attempt}/{retries}) : {exc}")
            if attempt == retries:
                raise
            time.sleep(5 * attempt)
    raise RuntimeError("inaccessible")  # pour les vérificateurs de type


def extract_csvs(zip_path: Path, out_dir: Path) -> list[Path]:
    """Extrait les CSV attendus ; échoue si l'un d'eux manque dans l'archive."""
    out_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(zip_path) as archive:
        members = {Path(name).name: name for name in archive.namelist() if name.endswith(".csv")}
        missing = [name for name in EXPECTED_FILES if name not in members]
        if missing:
            raise ValueError(f"fichiers absents de l'archive Olist : {missing}")
        paths = []
        for name in EXPECTED_FILES:
            target = out_dir / name
            with archive.open(members[name]) as src, open(target, "wb") as dst:
                shutil.copyfileobj(src, dst, length=1024 * 1024)
            paths.append(target)
    return paths


def sha256_of(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def build_manifest(files: list[Path], ingest_date: str, source_url: str = OLIST_URL) -> dict:
    """Manifeste stable : ne dépend que du contenu des fichiers et de la date."""
    return {
        "source": SOURCE,
        "source_url": source_url,
        "license": "CC BY-NC-SA 4.0",
        "ingest_date": ingest_date,
        "files": {
            path.name: {"size": path.stat().st_size, "sha256": sha256_of(path)}
            for path in sorted(files, key=lambda p: p.name)
        },
    }


def needs_upload(local_manifest: dict, remote_manifest: dict | None) -> bool:
    """Vrai si la date n'est pas encore ingérée ou si les fichiers ont changé."""
    if remote_manifest is None:
        return True
    return remote_manifest.get("files") != local_manifest.get("files")


# --------------------------------------------------------------------------- WebHDFS

class WebHdfs:
    """Client WebHDFS minimal (bibliothèque standard uniquement)."""

    def __init__(self, base_url: str, user: str = "root", timeout: int = 300):
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.timeout = timeout

    def _url(self, path: str, op: str, **params: str) -> str:
        query = urllib.parse.urlencode({"op": op, "user.name": self.user, **params})
        return f"{self.base_url}/webhdfs/v1{urllib.parse.quote(path)}?{query}"

    def _call(self, method: str, url: str, data=None, headers: dict | None = None) -> bytes:
        request = urllib.request.Request(url, data=data, method=method, headers=headers or {})
        with urllib.request.urlopen(request, timeout=self.timeout) as response:
            return response.read()

    def mkdirs(self, path: str) -> None:
        self._call("PUT", self._url(path, "MKDIRS"))

    def delete(self, path: str) -> None:
        self._call("DELETE", self._url(path, "DELETE", recursive="true"))

    def read(self, path: str) -> bytes | None:
        try:
            return self._call("GET", self._url(path, "OPEN"))
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise

    def put(self, local: Path | None, remote: str, content: bytes | None = None) -> None:
        """Écrit un fichier (écrasement autorisé). Étape 1 : le NameNode indique le DataNode
        cible (noredirect=true) ; étape 2 : envoi des octets au DataNode."""
        location_json = self._call("PUT", self._url(remote, "CREATE", overwrite="true", noredirect="true"))
        location = json.loads(location_json)["Location"]
        headers = {"Content-Type": "application/octet-stream"}
        if content is not None:
            self._call("PUT", location, data=content, headers=headers)
            return
        assert local is not None
        headers["Content-Length"] = str(local.stat().st_size)
        with open(local, "rb") as handle:
            self._call("PUT", location, data=handle, headers=headers)


def upload_to_bronze(client: WebHdfs, files: list[Path], manifest: dict, target_dir: str) -> bool:
    """Dépose les fichiers dans HDFS. Retourne False si la date était déjà ingérée à l'identique."""
    manifest_path = f"{target_dir}/{MANIFEST_NAME}"
    raw = client.read(manifest_path)
    remote = json.loads(raw) if raw else None
    if not needs_upload(manifest, remote):
        log(f"{target_dir} déjà ingéré avec les mêmes fichiers : rien à faire")
        return False

    # Dossier absent, incomplet (pas de manifeste) ou différent : on repart de zéro.
    client.delete(target_dir)
    client.mkdirs(target_dir)
    for path in files:
        log(f"Dépôt HDFS {target_dir}/{path.name}")
        client.put(path, f"{target_dir}/{path.name}")
    # Le manifeste en dernier : il marque un dépôt complet.
    client.put(None, manifest_path, content=json.dumps(manifest, indent=2).encode())
    log(f"Dépôt terminé : {len(files)} fichiers dans {target_dir}")
    return True


# --------------------------------------------------------------------------- point d'entrée

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Ingestion brute d'Olist vers HDFS (zone bronze)")
    parser.add_argument("--date", type=parse_date, default=dt.date.today().isoformat(),
                        help="date d'ingestion AAAA-MM-JJ (Airflow : {{ ds }})")
    parser.add_argument("--staging", type=Path, default=Path(os.environ.get("STAGING_DIR", "/tmp/datapulse")),
                        help="dossier local de transit")
    parser.add_argument("--webhdfs", default=os.environ.get("WEBHDFS_URL", "http://namenode:9870"))
    parser.add_argument("--hdfs-user", default=os.environ.get("HDFS_USER", "root"))
    parser.add_argument("--url", default=OLIST_URL)
    parser.add_argument("--staging-only", action="store_true",
                        help="télécharge et extrait sans écrire dans HDFS (développement)")
    args = parser.parse_args(argv)

    work = args.staging / SOURCE / f"date={args.date}"
    archive = args.staging / SOURCE / "brazilian-ecommerce.zip"
    if not archive.exists():
        download(args.url, archive)
    files = extract_csvs(archive, work)
    manifest = build_manifest(files, args.date, args.url)
    (work / MANIFEST_NAME).write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    log(f"{len(files)} fichiers prêts dans {work}")

    if args.staging_only:
        return 0
    upload_to_bronze(WebHdfs(args.webhdfs, args.hdfs_user), files, manifest, bronze_dir(args.date))
    return 0


if __name__ == "__main__":
    sys.exit(main())
