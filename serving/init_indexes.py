"""Initialise la collection MongoDB datapulse.indicateurs et ses index.

Idempotent : peut etre relance sans risque.
Usage : python serving/init_indexes.py (depuis le conteneur spark-master)
"""
from __future__ import annotations

import os
import sys

from pymongo import ASCENDING, DESCENDING, MongoClient


def main() -> int:
    uri = os.getenv("MONGO_URI", "")
    db_name = os.getenv("MONGO_DB", "datapulse")
    collection_name = os.getenv("MONGO_COLLECTION", "indicateurs")

    if not uri:
        print("ERREUR : MONGO_URI absent de l'environnement.", file=sys.stderr)
        return 1

    client = MongoClient(uri, serverSelectionTimeoutMS=5000)
    db = client[db_name]
    coll = db[collection_name]

    # Index principaux
    coll.create_index([("indicateur_id", ASCENDING)], name="idx_indicateur")
    coll.create_index(
        [("indicateur_id", ASCENDING), ("categorie", ASCENDING)],
        name="idx_indicateur_categorie",
    )
    coll.create_index([("updated_at", DESCENDING)], name="idx_updated")

    print(f"OK : collection '{db_name}.{collection_name}' initialisee.")
    print(f"     Index : {sorted(coll.index_information().keys())}")
    print(f"     Documents existants : {coll.count_documents({})}")
    return 0


if __name__ == "__main__":
    sys.exit(main())