#!/usr/bin/env python3
"""
Producteur Kafka - thème T4 (commerce en ligne).

Ce programme invente des événements d'une boutique en ligne
(clics, ajouts au panier, commandes) et les envoie en continu
dans le topic Kafka « commerce_events ».

- Clé du message : session_id. Tous les événements d'une même session
  vont dans la même partition, donc restent dans l'ordre.
- Format : JSON, avec toujours les mêmes champs (None si non utilisé).
- Colonne « origine » : "synthetique" (données inventées), pour pouvoir
  les distinguer des vraies données Olist ("reel") dans le lakehouse.
- Un événement « purchase » contient la liste des articles achetés
  dans le champ « items » (produit, catégorie, prix, quantité).
- Catégories : même répartition que dans Olist (voir categories_olist.json).
- Reprise : si Kafka est injoignable, le programme réessaie tout seul.

Réglages possibles (variables d'environnement) :
  KAFKA_BOOTSTRAP     adresse de Kafka          (défaut : kafka:9092)
  KAFKA_TOPIC         nom du topic              (défaut : commerce_events)
  EVENTS_PER_SECOND   débit visé                (défaut : 20)
  NB_CUSTOMERS        nombre de clients fictifs (défaut : 50000)
  NB_PRODUCTS         nombre de produits        (défaut : 5000)
  CATEGORIES_FILE     fichier des poids Olist   (défaut : categories_olist.json
                      placé à côté de ce programme)
"""
import json
import logging
import os
import random
import signal
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from kafka.errors import KafkaError, NoBrokersAvailable

# ---------------------------------------------------------------------------
# Réglages
# ---------------------------------------------------------------------------
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "commerce_events")
EVENTS_PER_SECOND = float(os.getenv("EVENTS_PER_SECOND", "20"))
NB_CUSTOMERS = int(os.getenv("NB_CUSTOMERS", "50000"))
NB_PRODUCTS = int(os.getenv("NB_PRODUCTS", "5000"))
CATEGORIES_FILE = os.getenv(
    "CATEGORIES_FILE",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "categories_olist.json"),
)

MIN_SESSIONS = 50     # nombre minimum de visiteurs en même temps
MAX_SESSIONS = 200    # nombre maximum de visiteurs en même temps
LOG_EVERY_SECONDS = 10

# Colonne d'origine : ici, tout ce qui vient de ce programme est inventé.
ORIGINE = "synthetique"

# Comportement d'un visiteur (valeurs proches d'un vrai site : environ
# 4 % des visites finissent par une commande)
P_PANIER = 0.015   # chance d'ajouter un produit au panier à chaque événement
P_DEPART = 0.08    # chance de quitter le site après un simple clic
P_ACHAT = 0.08     # chance d'acheter, quand le panier n'est pas vide
P_ABANDON = 0.22   # chance d'abandonner le panier, quand il n'est pas vide

PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card"]
PAYMENT_WEIGHTS = [0.74, 0.19, 0.05, 0.02]

# Poids des catégories (nombre d'articles vendus dans Olist).
# ATTENTION : ces valeurs sont APPROXIMATIVES. Elles ne servent que si le
# fichier categories_olist.json (calculé sur les vraies données Olist) est
# absent. Dès que le fichier existe, il remplace cette liste.
CATEGORIES_APPROX = {
    "bed_bath_table": 11115, "health_beauty": 9670, "sports_leisure": 8641,
    "furniture_decor": 8334, "computers_accessories": 7827, "housewares": 6964,
    "watches_gifts": 5991, "telephony": 4545, "garden_tools": 4347,
    "auto": 4235, "toys": 4117, "cool_stuff": 3796, "perfumery": 3419,
    "baby": 3065, "electronics": 2767, "stationery": 2517,
    "fashion_bags_accessories": 2031, "pet_shop": 1947,
    "office_furniture": 1691, "consoles_games": 1137,
    "luggage_accessories": 1092, "construction_tools_construction": 929,
    "small_appliances": 824,
}

STOP = False          # passe à True quand on arrête le programme (Ctrl+C)
STATS = {"ok": 0, "erreurs": 0}
CATALOGUE = []        # liste de (product_id, categorie, prix), remplie au démarrage
log = logging.getLogger("producteur")


# ---------------------------------------------------------------------------
# Catalogue de produits
# ---------------------------------------------------------------------------
def charger_poids_categories():
    """Lit les poids des catégories dans le fichier Olist, sinon valeurs approchées."""
    if os.path.exists(CATEGORIES_FILE):
        with open(CATEGORIES_FILE, encoding="utf-8") as f:
            poids = json.load(f)
        log.info("Catégories lues dans %s (%d catégories)", CATEGORIES_FILE, len(poids))
        return poids
    log.warning("Fichier %s absent : poids approximatifs utilisés", CATEGORIES_FILE)
    return CATEGORIES_APPROX


def construire_catalogue(poids):
    """
    Crée NB_PRODUCTS produits. Chaque produit a toujours la même catégorie
    et le même prix (graine fixe, donc le résultat est reproductible).
    Les catégories sont réparties selon les poids.
    """
    rng = random.Random(42)
    categories = rng.choices(list(poids.keys()), weights=list(poids.values()),
                             k=NB_PRODUCTS)
    catalogue = []
    for numero, categorie in enumerate(categories, start=1):
        prix = round(min(random.Random(numero).lognormvariate(4.2, 0.8), 2000.0), 2)
        catalogue.append((f"prod_{numero:05d}", categorie, prix))
    return catalogue


# ---------------------------------------------------------------------------
# Fabrication des événements
# ---------------------------------------------------------------------------
def nouvelle_session():
    """Un nouveau visiteur arrive sur le site."""
    return {
        "session_id": uuid.uuid4().hex,
        "customer_id": f"cust_{random.randint(1, NB_CUSTOMERS):06d}",
        "cart": [],
    }


def prochain_evenement(session):
    """
    Fabrique le prochain événement d'une session.
    Retourne (evenement, session_terminee).
    """
    tirage = random.random()
    evenement = {
        "event_id": str(uuid.uuid4()),
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
        "event_type": None,
        "session_id": session["session_id"],
        "customer_id": session["customer_id"],
        "product_id": None,
        "category": None,
        "price": None,
        "quantity": None,
        "order_id": None,
        "order_value": None,
        "payment_type": None,
        "items": None,
        "currency": "BRL",
        "origine": ORIGINE,
    }

    produit_id, categorie, prix = random.choice(CATALOGUE)

    # 1) Le visiteur a des articles dans son panier : il peut acheter ou abandonner
    if session["cart"]:
        if tirage < P_ACHAT:
            articles = session["cart"]
            evenement.update(
                event_type="purchase",
                quantity=sum(a["quantity"] for a in articles),
                order_id="order_" + uuid.uuid4().hex[:12],
                order_value=round(sum(a["price"] * a["quantity"] for a in articles), 2),
                payment_type=random.choices(PAYMENT_TYPES, weights=PAYMENT_WEIGHTS)[0],
                items=articles,   # produit, catégorie, prix et quantité de chaque article
            )
            return evenement, True  # le visiteur a fini ses achats
        if tirage < P_ACHAT + P_ABANDON:
            # Il abandonne son panier : un dernier clic, puis il part
            evenement.update(event_type="click", product_id=produit_id,
                             category=categorie, price=prix)
            return evenement, True

    # 2) Sinon, il continue à regarder des produits
    evenement.update(product_id=produit_id, category=categorie, price=prix)

    # 3) Ajout au panier
    if random.random() < P_PANIER:
        quantite = random.choices([1, 2, 3], weights=[0.80, 0.15, 0.05])[0]
        session["cart"].append({"product_id": produit_id, "category": categorie,
                                "price": prix, "quantity": quantite})
        evenement.update(event_type="add_to_cart", quantity=quantite)
        return evenement, False

    # 4) Simple clic (le visiteur peut partir sans rien acheter)
    evenement.update(event_type="click")
    return evenement, random.random() < P_DEPART


# ---------------------------------------------------------------------------
# Kafka
# ---------------------------------------------------------------------------
def au_succes(_metadata):
    STATS["ok"] += 1


def en_erreur(exc):
    STATS["erreurs"] += 1
    log.error("Message non envoyé : %s", exc)


def creer_producteur():
    """Se connecte à Kafka. Réessaie toutes les 5 secondes tant que Kafka ne répond pas."""
    while not STOP:
        try:
            return KafkaProducer(
                bootstrap_servers=BOOTSTRAP,
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks=1,
                retries=5,
                linger_ms=20,
                request_timeout_ms=15000,
            )
        except NoBrokersAvailable:
            log.warning("Kafka injoignable (%s). Nouvel essai dans 5 s...", BOOTSTRAP)
            time.sleep(5)
    return None


def arreter(_signum, _frame):
    global STOP
    STOP = True


# ---------------------------------------------------------------------------
# Programme principal
# ---------------------------------------------------------------------------
def main():
    global CATALOGUE
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s")
    signal.signal(signal.SIGINT, arreter)
    signal.signal(signal.SIGTERM, arreter)

    CATALOGUE = construire_catalogue(charger_poids_categories())
    log.info("Démarrage : topic=%s, kafka=%s, débit visé=%.0f événements/s, %d produits",
             TOPIC, BOOTSTRAP, EVENTS_PER_SECOND, len(CATALOGUE))
    producteur = creer_producteur()

    sessions = []
    erreurs_de_suite = 0
    intervalle = 1.0 / EVENTS_PER_SECOND
    prochain_envoi = time.monotonic()
    dernier_log = time.monotonic()
    ok_au_dernier_log = 0

    while not STOP and producteur is not None:
        # Des visiteurs arrivent, d'autres partent
        if len(sessions) < MIN_SESSIONS or (
            len(sessions) < MAX_SESSIONS and random.random() < 0.05
        ):
            sessions.append(nouvelle_session())

        session = random.choice(sessions)
        evenement, terminee = prochain_evenement(session)
        if terminee:
            sessions.remove(session)

        try:
            futur = producteur.send(TOPIC, key=evenement["session_id"], value=evenement)
            futur.add_callback(au_succes)
            futur.add_errback(en_erreur)
            erreurs_de_suite = 0
        except KafkaError as exc:
            erreurs_de_suite += 1
            log.error("Erreur Kafka (%d de suite) : %s", erreurs_de_suite, exc)
            time.sleep(2)
            if erreurs_de_suite >= 5:
                log.warning("Reconnexion à Kafka...")
                try:
                    producteur.close(timeout=5)
                except Exception:  # noqa: BLE001
                    pass
                producteur = creer_producteur()
                erreurs_de_suite = 0
            continue

        # Garder le débit visé
        prochain_envoi += intervalle
        attente = prochain_envoi - time.monotonic()
        if attente > 0:
            time.sleep(attente)
        elif attente < -1:  # trop de retard : on repart de maintenant
            prochain_envoi = time.monotonic()

        # Petit message de suivi toutes les 10 secondes
        maintenant = time.monotonic()
        if maintenant - dernier_log >= LOG_EVERY_SECONDS:
            debit = (STATS["ok"] - ok_au_dernier_log) / (maintenant - dernier_log)
            log.info("Envoyés : %d | erreurs : %d | débit : %.1f événements/s",
                     STATS["ok"], STATS["erreurs"], debit)
            dernier_log = maintenant
            ok_au_dernier_log = STATS["ok"]

    log.info("Arrêt en cours...")
    if producteur is not None:
        producteur.flush(timeout=10)
        producteur.close(timeout=10)
    log.info("Terminé. Total envoyé : %d", STATS["ok"])


if __name__ == "__main__":
    main()
