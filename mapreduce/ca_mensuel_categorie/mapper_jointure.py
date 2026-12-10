#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""MapReduce, job 1/2 - mapper : prépare la jointure articles <-> commandes (Hadoop Streaming).

Indicateur 6 de la fiche : chiffre d'affaires mensuel par catégorie.
Entrées : les CSV bronze des commandes (8 colonnes) et des articles (7 colonnes), réels et
synthétiques. Le type de ligne est reconnu au nombre de colonnes.
Cache distribué (option -files) : produits et traduction des catégories, assez petits pour
être chargés en mémoire par chaque mapper (jointure côté map).

Sortie (clé = order_id, triée par Hadoop avant le reducer) :
    order_id <TAB> O <TAB> annee_mois <TAB> statut          (une commande)
    order_id <TAB> I <TAB> categorie  <TAB> montant_centimes (un article : prix + port)

Compatible Python 2.7 (seul Python du conteneur Hadoop) et Python 3 (tests).
"""
from __future__ import print_function

import csv
import sys
from decimal import Decimal, InvalidOperation

PRODUCTS_FILE = "olist_products_dataset.csv"
TRANSLATION_FILE = "product_category_name_translation.csv"
BOM = u"﻿" if sys.version_info[0] >= 3 else "\xef\xbb\xbf"
UNKNOWN = "unknown"


def parse(line):
    """Une ligne CSV -> liste de champs (BOM et fin de ligne Windows retirés)."""
    line = line.rstrip("\r\n")
    if line.startswith(BOM):
        line = line[len(BOM):]
    return next(csv.reader([line]), [])


def norm(value):
    return value.strip().lower()


def load_categories(product_lines, translation_lines):
    """product_id -> catégorie anglaise, sinon portugaise, sinon « unknown » (comme en silver)."""
    english = {}
    for fields in map(parse, translation_lines):
        if len(fields) >= 2 and norm(fields[0]) != "product_category_name":
            english[norm(fields[0])] = norm(fields[1])
    categories = {}
    for fields in map(parse, product_lines):
        if len(fields) >= 2 and norm(fields[0]) != "product_id":
            portuguese = norm(fields[1])
            categories[norm(fields[0])] = english.get(portuguese) or portuguese or UNKNOWN
    return categories


def cents(text):
    return int((Decimal(text.strip()) * 100).to_integral_value())


def count(name):
    """Compteur Hadoop, visible dans le journal du job."""
    sys.stderr.write("reporter:counter:DataPulse,%s,1\n" % name)


def map_lines(lines, categories):
    for line in lines:
        fields = parse(line)
        if not fields or norm(fields[0]) == "order_id":
            continue  # en-tête (un par fichier part-*)
        if len(fields) == 8:
            yield "%s\tO\t%s\t%s" % (norm(fields[0]), fields[3].strip()[:7], norm(fields[2]))
        elif len(fields) == 7:
            try:
                amount = cents(fields[5]) + cents(fields[6])
            except (InvalidOperation, ValueError):
                count("articles_montant_invalide")
                continue
            yield "%s\tI\t%s\t%d" % (norm(fields[0]), categories.get(norm(fields[2]), UNKNOWN), amount)
        else:
            count("lignes_ignorees")


def main():
    with open(PRODUCTS_FILE) as products, open(TRANSLATION_FILE) as translation:
        categories = load_categories(products, translation)
    for record in map_lines(sys.stdin, categories):
        print(record)


if __name__ == "__main__":
    main()
