#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""MapReduce, job 2/2 - combiner et reducer : somme par (mois, catégorie).

Entrée et sortie intermédiaire : annee_mois|categorie <TAB> centimes,articles,commandes.
Les trois valeurs sont des sommes : la même fonction sert de combiner (pré-agrégation locale
après chaque map, moins de données échangées) et de reducer.
Avec --final, la sortie devient lisible :
    annee_mois <TAB> categorie <TAB> ca <TAB> nb_commandes <TAB> nb_articles

Compatible Python 2.7 et Python 3.
"""
from __future__ import print_function

import sys


def output(key, totals, final):
    amount, articles, orders = totals
    if not final:
        return "%s\t%d,%d,%d" % (key, amount, articles, orders)
    month, category = key.split("|", 1)
    return "%s\t%s\t%d.%02d\t%d\t%d" % (month, category, amount // 100, amount % 100, orders, articles)


def reduce_lines(lines, final=False):
    current, totals = None, [0, 0, 0]
    for line in lines:
        key, value = line.rstrip("\r\n").split("\t")
        if key != current:
            if current is not None:
                yield output(current, totals, final)
            current, totals = key, [0, 0, 0]
        totals = [total + int(part) for total, part in zip(totals, value.split(","))]
    if current is not None:
        yield output(current, totals, final)


def main():
    for record in reduce_lines(sys.stdin, final="--final" in sys.argv[1:]):
        print(record)


if __name__ == "__main__":
    main()
