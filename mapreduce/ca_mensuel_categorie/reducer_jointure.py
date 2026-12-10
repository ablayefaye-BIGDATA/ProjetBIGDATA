#!/usr/bin/env python
# -*- coding: utf-8 -*-
"""MapReduce, job 1/2 - reducer : jointure articles <-> commandes (jointure côté reduce).

Hadoop livre les lignes triées par order_id : toutes les lignes d'une commande se suivent.
Pour chaque commande vendue (ni annulée ni indisponible), le reducer additionne ses articles
par catégorie et émet :
    annee_mois|categorie <TAB> montant_centimes,nb_articles,1
(le « 1 » compte la commande : le job 2 obtient ainsi le nombre de commandes par simple somme,
ce qui permet d'utiliser un combiner).

Compatible Python 2.7 et Python 3.
"""
from __future__ import print_function

import sys

NOT_SOLD = ("canceled", "unavailable")


def count(name):
    sys.stderr.write("reporter:counter:DataPulse,%s,1\n" % name)


def flush(order, items):
    if order is None:
        if items:
            count("articles_sans_commande")
        return []
    month, status = order
    if not items or not month or status in NOT_SOLD:
        return []
    totals = {}
    for category, amount in items:
        total = totals.setdefault(category, [0, 0])
        total[0] += amount
        total[1] += 1
    return ["%s|%s\t%d,%d,1" % (month, category, total[0], total[1])
            for category, total in sorted(totals.items())]


def reduce_lines(lines):
    current, order, items = None, None, []
    for line in lines:
        key, tag, first, second = line.rstrip("\r\n").split("\t")
        if key != current:
            for record in flush(order, items):
                yield record
            current, order, items = key, None, []
        if tag == "O":
            order = (first, second)
        else:
            items.append((first, int(second)))
    for record in flush(order, items):
        yield record


def main():
    for record in reduce_lines(sys.stdin):
        print(record)


if __name__ == "__main__":
    main()
