"""Compte les lignes de code utiles d'un ou plusieurs fichiers Python : ni lignes vides,
ni commentaires, ni docstrings. Usage : python count_loc.py fichier.py [...]"""

import io
import sys
import tokenize

IGNORED = {tokenize.COMMENT, tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT,
           tokenize.ENCODING, tokenize.ENDMARKER}


def code_lines(source):
    lines, previous = set(), tokenize.NEWLINE
    for token in tokenize.tokenize(io.BytesIO(source.encode("utf-8")).readline):
        is_docstring = token.type == tokenize.STRING and previous in (tokenize.NEWLINE, tokenize.INDENT,
                                                                     tokenize.DEDENT, tokenize.ENCODING)
        if token.type not in IGNORED and not is_docstring:
            lines.update(range(token.start[0], token.end[0] + 1))
        if token.type not in (tokenize.NL, tokenize.COMMENT):
            previous = token.type
    return len(lines)


def main():
    total = 0
    for path in sys.argv[1:]:
        with open(path, encoding="utf-8") as handle:
            n = code_lines(handle.read())
        total += n
        print("%5d  %s" % (n, path))
    print("%5d  total" % total)


if __name__ == "__main__":
    main()
