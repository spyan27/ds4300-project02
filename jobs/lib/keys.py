"""Join-key normalization shared by every pipeline job.

One rule for every key: fold diacritics -> collapse whitespace -> trim -> drop a
trailing ':' -> lower case. `normalize_key` is the Spark expression; `normalize_key_py`
is its Python twin for driver-side checks. No Python UDFs, so executors never
need to import this module.
"""
import unicodedata

from pyspark.sql import Column
from pyspark.sql import functions as F


def _fold_table():
    """from/to strings for F.translate: every Latin letter with diacritics -> its
    ASCII base letter (é -> e, Ñ -> N), plus a few letters that do not decompose
    and typographic look-alikes. Built once from unicodedata."""
    src, dst = [], []
    for cp in list(range(0x00C0, 0x0250)) + list(range(0x1E00, 0x1F00)):
        ch = chr(cp)
        base = "".join(c for c in unicodedata.normalize("NFKD", ch) if not unicodedata.combining(c))
        if len(base) == 1 and base.isascii() and base.isalpha() and base != ch:
            src.append(ch)
            dst.append(base)
    extra = {"Ø": "O", "ø": "o", "Ł": "L", "ł": "l", "Đ": "D", "đ": "d", "Ħ": "H", "ħ": "h",
             " ": " ", "’": "'", "‘": "'", "–": "-", "—": "-"}
    for k, v in extra.items():
        if k not in src:
            src.append(k)
            dst.append(v)
    return "".join(src), "".join(dst)


FOLD_FROM, FOLD_TO = _fold_table()


def normalize_key(col) -> Column:
    """'Back Bay ' -> 'back bay', 'Total Housing Units:' -> 'total housing units'."""
    c = F.translate(col if isinstance(col, Column) else F.col(col), FOLD_FROM, FOLD_TO)
    c = F.trim(F.regexp_replace(c, r"\s+", " "))
    c = F.trim(F.regexp_replace(c, r":$", ""))
    return F.lower(c)


def normalize_key_py(value):
    """Python twin of normalize_key, for driver-side checks only."""
    if value is None:
        return None
    v = str(value).translate(str.maketrans(FOLD_FROM, FOLD_TO))
    v = " ".join(v.split()).strip()
    if v.endswith(":"):
        v = v[:-1].strip()
    return v.lower()
