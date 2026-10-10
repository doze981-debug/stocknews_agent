"""64-bit SimHash over 3-token shingles of a title, plus LSH band extraction."""

import re
import unicodedata
from hashlib import blake2b

# ~80 common English + Italian stopwords.
STOPWORDS = frozenset(
    [
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "has",
        "have",
        "in",
        "is",
        "it",
        "its",
        "of",
        "on",
        "or",
        "that",
        "the",
        "this",
        "to",
        "was",
        "were",
        "will",
        "with",
        "al",
        "alla",
        "alle",
        "allo",
        "ai",
        "agli",
        "che",
        "chi",
        "ci",
        "come",
        "con",
        "cui",
        "da",
        "dal",
        "dalla",
        "dei",
        "del",
        "della",
        "delle",
        "di",
        "e",
        "ed",
        "gli",
        "ha",
        "hanno",
        "i",
        "il",
        "in",
        "la",
        "le",
        "lo",
        "ma",
        "nel",
        "nella",
        "nei",
        "non",
        "o",
        "per",
        "se",
        "si",
        "su",
        "sul",
        "sulla",
        "un",
        "una",
        "uno",
    ]
)

_NON_WORD = re.compile(r"[\W_]+")


def normalize_tokens(title: str) -> list[str]:
    text = unicodedata.normalize("NFKC", title).lower()
    return [t for t in _NON_WORD.sub(" ", text).split() if t not in STOPWORDS]


def simhash64(title: str) -> int | None:
    toks = normalize_tokens(title)
    if not toks:
        return None
    shingles = [" ".join(toks[i : i + 3]) for i in range(len(toks) - 2)] or toks
    v = [0] * 64
    for s in shingles:
        x = int.from_bytes(blake2b(s.encode(), digest_size=8).digest(), "big")
        for i in range(64):
            v[i] += 1 if (x >> i) & 1 else -1
    return sum(1 << i for i in range(64) if v[i] > 0)


def hamming(a: int, b: int) -> int:
    return (a ^ b).bit_count()


def bands(h: int) -> list[int]:
    """Four 16-bit bands, least significant first."""
    return [(h >> (16 * i)) & 0xFFFF for i in range(4)]
