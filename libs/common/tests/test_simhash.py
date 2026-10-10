import random
import subprocess
import sys

from newsagent.common.simhash import bands, hamming, normalize_tokens, simhash64

# Realistic near-duplicate headline pairs (same story, 1-2 words differ).
# Reused by the golden/dedup tests in Task 14.
NEAR_DUP_PAIRS: list[tuple[str, str]] = [
    # syndication reformatting (case, punctuation, stopword): distance 0
    (
        "Fed Holds Interest Rates Steady, Signals No Cuts Before September Meeting",
        "Fed holds interest rates steady: signals no cuts before the September meeting!",
    ),
    (
        "Il governo approva la manovra: tagli alle tasse per le famiglie e più fondi per la sanità pubblica",
        "Governo approva manovra, tagli alle tasse per famiglie e più fondi per la sanità pubblica.",
    ),
    # one content word changed (mesi -> trimestri): distance 3
    (
        "La Banca Centrale Europea lascia invariati i tassi di interesse, Lagarde: inflazione ancora sopra l'obiettivo nei prossimi mesi",
        "La Banca Centrale Europea lascia invariati i tassi di interesse, Lagarde: inflazione ancora sopra l'obiettivo nei prossimi trimestri",
    ),
]

# Genuinely different stories.
DIFFERENT_PAIRS: list[tuple[str, str]] = [
    (
        "Federal Reserve holds interest rates steady as inflation remains stubborn",
        "Apple unveils new iPhone with improved camera and longer battery life",
    ),
    (
        "Oil prices climb as OPEC+ agrees to extend output cuts",
        "Tesla shares jump after record quarterly deliveries",
    ),
    (
        "La Banca Centrale Europea lascia invariati i tassi di interesse",
        "Il governo approva la nuova legge di bilancio con misure per le famiglie",
    ),
    (
        "Nvidia reports record quarterly revenue driven by AI chip demand",
        "Wildfire forces thousands to evacuate in northern California",
    ),
]


def test_identical_titles_zero_distance():
    t = "Federal Reserve holds interest rates steady amid inflation concerns"
    assert hamming(simhash64(t), simhash64(t)) == 0


def test_near_duplicate_within_3():
    assert len(NEAR_DUP_PAIRS) >= 2
    for a, b in NEAR_DUP_PAIRS:
        assert hamming(simhash64(a), simhash64(b)) <= 3, (a, b)


def test_different_news_far():
    assert len(DIFFERENT_PAIRS) >= 2
    for a, b in DIFFERENT_PAIRS:
        assert hamming(simhash64(a), simhash64(b)) > 10, (a, b)


def test_empty_or_symbols_returns_none():
    for t in ["", "!!!", "🔥🔥", "the and of"]:
        assert simhash64(t) is None


def test_normalize_tokens():
    assert normalize_tokens("The Café, e il  caffè!") == ["café", "caffè"]


def test_deterministic_across_processes():
    out = subprocess.run(
        [
            sys.executable,
            "-c",
            "from newsagent.common.simhash import simhash64;print(simhash64('x y z w'))",
        ],
        capture_output=True,
        text=True,
        check=True,
        env={"PYTHONHASHSEED": "123"},
    ).stdout.strip()
    assert int(out) == simhash64("x y z w")


def test_bands_reconstruct():
    h = simhash64("Federal Reserve holds interest rates steady amid inflation concerns")
    bs = bands(h)
    assert len(bs) == 4
    assert all(0 <= b < 1 << 16 for b in bs)
    assert sum(b << (16 * i) for i, b in enumerate(bs)) == h
    assert bands(0x0004_0003_0002_0001) == [1, 2, 3, 4]


def test_pigeonhole():
    rng = random.Random(42)
    for _ in range(1000):
        h = rng.getrandbits(64)
        flips = rng.sample(range(64), rng.randint(0, 3))
        h2 = h
        for i in flips:
            h2 ^= 1 << i
        assert hamming(h, h2) <= 3
        assert any(x == y for x, y in zip(bands(h), bands(h2), strict=True))
