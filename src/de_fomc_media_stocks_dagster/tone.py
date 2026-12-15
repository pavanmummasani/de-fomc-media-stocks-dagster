"""Label the tone of FOMC sentences with word rules, and measure how well it works.

Hawkish means worried about inflation and leaning towards higher rates; dovish
means worried about growth or jobs and leaning towards lower rates.

``uv run poe compare-tone`` compares the rules with sentences that researchers
labelled by hand (Shah et al. 2023, "Trillion Dollar Words", CC BY-NC 4.0). The
data is downloaded for each run and never stored in this repo. The rules were
written with the help of its training sentences only. Do not change them to fit
the test sentences: the result would no longer say how good they are.
"""

import csv
import io
import logging
import re
from collections import Counter
from typing import Literal, NamedTuple, get_args

from .errors import SourceError
from .logging_setup import configure_logging
from .sources.http import get_page

logger = logging.getLogger(__name__)

Label = Literal["hawkish", "neutral", "dovish"]
# A fixed version, so the result can be repeated.
TEST_SENTENCES_URL = (
    "https://huggingface.co/datasets/gtfintechlab/fomc_communication/resolve/"
    "6b0283f55f0005a6d38d49f271d795c21fccc1a3/test.csv"
)
LABEL_CODES: dict[str, Label] = {"0": "dovish", "1": "hawkish", "2": "neutral"}
# Scores closer to zero than this are neutral.
NEUTRAL_BELOW = 0.2


def _near(topic: str, direction: str) -> str:
    gap = r"\b(?:\W+\w+){0,6}?\W+\b"
    return rf"(?:(?:{topic}){gap}(?:{direction})|(?:{direction}){gap}(?:{topic}))"


# A topic moving up or down, at most six words apart in either order.
UP_IS_HAWKISH = r"inflation|prices?|wages?|growth|activity|gdp|employment|payrolls?|job gains|labor market|demand|spending"
UP_IS_DOVISH = r"unemployment|slack"
UP = r"rise|rises|risen|rising|rose|increase\w*|increasing\w*|higher|elevated|high|strong\w*|robust|solid|tight\w*|upside|accelerat\w+|picked up|moved up|edged up|rebound\w*|rapid\w*|expand\w+"
DOWN = r"fall|falls|fallen|falling|fell|declin\w+|decrease\w*|decreasing\w*|lower|low|weak\w*|slow\w*|soft\w*|subdued|muted|downside|moderat\w+|eased|contract\w+|below|down"

HAWKISH = (
    _near(UP_IS_HAWKISH, UP),
    _near(UP_IS_DOVISH, DOWN),
    r"(policy|further|additional) (firming|tightening)",
    r"restrictive",
    r"price stability",
    r"(remove|removing|removal of|reduce|reducing) (\w+ )?accommodation",
    r"reducing (its|the) (holdings|balance sheet)",
)
DOVISH = (
    _near(UP_IS_HAWKISH, DOWN),
    _near(UP_IS_DOVISH, UP),
    r"accommodative",
    r"(policy|monetary) (easing|accommodation|stimulus)",
    r"(asset|securities) purchases",
    r"support the (economy|recovery|flow of credit)",
    r"maximum employment",
)


class Tone(NamedTuple):
    """A score from -1 (dovish) to 1 (hawkish) and its label."""

    score: float
    label: Label


def _matches(patterns: tuple[str, ...], text: str) -> int:
    return sum(len(re.findall(rf"\b{p}\b", text, re.IGNORECASE)) for p in patterns)


def score_tone(text: str) -> Tone:
    """Score ``text`` by its share of hawkish and dovish phrases."""
    hawkish, dovish = _matches(HAWKISH, text), _matches(DOVISH, text)
    score = (hawkish - dovish) / ((hawkish + dovish) or 1)
    if abs(score) < NEUTRAL_BELOW:
        return Tone(score, "neutral")
    return Tone(score, "hawkish" if score > 0 else "dovish")


def read_sentences(text: str) -> list[tuple[str, Label]]:
    """Read (sentence, label) pairs from the researchers' CSV."""
    try:
        return [
            (row["sentence"], LABEL_CODES[row["label"]])
            for row in csv.DictReader(io.StringIO(text, newline=""))
        ]
    except KeyError as exc:
        msg = f"Labelled sentences: unexpected column or label {exc}"
        raise SourceError(msg) from exc


def macro_f1(pairs: list[tuple[Label, Label]]) -> float:
    """Average F1 of the three labels, from (expected, given) pairs.

    Half the sentences are neutral, so plain accuracy rewards always answering
    neutral. Here each label counts the same.
    """
    total = 0.0
    for label in get_args(Label):
        correct = sum(expected == given == label for expected, given in pairs)
        seen = sum((expected == label) + (given == label) for expected, given in pairs)
        total += 2 * correct / (seen or 1)
    return total / len(get_args(Label))


def main() -> None:
    """Compare the rules with the labelled test sentences and log the result."""
    configure_logging("INFO")
    sentences = read_sentences(get_page(TEST_SENTENCES_URL, what="Labelled sentences"))
    pairs = [(label, score_tone(sentence).label) for sentence, label in sentences]
    for label in get_args(Label):
        given = Counter(given for expected, given in pairs if expected == label)
        logger.info("%s: %d sentences, rules say %s", label, given.total(), dict(given))
    correct = sum(expected == given for expected, given in pairs)
    logger.info(
        "Rules: %d of %d right, macro F1 %.2f", correct, len(pairs), macro_f1(pairs)
    )
    neutral: list[tuple[Label, Label]] = [(label, "neutral") for _, label in sentences]
    logger.info("Always neutral: macro F1 %.2f", macro_f1(neutral))


if __name__ == "__main__":
    main()
