import pytest
import responses

from de_fomc_media_stocks_dagster.errors import SourceError
from de_fomc_media_stocks_dagster.tone import (
    TEST_SENTENCES_URL,
    main,
    read_sentences,
    score_tone,
)

HAWKISH_TEXT = "Inflation remains elevated. Job gains have been robust."
DOVISH_TEXT = "Inflation has eased. Job gains have slowed."


@pytest.mark.parametrize(
    ("text", "score", "label"),
    [
        (HAWKISH_TEXT, 1.0, "hawkish"),
        (DOVISH_TEXT, -1.0, "dovish"),
        ("INFLATION HAS EASED but inflation remains elevated.", 0.0, "neutral"),
        ("The unemployment rate has risen.", -1.0, "dovish"),
        ("Declining unemployment left little slack.", 1.0, "hawkish"),
        ("The Committee met on Tuesday.", 0.0, "neutral"),
        # The decision itself is not tone.
        ("The Committee decided to raise the target range.", 0.0, "neutral"),
    ],
)
def test_score_tone(text: str, score: float, label: str) -> None:
    assert score_tone(text) == (score, label)


def test_main_logs_the_result(capsys: pytest.CaptureFixture[str]) -> None:
    body = (
        "\ufeffindex,sentence,year,label,orig_index\n"
        f'1,"{HAWKISH_TEXT}",2022,1,1\n'
        f'2,"{DOVISH_TEXT}",2020,0,2\n'
        '3,"The Committee met,\non Tuesday.",2020,2,3\n'
        '4,"Policy was discussed.",2020,1,4\n'
    )
    with responses.RequestsMock() as mock:
        mock.get(TEST_SENTENCES_URL, body=body.encode())
        main()
    log = capsys.readouterr().err
    assert "Rules: 3 of 4 right, macro F1 0.78" in log
    assert "Always neutral: macro F1 0.13" in log


@pytest.mark.parametrize("row", ["sentence,label\nx,7\n", "text,label\nx,1\n"])
def test_changed_labels_fail(row: str) -> None:
    with pytest.raises(SourceError, match="unexpected column or label"):
        read_sentences(row)
