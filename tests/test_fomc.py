"""Load FOMC texts from mocked Fed pages into a temporary DuckDB."""

from collections.abc import Iterator
from datetime import date
from pathlib import Path

import dagster as dg
import dlt
import duckdb
import pytest
import responses
from dagster_dlt import DagsterDltResource

from de_fomc_media_stocks_dagster.config import Settings, get_settings
from de_fomc_media_stocks_dagster.definitions import text_assets
from de_fomc_media_stocks_dagster.errors import SourceError
from de_fomc_media_stocks_dagster.sources.fomc import (
    CALENDAR_URL,
    FED_URL,
    HISTORY_URL,
    document_text,
    find_documents,
)

pytestmark = pytest.mark.usefixtures("isolated_settings")

STATEMENT = "/newsevents/pressreleases/monetary{}a.htm"
MINUTES = "/monetarypolicy/fomcminutes{}.htm"
SENTENCE = "Inflation remains elevated and the Committee will act. "


@pytest.fixture(autouse=True)
def isolated_dlt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Keep dlt state in the test folder."""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))


@pytest.fixture
def fed() -> Iterator[responses.RequestsMock]:
    """Mock the Fed's site; a request nobody registered fails the test."""
    with responses.RequestsMock() as mock:
        yield mock


def statement_link(day: str, text: str = "HTML") -> str:
    return f'<p><a href="{STATEMENT.format(day)}">{text}</a></p>'


def minutes_link(day: str, released: str) -> str:
    return f'<p><a href="{MINUTES.format(day)}">HTML</a><br> (Released {released})</p>'


def article(body: str = f"<p>{SENTENCE * 12}</p>") -> str:
    return f"""<html><p>Menu</p><div id="article">
        <div class="heading"><p>For release at 2:00 p.m.</p></div>
        <div>{body}<div class="panel-attachments"><p>PDF</p></div></div>
        </div></html>"""


def load(db: Path, settings: Settings | None = None) -> dg.ExecuteInProcessResult:
    return dg.materialize(
        [text_assets(settings or get_settings(), dlt.destinations.duckdb(str(db)))],
        resources={"dlt_resource": DagsterDltResource()},
        raise_on_error=False,
    )


def rows(db: Path) -> list[tuple[object, ...]]:
    with duckdb.connect(str(db), read_only=True) as connection:
        return connection.sql(
            "SELECT document_id, meeting_date, release_date"
            " FROM dev_raw_fomc.documents ORDER BY release_date"
        ).fetchall()


def test_second_run_downloads_only_new_documents(
    fed: responses.RequestsMock, tmp_path: Path
) -> None:
    settings = get_settings().model_copy(update={"start_date": date(2026, 1, 1)})
    db = tmp_path / "test.duckdb"
    fed.get(CALENDAR_URL, body=statement_link("20261028"))
    first = fed.get(FED_URL + STATEMENT.format("20261028"), body=article())
    assert load(db, settings).success
    assert load(db, settings).success  # nothing new is not an error

    links = statement_link("20261028") + minutes_link("20261028", "November 18, 2026")
    fed.replace(responses.GET, CALENDAR_URL, body=links)
    fed.get(FED_URL + MINUTES.format("20261028"), body=article())
    assert load(db, settings).success

    assert first.call_count == 1
    assert rows(db) == [
        ("statement-2026-10-28", date(2026, 10, 28), date(2026, 10, 28)),
        ("minutes-2026-10-28", date(2026, 10, 28), date(2026, 11, 18)),
    ]


def test_older_years_come_from_their_own_page(
    fed: responses.RequestsMock, tmp_path: Path
) -> None:
    settings = get_settings().model_copy(update={"start_date": date(2020, 2, 1)})
    fed.get(CALENDAR_URL, body=statement_link("20210127"))
    old = statement_link("20200129", "Statement") + statement_link(
        "20200303", "Statement"
    )
    fed.get(HISTORY_URL.format(year=2020), body=old)
    # January 2020 is before the start date, so nobody asks for it.
    for day in ("20200303", "20210127"):
        fed.get(FED_URL + STATEMENT.format(day), body=article())
    db = tmp_path / "test.duckdb"
    assert load(db, settings).success
    assert [row[0] for row in rows(db)] == [
        "statement-2020-03-03",
        "statement-2021-01-27",
    ]


def test_empty_history_page_fails(fed: responses.RequestsMock, tmp_path: Path) -> None:
    settings = get_settings().model_copy(update={"start_date": date(2025, 1, 1)})
    fed.get(CALENDAR_URL, body=statement_link("20260128"))
    fed.get(HISTORY_URL.format(year=2025), body="<html></html>")
    result = load(tmp_path / "test.duckdb", settings)
    assert not result.success
    events = "\n".join(str(event) for event in result.all_events)
    assert "FOMC history 2025: no documents found" in events


def test_other_press_releases_are_left_out() -> None:
    page = (
        statement_link("20260128")
        + statement_link("20250822", "Statement on Longer-Run Goals")
        + '<a href="/newsevents/pressreleases/monetary20260128a1.htm">HTML</a>'
    )
    assert [d.document_id for d in find_documents(page)] == ["statement-2026-01-28"]


def test_minutes_without_a_release_date_fail() -> None:
    with pytest.raises(SourceError, match="2026-10-28: no release date"):
        find_documents(f'<p><a href="{MINUTES.format("20261028")}">HTML</a></p>')


def test_text_keeps_paragraphs_once_and_drops_the_page_around_them() -> None:
    body = f"<p>One\n  <b>bold</b> word.</p><ul><li><p>Item</p></li></ul><p>{SENTENCE * 12}</p>"
    text = document_text(article(body), "FOMC x")
    assert text.split("\n\n") == ["One bold word.", "Item", (SENTENCE * 12).strip()]


@pytest.mark.parametrize(
    ("calendar", "document", "message"),
    [
        pytest.param(
            "<html></html>", None, "FOMC calendar: no documents found", id="calendar"
        ),
        pytest.param(
            statement_link("20261209")
            + statement_link("20261028", "HTML version")
            + minutes_link("20261028", "November 18, 2026"),
            None,
            "FOMC minutes without a statement, the links may have changed: 2026-10-28",
            id="statement-link",
        ),
        pytest.param(
            statement_link("20261209"),
            "<html><p>New layout</p></html>",
            "FOMC statement-2026-12-09: no text found",
            id="document",
        ),
    ],
)
def test_changed_page_layout_fails(
    fed: responses.RequestsMock,
    tmp_path: Path,
    calendar: str,
    document: str | None,
    message: str,
) -> None:
    settings = get_settings().model_copy(update={"start_date": date(2026, 1, 1)})
    fed.get(CALENDAR_URL, body=calendar)
    if document:
        fed.get(FED_URL + STATEMENT.format("20261209"), body=document)
    result = load(tmp_path / "test.duckdb", settings)
    assert not result.success
    assert message in "\n".join(str(event) for event in result.all_events)
