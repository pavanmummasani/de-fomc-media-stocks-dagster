"""FOMC statements and minutes from federalreserve.gov (public domain).

The calendar page links the documents of the last five years or so; older years
have a page each. Every run reads those pages and downloads only documents it
has not loaded yet. Published documents rarely change.
"""

import re
from collections.abc import Iterator
from datetime import date, datetime
from typing import Any, NamedTuple

import dlt
from bs4 import BeautifulSoup, Tag
from dlt.extract import DltSource

from ..config import Settings
from ..errors import SourceError
from . import SCHEMA_CONTRACT
from .http import get_page

FED_URL = "https://www.federalreserve.gov"
CALENDAR_URL = f"{FED_URL}/monetarypolicy/fomccalendars.htm"
HISTORY_URL = f"{FED_URL}/monetarypolicy/fomchistorical{{year}}.htm"

STATEMENT_LINK = re.compile(r"/newsevents/pressreleases/monetary(\d{8})a\.htm$")
# Other press releases use the same address pattern, for example the yearly
# "Statement on Longer-Run Goals". Only the link text tells them apart.
STATEMENT_LINK_TEXTS = {"HTML", "Statement"}
MINUTES_LINK = re.compile(r"/monetarypolicy/fomcminutes(\d{8})\.htm$")
RELEASED = re.compile(r"Released (\w+ \d{1,2}, \d{4})")
# The shortest statement has about 860 characters.
MIN_TEXT_LENGTH = 500
BLOCKS = ["p", "li", "h3", "h4", "h5", "td", "blockquote"]
# Marks the end of a paragraph; never part of the text itself.
BREAK = "\x1e"


class Document(NamedTuple):
    """One statement or minutes document, as linked on the Fed's pages."""

    document_type: str
    meeting_date: date
    release_date: date
    url: str

    @property
    def document_id(self) -> str:
        """Stable key, such as ``statement-2026-12-09``."""
        return f"{self.document_type}-{self.meeting_date}"


def _link_date(link: Tag, pattern: re.Pattern[str]) -> date:
    match = pattern.search(str(link["href"]))
    if match is None:  # pragma: no cover -- links are selected with the pattern
        raise SourceError(str(link["href"]))
    return datetime.strptime(match[1], "%Y%m%d").date()  # noqa: DTZ007 -- a date


def find_documents(page: str) -> list[Document]:
    """Find the statements and minutes linked on a calendar or history page."""
    soup = BeautifulSoup(page, "html.parser")
    documents = []
    for link in soup.find_all("a", href=STATEMENT_LINK):
        if link.get_text(strip=True) in STATEMENT_LINK_TEXTS:
            day = _link_date(link, STATEMENT_LINK)
            documents.append(
                Document("statement", day, day, f"{FED_URL}{link['href']}")
            )
    for link in soup.find_all("a", href=MINUTES_LINK):
        day = _link_date(link, MINUTES_LINK)
        around = link.parent.get_text(" ", strip=True) if link.parent else ""
        released = RELEASED.search(around)
        if released is None:
            msg = f"FOMC minutes {day}: no release date on the page"
            raise SourceError(msg)
        release_date = datetime.strptime(released[1], "%B %d, %Y").date()  # noqa: DTZ007
        documents.append(
            Document("minutes", day, release_date, f"{FED_URL}{link['href']}")
        )
    return documents


def document_text(page: str, what: str) -> str:
    """Return the paragraphs of a document, without the page around them."""
    article = BeautifulSoup(page, "html.parser").find(id="article")
    text = ""
    if article is not None:
        # Title and share links, and links to attachments.
        for extra in article.select(".heading, .panel-attachments"):
            extra.decompose()
        for block in article.find_all(BLOCKS):
            block.insert_before(BREAK)
            block.insert_after(BREAK)
        paragraphs = [" ".join(p.split()) for p in article.get_text().split(BREAK)]
        text = "\n\n".join(p for p in paragraphs if p)
    if len(text) < MIN_TEXT_LENGTH:
        msg = f"{what}: no text found, the page layout may have changed"
        raise SourceError(msg)
    return text


def _read_list(url: str, what: str) -> list[Document]:
    documents = find_documents(get_page(url, what=what))
    if not documents:
        msg = f"{what}: no documents found, the page layout may have changed"
        raise SourceError(msg)
    return documents


def list_documents(start_date: date) -> list[Document]:
    """List all documents of meetings since ``start_date``, oldest first."""
    documents = _read_list(CALENDAR_URL, "FOMC calendar")
    first_year = min(d.meeting_date.year for d in documents)
    for year in range(start_date.year, first_year):
        documents += _read_list(HISTORY_URL.format(year=year), f"FOMC history {year}")
    documents = [d for d in documents if d.meeting_date >= start_date]

    # Every meeting with minutes has a statement. One without means that the
    # statement links changed and find_documents no longer recognizes them.
    dates = {
        kind: {d.meeting_date for d in documents if d.document_type == kind}
        for kind in ("statement", "minutes")
    }
    if missing := dates["minutes"] - dates["statement"]:
        days = ", ".join(str(day) for day in sorted(missing))
        msg = f"FOMC minutes without a statement, the links may have changed: {days}"
        raise SourceError(msg)
    return sorted(documents, key=lambda d: (d.release_date, d.document_id))


def fomc_source(settings: Settings) -> DltSource:
    """Build the FOMC source. It needs no API key."""

    @dlt.resource(
        name="documents",
        write_disposition="merge",
        primary_key="document_id",
        schema_contract=SCHEMA_CONTRACT,
        columns={
            "meeting_date": {"data_type": "date"},
            "release_date": {"data_type": "date"},
        },
    )
    def documents() -> Iterator[dict[str, Any]]:
        """FOMC statements and minutes, one row per document."""
        loaded: list[str] = dlt.current.resource_state().setdefault("loaded", [])
        for document in list_documents(settings.start_date):
            key = document.document_id
            if key in loaded:
                continue
            what = f"FOMC {key}"
            text = document_text(get_page(document.url, what=what), what)
            yield {"document_id": key, **document._asdict(), "text": text}
            loaded.append(key)

    @dlt.source(name="fomc")
    def source() -> Any:
        return documents

    return source()
