"""HTTP helpers shared by the sources."""

from collections.abc import Callable
from typing import Any

from dlt.sources.helpers import requests

from ..errors import RateLimitError, SourceError

TOO_MANY_REQUESTS = 429
# dlt also retries 429 by default. Tiingo's limit resets hourly, so quick
# retries only send more requests.
_client = requests.Client(status_codes=range(500, 600))


def _get[T](
    url: str,
    read: Callable[[requests.Response], T],
    *,
    what: str,
    secret: str | None = None,
    params: dict[str, str] | None = None,
    headers: dict[str, str] | None = None,
) -> T:
    """GET ``url`` and return what ``read`` takes from the response.

    The client retries timeouts and 5xx with backoff, but not 429. The requests
    exception text holds the full URL, and FRED takes its key as a query
    parameter, so errors are raised again without the URL or the key.
    """
    try:
        return read(_client.get(url, params=params, headers=headers))
    except requests.RequestException as exc:
        reason = type(exc).__name__
        error = SourceError
        if exc.response is not None:
            body = exc.response.text
            if secret:
                # Mask before cutting: a key across the cut would not match.
                body = body.replace(secret, "***")
            reason = f"HTTP {exc.response.status_code}: {body[:200]}"
            if exc.response.status_code == TOO_MANY_REQUESTS:
                error = RateLimitError
                reason = f"request limit reached, run again later. {reason}"
    # Raised outside the except block so the original is not chained.
    msg = f"{what}: {reason}"
    raise error(msg)


def get_json(
    url: str,
    *,
    what: str,
    secret: str,
    params: dict[str, str],
    headers: dict[str, str] | None = None,
) -> Any:
    """GET ``url`` and return the decoded JSON."""
    return _get(
        url,
        lambda response: response.json(),
        what=what,
        secret=secret,
        params=params,
        headers=headers,
    )


def get_page(url: str, *, what: str) -> str:
    """GET a public web page and return its HTML.

    The Fed's pages are UTF-8 but do not say so in the response header.
    """
    return _get(
        url,
        lambda response: response.content.decode("utf-8-sig"),
        what=what,
    )
