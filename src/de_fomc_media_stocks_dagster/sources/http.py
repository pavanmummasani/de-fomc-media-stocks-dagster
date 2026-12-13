"""HTTP helper shared by the sources."""

from typing import Any

from dlt.sources.helpers import requests

from ..errors import RateLimitError, SourceError

TOO_MANY_REQUESTS = 429
# dlt also retries 429 by default. Tiingo's limit resets hourly, so quick
# retries only send more requests.
_client = requests.Client(status_codes=range(500, 600))


def get_json(
    url: str,
    *,
    what: str,
    secret: str,
    params: dict[str, str],
    headers: dict[str, str] | None = None,
) -> Any:
    """GET ``url`` and return the decoded JSON.

    The client retries timeouts and 5xx with backoff, but not 429. The requests
    exception text holds the full URL, and FRED takes its key as a query
    parameter, so errors are raised again without the URL or the key.
    """
    try:
        return _client.get(url, params=params, headers=headers).json()
    except requests.RequestException as exc:
        reason = type(exc).__name__
        error = SourceError
        if exc.response is not None:
            # Mask before cutting: a key across the cut would not match.
            body = exc.response.text.replace(secret, "***")[:200]
            reason = f"HTTP {exc.response.status_code}: {body}"
            if exc.response.status_code == TOO_MANY_REQUESTS:
                error = RateLimitError
                reason = f"request limit reached, run again later. {reason}"
    # Raised outside the except block so the original is not chained.
    msg = f"{what}: {reason}"
    raise error(msg)
