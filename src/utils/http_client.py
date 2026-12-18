import requests

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# Configure automatic HTTP retries
retry_policy = Retry(
    total=2,
    backoff_factor=1,
    status_forcelist=[500, 502, 503, 504],
    allowed_methods={"GET"},
    respect_retry_after_header=True,
    raise_on_status=False
)

# Create a reusable HTTP session
session = requests.Session()

session.mount("https://", HTTPAdapter(max_retries=retry_policy))


def get_with_retry(
    url: str,
    params: dict | None = None,
    timeout: int = 60,
    **kwargs
) -> requests.Response:
    """
    Execute an HTTP GET request with automatic retries.

    Retries temporary failures using the configured retry policy
    and returns a successful HTTP response.
    """

    response = session.get(
        url,
        params=params,
        timeout=timeout,
        **kwargs
    )

    response.raise_for_status()

    return response