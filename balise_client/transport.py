import httpx

MAX_ERROR_BODY_CHARS = 500


class TransportError(Exception):
    """Raised when a request fails with a retryable error."""


class PermanentTransportError(TransportError):
    """Raised when retrying a request cannot make it succeed."""


def error_for_request(exc: httpx.HTTPError) -> TransportError:
    return TransportError(str(exc) or type(exc).__name__)


def error_for_response(response: httpx.Response) -> TransportError:
    """4xx other than 408/429 can never clear by retrying; everything else can."""
    status_code = response.status_code
    if response.has_redirect_location:
        detail = f"redirect to {response.headers['Location']}"
    else:
        detail = response.text[:MAX_ERROR_BODY_CHARS] or response.reason_phrase
    message = f"unexpected status {status_code}: {detail}"
    if 400 <= status_code < 500 and status_code not in (408, 429):
        return PermanentTransportError(message)
    return TransportError(message)


def post_batch(
    client: httpx.Client, run_id: int, stream: str, batch_id: str, records: list[dict]
) -> None:
    try:
        response = client.post(
            f"/runs/{run_id}/{stream}", json={"batch_id": batch_id, "records": records}
        )
    except httpx.HTTPError as exc:
        raise error_for_request(exc) from exc
    if response.status_code != 202:
        raise error_for_response(response)
