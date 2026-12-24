import httpx


class TransportError(Exception):
    """Raised when a request fails with a retryable error."""


class PermanentTransportError(TransportError):
    """Raised when retrying a request cannot make it succeed."""


def error_for_status(status_code: int, body: str) -> TransportError:
    """4xx other than 408/429 can never clear by retrying; everything else can."""
    message = f"unexpected status {status_code}: {body}"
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
        raise TransportError(str(exc)) from exc
    if response.status_code != 202:
        raise error_for_status(response.status_code, response.text)
