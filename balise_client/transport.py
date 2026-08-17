import httpx


class TransportError(Exception):
    """Raised when a request fails with a retryable error."""


class PermanentTransportError(TransportError):
    """Raised when retrying a request cannot make it succeed."""


def post_batch(
    client: httpx.Client, run_id: int, stream: str, batch_id: str, records: list[dict]
) -> None:
    try:
        response = client.post(
            f"/runs/{run_id}/{stream}", json={"batch_id": batch_id, "records": records}
        )
    except httpx.HTTPError as exc:
        raise TransportError(str(exc)) from exc
    if response.status_code >= 400:
        message = f"unexpected status {response.status_code}: {response.text}"
        if 400 <= response.status_code < 500 and response.status_code not in (408, 429):
            raise PermanentTransportError(message)
        raise TransportError(message)
