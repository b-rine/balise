import httpx


class TransportError(Exception):
    """Raised when a batch POST fails for any reason — network error, timeout,
    or a non-2xx response. The caller (IngestClient) treats every TransportError
    as retryable and leaves the batch in the local buffer for the next attempt.
    """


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
        raise TransportError(f"unexpected status {response.status_code}: {response.text}")
