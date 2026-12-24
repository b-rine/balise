import httpx
import pytest

from balise_client.transport import TransportError, post_batch


def test_post_batch_succeeds_on_2xx():
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/runs/1/poses"
        return httpx.Response(202, json={"status": "accepted"})

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_post_batch_raises_transport_error_on_connect_failure():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("simulated network outage", request=request)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_post_batch_raises_transport_error_on_5xx():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(500)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_post_batch_raises_transport_error_on_404():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(404)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


@pytest.mark.parametrize("status_code", [200, 307])
def test_post_batch_only_accepts_202(status_code):
    client = httpx.Client(
        transport=httpx.MockTransport(lambda request: httpx.Response(status_code)),
        base_url="http://test",
    )
    with pytest.raises(TransportError):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])


def test_transport_error_names_an_exception_that_has_no_message():
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.PoolTimeout("", request=request)

    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://test")
    with pytest.raises(TransportError, match="PoolTimeout"):
        post_batch(client, run_id=1, stream="poses", batch_id="abc", records=[{"seq": 0, "t": 0.0}])
