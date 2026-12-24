import pytest

from app.config import settings


@pytest.mark.asyncio
async def test_login_page_renders_without_auth(unauthenticated_client):
    response = await unauthenticated_client.get("/ui/login")
    assert response.status_code == 200
    assert "api_key" in response.text


@pytest.mark.asyncio
async def test_unauthenticated_access_redirects_to_login(unauthenticated_client):
    response = await unauthenticated_client.get("/ui/runs")
    assert response.status_code == 303
    assert response.headers["location"] == "/ui/login"


@pytest.mark.asyncio
async def test_login_with_correct_key_sets_session_and_redirects(unauthenticated_client):
    response = await unauthenticated_client.post("/ui/login", data={"api_key": settings.api_key})
    assert response.status_code == 303
    assert response.headers["location"] == "/ui/runs"
    assert "session" in response.cookies


@pytest.mark.asyncio
async def test_login_with_wrong_key_redirects_back_without_session(unauthenticated_client):
    response = await unauthenticated_client.post("/ui/login", data={"api_key": "wrong-key"})
    assert response.status_code == 303
    assert response.headers["location"] == "/ui/login?error=1"
    assert "session" not in response.cookies

    # confirm no session was actually established -- a protected route must
    # still redirect, not just the login response itself lacking a cookie
    protected = await unauthenticated_client.get("/ui/runs")
    assert protected.status_code == 303


@pytest.mark.asyncio
async def test_failed_relogin_clears_existing_session(ui_client):
    response = await ui_client.post("/ui/login", data={"api_key": "wrong-key"})
    assert response.status_code == 303

    protected = await ui_client.get("/ui/runs")
    assert protected.status_code == 303


@pytest.mark.asyncio
async def test_htmx_request_gets_hx_redirect_header_not_303(unauthenticated_client):
    response = await unauthenticated_client.get("/ui/runs", headers={"HX-Request": "true"})
    assert response.status_code == 200
    assert response.headers["HX-Redirect"] == "/ui/login"


@pytest.mark.asyncio
async def test_logout_clears_session(ui_client):
    logout = await ui_client.post("/ui/logout")
    assert logout.status_code == 303
    assert logout.headers["location"] == "/ui/login"

    after_logout = await ui_client.get("/ui/runs")
    assert after_logout.status_code == 303


@pytest.mark.asyncio
async def test_runs_list_shows_created_runs(ui_client, client):
    created = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    run_id = created.json()["id"]

    response = await ui_client.get("/ui/runs")

    assert response.status_code == 200
    assert f'/ui/runs/{run_id}"' in response.text
    assert "jetson-orin" in response.text


@pytest.mark.asyncio
async def test_runs_list_filters_by_platform(ui_client, client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    sim_created = await client.post("/runs", json={"platform": "mirage-sim", "source_type": "sim"})
    sim_id = sim_created.json()["id"]

    response = await ui_client.get("/ui/runs", params={"platform": "mirage-sim"})

    assert response.status_code == 200
    assert f'/ui/runs/{sim_id}"' in response.text
    assert "jetson-orin" not in response.text


@pytest.mark.asyncio
async def test_runs_list_htmx_request_returns_fragment_only(ui_client, client):
    await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})

    full_page = await ui_client.get("/ui/runs")
    fragment = await ui_client.get("/ui/runs", headers={"HX-Request": "true"})

    assert fragment.status_code == 200
    assert "<html>" in full_page.text
    assert "<html>" not in fragment.text
    assert "<table>" in fragment.text


@pytest.mark.asyncio
async def test_run_detail_shows_summary_and_embeds_pose_data(ui_client, client):
    created = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    run_id = created.json()["id"]
    await client.post(
        f"/runs/{run_id}/poses",
        json={
            "batch_id": "11111111-1111-1111-1111-111111111111",
            "records": [
                {"seq": 0, "t": 0.0, "x": 1.0, "y": 2.0, "z": 0.0, "qw": 1, "qx": 0, "qy": 0, "qz": 0},
                {"seq": 1, "t": 1.0, "x": 3.0, "y": 4.0, "z": 0.0, "qw": 1, "qx": 0, "qy": 0, "qz": 0},
            ],
        },
    )

    response = await ui_client.get(f"/ui/runs/{run_id}")

    assert response.status_code == 200
    assert '"x": 1.0, "y": 2.0' in response.text
    assert '"x": 3.0, "y": 4.0' in response.text
    assert ">2</td>" in response.text  # poses sample count in the summary table


@pytest.mark.asyncio
async def test_run_detail_missing_run_returns_404(ui_client):
    response = await ui_client.get("/ui/runs/999999")
    assert response.status_code == 404


@pytest.mark.asyncio
async def test_run_detail_requires_session(unauthenticated_client, client):
    created = await client.post("/runs", json={"platform": "jetson-orin", "source_type": "real"})
    run_id = created.json()["id"]

    response = await unauthenticated_client.get(f"/ui/runs/{run_id}")

    assert response.status_code == 303
    assert response.headers["location"] == "/ui/login"


@pytest.mark.asyncio
async def test_login_with_non_ascii_key_redirects_back_without_session(unauthenticated_client):
    response = await unauthenticated_client.post("/ui/login", data={"api_key": "clé"})
    assert response.status_code == 303
    assert response.headers["location"] == "/ui/login?error=1"
    assert "session" not in response.cookies
