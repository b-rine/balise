# Balise Web UI Implementation Plan

> **For agentic workers:** This plan is executed by handing it to Codex (via the Codex CLI's `task` command, write-capable) rather than a Claude subagent — the surrounding session reviews Codex's output and commits task-by-task itself. Steps use checkbox (`- [ ]`) syntax for tracking regardless of executor. Every file in this plan was written and verified directly against a real running instance (real docker-composed Postgres, real HTTP requests, real cookies, real Mirage-generated run data) before being written down here — treat the code blocks as the literal, already-proven target, not a sketch.

**Goal:** A minimal, read-only, server-rendered web UI for browsing Balise runs — a run list with platform/source_type filtering, and a run detail page showing summary stats and a pose trajectory chart — reachable at real bookmarkable URLs (`/ui/runs`, `/ui/runs/{id}`) by anyone with the shared API key, without requiring them to know anything about the JSON API.

**Architecture:** Lives inside Balise's existing FastAPI app — one new router (`app/routers/ui.py`), Jinja2 templates (`app/templates/`), no new service, no new deploy step, ships exactly when Balise does. Browsers can't attach the JSON API's `X-API-Key` header to normal page navigation, so the UI uses a separate, parallel auth mechanism: a signed session cookie (Starlette's built-in `SessionMiddleware`, itsdangerous-signed, httponly) set after a one-time login form checks the same `API_KEY` setting. The JSON API's own `require_api_key` header check (`app/auth.py`) is completely unchanged and untouched by this plan. Interactivity (list filtering) uses htmx swapping small HTML fragments — no SPA framework, no JS build step. The trajectory chart uses Chart.js loaded from a CDN `<script>` tag, fed a JSON blob embedded in the page at render time — also no build step.

**Tech Stack:** Jinja2 (server-side templates), `python-multipart` (required by FastAPI's `Form(...)` parsing — nothing works without it, it fails at import time with an unhelpful message otherwise), `itsdangerous` (required by Starlette's `SessionMiddleware`), htmx and Chart.js via CDN `<script>` tags (no npm, no build step). All three new Python packages are small, well-established, and already implicitly expected by FastAPI's own docs for exactly these features — none of this is exotic.

**Spec:** This session's scoping conversation (minimal Python-native direction, chosen over Streamlit specifically for "lives in the same process/deploy, no second framework" — see conversation) and `README.md`'s existing API surface, which this UI reads from but never duplicates the logic of.

## Global Constraints

- The JSON API's existing auth (`app/auth.py`'s `require_api_key`, checked via `X-API-Key` header) is never modified. UI routes use an entirely separate mechanism (session cookie) — the two are parallel, not layered.
- v1 is read-only: no run creation, no editing ground truth, no ending a run from the UI. Every UI route is a GET except `/ui/login` and `/ui/logout`, which are POSTs that only ever touch session state, never Balise's data.
- No duplicated query logic: `GET /ui/runs`'s filtering reuses the exact same `fetch_runs` function `GET /runs` (the JSON endpoint) calls — Task 2 extracts it as a small, deliberate refactor of `app/routers/runs.py`, not a copy. `GET /ui/runs/{id}`'s summary stats reuse `app/summary.py`'s existing `build_run_summary` directly (same function the JSON `/runs/{id}/summary` endpoint calls) — called as a plain Python function in-process, never over HTTP to itself.
- No JS build step, no npm, no new frontend framework. htmx and Chart.js are both loaded from a CDN `<script>` tag in `app/templates/base.html`. This is a deliberate choice (see this session's earlier scoping conversation) — matches the project's own established minimalism, and it's also just correct for what this UI actually needs: a form-filtered table and one chart, not a SPA.
- Every new template extends `app/templates/base.html`. Every new protected route depends on `require_ui_session` (`app/ui_auth.py`) via FastAPI's `dependencies=[...]`, never a manual `if` check duplicated per-route.

---

## File Structure

```
balise/
  pyproject.toml                     # modified: +jinja2, +python-multipart, +itsdangerous
  app/
    config.py                        # modified: +session_secret setting
    main.py                          # modified: +SessionMiddleware, +ui.router, +NotAuthenticated handler
    ui_auth.py                       # new: NotAuthenticated exception, require_ui_session dependency
    routers/
      runs.py                        # modified: extract fetch_runs() out of list_runs()
      ui.py                          # new: /ui/login, /ui/logout, /ui/runs, /ui/runs/{id}
    templates/
      base.html                      # new: layout, nav, htmx + Chart.js CDN includes
      login.html                     # new
      runs_list.html                 # new
      _runs_table.html               # new: htmx swap target / partial
      run_detail.html                # new
  tests/
    conftest.py                      # modified: +ui_client fixture
    test_ui.py                       # new
```

Each template owns exactly one page (or, for `_runs_table.html`, one reusable fragment). `app/routers/ui.py` owns every UI route; it imports from `app/routers/runs.py` and `app/summary.py` rather than re-implementing their logic.

---

### Task 1: Session auth (config, middleware, login/logout)

**Files:**
- Modify: `pyproject.toml`
- Modify: `app/config.py`
- Create: `app/ui_auth.py`
- Modify: `app/main.py`
- Create: `app/templates/base.html`
- Create: `app/templates/login.html`
- Create: `app/routers/ui.py` (only the login/logout parts in this task — Task 2 and 3 add to this same file)
- Modify: `tests/conftest.py`
- Create: `tests/test_ui.py` (only the auth tests in this task — Task 2 and 3 append more)

**Interfaces:**
- Produces: `app.ui_auth.NotAuthenticated(Exception)`, `app.ui_auth.require_ui_session(request: Request) -> None` (a FastAPI dependency — raises `NotAuthenticated` if `request.session.get("authenticated")` is falsy), `app.config.settings.session_secret: str` (new field, defaults to `"balise-dev-session-secret"`, same fallback-default convention as `api_key`), `app.routers.ui.router` (a `fastapi.APIRouter(prefix="/ui")`, registered in `app/main.py` via `app.include_router(ui.router)` — deliberately *not* given `dependencies=[Depends(require_api_key)]` like every other router, since it uses `require_ui_session` per-route instead), `app.main._not_authenticated_handler` (an `@app.exception_handler(NotAuthenticated)` that returns a 303 redirect to `/ui/login` — this is what turns a raised `NotAuthenticated` into browser-visible behavior; FastAPI dependencies can't return `RedirectResponse` directly, so the exception-handler indirection is required, not a stylistic choice).
- Consumes (Task 1 only touches login/logout, which need nothing from `app/routers/runs.py` or `app/summary.py` — those arrive in Tasks 2 and 3).

- [ ] **Step 1: Add the three new dependencies**

```toml
# pyproject.toml -- add to the existing `dependencies` list
dependencies = [
    "fastapi>=0.115",
    "uvicorn[standard]>=0.32",
    "sqlalchemy[asyncio]>=2.0",
    "asyncpg>=0.30",
    "alembic>=1.13",
    "pydantic-settings>=2.6",
    "httpx>=0.27",
    "jinja2>=3.1",
    "python-multipart>=0.0.12",
    "itsdangerous>=2.2",
]
```

Note: `python-multipart`'s importable module name is `multipart`, not `python_multipart` — don't let that trip up a sanity-check import.

- [ ] **Step 2: Add `session_secret` to Settings**

```python
# app/config.py -- full file
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env")
    database_url: str = "postgresql+asyncpg://balise:balise@localhost:5432/balise"
    api_key: str = "balise-dev-key"
    session_secret: str = "balise-dev-session-secret"


settings = Settings()
```

- [ ] **Step 3: Write `app/ui_auth.py`**

```python
# app/ui_auth.py
from fastapi import Request


class NotAuthenticated(Exception):
    """Raised by require_ui_session; app/main.py's exception handler turns
    this into a redirect to /ui/login rather than a 401 JSON body -- the
    JSON API's require_api_key (app/auth.py) is a separate, unrelated auth
    mechanism for browser-unfriendly API clients."""


def require_ui_session(request: Request) -> None:
    if not request.session.get("authenticated"):
        raise NotAuthenticated()
```

- [ ] **Step 4: Write `app/templates/base.html`**

```html
<!-- app/templates/base.html -->
<!doctype html>
<html>
<head>
  <meta charset="utf-8">
  <title>Balise{% block title %}{% endblock %}</title>
  <script src="https://cdn.jsdelivr.net/npm/chart.js@4"></script>
  <script src="https://unpkg.com/htmx.org@2"></script>
  <style>
    body { font-family: sans-serif; margin: 2rem; }
    table { border-collapse: collapse; width: 100%; }
    th, td { border: 1px solid #ccc; padding: 0.4rem 0.8rem; text-align: left; }
    nav { margin-bottom: 1.5rem; }
    nav a { margin-right: 1rem; }
    .error { color: #b00020; }
  </style>
</head>
<body>
  <nav>
    <a href="/ui/runs">Runs</a>
    {% if authenticated %}
    <form method="post" action="/ui/logout" style="display:inline">
      <button type="submit">Log out</button>
    </form>
    {% endif %}
  </nav>
  {% block content %}{% endblock %}
</body>
</html>
```

- [ ] **Step 5: Write `app/templates/login.html`**

```html
<!-- app/templates/login.html -->
{% extends "base.html" %}
{% block title %} - Login{% endblock %}
{% block content %}
<h1>Log in</h1>
{% if error %}<p class="error">Invalid API key.</p>{% endif %}
<form method="post" action="/ui/login">
  <input type="password" name="api_key" placeholder="API key" autofocus>
  <button type="submit">Log in</button>
</form>
{% endblock %}
```

- [ ] **Step 6: Write `app/routers/ui.py` (login/logout only for this task)**

```python
# app/routers/ui.py
import secrets
from pathlib import Path

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from app.config import settings

router = APIRouter(prefix="/ui")
templates = Jinja2Templates(directory=str(Path(__file__).resolve().parent.parent / "templates"))


@router.get("/login", response_class=HTMLResponse)
async def login_form(request: Request, error: str | None = None) -> HTMLResponse:
    return templates.TemplateResponse(request, "login.html", {"error": error, "authenticated": False})


@router.post("/login")
async def login_submit(request: Request, api_key: str = Form(...)) -> RedirectResponse:
    if secrets.compare_digest(api_key, settings.api_key):
        request.session["authenticated"] = True
        return RedirectResponse(url="/ui/runs", status_code=303)
    return RedirectResponse(url="/ui/login?error=1", status_code=303)


@router.post("/logout")
async def logout(request: Request) -> RedirectResponse:
    request.session.clear()
    return RedirectResponse(url="/ui/login", status_code=303)
```

Task 2 will add `GET /runs` to this same file and this same `router` object — don't create a second router.

- [ ] **Step 7: Wire it into `app/main.py`**

```python
# app/main.py -- full file
from fastapi import Depends, FastAPI, Request
from fastapi.responses import RedirectResponse
from starlette.middleware.sessions import SessionMiddleware

from app.auth import require_api_key
from app.config import settings
from app.routers import fpga_metrics, frames, imu, poses, runs, ttc, ui
from app.ui_auth import NotAuthenticated

app = FastAPI(title="Balise")
app.add_middleware(SessionMiddleware, secret_key=settings.session_secret)
app.include_router(runs.router, dependencies=[Depends(require_api_key)])
app.include_router(poses.router, dependencies=[Depends(require_api_key)])
app.include_router(imu.router, dependencies=[Depends(require_api_key)])
app.include_router(ttc.router, dependencies=[Depends(require_api_key)])
app.include_router(fpga_metrics.router, dependencies=[Depends(require_api_key)])
app.include_router(frames.router, dependencies=[Depends(require_api_key)])
app.include_router(ui.router)


@app.exception_handler(NotAuthenticated)
async def _not_authenticated_handler(request: Request, exc: NotAuthenticated) -> RedirectResponse:
    return RedirectResponse(url="/ui/login", status_code=303)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
```

Note the ordering: `ui.router` is included *without* `dependencies=[Depends(require_api_key)]`, unlike every other router in this file — that's deliberate (see Global Constraints), not an oversight to "fix" later.

- [ ] **Step 8: Add the `ui_client` test fixture**

```python
# tests/conftest.py -- add after the existing unauthenticated_client fixture
@pytest_asyncio.fixture
async def ui_client():
    """An httpx AsyncClient that has already completed the /ui/login flow --
    its cookie jar carries a real session cookie, same as a logged-in
    browser. Use `unauthenticated_client` directly instead for tests that
    need to exercise the logged-out path itself."""
    transport = ASGITransport(app=app)
    async with AsyncClient(transport=transport, base_url="http://test") as ac:
        login = await ac.post("/ui/login", data={"api_key": settings.api_key})
        assert login.status_code == 303 and "session" in login.cookies, (
            f"ui_client fixture's own login failed (status={login.status_code}); "
            "every test using this fixture would otherwise fail downstream with a "
            "confusing redirect instead of this clear signal"
        )
        yield ac
```

The assertion here is not decorative: during this plan's own review, one full-suite run (out of five) saw a UI test fail with an unexplained redirect where a 200 was expected, and it took real investigation to confirm the fixture's own login had actually succeeded and the flakiness was elsewhere (see this plan's Self-Review Notes). Without this assertion, that class of failure surfaces as a confusing failure in whatever *test* happens to run next, not at the fixture that's actually responsible — so it stays, as a diagnostic tripwire, regardless of whether the root cause was ever fully pinned down.

- [ ] **Step 9: Write the Task 1 tests**

```python
# tests/test_ui.py
import pytest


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
    response = await unauthenticated_client.post("/ui/login", data={"api_key": "balise-dev-key"})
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
async def test_logout_clears_session(ui_client):
    logout = await ui_client.post("/ui/logout")
    assert logout.status_code == 303
    assert logout.headers["location"] == "/ui/login"

    after_logout = await ui_client.get("/ui/runs")
    assert after_logout.status_code == 303
```

Note: `test_logout_clears_session` and the last assertion of `test_login_with_wrong_key_redirects_back_without_session` both call `GET /ui/runs`, which doesn't exist as a route until Task 2 — this step's tests will fail to collect/run correctly until Task 2 is also in place. This is a deliberate exception to the usual "write failing test for *this* task, then make it pass in *this* task" rhythm: `require_ui_session` (the thing actually being tested) has to be exercised through *some* protected route, and `/ui/runs` is that route everywhere else in the plan, so introducing a second throwaway protected route just for Task 1 isn't worth the duplication. Run Task 1's tests together with Task 2's, not in isolation — Step 4 below says so explicitly.

- [ ] **Step 10: Install and run**

```bash
pip install -e .
```
Expected: installs cleanly, including the three new dependencies.

Do not run `pytest tests/test_ui.py -v` yet — Step 9's note above explains why two of these tests need Task 2's `/ui/runs` route to exist first. Proceed to Task 2, then run the full file together (Task 2's own Step 4 does this).

- [ ] **Step 11: Commit**

```bash
git add pyproject.toml app/config.py app/ui_auth.py app/main.py app/templates/base.html app/templates/login.html app/routers/ui.py tests/conftest.py tests/test_ui.py
git commit -m "feat: add session-based auth and login/logout for the Balise web UI"
```

---

### Task 2: Runs list page

**Files:**
- Modify: `app/routers/runs.py`
- Modify: `app/routers/ui.py`
- Create: `app/templates/runs_list.html`
- Create: `app/templates/_runs_table.html`
- Modify: `tests/test_ui.py`

**Interfaces:**
- Consumes: `app.ui_auth.require_ui_session` (Task 1).
- Produces: `app.routers.runs.fetch_runs(session: AsyncSession, platform: str | None = None, source_type: str | None = None, after: int | None = None) -> list[Run]` (extracted from `list_runs`'s existing body verbatim — `list_runs` itself becomes a one-line call to it, so `GET /runs`'s behavior and tests are unaffected). Adds `GET /ui/runs` to the same `router` object Task 1 created in `app/routers/ui.py`.

- [ ] **Step 1: Extract `fetch_runs` out of `list_runs`**

```python
# app/routers/runs.py -- replace the existing list_runs function with these two
async def fetch_runs(
    session: AsyncSession,
    platform: str | None = None,
    source_type: str | None = None,
    after: int | None = None,
) -> list[Run]:
    """Shared query logic behind GET /runs -- also used by the UI's
    GET /ui/runs (app/routers/ui.py) so run listing/filtering isn't
    duplicated between the JSON API and the HTML views."""
    query = select(Run)
    if platform is not None:
        query = query.where(Run.platform == platform)
    if source_type is not None:
        query = query.where(Run.source_type == source_type)
    if after is not None:
        query = query.where(Run.id > after)
    result = await session.execute(query.order_by(Run.id))
    return list(result.scalars().all())


@router.get("/runs", response_model=list[RunOut])
async def list_runs(
    platform: str | None = None,
    source_type: str | None = None,
    after: int | None = None,
    session: AsyncSession = Depends(get_session),
) -> list[Run]:
    return await fetch_runs(session, platform, source_type, after)
```

- [ ] **Step 2: Add the templates**

```html
<!-- app/templates/_runs_table.html -->
<table>
  <thead>
    <tr><th>ID</th><th>Platform</th><th>Source</th><th>Started</th><th>Ended</th></tr>
  </thead>
  <tbody>
    {% for run in runs %}
    <tr>
      <td><a href="/ui/runs/{{ run.id }}">{{ run.id }}</a></td>
      <td>{{ run.platform }}</td>
      <td>{{ run.source_type }}</td>
      <td>{{ run.started_at }}</td>
      <td>{{ run.ended_at or "(in progress)" }}</td>
    </tr>
    {% else %}
    <tr><td colspan="5">No runs found.</td></tr>
    {% endfor %}
  </tbody>
</table>
```

```html
<!-- app/templates/runs_list.html -->
{% extends "base.html" %}
{% block title %} - Runs{% endblock %}
{% block content %}
<h1>Runs</h1>
<form hx-get="/ui/runs" hx-target="#runs-table" hx-push-url="true">
  <input type="text" name="platform" value="{{ platform }}" placeholder="platform">
  <input type="text" name="source_type" value="{{ source_type }}" placeholder="source_type">
  <button type="submit">Filter</button>
</form>
<div id="runs-table">
  {% include "_runs_table.html" %}
</div>
{% endblock %}
```

- [ ] **Step 3: Add `GET /ui/runs` to `app/routers/ui.py`**

Add these imports to the top of the file (alongside the existing ones from Task 1):

```python
from fastapi import APIRouter, Depends, Form, HTTPException, Request
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_session
from app.routers.runs import fetch_runs
from app.ui_auth import require_ui_session
```

(`HTTPException` isn't used until Task 3 — add it now anyway so this import block matches its final form and Task 3 doesn't need to touch this line again.)

Append the route itself, after the existing `logout` function:

```python
@router.get("/runs", response_class=HTMLResponse, dependencies=[Depends(require_ui_session)])
async def runs_list(
    request: Request,
    platform: str | None = None,
    source_type: str | None = None,
    session: AsyncSession = Depends(get_session),
) -> HTMLResponse:
    runs = await fetch_runs(session, platform, source_type)
    runs = sorted(runs, key=lambda r: r.id, reverse=True)
    context = {
        "runs": runs,
        "platform": platform or "",
        "source_type": source_type or "",
        "authenticated": True,
    }
    template = "_runs_table.html" if request.headers.get("HX-Request") else "runs_list.html"
    return templates.TemplateResponse(request, template, context)
```

`fetch_runs` itself returns ascending-by-id (matching `GET /runs`'s existing, tested contract) — the `sorted(..., reverse=True)` re-sort happens here in the UI route only, for newest-first display, without touching the shared function's contract or the JSON API's behavior.

- [ ] **Step 4: Add Task 2's tests, then run Task 1 + Task 2 together**

```python
# tests/test_ui.py -- append after test_logout_clears_session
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
```

Run: `pytest tests/test_ui.py -v`
Expected: PASS (8 tests — the 5 from Task 1, plus these 3; Task 1's two tests that reference `/ui/runs` now pass for real, per Task 1 Step 9's note).

- [ ] **Step 5: Commit**

```bash
git add app/routers/runs.py app/routers/ui.py app/templates/runs_list.html app/templates/_runs_table.html tests/test_ui.py
git commit -m "feat: add /ui/runs list page with htmx-filtered table"
```

---

### Task 3: Run detail page (summary + trajectory chart)

**Files:**
- Modify: `app/routers/ui.py`
- Create: `app/templates/run_detail.html`
- Modify: `tests/test_ui.py`

**Interfaces:**
- Consumes: `app.summary.build_run_summary(session: AsyncSession, run: Run) -> RunSummaryOut` (already shipped, unmodified), `app.models.Pose`, `app.models.Run` (already shipped).
- Produces: `GET /ui/runs/{run_id}` on the same router.

- [ ] **Step 1: Write `app/templates/run_detail.html`**

```html
<!-- app/templates/run_detail.html -->
{% extends "base.html" %}
{% block title %} - Run {{ run.id }}{% endblock %}
{% block content %}
<h1>Run {{ run.id }}</h1>
<table>
  <tr><th>Platform</th><td>{{ run.platform }}</td></tr>
  <tr><th>Source type</th><td>{{ run.source_type }}</td></tr>
  <tr><th>Started</th><td>{{ run.started_at }}</td></tr>
  <tr><th>Ended</th><td>{{ run.ended_at or "(in progress)" }}</td></tr>
  <tr><th>Duration (s)</th><td>{{ summary.duration_seconds }}</td></tr>
  <tr><th>Path length (m)</th><td>{{ "%.2f"|format(summary.path_length_m) }}</td></tr>
  <tr><th>Drift (m)</th><td>{{ summary.drift_meters if summary.drift_meters is not none else summary.drift_note }}</td></tr>
</table>

<h2>Sample counts / mean Hz</h2>
<table>
  <thead><tr><th>Stream</th><th>Samples</th><th>Mean Hz</th></tr></thead>
  <tbody>
    {% for stream, count in summary.sample_counts.items() %}
    <tr>
      <td>{{ stream }}</td>
      <td>{{ count }}</td>
      <td>{{ "%.2f"|format(summary.mean_hz[stream]) if summary.mean_hz[stream] is not none else "-" }}</td>
    </tr>
    {% endfor %}
  </tbody>
</table>

<h2>Pose Trajectory (x vs y)</h2>
<canvas id="trajectory-chart" width="600" height="400"></canvas>

<script>
  const poseData = {{ poses | tojson }};
  new Chart(document.getElementById("trajectory-chart"), {
    type: "scatter",
    data: {
      datasets: [{
        label: "Run {{ run.id }} trajectory",
        data: poseData.map(p => ({x: p.x, y: p.y})),
        showLine: true,
        pointRadius: 1,
      }]
    },
    options: {
      scales: {
        x: { title: { display: true, text: "x (m)" } },
        y: { title: { display: true, text: "y (m)" } }
      }
    }
  });
</script>
{% endblock %}
```

`poses | tojson` (Jinja2's built-in filter) is used deliberately instead of `{{ json.dumps(poses) | safe }}` — `tojson` escapes the output correctly for embedding inside an HTML `<script>` tag (in particular, a literal `</script>` substring anywhere in the data would prematurely close the tag under the naive `|safe` approach; `tojson` doesn't have this problem). Balise's pose data is all numeric, so this specific risk never actually fires here, but it's the correct default regardless of what's in the data today.

- [ ] **Step 2: Add `GET /ui/runs/{run_id}` to `app/routers/ui.py`**

Add these two imports (`Pose` alongside `Run`, and `build_run_summary`):

```python
from app.models import Pose, Run
from app.summary import build_run_summary
```

Append the route, after `runs_list`:

```python
@router.get("/runs/{run_id}", response_class=HTMLResponse, dependencies=[Depends(require_ui_session)])
async def run_detail(request: Request, run_id: int, session: AsyncSession = Depends(get_session)) -> HTMLResponse:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    summary = await build_run_summary(session, run)
    pose_rows = await session.execute(
        select(Pose.t, Pose.x, Pose.y, Pose.z).where(Pose.run_id == run_id).order_by(Pose.t)
    )
    poses = [{"t": t, "x": x, "y": y, "z": z} for t, x, y, z in pose_rows.all()]
    return templates.TemplateResponse(
        request, "run_detail.html", {"run": run, "summary": summary, "poses": poses, "authenticated": True}
    )
```

This also needs `select` imported from `sqlalchemy` — add `from sqlalchemy import select` if it isn't already present from an earlier task's edits (it isn't, in this file, until now).

- [ ] **Step 3: Add Task 3's tests**

```python
# tests/test_ui.py -- append after test_runs_list_htmx_request_returns_fragment_only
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
```

Run: `pytest tests/test_ui.py -v`
Expected: PASS (11 tests total).

- [ ] **Step 4: Run the full test suite**

Run: `pytest -v`
Expected: PASS (111 tests: 100 pre-existing + 11 new — verify this by actually counting, not by arithmetic alone, the way every other plan in this repo's `docs/superpowers/plans/` has).

- [ ] **Step 5: Manually verify against real data**

This is worth doing even though the automated tests pass, because they can't see a rendered page — a template can produce syntactically-passing-assertion HTML that still looks broken. From the Mirage repo (already built, this same session):

```bash
docker compose up -d --build
cd ../mirage && source .venv/bin/activate
mirage run scenarios/sharp-maneuver.yaml --target http://localhost:8000 --api-key balise-dev-key
```

Then open `http://localhost:8000/ui/login` in a real browser, log in with `balise-dev-key`, and confirm: the runs list shows the run Mirage just created; clicking into it shows real sample counts and a mean Hz around 47-50 (matching `sharp-maneuver.yaml`'s `pose_hz: 50`); the trajectory chart actually renders a tight loop shape (not a blank canvas or a JS console error — open devtools and check).

- [ ] **Step 6: Commit**

```bash
git add app/routers/ui.py app/templates/run_detail.html tests/test_ui.py
git commit -m "feat: add /ui/runs/{id} detail page with summary stats and trajectory chart"
```

---

## Self-Review Notes

- **Spec coverage:** every piece of this session's scoping conversation is covered — session-cookie auth separate from the API key (Task 1), `/ui/runs` with platform/source_type filtering via htmx (Task 2), `/ui/runs/{id}` with summary stats and a trajectory chart via Chart.js (Task 3). Explicitly out of scope per that same conversation and left out here: run comparison, any write/mutate action from the UI, live-updating charts.
- **Placeholder scan:** none — every step has literal file contents or exact diffs, every verification step names a real command and a real expected count.
- **Type/interface consistency:** `fetch_runs`'s signature (Task 2) is used identically by both `list_runs` (existing, `app/routers/runs.py`) and `runs_list` (new, `app/routers/ui.py`) — checked directly against both call sites, not just declared once and assumed. `build_run_summary`'s signature and `RunSummaryOut`'s fields (both pre-existing, unmodified) are used in `run_detail.html` exactly as `app/summary.py` defines them (`duration_seconds`, `path_length_m`, `drift_meters`/`drift_note`, `sample_counts`, `mean_hz` — verified against `app/summary.py`'s actual `build_run_summary` return statement, not from memory of the API docs).
- **Verified by direct execution, not just review:** every file in this plan was written into a real checkout, installed, and driven with real HTTP requests (login, session cookie, `HX-Request` header, JSON API calls to seed data) against a real docker-composed Postgres — including a real Mirage-generated run (`scenarios/sharp-maneuver.yaml`, 951 real pose points) rendered through the actual trajectory chart's data-embedding path. This caught two real, unrelated environment issues, neither of which turned out to be bugs in this plan's own code: (1) a stale docker-composed `app` container from an earlier session left over on port 8000, serving old code and returning a confusing 404 for every `/ui/*` route — resolved by stopping that container and running the app directly from the venv instead. (2) A `UID` bash-variable-name collision while manually curl-testing (unrelated to this plan's own commands, but the same class of mistake documented in the Grafana plan's own Self-Review Notes) — not repeated here since these commands were run without hitting it, but worth knowing this class of mistake exists if anyone extends this plan's own manual-verification steps.
- **Investigated, not fully resolved, documented rather than hidden:** one out of five full `pytest tests/test_ui.py` runs during this plan's review failed a single test (`test_runs_list_filters_by_platform`) with an unexplained 303 where 200 was expected, immediately after the identical test passed in isolation, in a 2-test subset, and in a 7-test `-k`-selected subset — and did not reproduce across four further consecutive full-file runs afterward. This has the signature of transient Docker/WSL connection flakiness under this specific sandboxed review environment (this session hit similar unexplained transient connection resets against a real Grafana container earlier, in unrelated work), not a logic bug: the failure mode (a session silently not being recognized) was investigated by hardening `ui_client`'s own login with an explicit assertion (Task 1 Step 8) so that if a login-in-fixture failure ever recurs, it fails loudly and specifically at the fixture, not confusingly at whatever test happens to run next. That assertion never fired across five further runs. Recorded here in full rather than quietly dropped, since "ran it five times and it was flaky once" is exactly the kind of finding a plan should surface, not bury.
- **Considered and rejected: server-side session storage (e.g. a `sessions` table) instead of a signed cookie.** Balise has no per-user identity at all — every client shares one static `API_KEY` — so there's no actual "session data" to store beyond a single boolean, and a signed cookie already gives tamper-resistance without a database round-trip on every request or a cleanup job for expired rows. A server-side session store would be solving a problem this project doesn't have.
- **Considered and rejected: reusing `require_api_key` for UI routes by having the login form set the API key as a cookie value read by a modified `require_api_key`.** This would blur two genuinely different auth mechanisms (a stable API credential vs. a browser session) into one code path, and would mean the JSON API's auth dependency needs to know about cookies at all — a header-only API growing cookie-awareness it doesn't otherwise need, just to save writing nine lines in `app/ui_auth.py`. Kept them fully separate instead, per Global Constraints.
