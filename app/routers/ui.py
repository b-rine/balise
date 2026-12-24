import secrets
from pathlib import Path

from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.config import settings
from app.db import get_session
from app.models import Pose, Run
from app.params import RunId
from app.routers.runs import fetch_runs
from app.summary import build_run_summary
from app.ui_auth import require_ui_session

router = APIRouter(prefix="/ui")
templates = Jinja2Templates(directory=str(Path(__file__).resolve().parent.parent / "templates"))


@router.get("/login", response_class=HTMLResponse)
async def login_form(request: Request, error: str | None = None) -> HTMLResponse:
    return templates.TemplateResponse(request, "login.html", {"error": error, "authenticated": False})


@router.post("/login")
async def login_submit(request: Request, api_key: str = Form(...)) -> RedirectResponse:
    request.session.clear()
    if secrets.compare_digest(api_key.encode(), settings.api_key.encode()):
        request.session["authenticated"] = True
        return RedirectResponse(url="/ui/runs", status_code=303)
    return RedirectResponse(url="/ui/login?error=1", status_code=303)


@router.post("/logout")
async def logout(request: Request) -> RedirectResponse:
    request.session.clear()
    return RedirectResponse(url="/ui/login", status_code=303)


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


@router.get("/runs/{run_id}", response_class=HTMLResponse, dependencies=[Depends(require_ui_session)])
async def run_detail(request: Request, run_id: RunId, session: AsyncSession = Depends(get_session)) -> HTMLResponse:
    run = await session.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    summary = await build_run_summary(session, run)
    pose_rows = await session.execute(
        select(Pose.t, Pose.x, Pose.y, Pose.z).where(Pose.run_id == run_id).order_by(Pose.t, Pose.id)
    )
    poses = [{"t": t, "x": x, "y": y, "z": z} for t, x, y, z in pose_rows.all()]
    return templates.TemplateResponse(
        request, "run_detail.html", {"run": run, "summary": summary, "poses": poses, "authenticated": True}
    )
