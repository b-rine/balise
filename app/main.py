from fastapi import Depends, FastAPI, Request, Response
from fastapi.responses import RedirectResponse
from starlette.middleware.sessions import SessionMiddleware

from app.auth import require_api_key
from app.config import settings
from app.routers import fpga_metrics, frames, imu, poses, runs, ttc, ui
from app.ui_auth import NotAuthenticated

app = FastAPI(title="Balise")
app.add_middleware(
    SessionMiddleware, secret_key=settings.session_secret, https_only=settings.session_https_only
)
app.include_router(runs.router, dependencies=[Depends(require_api_key)])
app.include_router(poses.router, dependencies=[Depends(require_api_key)])
app.include_router(imu.router, dependencies=[Depends(require_api_key)])
app.include_router(ttc.router, dependencies=[Depends(require_api_key)])
app.include_router(fpga_metrics.router, dependencies=[Depends(require_api_key)])
app.include_router(frames.router, dependencies=[Depends(require_api_key)])
app.include_router(ui.router)


@app.exception_handler(NotAuthenticated)
async def _not_authenticated_handler(request: Request, exc: NotAuthenticated) -> Response:
    if request.headers.get("HX-Request"):
        return Response(status_code=200, headers={"HX-Redirect": "/ui/login"})
    return RedirectResponse(url="/ui/login", status_code=303)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
