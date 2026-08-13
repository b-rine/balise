from fastapi import Depends, FastAPI

from app.auth import require_api_key
from app.routers import fpga_metrics, frames, imu, poses, runs, ttc

app = FastAPI(title="Balise")
app.include_router(runs.router, dependencies=[Depends(require_api_key)])
app.include_router(poses.router, dependencies=[Depends(require_api_key)])
app.include_router(imu.router, dependencies=[Depends(require_api_key)])
app.include_router(ttc.router, dependencies=[Depends(require_api_key)])
app.include_router(fpga_metrics.router, dependencies=[Depends(require_api_key)])
app.include_router(frames.router, dependencies=[Depends(require_api_key)])


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
