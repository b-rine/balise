from fastapi import FastAPI

from app.routers import fpga_metrics, frames, imu, poses, runs, ttc

app = FastAPI(title="Balise")
app.include_router(runs.router)
app.include_router(poses.router)
app.include_router(imu.router)
app.include_router(ttc.router)
app.include_router(fpga_metrics.router)
app.include_router(frames.router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
