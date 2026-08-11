from fastapi import FastAPI

from app.routers import poses, runs

app = FastAPI(title="Balise")
app.include_router(runs.router)
app.include_router(poses.router)


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}
