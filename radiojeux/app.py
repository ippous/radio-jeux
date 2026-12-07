"""Point d'entrée : lance les radios et sert l'interface web (transcription en direct, jeux, alertes)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import secrets
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

import yaml
from fastapi import Depends, FastAPI, HTTPException, WebSocket, WebSocketDisconnect, status
from fastapi.responses import FileResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from .analyzer import GameAnalyzer
from .notifier import Notifier
from .pipeline import StationPipeline
from .transcriber import Transcriber

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"),
                    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("radiojeux")

STATIC = Path(__file__).parent / "static"
CONFIG_PATH = Path(os.getenv("CONFIG", "config.yaml"))


def load_config() -> dict:
    return yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))


class Hub:
    """Diffuse les événements vers tous les navigateurs connectés."""

    def __init__(self):
        self.clients: set[WebSocket] = set()
        self.loop: asyncio.AbstractEventLoop | None = None
        self.alerts: list[dict] = []

    def emit(self, ev: dict) -> None:  # appelable depuis n'importe quel thread
        if ev.get("type") == "alert":
            self.alerts = (self.alerts + [ev])[-50:]
        if self.loop:
            self.loop.call_soon_threadsafe(lambda: asyncio.ensure_future(self._broadcast(ev)))

    async def _broadcast(self, ev: dict) -> None:
        msg = json.dumps(ev, ensure_ascii=False)
        for ws in list(self.clients):
            try:
                await ws.send_text(msg)
            except Exception:  # noqa: BLE001
                self.clients.discard(ws)


hub = Hub()
WS_TOKEN = secrets.token_urlsafe(24)  # remis à la page après authentification
pipelines: dict[str, StationPipeline] = {}


@asynccontextmanager
async def lifespan(_app: FastAPI):
    cfg = load_config()
    hub.loop = asyncio.get_running_loop()
    w = cfg["whisper"]
    transcriber = await asyncio.to_thread(Transcriber, w["model"], w["device"], w["compute_type"])
    analyzer = GameAnalyzer(os.getenv("OLLAMA_HOST", cfg["ollama"]["host"]), cfg["ollama"]["model"])
    asyncio.get_running_loop().run_in_executor(None, analyzer.ensure_model)
    notifier = Notifier(cfg.get("notifications") if isinstance(cfg.get("notifications"), dict) else {})
    stt_pool = ThreadPoolExecutor(max_workers=int(os.getenv("STT_WORKERS", "1")))
    for st in cfg["stations"]:
        if st.get("enabled"):
            p = StationPipeline(st, cfg, transcriber, analyzer, notifier, hub.emit, hub.loop, stt_pool)
            pipelines[p.id] = p
            await asyncio.to_thread(p.start)
    log.info("Radios actives : %s", ", ".join(pipelines) or "aucune")
    if not os.getenv("APP_PASSWORD"):
        log.warning("APP_PASSWORD vide : l'interface est ouverte à tous !")
    if not os.getenv("ANTHROPIC_API_KEY"):
        log.warning("ANTHROPIC_API_KEY vide : le mode direct ne pourra pas proposer de réponses.")
    if not notifier.enabled:
        log.info("Aucune notification téléphone configurée (NTFY_URL ou TELEGRAM_*).")
    yield
    for p in pipelines.values():
        p.stop()


app = FastAPI(lifespan=lifespan, title="radio-jeux")
security = HTTPBasic(auto_error=False)


def check_auth(creds: HTTPBasicCredentials | None = Depends(security)) -> None:
    pwd = os.getenv("APP_PASSWORD")
    if not pwd:
        return
    if not creds or not secrets.compare_digest(creds.password.encode(), pwd.encode()):
        raise HTTPException(status.HTTP_401_UNAUTHORIZED, headers={"WWW-Authenticate": "Basic"})


@app.get("/", dependencies=[Depends(check_auth)])
async def index():
    return FileResponse(STATIC / "index.html")


@app.get("/api/state", dependencies=[Depends(check_auth)])
async def state():
    return {"stations": [p.snapshot() for p in pipelines.values()], "alerts": hub.alerts, "ws_token": WS_TOKEN}


@app.post("/api/stations/{sid}/mode/{mode}", dependencies=[Depends(check_auth)])
async def set_mode(sid: str, mode: str):
    if sid not in pipelines or mode not in ("direct", "surveillance"):
        raise HTTPException(404)
    pipelines[sid].set_mode(mode, "manuel")
    return {"ok": True}


@app.websocket("/ws")
async def ws_endpoint(ws: WebSocket):
    # Le jeton n'est donné qu'aux pages authentifiées (voir /api/state).
    if os.getenv("APP_PASSWORD") and not secrets.compare_digest(
            ws.query_params.get("k", "").encode(), WS_TOKEN.encode()):
        await ws.close(code=4401)
        return
    await ws.accept()
    hub.clients.add(ws)
    try:
        while True:
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    finally:
        hub.clients.discard(ws)


def main() -> None:
    import uvicorn

    cfg = load_config()
    uvicorn.run(app, host=os.getenv("HOST", cfg["server"]["host"]),
                port=int(os.getenv("PORT", cfg["server"]["port"])), log_level="info")


if __name__ == "__main__":
    main()
