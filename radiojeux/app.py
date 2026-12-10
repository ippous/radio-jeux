"""Point d'entrée : lance les radios et sert l'interface web (transcription en direct, jeux, alertes)."""
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import secrets
import time
import unicodedata
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path

import requests
import yaml
from fastapi import Depends, FastAPI, HTTPException, WebSocket, WebSocketDisconnect, status
from fastapi.responses import FileResponse, PlainTextResponse, StreamingResponse
from fastapi.security import HTTPBasic, HTTPBasicCredentials

from pydantic import BaseModel

from . import history
from .analyzer import GameAnalyzer
from .notifier import Notifier
from .songs import AudD
from .pipeline import StationPipeline, _load_json, _save_json
from .stream import UA, ffmpeg_path, probe_stream, search_stations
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
STATIONS_FILE = Path("data/stations.json")
NAMES_FILE = Path("data/noms_radios.json")  # pour nommer l'historique des radios retirées


class Ctx:
    """Objets partagés, créés au démarrage."""
    cfg: dict
    transcriber: Transcriber
    analyzer: GameAnalyzer
    notifier: Notifier
    stt_pool: ThreadPoolExecutor
    audd: AudD


ctx = Ctx()


def saved_stations() -> list[dict]:
    """Radios à afficher au démarrage. "enabled": false = radio arrêtée (gardée dans la liste)."""
    return _load_json(STATIONS_FILE, None) or [s for s in ctx.cfg["stations"] if s.get("enabled")]


def persist_stations() -> None:
    _save_json(STATIONS_FILE, [{"id": p.id, "name": p.name, "url": p.url, "enabled": not p.stopped}
                               for p in pipelines.values()])


async def start_station(st: dict, run: bool = True) -> StationPipeline:
    p = StationPipeline(st, ctx.cfg, ctx.transcriber, ctx.analyzer, ctx.notifier, hub.emit, hub.loop, ctx.stt_pool,
                        ctx.audd)
    pipelines[p.id] = p
    if not run:
        p.mark_stopped()
        return p
    names = _load_json(NAMES_FILE, {})
    if names.get(p.id) != p.name:
        names[p.id] = p.name
        _save_json(NAMES_FILE, names)
    await asyncio.to_thread(p.start)
    return p


def slug(name: str) -> str:
    base = re.sub(r"[^a-z0-9]+", "-", unicodedata.normalize("NFKD", name).encode("ascii", "ignore")
                  .decode().lower()).strip("-")[:30] or "radio"
    sid, i = base, 2
    while sid in pipelines:
        sid, i = f"{base}-{i}", i + 1
    return sid


@asynccontextmanager
async def lifespan(_app: FastAPI):
    cfg = ctx.cfg = load_config()
    hub.loop = asyncio.get_running_loop()
    w = cfg["whisper"]
    ctx.transcriber = await asyncio.to_thread(Transcriber, w["model"], w["device"], w["compute_type"])
    ctx.analyzer = GameAnalyzer(os.getenv("OLLAMA_HOST", cfg["ollama"]["host"]), cfg["ollama"]["model"])
    asyncio.get_running_loop().run_in_executor(None, ctx.analyzer.ensure_model)
    notifier = ctx.notifier = Notifier(cfg.get("notifications") if isinstance(cfg.get("notifications"), dict) else {})
    ctx.audd = AudD(cfg.get("songs") or {})
    if not ctx.audd.enabled:
        log.info("AUDD_API_TOKEN vide : seuls les titres envoyés en clair par les radios seront affichés.")
    ctx.stt_pool = ThreadPoolExecutor(max_workers=int(os.getenv("STT_WORKERS", "1")))
    for st in saved_stations():
        await start_station(st, run=st.get("enabled", True) is not False)
    log.info("Radios actives : %s", ", ".join(k for k, p in pipelines.items() if not p.stopped) or "aucune")
    if not os.getenv("APP_PASSWORD"):
        log.warning("APP_PASSWORD vide : l'interface est ouverte à tous !")
    if not os.getenv("ANTHROPIC_API_KEY"):
        log.warning("ANTHROPIC_API_KEY vide : le mode participation ne pourra pas proposer de réponses.")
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


def running(sid: str) -> StationPipeline:
    p = pipelines.get(sid)
    if not p:
        raise HTTPException(404)
    if p.stopped:
        raise HTTPException(409, "Le traitement de cette radio est arrêté : relance-le d'abord.")
    return p


@app.post("/api/stations/{sid}/stop", dependencies=[Depends(check_auth)])
async def stop_station(sid: str):
    """Arrête le traitement de la radio (flux, transcription, analyse, IA cloud) sans la retirer.
    L'arrêt est mémorisé : la radio reste arrêtée après un redémarrage de l'appli."""
    p = pipelines.get(sid)
    if not p:
        raise HTTPException(404)
    if not p.stopped:
        await asyncio.to_thread(p.stop, "arrêt manuel")
        persist_stations()
    hub.emit({"type": "stations"})
    return p.snapshot()


@app.post("/api/stations/{sid}/start", dependencies=[Depends(check_auth)])
async def restart_station(sid: str):
    """Relance une radio arrêtée (nouvelle chaîne de traitement ; jeux connus et historique conservés)."""
    old = pipelines.get(sid)
    if not old:
        raise HTTPException(404)
    if not old.stopped:
        return old.snapshot()
    p = await start_station({"id": old.id, "name": old.name, "url": old.url})
    p._log("evenements", {"type": "traitement", "on": True, "reason": "relance manuelle", "t": time.time()})
    persist_stations()
    hub.emit({"type": "stations"})
    return p.snapshot()


@app.post("/api/stations/{sid}/mode/{mode}", dependencies=[Depends(check_auth)])
async def set_mode(sid: str, mode: str):
    if mode not in ("direct", "surveillance"):
        raise HTTPException(404)
    running(sid)
    pipelines[sid].set_mode(mode, "manuel")
    return {"ok": True}


@app.post("/api/stations/{sid}/participation/{state}", dependencies=[Depends(check_auth)])
async def set_participation(sid: str, state: str, minutes: float | None = None):
    """Seul interrupteur de l'IA cloud : on (ou prolonger) / off."""
    if state not in ("on", "off"):
        raise HTTPException(404)
    running(sid)
    if minutes is not None and not 1 <= minutes <= 60:
        raise HTTPException(422, "minutes : entre 1 et 60")
    pipelines[sid].set_participation(state == "on", "manuel", minutes)
    return {"ok": True, "until": pipelines[sid].participation_until}


# --- écoute dans le navigateur ------------------------------------------------------
# Le flux passe par l'appli : la page est en HTTPS alors que beaucoup de radios
# diffusent en HTTP (contenu mixte bloqué par les navigateurs), et cela évite CORS.
# Rien n'est joué tant que l'utilisateur n'appuie pas sur « Écouter ».
MAX_LISTENERS = int(os.getenv("MAX_LISTENERS", "3"))
listeners = 0
PASS_TYPES = ("audio/mpeg", "audio/mp3", "audio/aac", "audio/aacp", "audio/x-aac", "audio/ogg", "application/ogg")


async def _passthrough(r):
    """Relaie les octets du flux tel quel (pas de réencodage)."""
    it = r.iter_content(16384)
    try:
        while True:
            chunk = await asyncio.to_thread(next, it, None)
            if not chunk:
                break
            yield chunk
    finally:
        await asyncio.to_thread(r.close)


async def _transcode(url: str):
    """HLS ou format exotique : ffmpeg le convertit en MP3 lisible partout."""
    proc = await asyncio.create_subprocess_exec(
        ffmpeg_path(), "-hide_banner", "-loglevel", "error", "-user_agent", UA, "-i", url,
        "-vn", "-c:a", "libmp3lame", "-b:a", "128k", "-f", "mp3", "pipe:1",
        stdout=asyncio.subprocess.PIPE, stdin=asyncio.subprocess.DEVNULL)
    try:
        while chunk := await proc.stdout.read(16384):
            yield chunk
    finally:
        if proc.returncode is None:
            proc.kill()
        await proc.wait()


async def _counted(gen):
    global listeners
    try:
        async for chunk in gen:
            yield chunk
    finally:
        listeners -= 1


@app.get("/api/stations/{sid}/listen", dependencies=[Depends(check_auth)])
async def listen(sid: str):
    global listeners
    p = pipelines.get(sid)
    if not p:
        raise HTTPException(404)
    if listeners >= MAX_LISTENERS:
        raise HTTPException(429, "Trop d'écoutes simultanées.")
    headers = {"Cache-Control": "no-store", "X-Accel-Buffering": "no"}
    gen, media = None, "audio/mpeg"
    if ".m3u8" not in p.url.lower():
        try:
            r = await asyncio.to_thread(requests.get, p.url, stream=True, timeout=15,
                                        headers={"User-Agent": UA})
            r.raise_for_status()
        except Exception as e:  # noqa: BLE001
            raise HTTPException(502, f"Flux injoignable : {e}") from e
        ctype = r.headers.get("content-type", "").split(";")[0].strip().lower()
        if ctype in PASS_TYPES:
            r.raw.decode_content = True
            gen, media = _passthrough(r), ("audio/aac" if "aac" in ctype else ctype)
        else:
            r.close()
    if gen is None:
        gen = _transcode(p.url)
    listeners += 1
    return StreamingResponse(_counted(gen), media_type=media, headers=headers)


# --- sélecteur de radios ------------------------------------------------------
class StationIn(BaseModel):
    name: str
    url: str


@app.get("/api/radios/search", dependencies=[Depends(check_auth)])
async def radios_search(q: str = ""):
    try:
        return await asyncio.to_thread(search_stations, q)
    except Exception as e:  # noqa: BLE001
        raise HTTPException(502, f"Annuaire radio-browser injoignable : {e}") from e


@app.post("/api/radios/probe", dependencies=[Depends(check_auth)])
async def radios_probe(st: StationIn):
    return await asyncio.to_thread(probe_stream, st.url)


@app.post("/api/stations", dependencies=[Depends(check_auth)])
async def add_station(st: StationIn):
    if any(p.url == st.url for p in pipelines.values()):
        raise HTTPException(409, "Cette radio est déjà écoutée.")
    res = await asyncio.to_thread(probe_stream, st.url)
    if not res["ok"]:
        raise HTTPException(422, f"Flux illisible : {res['error']}")
    p = await start_station({"id": slug(st.name), "name": st.name.strip()[:60], "url": st.url})
    persist_stations()
    hub.emit({"type": "stations"})
    return p.snapshot()


@app.delete("/api/stations/{sid}", dependencies=[Depends(check_auth)])
async def remove_station(sid: str):
    p = pipelines.pop(sid, None)
    if not p:
        raise HTTPException(404)
    await asyncio.to_thread(p.stop)
    persist_stations()
    hub.emit({"type": "stations"})
    return {"ok": True}


# --- historique -------------------------------------------------------------------
@app.get("/api/history", dependencies=[Depends(check_auth)])
async def history_index():
    names = {**_load_json(NAMES_FILE, {}), **{p.id: p.name for p in pipelines.values()}}
    return [{"id": sid, "name": names.get(sid, sid), "dates": history.dates(sid)}
            for sid in sorted(set(history.stations_with_history()) | set(names))]


@app.get("/api/history/{sid}/{date}", dependencies=[Depends(check_auth)])
async def history_day(sid: str, date: str, detections: bool = False, q: str = ""):
    return await asyncio.to_thread(history.day, sid, date, detections, q)


@app.get("/api/history/{sid}/{date}/export", dependencies=[Depends(check_auth)])
async def history_txt(sid: str, date: str):
    text = await asyncio.to_thread(history.as_text, sid, date)
    return PlainTextResponse(text, headers={"Content-Disposition": f'attachment; filename="{sid}-{date}.txt"'})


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
