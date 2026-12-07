"""Une chaîne de traitement par radio : flux -> découpage -> transcription -> analyse / mode direct."""
from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Callable

import numpy as np

from .analyzer import GameAnalyzer
from .live_ai import LiveAnswerer
from .notifier import Notifier
from .stream import Chunker, StationStream, resolve_station_url
from .transcriber import Transcriber

log = logging.getLogger(__name__)

DATA = Path("data")


class StationPipeline:
    def __init__(self, station: dict, cfg: dict, transcriber: Transcriber, analyzer: GameAnalyzer,
                 notifier: Notifier, emit: Callable[[dict], None], loop: asyncio.AbstractEventLoop,
                 stt_pool: ThreadPoolExecutor):
        self.id = station["id"]
        self.name = station["name"]
        self.url = station.get("url")
        self.cfg = cfg
        self.transcriber = transcriber
        self.analyzer = analyzer
        self.notifier = notifier
        self.emit = emit
        self.loop = loop
        self.stt_pool = stt_pool
        self.mode = "surveillance"  # ou "direct"
        self.lines: deque[tuple[float, str]] = deque(maxlen=2000)
        self.songs: deque[str] = deque(maxlen=30)
        self.last_game: dict | None = None
        self.status = "démarrage"
        self.stream: StationStream | None = None
        wcfg = cfg["whisper"]
        self.chunker = Chunker(wcfg["monitor_chunk_seconds"], self._on_chunk)
        self.live = LiveAnswerer(self.name, cfg["live_ai"], self._emit_async)
        self.games_file = DATA / "jeux" / f"{self.id}.json"
        self.games: dict[str, dict] = _load_json(self.games_file, {})
        self._last_alert: tuple[str, str] | None = None
        self._stop = threading.Event()

    # --- démarrage ---------------------------------------------------------
    def start(self) -> None:
        if not self.url:
            self.url = resolve_station_url(self.name)
        if not self.url:
            self._set_status("URL du flux introuvable : ajoute-la dans config.yaml")
            return
        self.stream = StationStream(self.url, self._on_audio, self._on_title)
        self.stream.start()
        threading.Thread(target=self._analysis_loop, daemon=True, name=f"analyse:{self.id}").start()
        self._set_status("écoute")

    def stop(self) -> None:
        self._stop.set()
        if self.stream:
            self.stream.stop()

    def set_mode(self, mode: str, reason: str = "") -> None:
        if mode == self.mode:
            return
        self.mode = mode
        w = self.cfg["whisper"]
        self.chunker.set_target(w["live_chunk_seconds"] if mode == "direct" else w["monitor_chunk_seconds"])
        self.emit({"type": "mode", "station": self.id, "mode": mode, "reason": reason})

    def snapshot(self) -> dict:
        return {
            "id": self.id, "name": self.name, "mode": self.mode, "status": self.status,
            "song": self.songs[-1] if self.songs else "",
            "lines": [{"t": t, "text": x} for t, x in list(self.lines)[-60:]],
            "game": self.last_game,
            "games": list(self.games.values()),
        }

    # --- audio -------------------------------------------------------------
    def _on_audio(self, pcm: np.ndarray) -> None:
        if self.status != "écoute":
            self._set_status("écoute")
        self.chunker.feed(pcm)

    def _on_title(self, title: str) -> None:
        self.songs.append(title)
        self.emit({"type": "song", "station": self.id, "title": title, "t": time.time()})
        self._log("titres", {"t": time.time(), "title": title})

    def _on_chunk(self, audio: np.ndarray, start: float) -> None:
        # La transcription tourne dans un pool pour ne pas bloquer la lecture du flux.
        self.stt_pool.submit(self._transcribe, audio, start)

    def _transcribe(self, audio: np.ndarray, start: float) -> None:
        if np.sqrt(np.mean(audio ** 2)) < 0.003:
            return
        prompt = " ".join(x for _, x in list(self.lines)[-3:])
        try:
            text = self.transcriber.transcribe(audio, prompt)
        except Exception as e:  # noqa: BLE001
            log.warning("transcription %s : %s", self.id, e)
            return
        if not text:
            return
        self.lines.append((start, text))
        self.emit({"type": "transcript", "station": self.id, "t": start, "text": text, "mode": self.mode})
        self._log("transcription", {"t": start, "text": text})
        if self.mode == "direct":
            window = self._window(self.cfg["live_ai"]["window_seconds"])
            self.loop.call_soon_threadsafe(self.live.submit, window)

    def _window(self, seconds: float) -> str:
        cutoff = time.time() - seconds
        return "\n".join(f"[{time.strftime('%H:%M:%S', time.localtime(t))}] {x}"
                         for t, x in self.lines if t >= cutoff)

    # --- analyse locale des jeux -----------------------------------------------
    def _analysis_loop(self) -> None:
        ocfg = self.cfg["ollama"]
        every = ocfg["analyze_every_seconds"]
        while not self._stop.wait(every):
            transcript = self._window(ocfg["window_seconds"])
            if len(transcript) < 80:
                continue
            res = self.analyzer.analyze(self.name, transcript, list(self.songs), list(self.games.values()))
            if res:
                self._handle_analysis(res)

    def _handle_analysis(self, res: dict) -> None:
        res["t"] = time.time()
        self.emit({"type": "analysis", "station": self.id, "result": res})
        if not res.get("jeu_detecte") or res.get("type") == "aucun":
            if self.mode == "direct" and self.last_game and time.time() - self.last_game["t"] > 600:
                self.set_mode("surveillance", "plus de jeu détecté depuis 10 min")
            return
        self.last_game = res
        self._remember_game(res)

        key = ((res.get("nom_du_jeu") or "?").lower(), res.get("etat", ""))
        if key != self._last_alert and res.get("etat") in ("annonce", "inscriptions_ouvertes", "en_cours"):
            self._last_alert = key
            self._alert(res)

        if (self.cfg.get("auto_live") and res.get("type") == "direct_audience"
                and res.get("etat") in ("inscriptions_ouvertes", "en_cours")):
            self.set_mode("direct", f"jeu en direct : {res.get('nom_du_jeu') or 'jeu'}")
        elif res.get("etat") == "termine" and self.mode == "direct":
            self.set_mode("surveillance", "jeu terminé")

    def _alert(self, g: dict) -> None:
        labels = {"annonce": "Jeu bientôt", "inscriptions_ouvertes": "APPELS OUVERTS", "en_cours": "Jeu en cours"}
        title = f"{self.name} · {labels.get(g['etat'], g['etat'])} : {g.get('nom_du_jeu') or 'jeu'}"
        parts = [g.get("resume", "")]
        if g.get("comment_participer"):
            parts.append(f"Participer : {g['comment_participer']}")
        if g.get("quand"):
            parts.append(f"Quand : {g['quand']}")
        if g.get("sujets_recherches"):
            parts.append("À trouver : " + ", ".join(g["sujets_recherches"]))
        body = "\n".join(p for p in parts if p)
        urgent = g["etat"] == "inscriptions_ouvertes"
        self.emit({"type": "alert", "station": self.id, "title": title, "body": body,
                   "urgent": urgent, "t": time.time()})
        threading.Thread(target=self.notifier.send, args=(title, body, urgent), daemon=True).start()

    def _remember_game(self, g: dict) -> None:
        """Mémorise les jeux et leurs règles, enrichies au fil des détections."""
        name = (g.get("nom_du_jeu") or "").strip()
        if not name:
            return
        k = name.lower()
        old = self.games.get(k, {"nom_du_jeu": name, "vu": []})
        for f in ("type", "regles", "comment_participer", "gain"):
            if g.get(f) and len(g[f]) >= len(old.get(f, "")):
                old[f] = g[f]
        old["sujets_recherches"] = sorted(set(old.get("sujets_recherches", [])) | set(g.get("sujets_recherches", [])))
        old["vu"] = (old.get("vu", []) + [{"t": g["t"], "etat": g.get("etat"), "quand": g.get("quand", "")}])[-50:]
        self.games[k] = old
        _save_json(self.games_file, self.games)

    # --- utilitaires ---------------------------------------------------------
    def _set_status(self, s: str) -> None:
        self.status = s
        self.emit({"type": "status", "station": self.id, "status": s})

    async def _emit_async(self, ev: dict) -> None:
        ev.setdefault("station", self.id)
        ev["station"] = self.id
        self.emit(ev)

    def _log(self, kind: str, rec: dict) -> None:
        day = time.strftime("%Y-%m-%d")
        p = DATA / kind / self.id / f"{day}.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _load_json(p: Path, default):
    try:
        return json.loads(p.read_text(encoding="utf-8"))
    except Exception:  # noqa: BLE001
        return default


def _save_json(p: Path, data) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    tmp = p.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    tmp.replace(p)
