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
from .notifier import Notifier, game_actions
from .songs import AudD, SongTracker, label, song_matches
from .stream import Chunker, StationStream, resolve_station_url
from .transcriber import Transcriber

log = logging.getLogger(__name__)

DATA = Path("data")


class StationPipeline:
    def __init__(self, station: dict, cfg: dict, transcriber: Transcriber, analyzer: GameAnalyzer,
                 notifier: Notifier, emit: Callable[[dict], None], loop: asyncio.AbstractEventLoop,
                 stt_pool: ThreadPoolExecutor, audd: AudD | None = None):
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
        self.mode = "surveillance"  # ou "direct" (transcription rapide, toujours locale)
        # Mode participation : seul cas où l'IA cloud est appelée. Activé uniquement à la main,
        # coupé tout seul à l'échéance, à la fin du jeu ou au retour en surveillance.
        self.participation_until: float | None = None
        self._participation_timer: threading.Timer | None = None
        self.lines: deque[tuple[float, str]] = deque(maxlen=2000)
        self.songs: deque[str] = deque(maxlen=30)
        scfg = self.songs_cfg = cfg.get("songs") or {}
        self.tracker = SongTracker(self.id, scfg, audd or AudD(scfg), self._on_song)
        self._song_alerts: set[tuple[str, str]] = set()
        self._analyzed_upto = 0.0
        self.last_game: dict | None = None
        self.status = "démarrage"
        self.stream: StationStream | None = None
        wcfg = cfg["whisper"]
        self.chunker = Chunker(wcfg["monitor_chunk_seconds"], self._on_chunk)
        self.live = LiveAnswerer(self.name, cfg["live_ai"], self._emit_async)
        self.games_file = DATA / "jeux" / f"{self.id}.json"
        self.games: dict[str, dict] = _load_json(self.games_file, {})
        self._last_alert: tuple[str, str] | None = None
        self._reminders: dict[str, threading.Timer] = {}
        self._stop = threading.Event()

    # --- démarrage ---------------------------------------------------------
    def start(self) -> None:
        if not self.url:
            self.url = resolve_station_url(self.name)
        if not self.url:
            self._set_status("URL du flux introuvable : ajoute-la dans config.yaml")
            return
        self.stream = StationStream(self.url, self._on_audio, self._on_title, self.tracker.feed_raw)
        self.stream.start()
        threading.Thread(target=self._analysis_loop, daemon=True, name=f"analyse:{self.id}").start()
        self._set_status("écoute")

    @property
    def stopped(self) -> bool:
        return self._stop.is_set()

    def stop(self, reason: str = "") -> None:
        """Arrête tout le traitement de cette radio : flux, reconnaissance des chansons,
        transcription, analyse locale, IA cloud et rappels. L'objet n'est pas réutilisable :
        pour relancer la radio, on en crée un nouveau."""
        if self._stop.is_set():
            return
        self._stop.set()
        self.set_participation(False, "radio arrêtée")
        for t in self._reminders.values():
            t.cancel()
        self._reminders.clear()
        self.tracker.stop()
        if self.stream:
            self.stream.stop()
        self._set_status("arrêtée")
        if reason:
            ev = {"type": "traitement", "station": self.id, "on": False, "reason": reason, "t": time.time()}
            self.emit(ev)
            self._log("evenements", ev)

    def mark_stopped(self) -> None:
        """Radio enregistrée comme arrêtée : on la garde dans la liste sans rien lancer."""
        self._stop.set()
        self.status = "arrêtée"

    def set_mode(self, mode: str, reason: str = "") -> None:
        if mode == "surveillance":
            self.set_participation(False, reason)
        if mode == self.mode:
            return
        self.mode = mode
        w = self.cfg["whisper"]
        self.chunker.set_target(w["live_chunk_seconds"] if mode == "direct" else w["monitor_chunk_seconds"])
        ev = {"type": "mode", "station": self.id, "mode": mode, "reason": reason, "t": time.time()}
        self.emit(ev)
        self._log("evenements", ev)

    @property
    def participating(self) -> bool:
        return self.participation_until is not None and time.time() < self.participation_until

    def set_participation(self, on: bool, reason: str = "", minutes: float | None = None) -> None:
        """Active (ou prolonge) / coupe le mode participation, le seul qui appelle l'IA cloud."""
        if self._participation_timer:
            self._participation_timer.cancel()
            self._participation_timer = None
        if not on:
            if self.participation_until is None:
                return
            self.participation_until = None
        else:
            minutes = minutes or float(self.cfg["live_ai"].get("participation_minutes", 15))
            self.participation_until = time.time() + minutes * 60
            t = self._participation_timer = threading.Timer(minutes * 60, self._participation_expired)
            t.daemon = True
            t.start()
            self.set_mode("direct", "mode participation")
        ev = {"type": "participation", "station": self.id, "on": on, "until": self.participation_until,
              "reason": reason, "t": time.time()}
        self.emit(ev)
        self._log("evenements", ev)

    def _participation_expired(self) -> None:
        self._participation_timer = None
        self.set_participation(False, "temps écoulé")

    def snapshot(self) -> dict:
        return {
            "id": self.id, "name": self.name, "url": self.url, "mode": self.mode, "stopped": self.stopped,
            "participation_until": self.participation_until if self.participating else None, "status": self.status,
            "song": label(self.tracker.current) if self.tracker.music_playing and not self.stopped else "",
            "lines": [{"t": t, "text": x} for t, x in list(self.lines)[-60:]],
            "game": self.last_game,
            "games": list(self.games.values()),
        }

    # --- audio -------------------------------------------------------------
    def _on_audio(self, pcm: np.ndarray) -> None:
        if self._stop.is_set():
            return
        if self.status != "écoute":
            self._set_status("écoute")
        self.tracker.feed(pcm)
        self.chunker.feed(pcm)

    def _on_title(self, raw: str) -> None:
        # Titre brut du flux : parfois « Artiste - Titre », parfois un code interne (NRJ).
        log.debug("%s : titre du flux %r", self.id, raw)
        self.tracker.on_icy_title(raw)

    def _on_song(self, song: dict | None) -> None:
        if self._stop.is_set():
            return
        if not song:
            self.emit({"type": "song_end", "station": self.id, "t": time.time()})
            return
        name = label(song)
        self.songs.append(name)
        ev = {"type": "song", "station": self.id, "title": name, "artist": song.get("artist", ""),
              "song_title": song.get("title", ""), "link": song.get("link", ""),
              "source": song.get("source", ""), "t": time.time()}
        self.emit(ev)
        self._log("titres", {k: v for k, v in ev.items() if k not in ("type", "station")})
        self._check_music_games(song)

    def _check_music_games(self, song: dict) -> None:
        """Jeux musicaux : alerte quand un titre ou un artiste guetté passe à l'antenne, et quand il
        ne manque plus qu'une chanson pour finir un jeu qui en demande N."""
        games = dict(self.games)
        if self.last_game and self.last_game.get("type") == "musical":
            name = (self.last_game.get("nom_du_jeu") or "").lower()
            k = next((k for k, g in games.items() if (g.get("nom_du_jeu") or "").lower() == name), name)
            games[k] = {**games.get(k, {}), **self.last_game}
        now = time.time()
        for key, g in games.items():
            if g.get("type") != "musical":
                continue
            name = g.get("nom_du_jeu") or "jeu musical"
            prog = self._progress(key)
            subjects = [x for x in g.get("sujets_recherches") or [] if x.strip()]
            changed = False
            for subject in subjects:
                if not song_matches(song, subject):
                    continue
                if subject not in prog["trouves"]:
                    prog["trouves"][subject] = label(song)
                    changed = True
                akey = (key, label(song).lower())
                if akey not in self._song_alerts:
                    self._song_alerts.add(akey)
                    body = f"Jeu « {name} » : « {subject} » est à l'antenne."
                    if g.get("comment_participer"):
                        body += f"\nParticiper : {g['comment_participer']}"
                    self._send_alert(f"{self.name} · ♪ {label(song)} passe maintenant !", body, True, g)
            n = len(subjects) if len(subjects) >= 2 else int(g.get("nombre_chansons") or -1)
            if not subjects and n >= 2 and now - _last_seen(g) < 30 * 60 and _last_state(g) != "termine":
                # Jeu « reconnaître N chansons » sans liste : on compte les chansons diffusées
                # depuis que le jeu est à l'antenne.
                if label(song) not in prog["chansons"]:
                    prog["chansons"].append(label(song))
                    changed = True
            found = len(prog["trouves"]) if subjects else len(prog["chansons"])
            if changed:
                self._save_progress(key, prog)
            if n >= 2 and found == n - 1 and not prog.get("alerte_n_1"):
                prog["alerte_n_1"] = True
                self._save_progress(key, prog)
                if subjects:
                    missing = [x for x in subjects if x not in prog["trouves"]]
                    lines = [f"✓ {x} ({prog['trouves'][x]})" for x in subjects if x in prog["trouves"]]
                    body = f"Il manque : « {missing[0]} »\n" + "\n".join(lines)
                else:
                    body = "Chansons reconnues :\n" + "\n".join(f"✓ {x}" for x in prog["chansons"])
                if g.get("comment_participer"):
                    body += f"\nParticiper : {g['comment_participer']}"
                self._send_alert(f"{self.name} · {name} : {n - 1}/{n} chansons, plus qu'une !", body, True, g)

    def _progress(self, key: str) -> dict:
        """Avancement d'un jeu musical pour aujourd'hui (repart à zéro chaque jour)."""
        day = time.strftime("%Y-%m-%d")
        g = self.games.get(key)
        p = (g or {}).get("progression") or {}
        if p.get("jour") != day:
            p = {"jour": day, "trouves": {}, "chansons": [], "alerte_n_1": False}
        return p

    def _save_progress(self, key: str, prog: dict) -> None:
        if key in self.games:
            self.games[key]["progression"] = prog
            _save_json(self.games_file, self.games)

    def _on_chunk(self, audio: np.ndarray, start: float) -> None:
        # Pendant une chanson reconnue, pas de transcription : le titre suffit, et Whisper
        # consomme beaucoup de CPU pour rien.
        cur = self.tracker.current
        if (self.songs_cfg.get("skip_transcription_during_music", True) and self.tracker.can_skip_speech
                and cur and cur["t"] <= start):
            return
        if self._stop.is_set():
            return
        # La transcription tourne dans un pool pour ne pas bloquer la lecture du flux.
        self.stt_pool.submit(self._transcribe, audio, start)

    def _transcribe(self, audio: np.ndarray, start: float) -> None:
        # Morceaux encore en file d'attente quand la radio a été arrêtée : ignorés.
        if self._stop.is_set() or np.sqrt(np.mean(audio ** 2)) < 0.003:
            return
        prompt = " ".join(x for _, x in list(self.lines)[-3:])
        try:
            text = self.transcriber.transcribe(audio, prompt)
        except Exception as e:  # noqa: BLE001
            log.warning("transcription %s : %s", self.id, e)
            return
        if not text or self._stop.is_set():
            return
        self.lines.append((start, text))
        self.emit({"type": "transcript", "station": self.id, "t": start, "text": text, "mode": self.mode})
        self._log("transcription", {"t": start, "text": text})
        if self.mode == "direct" and self.participating:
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
            # Rien de neuf à l'antenne depuis la dernière analyse (chanson en cours) : on n'appelle
            # pas l'IA locale, qui coûte cher en CPU.
            newest = self.lines[-1][0] if self.lines else 0
            if newest <= self._analyzed_upto:
                continue
            self._analyzed_upto = newest
            res = self.analyzer.analyze(self.name, transcript, list(self.songs), list(self.games.values()))
            if res and not self._stop.is_set():
                self._handle_analysis(res)

    def _handle_analysis(self, res: dict) -> None:
        res["t"] = time.time()
        self.emit({"type": "analysis", "station": self.id, "result": res})
        if not res.get("jeu_detecte") or res.get("type") == "aucun":
            if (self.mode == "direct" and not self.participating and self.last_game
                    and time.time() - self.last_game["t"] > 600):
                self.set_mode("surveillance", "plus de jeu détecté depuis 10 min")
            return
        self.last_game = res
        self._remember_game(res)
        self._log("evenements", {"type": "analysis", "t": res["t"], "result": res})
        self._schedule_reminder(res)

        key = ((res.get("nom_du_jeu") or "?").lower(), res.get("etat", ""))
        if key != self._last_alert and res.get("etat") in ("annonce", "inscriptions_ouvertes", "en_cours"):
            self._last_alert = key
            self._alert(res)

        if (self.cfg.get("auto_live") and res.get("type") == "direct_audience"
                and res.get("etat") in ("inscriptions_ouvertes", "en_cours")):
            self.set_mode("direct", f"jeu en direct : {res.get('nom_du_jeu') or 'jeu'}")
        elif res.get("etat") == "termine" and self.mode == "direct":
            if self.participating:
                # L'IA locale peut se tromper : on laisse 2 min de marge avant de couper l'IA cloud.
                left = (self.participation_until - time.time()) / 60
                if left > 2:
                    self.set_participation(True, "jeu terminé : arrêt dans 2 min", minutes=2)
            else:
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
        urgent = g["etat"] in ("inscriptions_ouvertes", "en_cours")
        self._send_alert(title, body, urgent, g)

    def _send_alert(self, title: str, body: str, urgent: bool, g: dict) -> None:
        actions = game_actions(g, self.notifier.public_url, self.id)
        ev = {"type": "alert", "station": self.id, "title": title, "body": body, "urgent": urgent,
              "t": time.time(), "actions": [{"label": a, "url": u} for a, u in actions]}
        self.emit(ev)
        self._log("evenements", ev)
        threading.Thread(target=self.notifier.send, args=(title, body, urgent, actions), daemon=True).start()

    def _schedule_reminder(self, g: dict) -> None:
        """Pour un jeu annoncé à une heure précise : rappel 2 min avant, puis à l'heure."""
        if g.get("etat") != "annonce":
            return
        at = _target_time(g)
        if not at:
            return
        name = g.get("nom_du_jeu") or "jeu"
        for before, label in ((120, "dans 2 minutes"), (0, "maintenant")):
            when = at - before
            key = f"{name.lower()}@{int(at) // 60}:{before}"
            delay = when - time.time()
            if delay < 0 or key in self._reminders:
                continue
            title = f"{self.name} · Rappel : {name} {label}"
            body = "Prépare-toi à jouer." + (f"\nParticiper : {g['comment_participer']}" if g.get("comment_participer") else "")
            t = threading.Timer(delay, self._send_alert, args=(title, body, True, g))
            t.daemon = True
            t.start()
            self._reminders[key] = t
        self.emit({"type": "reminder", "station": self.id, "game": name, "at": at})

    def _remember_game(self, g: dict) -> None:
        """Mémorise les jeux et leurs règles, enrichies au fil des détections."""
        name = (g.get("nom_du_jeu") or "").strip()
        if not name:
            return
        k = name.lower()
        old = self.games.get(k, {"nom_du_jeu": name, "vu": []})
        for f in ("type", "regles", "comment_participer", "gain", "telephone", "sms_numero", "sms_mot_cle"):
            if g.get(f) and len(g[f]) >= len(old.get(f, "")):
                old[f] = g[f]
        if isinstance(g.get("nombre_chansons"), int) and g["nombre_chansons"] >= 2:
            old["nombre_chansons"] = g["nombre_chansons"]
        old["sujets_recherches"] = sorted(set(old.get("sujets_recherches", [])) | set(g.get("sujets_recherches", [])))
        old["vu"] = (old.get("vu", []) + [{"t": g["t"], "etat": g.get("etat"), "quand": g.get("quand", "")}])[-50:]
        self.games[k] = old
        _save_json(self.games_file, self.games)

    # --- utilitaires ---------------------------------------------------------
    def _set_status(self, s: str) -> None:
        self.status = s
        self.emit({"type": "status", "station": self.id, "status": s})

    async def _emit_async(self, ev: dict) -> None:
        ev["station"] = self.id
        self.emit(ev)
        if ev["type"] in ("answer_end", "answer_error"):
            self._log("evenements", {**ev, "t": time.time()})

    def _log(self, kind: str, rec: dict) -> None:
        day = time.strftime("%Y-%m-%d")
        p = DATA / kind / self.id / f"{day}.jsonl"
        p.parent.mkdir(parents=True, exist_ok=True)
        with p.open("a", encoding="utf-8") as f:
            f.write(json.dumps(rec, ensure_ascii=False) + "\n")


def _last_seen(g: dict) -> float:
    vu = g.get("vu") or []
    return max([v.get("t", 0) for v in vu] + [g.get("t", 0)])


def _last_state(g: dict) -> str:
    vu = g.get("vu") or []
    return g.get("etat") or (vu[-1].get("etat", "") if vu else "")


def _target_time(g: dict) -> float | None:
    """Heure (epoch) du jeu annoncé, d'après "dans_minutes" ou "heure_prevue"."""
    now = time.time()
    m = g.get("dans_minutes")
    if isinstance(m, int) and 0 < m <= 180:
        return now + m * 60
    hp = (g.get("heure_prevue") or "").strip().replace("h", ":")
    try:
        hh, mm = (int(x) for x in hp.split(":")[:2])
    except ValueError:
        return None
    lt = time.localtime(now)
    at = time.mktime((lt.tm_year, lt.tm_mon, lt.tm_mday, hh, mm, 0, 0, 0, -1))
    if at < now - 60:
        at += 86400
    return at if at - now <= 12 * 3600 else None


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
