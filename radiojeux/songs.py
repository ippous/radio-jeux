"""Reconnaissance des chansons diffusées (façon Shazam), sans Whisper ni IA.

Ordre des sources, de la moins chère à la plus chère :
1. le titre envoyé dans le flux (métadonnées ICY), s'il ressemble à « Artiste - Titre » ;
2. sinon, une empreinte audio envoyée à AudD (https://audd.io, clé AUDD_API_TOKEN).

Beaucoup de radios (NRJ par exemple) n'envoient qu'un code interne (« 4151 - 4151 ») qui change
à chaque titre. On s'en sert comme signal « nouveau morceau » et on mémorise la réponse d'AudD pour
chaque code : un titre déjà reconnu une fois ne coûte plus aucune requête.
"""
from __future__ import annotations

import io
import json
import logging
import os
import re
import threading
import time
import unicodedata
import wave
from collections import deque
from pathlib import Path
from typing import Callable

import numpy as np
import requests

from .stream import SAMPLE_RATE

log = logging.getLogger(__name__)

DATA = Path("data")
AUDD_URL = "https://api.audd.io/"


def looks_like_real_title(raw: str) -> bool:
    """« Artiste - Titre » lisible, et pas un code interne (« 4151 - 4151 », « nrjaudio_336424 »)."""
    raw = raw.strip()
    if not raw:
        return False
    parts = [p.strip() for p in raw.split(" - ")]
    if len(parts) >= 2 and parts[0].lower() == parts[1].lower():
        return False
    letters = sum(c.isalpha() for c in raw)
    if letters < 3:
        return False
    return not re.fullmatch(r"[\w\-]*\d{3,}[\w\-]*", raw.replace(" ", ""))


def norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode().lower()
    return re.sub(r"[^a-z0-9]+", " ", s).strip()


def song_matches(song: dict, subject: str) -> bool:
    """Le sujet d'un jeu musical (titre, artiste…) correspond-il à la chanson ?"""
    n = norm(subject)
    if len(n) < 4:
        return False
    for f in ("title", "artist"):
        v = norm(song.get(f, ""))
        if len(v) >= 4 and (n in v or v in n):
            return True
    return False


class AudD:
    """Client AudD partagé entre les radios, avec un plafond de requêtes par jour."""

    def __init__(self, cfg: dict):
        self.token = os.getenv("AUDD_API_TOKEN", "").strip()
        self.max_per_day = int(cfg.get("max_requests_per_day", 300))
        self.usage_file = DATA / "audd_usage.json"
        self._lock = threading.Lock()

    @property
    def enabled(self) -> bool:
        return bool(self.token)

    def _take_budget(self) -> bool:
        with self._lock:
            day = time.strftime("%Y-%m-%d")
            try:
                usage = json.loads(self.usage_file.read_text(encoding="utf-8"))
            except Exception:  # noqa: BLE001
                usage = {}
            n = usage.get(day, 0)
            if n >= self.max_per_day:
                return False
            usage = {k: v for k, v in usage.items() if k >= time.strftime("%Y-%m-01")}
            usage[day] = n + 1
            self.usage_file.parent.mkdir(parents=True, exist_ok=True)
            self.usage_file.write_text(json.dumps(usage), encoding="utf-8")
            return True

    def recognize(self, pcm: np.ndarray | None, raw: tuple[bytes, str] | None = None) -> dict | None | bool:
        """Renvoie la chanson, None si rien n'est reconnu, False si la requête n'a pas pu se faire.
        raw : le son d'origine du flux (bien plus fiable que le PCM 16 kHz mono de Whisper)."""
        if not self.enabled or not self._take_budget():
            return False
        if raw:
            ext = {"audio/aac": "aac", "audio/aacp": "aac", "audio/ogg": "ogg"}.get(raw[1], "mp3")
            upload = (f"extrait.{ext}", raw[0], raw[1])
        else:
            buf = io.BytesIO()
            with wave.open(buf, "wb") as w:
                w.setnchannels(1)
                w.setsampwidth(2)
                w.setframerate(SAMPLE_RATE)
                w.writeframes((np.clip(pcm, -1, 1) * 32767).astype(np.int16).tobytes())
            upload = ("extrait.wav", buf.getvalue(), "audio/wav")
        try:
            r = requests.post(AUDD_URL, timeout=30,
                              data={"api_token": self.token, "return": "spotify,deezer"},
                              files={"file": upload})
            r.raise_for_status()
            js = r.json()
        except Exception as e:  # noqa: BLE001
            log.warning("AudD injoignable : %s", e)
            return False
        if js.get("status") != "success":
            log.warning("AudD : %s", js.get("error"))
            return False
        res = js.get("result")
        if not res:
            return None
        duration = ((res.get("spotify") or {}).get("duration_ms") or 0) / 1000 \
            or float((res.get("deezer") or {}).get("duration") or 0)
        return {"artist": res.get("artist", ""), "title": res.get("title", ""),
                "album": res.get("album", ""), "link": res.get("song_link", ""),
                "duration": duration, "timecode": _seconds(res.get("timecode", ""))}


def _seconds(tc: str) -> float:
    try:
        parts = [int(x) for x in tc.split(":")]
    except ValueError:
        return 0
    s = 0
    for p in parts:
        s = s * 60 + p
    return float(s)


class SongTracker:
    """Suit le morceau en cours d'une radio. Appelle on_song(song) dès qu'une chanson est reconnue,
    et on_song(None) quand on repasse à de la parole / pub / jingle."""

    def __init__(self, station_id: str, cfg: dict, audd: AudD,
                 on_song: Callable[[dict | None], None]):
        self.id = station_id
        self.cfg = cfg
        self.audd = audd
        self.on_song = on_song
        self.clip = float(cfg.get("clip_seconds", 20))
        self.delay = float(cfg.get("delay_after_change_seconds", 20))
        self.poll = float(cfg.get("poll_seconds", 0))
        # NRJ peut garder le même code pendant toute une émission, chansons comprises : passé ce
        # délai sans changement, on écoute à intervalle régulier comme pour une radio sans titre.
        self.stale = float(cfg.get("stale_code_seconds", 240))
        self._raw_since = 0.0
        self._audio: deque[np.ndarray] = deque()
        self._raw: deque[tuple[float, bytes]] = deque()
        self._raw_type = ""
        self._n = 0
        self.current: dict | None = None
        self.raw = ""
        self._pending: threading.Timer | None = None
        self._last_poll = 0.0
        # v2 : les premiers résultats (extraits 16 kHz de 12 s) étaient peu fiables.
        self.cache_file = DATA / "codes_titres" / f"{station_id}.v2.json"
        try:
            self.cache: dict[str, dict | None] = json.loads(self.cache_file.read_text(encoding="utf-8"))
        except Exception:  # noqa: BLE001
            self.cache = {}

    # --- état --------------------------------------------------------------
    @property
    def music_playing(self) -> bool:
        s = self.current
        return bool(s) and not s.get("ended") and time.time() < s.get("end", 0)

    @property
    def can_skip_speech(self) -> bool:
        """Chanson confirmée par l'audio (empreinte, ou code déjà reconnu) : on peut couper Whisper.
        Un simple titre de flux ne suffit pas (certaines radios le laissent affiché pendant la parole)."""
        return self.music_playing and self.current.get("source") != "flux"

    # --- entrées -----------------------------------------------------------
    def feed(self, pcm: np.ndarray) -> None:
        self._audio.append(pcm)
        self._n += len(pcm)
        keep = int(self.clip * SAMPLE_RATE)
        while self._audio and self._n - len(self._audio[0]) >= keep:
            self._n -= len(self._audio.popleft())
        now = time.time()
        if self.current and now >= self.current.get("end", 0) and not self.current.get("ended"):
            self.current["ended"] = True
            self.on_song(None)
        # Radio sans titre dans son flux, ou code figé depuis longtemps : on interroge AudD à
        # intervalle régulier, seulement quand aucun morceau n'est en cours.
        stale = not self.raw or now - self._raw_since >= self.stale
        if (self.poll > 0 and stale and self.audd.enabled and not self.music_playing
                and not self._pending and now - self._last_poll >= self.poll):
            self._last_poll = now
            self._schedule(0, None)

    def feed_raw(self, data: bytes, content_type: str) -> None:
        now = time.time()
        self._raw.append((now, data))
        self._raw_type = content_type
        while self._raw and self._raw[0][0] < now - self.clip:
            self._raw.popleft()

    def _raw_clip(self) -> tuple[bytes, str] | None:
        if not self._raw or time.time() - self._raw[-1][0] > 5 or self._raw[-1][0] - self._raw[0][0] < self.clip * 0.6:
            return None
        return b"".join(d for _, d in self._raw), self._raw_type

    def on_icy_title(self, raw: str) -> None:
        raw = raw.strip()
        if raw == self.raw:
            return
        self.raw = raw
        self._raw_since = time.time()
        if self._pending:
            self._pending.cancel()
            self._pending = None
        if looks_like_real_title(raw):
            artist, _, title = raw.partition(" - ")
            self._set({"artist": artist.strip(), "title": (title or artist).strip(), "source": "flux",
                       "duration": 0, "timecode": 0}, by_code=False)
            return
        # Code interne : nouveau morceau, mais on ne sait pas encore lequel.
        self._end_current()
        if raw in self.cache:
            known = self.cache[raw]
            if known:
                self._set({**known, "source": "mémoire", "timecode": 0}, by_code=True)
            return
        if self.audd.enabled:
            self._schedule(self.delay, raw)

    # --- reconnaissance --------------------------------------------------------
    def _schedule(self, delay: float, code: str | None) -> None:
        t = self._pending = threading.Timer(delay, self._recognize, args=(code,))
        t.daemon = True
        t.start()

    def _recognize(self, code: str | None) -> None:
        self._pending = None
        if code is not None and code != self.raw:
            return  # le morceau a déjà changé
        if self._n < SAMPLE_RATE * min(self.clip, 6):
            return
        pcm = np.concatenate(list(self._audio))
        if np.sqrt(np.mean(pcm ** 2)) < 0.01:
            return
        res = self.audd.recognize(pcm, self._raw_clip())
        if res is False:
            return
        if code is not None:
            self.cache[code] = ({k: res[k] for k in ("artist", "title", "album", "link", "duration")}
                                if res else None)
            self.cache_file.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.cache_file.with_suffix(".tmp")
            tmp.write_text(json.dumps(self.cache, ensure_ascii=False, indent=1), encoding="utf-8")
            tmp.replace(self.cache_file)
            if code != self.raw:
                return
        if res:
            # L'extrait a été pris il y a clip/2 secondes en moyenne.
            res["timecode"] = res.get("timecode", 0) + self.clip / 2
            self._set({**res, "source": "empreinte"}, by_code=code is not None)

    def _set(self, song: dict, by_code: bool) -> None:
        now = time.time()
        dur = song.get("duration") or 0
        if by_code:
            # Le code suivant du flux marquera la fin du morceau ; la durée sert de garde-fou.
            end = now + (max(20, dur - song.get("timecode", 0)) + 30 if dur else 8 * 60)
        elif dur:
            end = now + max(20, dur - song.get("timecode", 0))
        else:
            end = now + 150
        if self.current and not self.current.get("ended") and _same(self.current, song):
            self.current["end"] = max(self.current["end"], end)
            return
        self.current = {**song, "t": now, "end": end}
        self.on_song(self.current)

    def _end_current(self) -> None:
        if self.current and not self.current.get("ended"):
            self.current["ended"] = True
            self.current["end"] = time.time()
            self.on_song(None)

    def stop(self) -> None:
        if self._pending:
            self._pending.cancel()


def _same(a: dict, b: dict) -> bool:
    return norm(a.get("title", "")) == norm(b.get("title", "")) and norm(a.get("artist", "")) == norm(b.get("artist", ""))


def label(song: dict) -> str:
    return f"{song.get('artist', '')} – {song.get('title', '')}".strip(" –")
