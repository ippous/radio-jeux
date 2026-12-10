"""Lecture d'un flux radio : audio décodé en PCM 16 kHz mono, sans aucune sortie son,
plus le titre en cours (métadonnées ICY) quand la radio le diffuse."""
from __future__ import annotations

import logging
import shutil
import subprocess
import threading
import time
from typing import Callable

import numpy as np
import requests

log = logging.getLogger(__name__)

SAMPLE_RATE = 16000
UA = "radio-jeux/0.1"
RADIO_BROWSER = "https://de1.api.radio-browser.info"


def resolve_station_url(name: str) -> str | None:
    """Cherche l'URL du flux d'une radio française sur radio-browser.info."""
    try:
        r = requests.get(
            f"{RADIO_BROWSER}/json/stations/search",
            params={"name": name, "countrycode": "FR", "order": "votes",
                    "reverse": "true", "limit": 10, "hidebroken": "true"},
            headers={"User-Agent": UA}, timeout=10,
        )
        r.raise_for_status()
        candidates = r.json()
    except Exception as e:  # noqa: BLE001
        log.warning("radio-browser indisponible pour %s : %s", name, e)
        return None
    exact = [c for c in candidates if c.get("name", "").strip().lower() == name.lower()]
    for c in exact + candidates:
        url = c.get("url_resolved") or c.get("url")
        if url:
            return url
    return None


def search_stations(query: str, limit: int = 30) -> list[dict]:
    """Recherche des radios françaises sur radio-browser.info (pour le sélecteur)."""
    params = {"countrycode": "FR", "order": "votes", "reverse": "true", "limit": limit,
              "hidebroken": "true"}
    if query.strip():
        params["name"] = query.strip()
    r = requests.get(f"{RADIO_BROWSER}/json/stations/search", params=params,
                     headers={"User-Agent": UA}, timeout=10)
    r.raise_for_status()
    out, seen = [], set()
    for c in r.json():
        url = c.get("url_resolved") or c.get("url")
        if not url or url in seen:
            continue
        seen.add(url)
        out.append({"name": c.get("name", "").strip(), "url": url, "codec": c.get("codec", ""),
                    "bitrate": c.get("bitrate", 0), "favicon": c.get("favicon", ""),
                    "tags": c.get("tags", ""), "votes": c.get("votes", 0),
                    "ok": bool(c.get("lastcheckok", 1))})
    return out


def probe_stream(url: str, seconds: float = 6) -> dict:
    """Vérifie qu'un flux est lisible : on télécharge quelques secondes et on les décode avec ffmpeg."""
    try:
        proc = subprocess.run(
            [ffmpeg_path(), "-hide_banner", "-loglevel", "error", "-t", str(seconds), "-i", url,
             "-vn", "-ac", "1", "-ar", str(SAMPLE_RATE), "-f", "s16le", "pipe:1"],
            capture_output=True, timeout=seconds + 20,
        )
        decoded = len(proc.stdout) / 2 / SAMPLE_RATE
        if decoded >= seconds * 0.5:
            return {"ok": True, "seconds": round(decoded, 1)}
        return {"ok": False, "error": (proc.stderr.decode(errors="replace").strip()[:200]
                                       or "aucun son décodé")}
    except subprocess.TimeoutExpired:
        return {"ok": False, "error": "délai dépassé"}
    except Exception as e:  # noqa: BLE001
        return {"ok": False, "error": str(e)[:200]}


def ffmpeg_path() -> str:
    p = shutil.which("ffmpeg")
    if not p:
        raise RuntimeError(
            "ffmpeg introuvable. Installe-le (Windows : winget install Gyan.FFmpeg) puis rouvre le terminal.")
    return p


class StationStream:
    """Lit un flux en continu (reconnexion automatique) et appelle :
    - on_audio(np.ndarray float32) avec des blocs de ~0,5 s
    - on_title(str) quand le titre diffusé change
    - on_raw(bytes, content_type) avec le son d'origine (flux Icecast/Shoutcast), pour la reconnaissance
    """

    def __init__(self, url: str, on_audio: Callable[[np.ndarray], None],
                 on_title: Callable[[str], None] | None = None,
                 on_raw: Callable[[bytes, str], None] | None = None):
        self.url = url
        self.on_audio = on_audio
        self.on_title = on_title or (lambda t: None)
        self.on_raw = on_raw or (lambda b, c: None)
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None
        self._proc: subprocess.Popen | None = None
        self._resp = None
        self._last_title = ""

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True, name=f"stream:{self.url}")
        self._thread.start()

    def stop(self) -> None:
        """Arrêt immédiat : coupe la connexion au flux et ffmpeg sans attendre la prochaine lecture."""
        self._stop.set()
        proc, resp = self._proc, self._resp
        if proc:
            try:
                proc.kill()
            except Exception:  # noqa: BLE001
                pass
        if resp is not None:
            try:
                resp.close()
            except Exception:  # noqa: BLE001
                pass

    # --- boucle principale -------------------------------------------------
    def _run(self) -> None:
        backoff = 2
        while not self._stop.is_set():
            try:
                if ".m3u8" in self.url:
                    self._run_ffmpeg_direct()
                else:
                    self._run_icy()
                backoff = 2
            except Exception as e:  # noqa: BLE001
                if self._stop.is_set():
                    break
                log.warning("flux %s interrompu : %s (nouvel essai dans %ss)", self.url, e, backoff)
            if self._stop.wait(backoff):
                break
            backoff = min(backoff * 2, 60)

    def _spawn_ffmpeg(self, input_arg: str) -> subprocess.Popen:
        # -vn / sortie en pipe : rien n'est jamais envoyé vers la carte son.
        proc = self._proc = subprocess.Popen(
            [ffmpeg_path(), "-hide_banner", "-loglevel", "error", "-i", input_arg,
             "-vn", "-ac", "1", "-ar", str(SAMPLE_RATE), "-f", "s16le", "pipe:1"],
            stdin=subprocess.PIPE if input_arg == "pipe:0" else subprocess.DEVNULL,
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0,
        )
        if self._stop.is_set():  # arrêt demandé pendant le lancement
            proc.kill()
        return proc

    def _pump_pcm(self, proc: subprocess.Popen) -> None:
        block = SAMPLE_RATE  # 0,5 s en int16 = 16000 octets
        while not self._stop.is_set():
            data = proc.stdout.read(block)
            if not data:
                break
            pcm = np.frombuffer(data[: len(data) - len(data) % 2], dtype=np.int16)
            self.on_audio(pcm.astype(np.float32) / 32768.0)

    def _run_ffmpeg_direct(self) -> None:
        proc = self._spawn_ffmpeg(self.url)
        try:
            self._pump_pcm(proc)
        finally:
            proc.kill()

    def _run_icy(self) -> None:
        with requests.get(self.url, stream=True, timeout=15,
                          headers={"Icy-MetaData": "1", "User-Agent": UA}) as r:
            self._resp = r
            if self._stop.is_set():
                return
            r.raise_for_status()
            metaint = int(r.headers.get("icy-metaint", 0) or 0)
            ctype = r.headers.get("content-type", "audio/mpeg").split(";")[0].strip()
            proc = self._spawn_ffmpeg("pipe:0")
            reader = threading.Thread(target=self._pump_pcm, args=(proc,), daemon=True)
            reader.start()
            try:
                raw = r.raw
                raw.decode_content = True
                while not self._stop.is_set():
                    if metaint:
                        audio = _read_exact(raw, metaint)
                        if not audio:
                            break
                        proc.stdin.write(audio)
                        self.on_raw(audio, ctype)
                        n = _read_exact(raw, 1)
                        if not n:
                            break
                        meta_len = n[0] * 16
                        if meta_len:
                            self._handle_meta(_read_exact(raw, meta_len))
                    else:
                        chunk = raw.read(8192)
                        if not chunk:
                            break
                        proc.stdin.write(chunk)
                        self.on_raw(chunk, ctype)
                    if proc.poll() is not None:
                        raise RuntimeError("ffmpeg s'est arrêté")
            finally:
                try:
                    proc.stdin.close()
                except Exception:  # noqa: BLE001
                    pass
                proc.kill()
                reader.join(timeout=2)

    def _handle_meta(self, meta: bytes) -> None:
        text = meta.rstrip(b"\0").decode("utf-8", errors="replace")
        start = text.find("StreamTitle='")
        if start < 0:
            return
        end = text.find("';", start)
        title = text[start + 13: end if end > 0 else None].strip()
        if title and title != self._last_title:
            self._last_title = title
            self.on_title(title)


def _read_exact(raw, n: int) -> bytes:
    buf = b""
    while len(buf) < n:
        chunk = raw.read(n - len(buf))
        if not chunk:
            return buf
        buf += chunk
    return buf


class Chunker:
    """Découpe l'audio en tranches qui finissent sur un silence (pour ne pas couper un mot)."""

    def __init__(self, target_seconds: float, on_chunk: Callable[[np.ndarray, float], None]):
        self.target = target_seconds
        self.on_chunk = on_chunk
        self.buf: list[np.ndarray] = []
        self.n = 0
        self.start_time = time.time()

    def set_target(self, seconds: float) -> None:
        self.target = seconds

    def feed(self, pcm: np.ndarray) -> None:
        if not self.buf:
            self.start_time = time.time() - len(pcm) / SAMPLE_RATE
        self.buf.append(pcm)
        self.n += len(pcm)
        if self.n < self.target * SAMPLE_RATE:
            return
        audio = np.concatenate(self.buf)
        cut = self._quiet_cut(audio)
        if cut is None and self.n < self.target * 2 * SAMPLE_RATE:
            return  # on attend un petit silence, dans la limite de 2x la cible
        cut = cut or len(audio)
        chunk, rest = audio[:cut], audio[cut:]
        start = self.start_time
        self.buf = [rest] if len(rest) else []
        self.n = len(rest)
        self.start_time = time.time() - self.n / SAMPLE_RATE
        self.on_chunk(chunk, start)

    def _quiet_cut(self, audio: np.ndarray) -> int | None:
        """Position du passage le plus calme dans la dernière seconde, s'il est assez calme."""
        win = int(0.1 * SAMPLE_RATE)
        tail_start = max(0, len(audio) - SAMPLE_RATE)
        tail = audio[tail_start:]
        if len(tail) < win:
            return None
        frames = len(tail) // win
        energies = np.array([np.sqrt(np.mean(tail[i * win:(i + 1) * win] ** 2)) for i in range(frames)])
        overall = np.sqrt(np.mean(audio ** 2)) + 1e-6
        i = int(np.argmin(energies))
        if energies[i] < 0.35 * overall:
            return tail_start + i * win + win // 2
        return None
