"""Transcription locale avec faster-whisper (aucune donnée ne sort du serveur)."""
from __future__ import annotations

import logging
import threading

import numpy as np

log = logging.getLogger(__name__)


class Transcriber:
    def __init__(self, model: str = "small", device: str = "auto", compute_type: str = "default"):
        from faster_whisper import WhisperModel  # import tardif : lourd

        if device == "auto":
            device = "cuda" if _has_cuda() else "cpu"
        if compute_type == "default":
            compute_type = "float16" if device == "cuda" else "int8"
        log.info("Chargement de Whisper %s sur %s (%s)…", model, device, compute_type)
        self.model = WhisperModel(model, device=device, compute_type=compute_type)
        # Un seul modèle partagé entre les stations : on sérialise les appels.
        self._lock = threading.Lock()

    def transcribe(self, audio: np.ndarray, prompt: str = "") -> str:
        with self._lock:
            segments, _ = self.model.transcribe(
                audio,
                language="fr",
                beam_size=1,
                vad_filter=True,
                vad_parameters={"min_silence_duration_ms": 300},
                condition_on_previous_text=False,
                initial_prompt=prompt[-200:] or None,
            )
            text = " ".join(s.text.strip() for s in segments if s.no_speech_prob < 0.6)
        return _drop_hallucinations(text.strip())


# Phrases que Whisper invente souvent sur de la musique ou du silence.
_HALLU = (
    "sous-titres réalisés par", "sous-titrage", "merci d'avoir regardé",
    "abonnez-vous", "amara.org", "sous-titres par",
)


def _drop_hallucinations(text: str) -> str:
    low = text.lower()
    if any(h in low for h in _HALLU) and len(text) < 120:
        return ""
    return text


def _has_cuda() -> bool:
    try:
        import ctranslate2

        return ctranslate2.get_cuda_device_count() > 0
    except Exception:  # noqa: BLE001
        return False
