"""Mode direct : la transcription part en continu vers une IA grand public (Claude),
qui renvoie les réponses en streaming dès qu'une question est entendue."""
from __future__ import annotations

import asyncio
import itertools
import logging
from typing import Awaitable, Callable

import anthropic

log = logging.getLogger(__name__)

SYSTEM = """Tu aides un auditeur à répondre le plus vite possible aux jeux d'une radio française en direct.
Tu reçois la transcription automatique des dernières secondes (avec des fautes : devine les mots mal entendus).

Dès qu'une question, une devinette, un blind test ou une énigme est posé (même incomplet), réponds IMMÉDIATEMENT, dans ce format exact et sans rien d'autre :
QUESTION: <la question reformulée en une ligne>
RÉPONSE: <la réponse la plus probable, en quelques mots>
AUTRES: <2 ou 3 autres réponses possibles, séparées par « / », ou rien>

Si la question est une liste (ex. « le nom des trois petits cochons »), mets toute la liste dans RÉPONSE.
S'il n'y a pas de nouvelle question par rapport aux questions déjà traitées, réponds exactement : RIEN
Pas de phrase d'introduction, pas d'explication."""

AnswerSink = Callable[[dict], Awaitable[None]]


class LiveAnswerer:
    """Une instance par station. Les appels sont fusionnés : si un morceau arrive pendant
    qu'une réponse est en cours, on relance une seule fois avec le texte le plus récent."""

    _ids = itertools.count(1)

    def __init__(self, station: str, cfg: dict, sink: AnswerSink):
        self.station = station
        self.cfg = cfg
        self.sink = sink
        self._client: anthropic.AsyncAnthropic | None = None
        self.answered: list[str] = []
        self._pending: str | None = None
        self._task: asyncio.Task | None = None

    def submit(self, window_text: str) -> None:
        self._pending = window_text
        if self._task is None or self._task.done():
            self._task = asyncio.create_task(self._drain())

    async def _drain(self) -> None:
        while self._pending is not None:
            text, self._pending = self._pending, None
            try:
                await self._ask(text)
            except anthropic.APIConnectionError as e:
                await self.sink({"type": "answer_error", "station": self.station,
                                 "error": f"Connexion à l'IA impossible : {e}"})
            except anthropic.AuthenticationError:
                await self.sink({"type": "answer_error", "station": self.station,
                                 "error": "Clé API Anthropic absente ou invalide (ANTHROPIC_API_KEY)."})
            except anthropic.APIStatusError as e:
                await self.sink({"type": "answer_error", "station": self.station,
                                 "error": f"Erreur de l'IA ({e.status_code})"})
            except Exception as e:  # noqa: BLE001  (ex. clé API absente)
                log.exception("mode direct")
                await self.sink({"type": "answer_error", "station": self.station, "error": str(e)})

    async def _ask(self, text: str) -> None:
        done = "\n".join(f"- {q}" for q in self.answered[-10:]) or "(aucune)"
        user = f"Questions déjà traitées :\n{done}\n\nTranscription en direct :\n{text}"
        aid = next(self._ids)
        kwargs = dict(
            model=self.cfg.get("model", "claude-opus-5-5"),
            max_tokens=1024,
            system=SYSTEM,
            messages=[{"role": "user", "content": user}],
            output_config={"effort": self.cfg.get("effort", "low")},
            betas=["server-side-fallback-2026-07-01"],
            fallbacks="default",
        )
        if self.cfg.get("fast_mode"):
            kwargs["speed"] = "fast"

        started = False
        buf = ""
        if self._client is None:
            self._client = anthropic.AsyncAnthropic()
        async with self._client.beta.messages.stream(**kwargs) as stream:
            async for delta in stream.text_stream:
                buf += delta
                # On n'affiche rien tant qu'on ne sait pas si la réponse est "RIEN".
                if not started:
                    if "RIEN".startswith(buf.strip()[:4]) and len(buf.strip()) <= 4:
                        continue
                    started = True
                    await self.sink({"type": "answer_start", "station": self.station, "id": aid})
                    await self.sink({"type": "answer_delta", "station": self.station, "id": aid, "text": buf})
                else:
                    await self.sink({"type": "answer_delta", "station": self.station, "id": aid, "text": delta})
            final = await stream.get_final_message()
        if final.stop_reason == "refusal":
            log.info("Réponse refusée par l'IA pour %s", self.station)
        if started:
            await self.sink({"type": "answer_end", "station": self.station, "id": aid, "text": buf})
            for line in buf.splitlines():
                if line.startswith("QUESTION:"):
                    self.answered.append(line[9:].strip())
