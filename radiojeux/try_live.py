"""Teste le mode direct sans radio : envoie une phrase à l'IA et affiche la réponse en streaming.
   python -m radiojeux.try_live "Dans les trois petits cochons, quel est le nom des cochons ?" """
from __future__ import annotations

import asyncio
import sys
import time

import yaml

from .live_ai import LiveAnswerer


async def run(text: str) -> None:
    cfg = yaml.safe_load(open("config.yaml", encoding="utf-8"))["live_ai"]
    t0 = time.time()
    first = []

    async def sink(ev: dict) -> None:
        if ev["type"] == "answer_delta":
            if not first:
                first.append(time.time() - t0)
            print(ev["text"], end="", flush=True)
        elif ev["type"] == "answer_error":
            print("ERREUR :", ev["error"])

    a = LiveAnswerer("test", cfg, sink)
    a.submit(text)
    await a._task
    print(f"\n\n(premier mot après {first[0]:.2f}s, total {time.time() - t0:.2f}s)" if first else "\n(RIEN)")


if __name__ == "__main__":
    asyncio.run(run(" ".join(sys.argv[1:]) or "Dans les trois petits cochons, quel est le nom des cochons ?"))
