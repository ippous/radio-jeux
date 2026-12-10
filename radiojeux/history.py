"""Historique d'audit : tout ce qui a été dit, diffusé et détecté, par radio et par jour."""
from __future__ import annotations

import json
import re
import time
from pathlib import Path

DATA = Path("data")
KINDS = ("transcription", "titres", "evenements")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_SID = re.compile(r"^[a-z0-9_-]{1,40}$")


def stations_with_history() -> list[str]:
    ids: set[str] = set()
    for k in KINDS:
        d = DATA / k
        if d.is_dir():
            ids.update(p.name for p in d.iterdir() if p.is_dir())
    return sorted(ids)


def dates(sid: str) -> list[str]:
    if not _SID.match(sid):
        return []
    out: set[str] = set()
    for k in KINDS:
        d = DATA / k / sid
        if d.is_dir():
            out.update(p.stem for p in d.glob("*.jsonl"))
    return sorted(out, reverse=True)


def day(sid: str, date: str, only_detections: bool = False, query: str = "") -> list[dict]:
    """Chronologie fusionnée d'une journée. Chaque entrée : {t, kind, ...}."""
    if not _SID.match(sid) or not _DATE.match(date):
        return []
    items: list[dict] = []
    for k in KINDS:
        if only_detections and k != "evenements":
            continue
        p = DATA / k / sid / f"{date}.jsonl"
        if not p.exists():
            continue
        with p.open(encoding="utf-8") as f:
            for line in f:
                try:
                    rec = json.loads(line)
                except json.JSONDecodeError:
                    continue
                rec["kind"] = rec.get("type", k) if k == "evenements" else k
                items.append(rec)
    if query:
        q = query.lower()
        items = [r for r in items if q in json.dumps(r, ensure_ascii=False).lower()]
    items.sort(key=lambda r: r.get("t", 0))
    return items


def as_text(sid: str, date: str) -> str:
    lines = [f"Historique {sid} du {date}", ""]
    for r in day(sid, date):
        ts = time.strftime("%H:%M:%S", time.localtime(r.get("t", 0)))
        k = r["kind"]
        if k == "transcription":
            lines.append(f"{ts}  {r['text']}")
        elif k == "titres":
            lines.append(f"{ts}  ♪ {r['title']}")
        elif k == "analysis":
            g = r["result"]
            lines.append(f"{ts}  [DÉTECTION] {g.get('nom_du_jeu')} ({g.get('type')}, {g.get('etat')}) "
                         f"règles : {g.get('regles')} | participer : {g.get('comment_participer')} "
                         f"| quand : {g.get('quand')} | à trouver : {', '.join(g.get('sujets_recherches', []))}")
        elif k == "alert":
            lines.append(f"{ts}  [ALERTE] {r['title']} — {r['body']}".replace("\n", " · "))
        elif k == "mode":
            lines.append(f"{ts}  [MODE] {r['mode']} ({r.get('reason', '')})")
        elif k == "participation":
            etat = "activé" if r.get("on") else "coupé"
            lines.append(f"{ts}  [PARTICIPATION] IA cloud {etat} ({r.get('reason', '')})")
        elif k == "traitement":
            etat = "relancé" if r.get("on") else "arrêté"
            lines.append(f"{ts}  [TRAITEMENT] {etat} ({r.get('reason', '')})")
        elif k == "answer_end":
            lines.append(f"{ts}  [RÉPONSE IA] {r.get('text', '')}".replace("\n", " · "))
        elif k == "answer_error":
            lines.append(f"{ts}  [ERREUR IA] {r.get('error', '')}")
    return "\n".join(lines) + "\n"
