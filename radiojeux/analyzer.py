"""Détection des jeux par une IA locale (Ollama), à partir de la transcription récente."""
from __future__ import annotations

import json
import logging

import requests

log = logging.getLogger(__name__)

GAME_TYPES = ["direct_audience", "musical", "autre", "aucun"]
GAME_STATES = ["annonce", "inscriptions_ouvertes", "en_cours", "termine", "aucun"]

SCHEMA = {
    "type": "object",
    "properties": {
        "jeu_detecte": {"type": "boolean"},
        "nom_du_jeu": {"type": "string"},
        "type": {"type": "string", "enum": GAME_TYPES},
        "etat": {"type": "string", "enum": GAME_STATES},
        "regles": {"type": "string"},
        "comment_participer": {"type": "string"},
        "quand": {"type": "string"},
        "heure_prevue": {"type": "string"},
        "dans_minutes": {"type": "integer"},
        "telephone": {"type": "string"},
        "sms_numero": {"type": "string"},
        "sms_mot_cle": {"type": "string"},
        "gain": {"type": "string"},
        "sujets_recherches": {"type": "array", "items": {"type": "string"}},
        "nombre_chansons": {"type": "integer"},
        "indices": {"type": "array", "items": {"type": "string"}},
        "resume": {"type": "string"},
    },
    "required": ["jeu_detecte", "nom_du_jeu", "type", "etat", "regles", "comment_participer",
                 "quand", "heure_prevue", "dans_minutes", "telephone", "sms_numero", "sms_mot_cle", "gain", "sujets_recherches", "nombre_chansons", "indices", "resume"],
}

SYSTEM = """Tu analyses la transcription automatique (avec erreurs) d'une radio musicale française.
Ton travail : repérer les JEUX proposés aux auditeurs et en déduire les règles.

Deux familles de jeux :
- "direct_audience" : jeu où des auditeurs appellent / envoient un SMS / s'inscrivent dans une appli et jouent en direct (quiz, question pour gagner, blind test au téléphone…).
- "musical" : jeu qui dépend des chansons diffusées (titre mystère, artiste à trouver, « quand vous entendez tel titre appelez », mot caché dans une chanson, son mystère…).
- "autre" : concours sans direct (tirage au sort, formulaire en ligne).

"etat" :
- "annonce" : le jeu est annoncé pour plus tard (« dans 10 minutes », « à 8h20 », « tout à l'heure »).
- "inscriptions_ouvertes" : l'animateur dit d'appeler / d'envoyer un SMS / de s'inscrire MAINTENANT.
- "en_cours" : un auditeur est à l'antenne et joue, ou la question est en train d'être posée.
- "termine" : le jeu vient de se terminer.

Règles strictes :
- N'invente rien. Si aucun jeu n'est mentionné, jeu_detecte=false, type="aucun", etat="aucun" et chaînes vides.
- Les publicités pour d'autres jeux (loterie, paris sportifs) ne sont pas des jeux de la radio.
- "comment_participer" : numéro de téléphone, mot-clé SMS, appli, site, exactement comme entendu.
- "heure_prevue" : heure annoncée au format HH:MM (ex. "08:20"), sinon "".
- "dans_minutes" : si l'animateur dit « dans N minutes », N ; sinon -1.
- "telephone" : numéro à appeler, chiffres seulement (ex. "3216"), sinon "".
- "sms_numero" / "sms_mot_cle" : numéro et mot-clé SMS (ex. "71414" / "JEU"), sinon "".
- "sujets_recherches" : pour un jeu musical, ce qu'il faut trouver ou guetter (titre, artiste, mot, son).
- "nombre_chansons" : si le jeu demande de reconnaître ou d'entendre un nombre précis de chansons (« les 5 titres », « 3 chansons mixées »), ce nombre ; sinon -1.
- "indices" : indices déjà donnés à l'antenne.
- "resume" : une phrase claire pour une notification.
Réponds uniquement en JSON."""


class GameAnalyzer:
    def __init__(self, host: str, model: str):
        self.host = host.rstrip("/")
        self.model = model

    def ensure_model(self) -> None:
        """Télécharge le modèle dans Ollama s'il manque (premier lancement)."""
        try:
            tags = requests.get(f"{self.host}/api/tags", timeout=10).json()
            names = {m.get("name") for m in tags.get("models", [])}
            if self.model in names or f"{self.model}:latest" in names:
                return
            log.info("Téléchargement du modèle Ollama %s (une seule fois)…", self.model)
            requests.post(f"{self.host}/api/pull", json={"model": self.model, "stream": False},
                          timeout=3600).raise_for_status()
        except Exception as e:  # noqa: BLE001
            log.warning("Ollama injoignable (%s) : la détection des jeux attendra.", e)

    def analyze(self, station: str, transcript: str, songs: list[str], known_games: list[dict]) -> dict | None:
        if not transcript.strip():
            return None
        known = "\n".join(f"- {g['nom_du_jeu']} : {g.get('regles', '')}" for g in known_games[:10]) or "(aucun)"
        user = (
            f"Radio : {station}\n"
            f"Jeux déjà connus sur cette radio :\n{known}\n\n"
            f"Titres diffusés récemment : {', '.join(songs[-8:]) or 'inconnus'}\n\n"
            f"Transcription des dernières minutes :\n{transcript}"
        )
        try:
            r = requests.post(f"{self.host}/api/chat", timeout=300, json={
                "model": self.model,
                "stream": False,
                "format": SCHEMA,
                "options": {"temperature": 0},
                "messages": [{"role": "system", "content": SYSTEM},
                             {"role": "user", "content": user}],
            })
            r.raise_for_status()
            return json.loads(r.json()["message"]["content"])
        except Exception as e:  # noqa: BLE001
            log.warning("Analyse Ollama impossible : %s", e)
            return None
