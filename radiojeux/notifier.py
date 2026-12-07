"""Alertes sur le téléphone : ntfy (par défaut) et/ou Telegram.
Les alertes de jeu portent des boutons : Appeler (tel:), Envoyer le SMS (sms:), Ouvrir le direct."""
from __future__ import annotations

import logging
import os
import re
from urllib.parse import quote

import requests

log = logging.getLogger(__name__)


def game_actions(g: dict, public_url: str = "", station_id: str = "") -> list[tuple[str, str]]:
    """Boutons d'action pour un jeu détecté : (libellé, URL)."""
    acts: list[tuple[str, str]] = []
    tel = _digits(g.get("telephone", ""))
    if tel:
        acts.append((f"Appeler le {tel}", f"tel:{tel}"))
    sms = _digits(g.get("sms_numero", ""))
    if sms:
        kw = (g.get("sms_mot_cle") or "").strip()
        label = f"SMS {kw} au {sms}" if kw else f"SMS au {sms}"
        acts.append((label, f"sms:{sms}" + (f"?body={quote(kw)}" if kw else "")))
    if public_url:
        acts.append(("Ouvrir le direct", public_url.rstrip("/") + (f"/#{station_id}" if station_id else "")))
    return acts[:3]  # ntfy accepte 3 boutons


def _digits(s: str) -> str:
    d = re.sub(r"[^\d+]", "", s or "")
    return d if len(d) >= 3 else ""


class Notifier:
    def __init__(self, cfg: dict | None = None):
        cfg = cfg or {}
        self.ntfy_url = (os.getenv("NTFY_URL") or cfg.get("ntfy_url") or "").rstrip("/")
        self.ntfy_token = os.getenv("NTFY_TOKEN") or ""
        self.tg_token = os.getenv("TELEGRAM_BOT_TOKEN") or ""
        self.tg_chat = os.getenv("TELEGRAM_CHAT_ID") or ""
        self.public_url = os.getenv("PUBLIC_URL") or ""

    @property
    def enabled(self) -> bool:
        return bool(self.ntfy_url or (self.tg_token and self.tg_chat))

    def send(self, title: str, body: str, urgent: bool = False,
             actions: list[tuple[str, str]] | None = None) -> None:
        actions = actions or []
        if self.ntfy_url:
            # Publication JSON (gère les accents et les boutons proprement) : POST sur la racine du serveur.
            base, _, topic = self.ntfy_url.rpartition("/")
            msg = {"topic": topic, "title": title, "message": body,
                   # 5 = priorité max : son + vibration même en mode « ne pas déranger » (Android)
                   "priority": 5 if urgent else 4,
                   "tags": ["rotating_light"] if urgent else ["radio"],
                   "actions": [{"action": "view", "label": lbl, "url": url, "clear": True}
                               for lbl, url in actions]}
            if self.public_url:
                msg["click"] = self.public_url
            headers = {"Authorization": f"Bearer {self.ntfy_token}"} if self.ntfy_token else {}
            try:
                requests.post(base, json=msg, headers=headers, timeout=10)
            except Exception as e:  # noqa: BLE001
                log.warning("ntfy : %s", e)
        if self.tg_token and self.tg_chat:
            text = f"{'🚨 ' if urgent else '📻 '}<b>{_esc(title)}</b>\n{_esc(body)}"
            # Telegram n'accepte que des liens http(s) dans les boutons : les numéros restent
            # dans le texte, où Telegram les rend cliquables.
            for lbl, url in actions:
                if url.startswith(("tel:", "sms:")):
                    text += f"\n👉 {_esc(lbl)}"
            payload = {"chat_id": self.tg_chat, "text": text, "parse_mode": "HTML",
                       "disable_notification": False}
            buttons = [[{"text": lbl, "url": url}] for lbl, url in actions if url.startswith("http")]
            if buttons:
                payload["reply_markup"] = {"inline_keyboard": buttons}
            try:
                requests.post(f"https://api.telegram.org/bot{self.tg_token}/sendMessage",
                              json=payload, timeout=10)
            except Exception as e:  # noqa: BLE001
                log.warning("Telegram : %s", e)


def _esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
