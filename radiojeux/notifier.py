"""Alertes sur le téléphone : ntfy (par défaut) et/ou Telegram."""
from __future__ import annotations

import logging
import os

import requests

log = logging.getLogger(__name__)


class Notifier:
    def __init__(self, cfg: dict):
        self.ntfy_url = (os.getenv("NTFY_URL") or cfg.get("ntfy_url") or "").rstrip("/")
        self.ntfy_token = os.getenv("NTFY_TOKEN") or ""
        self.tg_token = os.getenv("TELEGRAM_BOT_TOKEN") or ""
        self.tg_chat = os.getenv("TELEGRAM_CHAT_ID") or ""
        self.public_url = os.getenv("PUBLIC_URL") or ""

    @property
    def enabled(self) -> bool:
        return bool(self.ntfy_url or (self.tg_token and self.tg_chat))

    def send(self, title: str, body: str, urgent: bool = False) -> None:
        if self.ntfy_url:
            headers = {"Title": title.encode("utf-8"), "Tags": "radio"}
            if urgent:
                headers["Priority"] = "5"
            if self.public_url:
                headers["Click"] = self.public_url
            if self.ntfy_token:
                headers["Authorization"] = f"Bearer {self.ntfy_token}"
            try:
                requests.post(self.ntfy_url, data=body.encode("utf-8"), headers=headers, timeout=10)
            except Exception as e:  # noqa: BLE001
                log.warning("ntfy : %s", e)
        if self.tg_token and self.tg_chat:
            text = f"<b>{_esc(title)}</b>\n{_esc(body)}"
            if self.public_url:
                text += f"\n{self.public_url}"
            try:
                requests.post(f"https://api.telegram.org/bot{self.tg_token}/sendMessage", timeout=10,
                              json={"chat_id": self.tg_chat, "text": text, "parse_mode": "HTML",
                                    "disable_notification": not urgent})
            except Exception as e:  # noqa: BLE001
                log.warning("Telegram : %s", e)


def _esc(s: str) -> str:
    return s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
