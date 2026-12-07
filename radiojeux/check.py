"""Vérifie que les flux des radios de config.yaml répondent :  python -m radiojeux.check"""
from __future__ import annotations

import sys
import time

import requests
import yaml

from .stream import UA, resolve_station_url


def main() -> None:
    cfg = yaml.safe_load(open(sys.argv[1] if len(sys.argv) > 1 else "config.yaml", encoding="utf-8"))
    for st in cfg["stations"]:
        url = st.get("url") or resolve_station_url(st["name"])
        if not url:
            print(f"✗ {st['name']:<12} aucune URL trouvée")
            continue
        try:
            t0 = time.time()
            with requests.get(url, stream=True, timeout=10, headers={"Icy-MetaData": "1", "User-Agent": UA}) as r:
                r.raise_for_status()
                n = sum(len(c) for _, c in zip(range(20), r.iter_content(4096)))
                title = r.headers.get("icy-name", "")
                print(f"✓ {st['name']:<12} {n // 1024} Ko en {time.time() - t0:.1f}s  {r.headers.get('content-type', '')}  {title}  {url}")
        except Exception as e:  # noqa: BLE001
            print(f"✗ {st['name']:<12} {e}  {url}")


if __name__ == "__main__":
    main()
