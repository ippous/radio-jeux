# radio-jeux

Écoute des radios françaises (NRJ, Fun Radio, Skyrock…) **sans aucun son**, repère les jeux proposés aux auditeurs, en déduit les règles et t'alerte :

- **Surveillance continue, 100 % locale** : transcription par *faster-whisper* et analyse par une IA locale (*Ollama*). Rien ne part sur Internet.
  - jeu annoncé (« dans 10 minutes », « à 8h20 ») → alerte « Jeu bientôt »
  - appels / SMS / inscriptions ouverts → alerte urgente avec le numéro ou le mot-clé
  - jeu musical → les sujets à trouver ou à guetter (titre, artiste, mot, son) + les titres diffusés (métadonnées du flux)
  - les jeux et leurs règles sont mémorisés par radio (`data/jeux/`) et s'enrichissent au fil des jours
- **Mode direct** (automatique quand un jeu d'audience démarre, ou bouton) : transcription en temps réel à l'écran, découpée en tranches de 3 s, envoyée en continu à Claude qui affiche **la réponse dès que la question est entendue**.
  Ex. : « Dans les trois petits cochons, quel est le nom des cochons ? » → `RÉPONSE: Nif-Nif, Naf-Naf, Nouf-Nouf`

## Architecture

```
flux radio ──HTTP──▶ ffmpeg (PCM 16 kHz, pas de sortie son) ──▶ découpage sur les silences
     │ métadonnées ICY (titre en cours)                                │
     ▼                                                                 ▼
 titres diffusés                                          faster-whisper (local, CPU/GPU)
                                                                       │
                       ┌───────────────────────────────────────────────┤
                       ▼                                               ▼
     surveillance : Ollama toutes les 60 s               mode direct : Claude en streaming
     (jeu ? règles ? appels ouverts ? sujets ?)          à chaque nouvelle tranche de texte
                       │                                               │
                       ▼                                               ▼
          alertes ntfy / Telegram + page web  ◀──── WebSocket ────  réponses mot à mot
```

Deux conteneurs Docker : `radiojeux` (l'outil + la page web) et `ollama` (l'IA locale). Un troisième, `caddy`, est optionnel pour le HTTPS.

## Installation sur le VPS

```bash
git clone git@github.com:<toi>/radio-jeux.git && cd radio-jeux
cp .env.example .env
nano .env                    # mot de passe, clé Anthropic, sujet ntfy
docker compose up -d --build
docker compose logs -f radiojeux
```

Puis ouvre `http://IP_DU_VPS:8765` (identifiant au choix, mot de passe = `APP_PASSWORD`).

Avec un nom de domaine pointant sur le VPS : mets `DOMAIN=radio.mondomaine.fr` dans `.env`, remplace le port par `"127.0.0.1:8765:8765"` dans `docker-compose.yml`, puis `docker compose --profile https up -d`.

Au premier lancement, Whisper (~500 Mo pour `small`) et le modèle Ollama (~2 Go pour `qwen2.5:3b`) se téléchargent : compte quelques minutes.

### Alertes sur le téléphone

- **ntfy** (le plus simple) : installe l'appli ntfy, abonne-toi au sujet que tu as mis dans `NTFY_URL`. Choisis un nom de sujet difficile à deviner : sur ntfy.sh, quiconque le connaît peut le lire.
- **Telegram** : crée un bot avec @BotFather, mets `TELEGRAM_BOT_TOKEN` et ton `TELEGRAM_CHAT_ID`.

## Réglages (`config.yaml`)

| Réglage | Rôle |
|---|---|
| `stations` | Radios écoutées (`enabled: true`). Sans `url`, l'outil cherche le flux sur radio-browser.info. |
| `whisper.model` | `small` par défaut. `medium` est plus juste mais ~3x plus lent sur CPU. |
| `ollama.model` | `qwen2.5:3b` pour un VPS sans GPU ; `qwen2.5:7b` si 16 Go de RAM ou plus. |
| `live_ai.model` / `effort` / `fast_mode` | Modèle Claude du mode direct. `effort: low` = réponses les plus rapides ; `fast_mode: true` va encore plus vite pour un prix doublé. |
| `auto_live` | Bascule toute seule en mode direct quand un jeu d'audience commence. |

**Ressources** : comptez ~1 cœur par radio surveillée pour Whisper `small`, plus 4 Go de RAM pour Ollama `qwen2.5:3b`. Un VPS 4 cœurs / 8 Go tient 1 à 2 radios.

## Outils de test

```bash
docker compose exec radiojeux python -m radiojeux.check          # les flux répondent-ils ?
docker compose exec radiojeux python -m radiojeux.try_live "Quelle est la capitale de l'Australie ?"
python tests/fake_icy_server.py test.mp3 18765 & python tests/smoke_app.py   # test sans modèles
```

## Coûts

La surveillance est gratuite (tout est local). Le mode direct appelle Claude à chaque tranche de 3 s tant qu'il est actif : quelques centimes par jeu, d'où la sortie automatique du mode direct quand le jeu est terminé.

## À savoir

Les URL des flux changent de temps en temps : si une radio reste en « démarrage », lance `radiojeux.check` et corrige l'URL dans `config.yaml`. Vérifie aussi le règlement de chaque jeu : certaines radios interdisent l'aide extérieure pendant les jeux à l'antenne.
