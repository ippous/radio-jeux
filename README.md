# radio-jeux

Écoute des radios françaises (NRJ, Fun Radio, Skyrock…) **sans aucun son**, repère les jeux proposés aux auditeurs, en déduit les règles et t'alerte :

- **Surveillance continue, 100 % locale** : transcription par *faster-whisper* et analyse par une IA locale (*Ollama*). Rien ne part sur Internet.
  - jeu annoncé (« dans 10 minutes », « à 8h20 ») → alerte « Jeu bientôt »
  - appels / SMS / inscriptions ouverts → alerte urgente avec le numéro ou le mot-clé
  - jeu musical → les sujets à trouver ou à guetter (titre, artiste, mot, son) + les titres diffusés (métadonnées du flux)
  - les jeux et leurs règles sont mémorisés par radio (`data/jeux/`) et s'enrichissent au fil des jours
  - tout est journalisé par radio et par jour (`data/transcription/`, `data/titres/`, `data/evenements/`)
- **Mode direct** (automatique quand un jeu d'audience démarre, ou bouton) : transcription en temps réel à l'écran, découpée en tranches de 3 s, 100 % locale.
- **Mode participation** (uniquement à la main, bouton « Je participe à un jeu ») : la transcription part en continu vers Claude qui affiche **la réponse dès que la question est entendue**. C'est le seul moment où l'IA cloud est appelée. Il se coupe tout seul au bout de 15 min (bouton « +15 min » pour prolonger), 2 min après la fin détectée du jeu, ou au retour en surveillance.
  Ex. : « Dans les trois petits cochons, quel est le nom des cochons ? » → `RÉPONSE: Nif-Nif, Naf-Naf, Nouf-Nouf`

## L'interface web

- **Direct** : un onglet par radio, transcription en temps réel (sans son), jeu détecté et ses règles, alertes, et en mode participation les réponses de l'IA au fil de l'eau. Boutons pour passer en mode direct et pour activer le mode participation. Le son est coupé par défaut ; le bouton **🔈 Écouter** joue le flux de la radio choisie dans le navigateur (relayé par l'appli, ce qui marche aussi pour les radios en HTTP ; flux HLS réencodés en MP3 ; 3 écoutes simultanées au plus, réglable avec `MAX_LISTENERS`). Le bouton **⏹ Stop** (aussi dans l'onglet Radios) arrête tout le traitement de la radio (flux, reconnaissance des chansons, transcription, analyse, IA cloud) sans la retirer ni perdre son historique ; **▶ Relancer** la redémarre. L'arrêt est mémorisé après un redémarrage de l'appli (`POST /api/stations/{id}/stop` et `/start`).
- **Radios** : recherche dans l'annuaire des radios françaises (radio-browser.info) ou URL collée. Chaque flux est **testé (quelques secondes décodées) avant d'être ajouté** ; on peut retirer une radio sans perdre son historique. La liste est enregistrée dans `data/stations.json`.
- **Historique** : pour une radio et un jour, tout ce qui a été dit, les titres diffusés, les jeux détectés, les alertes envoyées, les bascules de mode et les réponses de l'IA. Filtre « détections seulement », recherche par mot, export `.txt` pour l'audit.

## Être prévenu à temps pour jouer

- **Téléphone (ntfy ou Telegram)**, même page fermée :
  - jeu annoncé → alerte « Jeu bientôt » ; si une heure est donnée (« à 8h20 », « dans 10 minutes »), **rappel automatique 2 min avant puis à l'heure** ;
  - appels ou SMS ouverts → alerte **urgente** (priorité max ntfy : sonne même en « ne pas déranger » sur Android) avec des **boutons « Appeler le 3216 » et « SMS JEU au 71414 »** qui ouvrent directement le téléphone ou les SMS pré-remplis, et « Ouvrir le direct » (si `PUBLIC_URL` est rempli) ;
  - Telegram : le numéro est dans le message (cliquable) et un bouton ouvre la page.
- **Page ouverte** (PC ou téléphone) : clique une fois sur « 🔔 Activer les alertes » ; ensuite chaque alerte fait un bip, vibre, affiche une notification du navigateur et un bandeau rouge avec les mêmes boutons.

## Architecture

```
flux radio ──HTTP──▶ ffmpeg (PCM 16 kHz, pas de sortie son) ──▶ découpage sur les silences
     │ métadonnées ICY (titre en cours)                                │
     ▼                                                                 ▼
 titres diffusés                                          faster-whisper (local, CPU/GPU)
                                                                       │
                       ┌───────────────────────────────────────────────┤
                       ▼                                               ▼
     surveillance : Ollama toutes les 60 s               mode participation : Claude en streaming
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
| `live_ai.model` / `effort` / `fast_mode` | Modèle Claude du mode participation. `effort: low` = réponses les plus rapides ; `fast_mode: true` va encore plus vite pour un prix doublé. |
| `auto_live` | Bascule toute seule en mode direct (local) quand un jeu d'audience commence. N'active jamais l'IA cloud. |
| `live_ai.participation_minutes` | Durée max d'un mode participation (15 min par défaut). |

**Ressources** : comptez ~1 cœur par radio surveillée pour Whisper `small`, plus 4 Go de RAM pour Ollama `qwen2.5:3b`. Un VPS 4 cœurs / 8 Go tient 1 à 2 radios.

## Reconnaître les chansons

Pendant une chanson, seul le titre compte : l'outil le reconnaît et coupe Whisper et l'IA locale le temps du morceau (gros gain de CPU).

1. Si la radio envoie « Artiste - Titre » dans son flux (métadonnées ICY), il est utilisé tel quel (gratuit). Whisper continue alors, car certaines radios laissent ce titre affiché pendant la parole.
2. Sinon, un extrait de 12 s est envoyé à [AudD](https://audd.io) (empreinte audio, comme Shazam) : `AUDD_API_TOKEN` dans `.env`. NRJ n'envoie qu'un code par morceau (« 4151 - 4151 ») : il sert de signal « nouveau morceau », et chaque code reconnu est mémorisé (`data/codes_titres/`), donc un titre ne coûte qu'une requête, la première fois qu'il passe.
3. Jeux musicaux : quand un titre ou un artiste guetté (« sujets recherchés » d'un jeu musical) passe, une alerte part avec les boutons Appeler / SMS.
4. Jeux « reconnaître N chansons » : l'outil compte les titres trouvés (liste des sujets, ou à défaut les chansons diffusées pendant le jeu quand seul le nombre N est connu) et envoie une alerte dès que N-1 sont trouvés, avec la liste et celui qui manque. Le compte repart à zéro chaque jour.

Plafond : `songs.max_requests_per_day` (300 par défaut, toutes radios confondues).

## Outils de test

```bash
docker compose exec radiojeux python -m radiojeux.check          # les flux répondent-ils ?
docker compose exec radiojeux python -m radiojeux.try_live "Quelle est la capitale de l'Australie ?"
python tests/fake_icy_server.py test.mp3 18765 & python tests/smoke_app.py   # test sans modèles
python tests/test_songs.py                                                      # reconnaissance des chansons
```

## Coûts

La surveillance est gratuite (tout est local). Seul le mode participation appelle Claude, à chaque tranche de 3 s tant qu'il est actif : quelques centimes par jeu. Il ne s'active jamais tout seul et se coupe à l'échéance.

AudD : 300 requêtes offertes, puis 5 $ par mois pour 1 000 requêtes (5 $ les 1 000 suivantes). Pour NRJ, environ 15 morceaux par heure au début, puis de moins en moins grâce à la mémoire des codes (la playlist tourne).

## À savoir

Les URL des flux changent de temps en temps : si une radio reste en « démarrage », lance `radiojeux.check` et corrige l'URL dans `config.yaml`. Vérifie aussi le règlement de chaque jeu : certaines radios interdisent l'aide extérieure pendant les jeux à l'antenne.
