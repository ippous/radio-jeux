"""Test de bout en bout sans modèles : faux Whisper, fausse IA locale, fausse IA en direct.
   python tests/fake_icy_server.py test.mp3 18765 &   puis   python tests/smoke_app.py"""
import asyncio, json, os, sys, tempfile, threading, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import yaml, requests, websockets, uvicorn

cfg = yaml.safe_load(open("config.yaml", encoding="utf-8"))
cfg["stations"] = [{"id": "test", "name": "Radio Test", "url": "http://127.0.0.1:18765/", "enabled": True}]
cfg["ollama"]["analyze_every_seconds"] = 2
cfg["whisper"]["monitor_chunk_seconds"] = 2
cfg["whisper"]["live_chunk_seconds"] = 1
tmp = tempfile.NamedTemporaryFile("w", suffix=".yaml", delete=False, encoding="utf-8"); yaml.safe_dump(cfg, tmp); tmp.close()
os.environ["CONFIG"] = tmp.name
os.environ["APP_PASSWORD"] = "secret"
os.chdir(tempfile.mkdtemp())

import radiojeux.app as A
import radiojeux.pipeline as P

class FakeT:
    def __init__(self, *a): self.i = 0
    def transcribe(self, audio, prompt=""):
        self.i += 1
        return ["NRJ, le jeu du jour ! Appelez le 3216 maintenant pour gagner mille euros.",
                "Première question : dans les trois petits cochons, quel est le nom des cochons ?"][self.i % 2]

class FakeA:
    def __init__(self, *a): pass
    def ensure_model(self): pass
    def analyze(self, station, transcript, songs, known):
        return {"jeu_detecte": True, "nom_du_jeu": "Le jeu du jour", "type": "direct_audience",
                "etat": "inscriptions_ouvertes", "regles": "Répondre à 3 questions", "comment_participer": "Appeler le 3216",
                "quand": "maintenant", "heure_prevue": "", "dans_minutes": -1, "telephone": "32 16", "sms_numero": "71414", "sms_mot_cle": "JEU", "gain": "1000 €", "sujets_recherches": [], "indices": [], "resume": "Appelez le 3216 pour gagner 1000 €"}

CLOUD_CALLS = []

class FakeLive:
    def __init__(self, station, cfg, sink): self.sink = sink; self.n = 0
    def submit(self, text):
        CLOUD_CALLS.append(time.time())
        self.n += 1; n = self.n
        async def go():
            await self.sink({"type": "answer_start", "id": n})
            await self.sink({"type": "answer_delta", "id": n, "text": "QUESTION: noms des 3 petits cochons\nRÉPONSE: Nif-Nif, Naf-Naf, Nouf-Nouf"})
            await self.sink({"type": "answer_end", "id": n})
        asyncio.ensure_future(go())

A.Transcriber = FakeT; A.GameAnalyzer = FakeA; P.LiveAnswerer = FakeLive

srv = uvicorn.Server(uvicorn.Config(A.app, host="127.0.0.1", port=18766, log_level="warning"))
threading.Thread(target=srv.run, daemon=True).start()
time.sleep(2)

assert requests.get("http://127.0.0.1:18766/").status_code == 401, "page sans mot de passe"
st = requests.get("http://127.0.0.1:18766/api/state", auth=("eric", "secret")).json()
assert requests.get("http://127.0.0.1:18766/", auth=("x", "secret")).status_code == 200

async def listen():
    seen = {}
    async with websockets.connect(f"ws://127.0.0.1:18766/ws?k={st['ws_token']}") as ws:
        t0 = time.time()
        while time.time() - t0 < 12:
            try: ev = json.loads(await asyncio.wait_for(ws.recv(), 1))
            except asyncio.TimeoutError: continue
            seen.setdefault(ev["type"], ev)
    return seen

seen0 = asyncio.run(listen())
# Sans mode participation : bascule en direct possible (local), mais aucun appel à l'IA cloud.
st = requests.get("http://127.0.0.1:18766/api/state", auth=("eric", "secret")).json()
print("avant participation : mode", st["stations"][0]["mode"], "| appels cloud :", len(CLOUD_CALLS))
assert st["stations"][0]["mode"] == "direct" and not CLOUD_CALLS and "answer_start" not in seen0
assert st["stations"][0]["participation_until"] is None
r = requests.post("http://127.0.0.1:18766/api/stations/test/participation/on", auth=("eric", "secret")).json()
assert r["until"] and r["until"] > time.time() + 14 * 60, r
assert requests.post("http://127.0.0.1:18766/api/stations/test/participation/on?minutes=600", auth=("eric", "secret")).status_code == 422
seen = asyncio.run(listen())
assert CLOUD_CALLS and seen.get("participation") is None  # l'événement on est passé avant l'écoute
n = len(CLOUD_CALLS)
assert requests.post("http://127.0.0.1:18766/api/stations/test/participation/off", auth=("eric", "secret")).status_code == 200
time.sleep(3)
print("appels cloud pendant participation :", n, "| après arrêt :", len(CLOUD_CALLS) - n)
assert len(CLOUD_CALLS) - n <= 1  # au plus une tranche déjà en vol
# Arrêt automatique à l'échéance
P_ = A.pipelines["test"]; P_.set_participation(True, "test", minutes=0.05); assert P_.participating
time.sleep(4); assert not P_.participating and P_._participation_timer is None
k = len(CLOUD_CALLS); time.sleep(3); assert len(CLOUD_CALLS) == k, "IA cloud appelée après l'échéance"
# Retour en surveillance = participation coupée
P_.set_participation(True, "test"); P_.set_mode("surveillance", "manuel"); assert not P_.participating
for k, v in seen.items(): print(k, "→", json.dumps(v, ensure_ascii=False)[:140])
need = {"transcript", "song", "analysis", "answer_start", "answer_delta"}  # alertes/mode : vérifiés via /api/state
print("MANQUANT :", need - set(seen) or "rien")
st = requests.get("http://127.0.0.1:18766/api/state", auth=("eric", "secret")).json()
print("alertes:", [a["title"] for a in st["alerts"]]); print("mode final :", st["stations"][0]["mode"], "| jeux mémorisés :", [g["nom_du_jeu"] for g in st["stations"][0]["games"]])
print("fichiers :", sorted(str(p) for p in __import__("pathlib").Path("data").rglob("*") if p.is_file()))
A_ = st["alerts"][0]["actions"]; print("boutons :", A_)
assert A_[0]["url"] == "tel:3216" and A_[1]["url"] == "sms:71414?body=JEU"
auth = ("eric", "secret"); B = "http://127.0.0.1:18766"
r = requests.post(B + "/api/stations", auth=auth, json={"name": "Radio Bis", "url": "http://127.0.0.1:1/x"}); print("ajout flux mort :", r.status_code, r.json()["detail"][:40])
assert r.status_code == 422
r = requests.post(B + "/api/stations", auth=auth, json={"name": "Chérie FM", "url": "http://127.0.0.1:18765/?b"}); print("ajout :", r.status_code, r.json()["id"])
assert r.status_code == 200 and r.json()["id"] == "cherie-fm"
print("stations.json :", open("data/stations.json").read().count('"id"'))
assert requests.delete(B + "/api/stations/cherie-fm", auth=auth).status_code == 200
idx = requests.get(B + "/api/history", auth=auth).json(); print("historique :", idx)
d = idx[0]["dates"][0]
items = requests.get(f"{B}/api/history/test/{d}", auth=auth).json()
print("types :", sorted({i["kind"] for i in items}))
dets = requests.get(f"{B}/api/history/test/{d}?detections=true", auth=auth).json()
assert all(i["kind"] != "transcription" for i in dets) and dets
txt = requests.get(f"{B}/api/history/test/{d}/export", auth=auth).text
print(txt[:600])
assert requests.get(f"{B}/api/history/..%2F..%2Fetc/{d}", auth=auth).json() in ([], {"detail": "Not Found"})
# Écoute dans le navigateur : relais direct (audio/mpeg) puis réencodage ffmpeg (type inconnu)
assert requests.get(B + "/api/stations/test/listen").status_code == 401
assert requests.get(B + "/api/stations/nope/listen", auth=auth).status_code == 404
with requests.get(B + "/api/stations/test/listen", auth=auth, stream=True, timeout=10) as r:
    head = r.raw.read(20000)
    print("écoute :", r.status_code, r.headers["content-type"], len(head))
    assert r.status_code == 200 and r.headers["content-type"] == "audio/mpeg" and len(head) == 20000
    assert b"StreamTitle" not in head, "métadonnées ICY mêlées au son"
r = requests.post(B + "/api/stations", auth=auth, json={"name": "Brut", "url": "http://127.0.0.1:18765/raw"}); assert r.status_code == 200
with requests.get(B + "/api/stations/brut/listen", auth=auth, stream=True, timeout=15) as r:
    head = r.raw.read(4000)
    print("écoute réencodée :", r.status_code, r.headers["content-type"], len(head), head[:3])
    assert r.status_code == 200 and len(head) == 4000 and (head[:3] == b"ID3" or head[0] == 0xFF)
time.sleep(1); assert A.listeners == 0, A.listeners
requests.delete(B + "/api/stations/brut", auth=auth)
# Bouton Stop : arrêt complet du traitement, mémorisé, puis relance
P_ = A.pipelines["test"]
r = requests.post(B + "/api/stations/test/stop", auth=auth); assert r.status_code == 200 and r.json()["stopped"], r.text
assert P_.stopped and P_.status == "arrêtée" and not P_.participating
time.sleep(4); n_lines = len(P_.lines); time.sleep(5)
assert len(P_.lines) == n_lines, "transcription après l'arrêt"
assert not P_.stream._thread.is_alive(), "flux encore lu après l'arrêt"
assert P_.stream._proc.poll() is not None, "ffmpeg encore lancé après l'arrêt"
assert '"enabled": false' in open("data/stations.json").read()
assert requests.post(B + "/api/stations/test/mode/direct", auth=auth).status_code == 409
assert requests.post(B + "/api/stations/test/participation/on", auth=auth).status_code == 409
st2 = requests.get(B + "/api/state", auth=auth).json(); assert st2["stations"][0]["stopped"] is True
r = requests.post(B + "/api/stations/test/start", auth=auth); assert r.status_code == 200 and not r.json()["stopped"], r.text
assert A.pipelines["test"] is not P_ and not A.pipelines["test"].stopped
assert '"enabled": true' in open("data/stations.json").read()
time.sleep(6); assert A.pipelines["test"].lines, "pas de transcription après la relance"
assert requests.post(B + "/api/stations/nope/stop", auth=auth).status_code == 404
txt = requests.get(f"{B}/api/history/test/{d}/export", auth=auth).text
assert "[TRAITEMENT] arrêté" in txt and "[TRAITEMENT] relancé" in txt
print("stop / relance : OK")
srv.should_exit = True
ok = not (need - set(seen)) and st["alerts"] and st["stations"][0]["mode"] == "surveillance"
print("RÉSULTAT :", "OK" if ok else "ÉCHEC")
sys.exit(0 if ok else 1)
