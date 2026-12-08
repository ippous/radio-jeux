"""Reconnaissance des chansons sans réseau : faux AudD, codes façon NRJ.   python tests/test_songs.py"""
import os, sys, tempfile, time
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
os.chdir(tempfile.mkdtemp())
import numpy as np
from radiojeux import songs as S

assert not S.looks_like_real_title("4151 - 4151")
assert not S.looks_like_real_title("nrjaudio_336424 - nrjaudio_336424")
assert not S.looks_like_real_title("9321")
assert S.looks_like_real_title("Dua Lipa - Houdini")
assert S.song_matches({"artist": "Dua Lipa", "title": "Houdini"}, "houdini")
assert S.song_matches({"artist": "Céline Dion", "title": "Pour que tu m'aimes encore"}, "celine dion")
assert not S.song_matches({"artist": "Dua Lipa", "title": "Houdini"}, "Lady Gaga")

calls = []
class FakeAudD:
    enabled = True
    def recognize(self, pcm, raw=None):
        calls.append(raw or len(pcm))
        return {"artist": "Dua Lipa", "title": "Houdini", "album": "", "link": "https://lis.tn/x",
                "duration": 185.0, "timecode": 30.0}

events = []
t = S.SongTracker("nrj", {"delay_after_change_seconds": 0.1, "clip_seconds": 2}, FakeAudD(), events.append)
noise = (np.random.default_rng(0).standard_normal(8000) * 0.1).astype(np.float32)
for _ in range(6): t.feed(noise)
t.on_icy_title("4151 - 4151"); time.sleep(0.5)
assert calls and events[-1]["title"] == "Houdini" and events[-1]["source"] == "empreinte", events
assert t.can_skip_speech
t.on_icy_title("nrjaudio_1 - nrjaudio_1")
assert events[-1] is None and not t.music_playing
t.on_icy_title("4151 - 4151")   # code déjà connu : pas de nouvelle requête
assert len(calls) == 1, calls
assert events[-1]["source"] == "mémoire" and t.can_skip_speech
t.on_icy_title("Artiste Connu - Un Titre")   # titre en clair : pas d'empreinte, Whisper continue
assert events[-1]["title"] == "Un Titre" and not t.can_skip_speech and len(calls) == 1
t2 = S.SongTracker("nrj", {}, FakeAudD(), events.append)
assert t2.cache["4151 - 4151"]["title"] == "Houdini"   # mémoire relue depuis le disque

a = S.AudD({"max_requests_per_day": 2}); a.token = "x"
assert a._take_budget() and a._take_budget() and not a._take_budget()
print("OK songs")

# Dans la chaîne d'une radio : pas de Whisper pendant une chanson reconnue, alerte jeu musical.
import yaml
from radiojeux import pipeline as P
cfg = yaml.safe_load(open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "config.yaml"), encoding="utf-8"))
cfg["songs"]["delay_after_change_seconds"] = 0.1; cfg["songs"]["clip_seconds"] = 2
class Pool:
    jobs = []
    def submit(self, *a): self.jobs.append(a)
class N:
    public_url = ""
    def send(self, *a): pass
out = []
p = P.StationPipeline({"id": "nrj", "name": "NRJ"}, cfg, None, None, N(), out.append, None, Pool(), FakeAudD())
p.games["blind"] = {"nom_du_jeu": "Le titre mystère", "type": "musical", "sujets_recherches": ["Houdini"],
                    "telephone": "3216"}
for _ in range(6): p._on_audio(noise)
p._on_title("777 - 777"); time.sleep(0.5)
alerts = [e for e in out if e["type"] == "alert"]
assert alerts and "Houdini" in alerts[0]["title"] and alerts[0]["actions"][0]["url"] == "tel:3216", out
n = len(Pool.jobs); p._on_chunk(noise, time.time()); assert len(Pool.jobs) == n, "Whisper lancé pendant la chanson"
p._on_title("nrjaudio_2 - nrjaudio_2"); p._on_chunk(noise, time.time()); assert len(Pool.jobs) == n + 1
assert p.snapshot()["song"] == ""
print("OK pipeline")

# Code figé (NRJ pendant une émission) : essais réguliers, chanson reconnue malgré un code « vide ».
calls.clear(); ev2 = []
t3 = S.SongTracker("x", {"delay_after_change_seconds": 0.05, "clip_seconds": 2, "poll_seconds": 0.2,
                         "stale_code_seconds": 0.3}, FakeAudD(), ev2.append)
t3.cache["nrjaudio_9 - nrjaudio_9"] = None
for _ in range(6): t3.feed(noise)
t3.on_icy_title("nrjaudio_9 - nrjaudio_9"); t3.feed(noise)
assert not calls, "requête alors que le code est récent"
time.sleep(0.4); t3.feed(noise); time.sleep(0.3)
assert calls and ev2[-1]["title"] == "Houdini" and t3.can_skip_speech, ev2
print("OK code figé")

# Son d'origine du flux : envoyé tel quel quand il est disponible.
calls.clear(); ev4 = []
t4 = S.SongTracker("y", {"delay_after_change_seconds": 0.05, "clip_seconds": 0.5}, FakeAudD(), ev4.append)
for _ in range(6): t4.feed(noise)
for _ in range(10): t4.feed_raw(b"ID3x", "audio/mpeg"); time.sleep(0.06)
t4.on_icy_title("123 - 123"); time.sleep(0.2)
assert calls and isinstance(calls[0], tuple) and calls[0][1] == "audio/mpeg" and calls[0][0].startswith(b"ID3x"), calls
print("OK son d'origine")

# Jeu « reconnaître N chansons » : alerte quand il n'en manque plus qu'une.
def mk(sujets, n=-1):
    out.clear()
    q = P.StationPipeline({"id": "nrj2", "name": "NRJ"}, cfg, None, None, N(), out.append, None, Pool(), FakeAudD())
    q.games = {"tiercé": {"nom_du_jeu": "Le tiercé musical", "type": "musical", "sujets_recherches": sujets,
                          "nombre_chansons": n, "vu": [{"t": time.time(), "etat": "en_cours"}]}}
    return q
def play(q, artist, title):
    q._on_song({"artist": artist, "title": title, "source": "empreinte"})
def n1(): return [e for e in out if e["type"] == "alert" and "plus qu'une" in e["title"]]
q = mk(["Houdini", "Angèle", "Flowers"])
play(q, "Dua Lipa", "Houdini"); assert not n1()
play(q, "Dua Lipa", "Houdini"); assert not n1()          # la même chanson ne compte qu'une fois
play(q, "Angele", "Balance ton quoi"); a = n1()
assert len(a) == 1 and "2/3" in a[0]["title"] and "Flowers" in a[0]["body"], a
play(q, "Miley Cyrus", "Flowers"); assert len(n1()) == 1  # pas de nouvelle alerte
q = mk([], 3)                                             # nombre connu, titres inconnus
play(q, "A", "Un titre"); assert not n1()
play(q, "B", "Deux titres"); a = n1()
assert len(a) == 1 and "2/3" in a[0]["title"] and "Un titre" in a[0]["body"], a
print("OK jeu N chansons")
