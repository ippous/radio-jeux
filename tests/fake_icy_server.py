"""Petit serveur de test : diffuse un MP3 en boucle avec des métadonnées ICY."""
import sys, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

MP3 = open(sys.argv[1], "rb").read()
METAINT = 8192

class H(BaseHTTPRequestHandler):
    def do_GET(self):
        meta_on = self.headers.get("Icy-MetaData") == "1"  # comme un vrai serveur Icecast
        self.send_response(200)
        self.send_header("Content-Type", "application/octet-stream" if "raw" in self.path else "audio/mpeg")
        if meta_on:
            self.send_header("icy-metaint", str(METAINT))
        self.end_headers()
        i, n = 0, 0
        try:
            while True:
                chunk = MP3[i:i + METAINT]
                if len(chunk) < METAINT:
                    i = 0; chunk = MP3[:METAINT]
                i += METAINT
                self.wfile.write(chunk)
                if not meta_on:
                    time.sleep(0.05); continue
                meta = f"StreamTitle='Artiste {n // 20} - Titre {n // 20}';".encode()
                meta += b"\0" * (-len(meta) % 16)
                self.wfile.write(bytes([len(meta) // 16]) + meta)
                n += 1
                time.sleep(0.05)
        except Exception:
            pass

ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), H).serve_forever()
