#!/usr/bin/env python3
"""
Aviator Tracker - WebSocket da Spribe -> API HTTP
Roda no Render. Conecta no servidor do Aviator, decodifica
os multiplicadores e expoe a API que o app consome.
"""
import json
import os
import threading
import time
import zlib
from collections import deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import websocket

# ===== CONFIGURACAO (vem das variaveis de ambiente do Render) =====
WS_URL = os.environ.get("WS_URL", "")            # obrigatoria
ORIGIN = os.environ.get("ORIGIN", "https://estrelabet.bet.br")
COOKIE = os.environ.get("COOKIE", "")            # opcional
INIT_MESSAGE = os.environ.get("INIT_MESSAGE", "")  # opcional: JSON de handshake
HTTP_PORT = int(os.environ.get("PORT", 8000))
MAX_ROUNDS = 5000
# ==================================================================

if not WS_URL:
    print("ERRO: defina a variavel WS_URL no Render (Build/Start/Env).")
    raise SystemExit(1)

class Tracker:
    def __init__(self):
        self.rounds = deque(maxlen=MAX_ROUNDS)
        self.lock = threading.Lock()
        self.connected = False
        self.last_error = ""

    def decodificar(self, frame):
        if isinstance(frame, str):
            return json.loads(frame)
        for wbits in (zlib.MAX_WBITS, -zlib.MAX_WBITS):
            try:
                return json.loads(zlib.decompress(frame, wbits))
            except Exception:
                continue
        return None

    def achar_crash(self, obj, profundidade=0):
        if profundidade > 12:
            return None
        if isinstance(obj, dict):
            for chave, valor in obj.items():
                if chave.lower() in ("crash", "multiplier") and isinstance(valor, (int, float)):
                    return float(valor)
                achado = self.achar_crash(valor, profundidade + 1)
                if achado is not None:
                    return achado
        elif isinstance(obj, list):
            for item in obj:
                achado = self.achar_crash(item, profundidade + 1)
                if achado is not None:
                    return achado
        return None

    def on_message(self, ws, frame):
        try:
            obj = self.decodificar(frame)
            if obj is None:
                return
            crash = self.achar_crash(obj)
            if crash and crash >= 1.0:
                with self.lock:
                    self.rounds.append(crash)
                print(f"[{time.strftime('%H:%M:%S')}] crash {crash:.2f}x | total: {len(self.rounds)}")
        except Exception as e:
            self.last_error = str(e)

    def on_open(self, ws):
        self.connected = True
        print("CONECTADO ao servidor da Spribe")
        if INIT_MESSAGE:
            ws.send(INIT_MESSAGE)

    def on_error(self, ws, erro):
        self.connected = False
        self.last_error = str(erro)
        print(f"ERRO: {erro}")

    def on_close(self, ws, *args):
        self.connected = False
        print("Conexao fechada - reconectando em 5s...")
        time.sleep(5)
        self.conectar()

    def conectar(self):
        headers = {"Origin": ORIGIN}
        if COOKIE:
            headers["Cookie"] = COOKIE
        ws = websocket.WebSocketApp(
            WS_URL,
            header=headers,
            on_open=self.on_open,
            on_message=self.on_message,
            on_error=self.on_error,
            on_close=self.on_close,
        )
        ws.run_forever()

    def stats(self):
        with self.lock:
            dados = list(self.rounds)
        n = len(dados)
        if n == 0:
            return {"total": 0, "media": 0, "abaixo2x": 0, "pctAbaixo2x": 0}
        abaixo = sum(1 for v in dados if v < 2.0)
        return {
            "total": n,
            "media": round(sum(dados) / n, 4),
            "abaixo2x": abaixo,
            "pctAbaixo2x": round(abaixo / n * 100, 2),
            "ultima": dados[-1],
        }

TRACKER = Tracker()

class ApiHandler(BaseHTTPRequestHandler):
    def _enviar(self, obj, status=200):
        corpo = json.dumps(obj, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Access-Control-Allow-Methods", "GET, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "*")
        self.send_header("Content-Length", str(len(corpo)))
        self.end_headers()
        self.wfile.write(corpo)

    def do_OPTIONS(self):
        self._enviar({})

    def do_GET(self):
        rota = urlparse(self.path)
        if rota.path == "/health":
            return self._enviar({
                "status": "ok" if TRACKER.connected else "desconectado",
                "erro": TRACKER.last_error,
                "total": len(TRACKER.rounds),
            })
        if rota.path == "/api/rounds":
            query = parse_qs(rota.query)
            limite = int(query.get("limit", ["50"])[0])
            with TRACKER.lock:
                dados = list(TRACKER.rounds)[-limite:]
            return self._enviar({"rounds": dados, "total": len(dados)})
        if rota.path == "/api/stats":
            return self._enviar(TRACKER.stats())
        return self._enviar({"erro": "rota nao encontrada"}, 404)

    def log_message(self, *args):
        pass

def iniciar_api():
    servidor = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), ApiHandler)
    print(f"API rodando em http://0.0.0.0:{HTTP_PORT}")
    servidor.serve_forever()

if __name__ == "__main__":
    threading.Thread(target=iniciar_api, daemon=True).start()
    TRACKER.conectar()