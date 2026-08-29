#!/usr/bin/env python3
"""
Aviator Tracker v2 - WebSocket -> API HTTP (robusto)
Mantem o processo vivo mesmo se o WebSocket falhar,
reconecta em loop e loga cada tentativa.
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

# ===== CONFIGURACAO (variaveis de ambiente do Render) =====
WS_URL = os.environ.get("WS_URL", "")
ORIGIN = os.environ.get("ORIGIN", "https://estrelabet.bet.br")
COOKIE = os.environ.get("COOKIE", "")
INIT_MESSAGE = os.environ.get("INIT_MESSAGE", "")
HTTP_PORT = int(os.environ.get("PORT", 8000))
MAX_ROUNDS = 5000
# ==========================================================

if not WS_URL:
    print("ERRO: defina a variavel WS_URL no Render.")
    raise SystemExit(1)

class Tracker:
    def __init__(self):
        self.rounds = deque(maxlen=MAX_ROUNDS)
        self.lock = threading.Lock()
        self.connected = False
        self.last_error = ""
        self.tentativas = 0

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
                print(f"[{time.strftime('%H:%M:%S')}] crash {crash:.2f}x | total: {len(self.rounds)}", flush=True)
        except Exception as e:
            self.last_error = str(e)

    def on_open(self, ws):
        self.connected = True
        self.tentativas = 0
        print("CONECTADO ao servidor", flush=True)
        if INIT_MESSAGE:
            ws.send(INIT_MESSAGE)

    def on_error(self, ws, erro):
        self.connected = False
        self.last_error = str(erro)
        print(f"ERRO na conexao: {erro}", flush=True)

    def on_close(self, ws, *args):
        self.connected = False
        print("Conexao fechada", flush=True)

    def conectar_loop(self):
        """Loop infinito: tenta conectar, e se falhar, espera e tenta de novo."""
        while True:
            self.tentativas += 1
            print(f"[{time.strftime('%H:%M:%S')}] Tentativa {self.tentativas} de conectar...", flush=True)
            try:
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
            except Exception as e:
                self.last_error = str(e)
                print(f"Falha ao iniciar conexao: {e}", flush=True)
            # run_forever retornou (conexao caiu ou falhou) -> espera e tenta de novo
            print("Aguardando 5s para reconectar...", flush=True)
            time.sleep(5)

    def stats(self):
        with self.lock:
            dados = list(self.rounds)
        n = len(dados)
        if n == 0:
            return {"total": 0, "media": 0, "abaixo2x": 0, "pctAbaixo2x": 0, "conectado": self.connected}
        abaixo = sum(1 for v in dados if v < 2.0)
        return {
            "total": n,
            "media": round(sum(dados) / n, 4),
            "abaixo2x": abaixo,
            "pctAbaixo2x": round(abaixo / n * 100, 2),
            "ultima": dados[-1],
            "conectado": self.connected,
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
        if rota.path == "/":
            return self._enviar({"servico": "Aviator Tracker", "status": "no ar"})
        if rota.path == "/health":
            return self._enviar({
                "status": "ok" if TRACKER.connected else "desconectado",
                "erro": TRACKER.last_error,
                "tentativas": TRACKER.tentativas,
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
    print(f"API rodando em http://0.0.0.0:{HTTP_PORT}", flush=True)
    servidor.serve_forever()

if __name__ == "__main__":
    threading.Thread(target=iniciar_api, daemon=True).start()
    TRACKER.conectar_loop()   # nunca retorna -> processo fica vivo
