import socket
import json
import time
import threading
from mensajeria.client.messaging_node import listar_peers

INTERVALO   = 10   # segundos entre cada ronda de latidos
TIMEOUT     = 5    # segundos esperando respuesta
MAX_FALLOS  = 3    # fallos seguidos antes de marcar caído


estado_peers = {}
_lock = threading.Lock()

def _revisar_peer(peer):
    # Intenta conectar a un peer por TCP. Retorna True si responde.
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(TIMEOUT)
            s.connect((peer["ip"], peer["puerto_tcp"]))
            ping = json.dumps({"type": "heartbeat"}).encode("utf-8")
            s.sendall(ping)
            return True
    except Exception:
        return False

def heartbeat_loop():
    # Corre en un hilo daemon. Revisa todos los peers cada INTERVALO segundos.
    while True:
        peers = listar_peers()
        for peer in peers:
            nombre = peer["nombre"]
            respondio = _revisar_peer(peer)

            with _lock:
                if nombre not in estado_peers:
                    estado_peers[nombre] = {"vivo": True, "fallos": 0}

                if respondio:
                    estado_peers[nombre]["vivo"]   = True
                    estado_peers[nombre]["fallos"] = 0
                    print(f"[HB] ✓ {nombre} está vivo")
                else:
                    estado_peers[nombre]["fallos"] += 1
                    fallos = estado_peers[nombre]["fallos"]
                    if fallos >= MAX_FALLOS:
                        estado_peers[nombre]["vivo"] = False
                        print(f"[HB] ✗ {nombre} caído ({fallos} fallos)")
                    else:
                        print(f"[HB] ! {nombre} no respondió (fallo {fallos}/{MAX_FALLOS})")

        time.sleep(INTERVALO)

def obtener_estado():
    # Retorna una copia del estado actual de los peers.
    with _lock:
        return dict(estado_peers)