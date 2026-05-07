
#Importación de bibliotecas
import socket
import threading
import os
import json 
from datetime import datetime
from distributed.lamport_clock import tick, actualizar


#Almacenar los mensajes en memoria
message_store: list[dict]=[] #Lista de solo diccionarios

#Para no corromper la lista, usamos
store_lock=threading.Lock()

# Construcción del Json

# Archivo para persistencia
CARPETA_DE_MENSAJES= "mensajes.json"

def cargar_mensajes():
    global message_store
    if os.path.exists(CARPETA_DE_MENSAJES):
        try:
            with open(CARPETA_DE_MENSAJES, "r", encoding="utf-8") as f:
                message_store = json.load(f)
            print(f"Han sido cargados {len(message_store)} mensajes del historial.")
        except (json.JSONDecodeError, IOError) as e:
            print(f"Se presentó un error al cargar el historial: {e}. Vamos a iniciarlo vacio.")
            message_store = []
    else:
        message_store = []
        print("No hay historial anterior. Vamos a iniciarlo vacio.")

def guardar_mensajes():
        try:
            with open(CARPETA_DE_MENSAJES, "w", encoding="utf-8") as f:
                json.dump(message_store, f, indent=2, ensure_ascii=False)
        except IOError as e:
            print(f" Error al guardar mensajes: {e}")


#Funcion para guardar los mensajes
def save_message(sender: str, content: str, protocol: str):
    with store_lock:
        message_store.append({
            "timestamp": datetime.now().isoformat(),
            "sender": sender,
            "content": content,
            "protocol": protocol
        })
        #Tambien agregamos los mensajes al Json
        guardar_mensajes()
    print(f"[{protocol}] mensaje guardado de: {sender} y su contenido es: {content}")


#Funcion para atender a los clientes esta se encarga de:
"""
    Atender a un cliente TCP conectado.
    -Recibe el mensaje JSON
    -Lo guarda usando save_message()
    -Envía un ACK de confirmación
    -Maneja errores y cierra la conexión
    """
def _handle_tcp_client(conn: socket.socket, addr):

    try:
        data=conn.recv(4096)
        if not data:
            print(f"[TCP] Cliente {addr} desconectado sin enviar datos.")
            return
        payload = json.loads(data.decode("utf-8"))
        actualizar(payload.get("lamport_ts", 0))

        if payload.get("type") == "heartbeat":
            conn.sendall(json.dumps({"status": "ok"}).encode("utf-8"))
            return
        
        save_message(
            sender=payload.get("sender", "unknown"),
            content=payload.get("content", ""),
            protocol="TCP")
        
        ack = json.dumps({"status": "ok", "timestamp": datetime.now().isoformat()})
        conn.sendall(ack.encode("utf-8"))

    except (json.JSONDecodeError, KeyError) as e:
        print(f"[TCP] Error procesando mensaje de {addr}: {e}")
        conn.sendall(json.dumps({"status": "error", "detail": str(e)}).encode("utf-8"))
    finally:
        conn.close()


#Funcion del servidor TCP

def tcp_listener(host: str, port: int):
    # 1. primero creamos el socket
    server_tcp=socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    server_tcp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_tcp.bind((host, port))
    server_tcp.listen(5)
    print(f"[TCP] Escuchando en {host}:{port}")

    while True:
     conn, addr = server_tcp.accept()
     print(f"[TCP] Conexión aceptada de {addr}")
     t = threading.Thread(target=_handle_tcp_client, args=(conn, addr), daemon=True)
     t.start()

#Funcion del cliente TCP
def send_tcp_message(peer_ip: str, peer_port: int, sender_name: str, message: str):
    ts = tick()
    payload = json.dumps({"sender": sender_name, "content": message, "lamport_ts": ts}).encode("utf-8")
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(5)
            s.connect((peer_ip, peer_port))
            s.sendall(payload)
            ack_data = s.recv(4096)
            ack = json.loads(ack_data.decode("utf-8"))
            print(f"[TCP] ACK recibido: {ack}")
            save_message(
                sender=sender_name,
                content=message,
                protocol="TCP"
            )
    except ConnectionRefusedError:
        print(f"[TCP] Conexión rechazada: {peer_ip}:{peer_port} no está disponible.")
    except socket.timeout:
        print(f"[TCP] Timeout: {peer_ip}:{peer_port} no respondió a tiempo.")
    except Exception as e:
        print(f"[TCP] Error inesperado: {e}")


#Funcion del Servidor UDP
def udp_listener(host: str, port: int):
    
    server_udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server_udp.bind((host, port))
    print(f"[UDP] Escuchando en {host}:{port}")
    
    while True:
        data, addr = server_udp.recvfrom(4096)
        try:
            payload = json.loads(data.decode("utf-8"))
            actualizar(payload.get("lamport_ts", 0))
            save_message(
                sender=payload.get("sender", "unknown"),
                content=payload.get("content", ""),
                protocol="UDP"
            )
        except json.JSONDecodeError as e:
            print(f"[UDP] Json inválido de {addr}: {e}")

#Funcion del cliente UDP
def send_udp_message(peer_ip: str, peer_port: int, sender_name: str, message: str):
    ts = tick()
    payload = json.dumps({"sender": sender_name, "content": message, "lamport_ts": ts}).encode("utf-8")
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.sendto(payload, (peer_ip, peer_port))
            print(f"[UDP] Mensaje enviado a {peer_ip}:{peer_port}")

            save_message(
                sender=sender_name,
                content=message,
                protocol="UDP"
            )
    except Exception as e:
        print(f"[UDP] Error al enviar: {e}")
        


"""  Como grupo decidimos agregar un reto adicional:
Agregar y poder comunicarnos con contactos"""

# PEERS-CONTACTOS
CARPETA_DE_CONTACTOS = "peers.json"


def cargar_peers():
    """Carga la lista de peers desde el archivo JSON."""
    if os.path.exists(CARPETA_DE_CONTACTOS):
        try:
            with open(CARPETA_DE_CONTACTOS, "r", encoding="utf-8") as f:
                return json.load(f)
        except (json.JSONDecodeError, IOError):
            return []
    return []

def guardar_peers(peers):
    try:
        with open(CARPETA_DE_CONTACTOS, "w", encoding="utf-8") as f:
            json.dump(peers, f, indent=2, ensure_ascii=False)
    except IOError as e:
        print(f"Error al guardar: {e}")

def agregar_peer(nombre, ip, puerto_tcp, puerto_udp):
    peers = cargar_peers()
    # Verificar si ya existe un contacto con el mismo nombre
    for p in peers:
        if p["nombre"].lower() == nombre.lower():
            return False
    peers.append({
        "nombre": nombre,
        "ip": ip,
        "puerto_tcp": puerto_tcp,
        "puerto_udp": puerto_udp
    })
    guardar_peers(peers)
    return True

def listar_peers():
    return cargar_peers()

