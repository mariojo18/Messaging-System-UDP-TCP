import threading

# El reloj es simplemente un número entero y un candado
_reloj = 0
_lock = threading.Lock()

def tick():
    # Llama esto ANTES de enviar un mensaje.
    global _reloj
    with _lock:
        _reloj += 1
        return _reloj

def actualizar(timestamp_recibido: int):
    # Llama esto AL RECIBIR un mensaje
    global _reloj
    with _lock:
        _reloj = max(_reloj, timestamp_recibido) + 1
        return _reloj

def obtener_tiempo():
    # Consulta el valor actual del reloj
    with _lock:
        return _reloj