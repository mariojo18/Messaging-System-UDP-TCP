from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import HTMLResponse
from typing import Optional, List
from datetime import datetime
import threading
from mensajeria.client.messaging_node import message_store, store_lock, guardar_mensajes, cargar_peers, agregar_peer, listar_peers
from pydantic import BaseModel
from distributed import heartbeat ,lamport_clock
from distributed.heartbeat import obtener_estado
from distributed.lamport_clock import obtener_tiempo

app = FastAPI(
    title= "Sistema de Mensajeria",
    description= """Api elaborada para realizar las consultas
    de los mensajes recibidos por los protocolos TCP Y UDP.

    ## Curso
    Sistemas distribuidos - Universidad industrial de Santander - 2026-1

    ## Profesor
    Sergio Augusto Gelvez Cortez

    ## Autores

    - **Mario José Moreno Ramírez** - Estudiante de Ingenieria en Ciencia de Datos.
    - **Elias David Arrieta Olivero** - Estudiante de Ingenieria en Ciencia de Datos.
    - **Angel Javier Corzo Arias** - Estudiante de Ingenieria en Ciencia de Datos.
    - **Emanuel Miranda Sinning** - Estudiante de Ingenieria en Ciencia de Datos.
    """,
    version="1.0.0"
)

#Creación de Endpoints

#Endpoint #1: Esta funcion la creamos para obtener mensajes por filtros

@app.get("/mensajes")
def get_mensajes(protocol: str = None, sender: str = None):
    with store_lock:
        # Copia de nuestra lista message_store
        copia_segura = list(message_store)
    
    # Aplicación de filtros:
    if protocol:
        copia_segura= [m for m in copia_segura if m["protocol"].upper() == protocol.upper()]
    if sender:
        copia_segura= [m for m in copia_segura if sender.lower() in m["sender"].lower()]
    
    # 3. Ordenar por timestamp, el más reciente va primero
    copia_segura.sort(key=lambda m: m["timestamp"], reverse=True)
    
    return copia_segura

@app.get("/estadistica")
def get_estadisticas():
    with store_lock:
        total=len(message_store)
        if total==0:
         return {"total_de_mensajes": 0, "mensajes_por_protocolo": {}, "mensajes_por_remitente": {}, "ultimo_mensaje": None}
        
        mensajes_por_protocolo ={} 
        mensajes_por_remitente = {}

        for m in message_store:
            protocolo = m["protocol"]
            mensajes_por_protocolo[protocolo] = mensajes_por_protocolo.get(protocolo, 0) + 1
            
            remitente = m["sender"]
            mensajes_por_remitente[remitente] = mensajes_por_remitente.get(remitente, 0) + 1

        mensaje_mas_reciente = max(m["timestamp"] for m in message_store)
        
        return {
            "total_de_mensajes": total,
            "mensajes_por_protocolo": mensajes_por_protocolo,
            "mensajes_por_remitente": mensajes_por_remitente,
            "ultimo_mensaje": mensaje_mas_reciente
        }
    
@app.delete("/mensajes/todos")
def eliminar_todos_los_mensajes():
    with store_lock:
        cantidad = len(message_store)
        message_store.clear()
        guardar_mensajes()
        return {
            "mensaje": f"Se borraron {cantidad} mensajes"
        }
    
        
@app.delete("/mensajes/protocolo/{protocolo}")
def eliminar_mensajes_por_protocolo(protocolo: str):

    protocolo = protocolo.upper()
    if protocolo not in ["TCP", "UDP"]:
        return {"error": "Protocolo inválido. Usa 'TCP' o 'UDP'"}
    
    with store_lock:
        conservados = []     
        borrados = 0         
        
        for m in message_store:
            if m["protocol"] == protocolo:
                borrados += 1
            else:
                conservados.append(m)   
        
        message_store.clear()
        message_store.extend(conservados)
        guardar_mensajes()
        
        return {
            "borrados": borrados,
            "protocolo": protocolo,
            "mensaje": f"Se eliminaron {borrados} mensajes de tipo {protocolo}"
        }     

class PeerModel(BaseModel):
    nombre: str
    ip: str
    puerto_tcp: int
    puerto_udp: int

@app.get("/peers")
def get_peers():
    return listar_peers()

@app.post("/peers")
def add_peer(peer: PeerModel):
    if agregar_peer(peer.nombre, peer.ip, peer.puerto_tcp, peer.puerto_udp):
        return {"mensaje": f"Peer '{peer.nombre}' agregado"}
    else:
        return {"error": "Ya existe un contacto con ese mismo nombre"}, 400

@app.get("/peers/status")
def ver_estado_peers():
    return obtener_estado()


@app.get("/reloj")
def ver_reloj():
    return {"lamport_time": obtener_tiempo()}


@app.get("/", response_class=HTMLResponse)
@app.get("/", response_class=HTMLResponse)
def dashboard():
    return """
<!DOCTYPE html>
<html>
<head>
    <meta charset="UTF-8">
    <title>Mensajería SD</title>
    <style>
        body { font-family: Arial; margin: 20px; background: #efeff3; }
        .container { 
            max-width: 1000px; 
            margin: auto; 
            background: #ffffff; 
            padding: 20px; 
            border-radius: 12px;
            overflow: auto;
            position: relative;
            box-shadow: 0 2px 12px rgba(0, 0, 0, 0.10);
        }
        .logo {
            position: absolute;
            top: 20px;
            left: 20px;
            width: 80px;
            height: auto;
            border-radius: 0;
        }
        h1 { 
            text-align: center;
            margin-top: 0;
            color: #2aabee;
            font-size: 1.6em;
            letter-spacing: 1px;
        }
        .info { 
            background: #e8f5fd;
            padding: 8px; 
            border-radius: 8px; 
            margin-bottom: 20px; 
            text-align: center; 
            font-size: 0.9em; 
            clear: both;
            color: #1a1a2e;
            border-left: 4px solid #2aabee;
        }
        .stats { display: flex; gap: 15px; margin-bottom: 20px; }
        .stat-card { 
            background: #f1f9fe;
            flex: 1; 
            text-align: center; 
            padding: 10px; 
            border-radius: 8px;
            border-top: 4px solid #2aabee;
            box-shadow: 0 2px 6px rgba(0,0,0,0.06);
            transition: transform 0.2s;
        }
        .stat-card:hover { transform: translateY(-2px); }
        .stat-number { font-size: 1.8em; font-weight: bold; color: #2aabee; }
        .filtros, .acciones { margin-bottom: 15px; }
        button { 
            padding: 6px 12px; 
            margin-right: 8px; 
            border: none; 
            border-radius: 6px; 
            cursor: pointer;
            transition: opacity 0.2s, transform 0.1s;
            font-weight: 600;
        }
        button:hover { opacity: 0.85; transform: translateY(-1px); }
        button:active { transform: translateY(0); }
        .filtro { background: #2aabee; color: white; }
        .eliminar { background: #e53935; color: white; }
        table { width: 100%; border-collapse: collapse; }
        th, td { border: 1px solid #d8eaf6; padding: 6px; text-align: left; }
        th { background: #2aabee; color: white; }
        tbody tr:nth-child(even) { background: #f1f9fe; }
        tbody tr:hover { background: #d6eefa; transition: background 0.15s; }
        .badge { display: inline-block; padding: 2px 8px; border-radius: 10px; color: white; font-weight: 600; }
        .TCP { background: #29b96e; }
        .UDP { background: #f5923e; }
        .footer { margin-top: 15px; font-size: 0.8em; text-align: center; clear: both; color: #888; }
        .footer a { color: #2aabee; text-decoration: none; }
        .footer a:hover { text-decoration: underline; }
    </style>
</head>
<body>
    <div class="container">
        <img class="logo" src="https://tse4.mm.bing.net/th/id/OIP.2FPUolnCiTDDGhJ-4dd--QHaDo?rs=1&pid=ImgDetMain&o=7&rm=3" alt="Logo">
        <h1> Sistema de Mensajería </h1>
        <div class="info">
           <strong>Sistemas Distribuidos - UIS 2026-1</strong><br>
           <strong>Profesor: Sergio Augusto Gelvez C.</strong><br>
           <strong>Autores: Mario Moreno, Elias Arrieta, Angel Corzo Y Emanuel Miranda</strong><br>
           <strong>Estudiantes de ingeniería en Ciencia de Datos - Tercer semestre</strong>
        </div>
        <div class="stats" id="stats">
            <div class="stat-card"><div class="stat-number" id="total">0</div><div>Total</div></div>
            <div class="stat-card"><div class="stat-number" id="tcpCount">0</div><div>TCP</div></div>
            <div class="stat-card"><div class="stat-number" id="udpCount">0</div><div>UDP</div></div>
            <div class="stat-card"><div class="stat-number" id="ultimo">-</div><div>Último</div></div>
            <div class="stat-card"><div class="stat-number" id="lamportReloj">0</div><div>Reloj Lamport</div></div>
        </div>
        <div class="filtros">
            <button class="filtro" onclick="cargar()">Todos</button>
            <button class="filtro" onclick="cargar('TCP')">TCP</button>
            <button class="filtro" onclick="cargar('UDP')">UDP</button>
        </div>
        <div class="acciones">
            <button class="eliminar" onclick="borrar('todos')">Borrar todos</button>
            <button class="eliminar" onclick="borrar('TCP')">Borrar TCP</button>
            <button class="eliminar" onclick="borrar('UDP')">Borrar UDP</button>
        </div>
        <table id="tabla">
            <thead>
                <tr><th>Timestamp</th><th>Remitente</th><th>Mensaje</th><th>Protocolo</th></tr>
            </thead>
            <tbody id="cuerpo">
                <tr><td colspan="4">Cargando...</td></tr>
            </tbody>
        </table>
        <div class="footer">Actualización cada 5 segundos | <a href="/docs" target="_blank">API Docs</a></div>
    </div>
    <script>
        let filtro = '';
        async function cargar(proto) {
            if (proto !== undefined) filtro = proto;
            let url = '/mensajes' + (filtro ? '?protocol='+filtro : '');
            try {
                let res = await fetch(url);
                let data = await res.json();
                let tbody = document.getElementById('cuerpo');
                if (data.length === 0) { tbody.innerHTML = '<tr><td colspan="4">No hay mensajes</td></tr>'; return; }
                let html = '';
                for (let m of data) {
                    html += `<tr>
                        <td>${escape(m.timestamp)}</td>
                        <td>${escape(m.sender)}</td>
                        <td>${escape(m.content)}</td>
                        <td><span class="badge ${m.protocol}">${m.protocol}</span></td>
                    </tr>`;
                }
                tbody.innerHTML = html;
            } catch(e) { console.error(e); }
        }
        async function cargarStats() {
            try {
                let res = await fetch('/estadistica');
                let s = await res.json();
                document.getElementById('total').innerText = s.total_de_mensajes || 0;
                document.getElementById('tcpCount').innerText = s.mensajes_por_protocolo?.TCP || 0;
                document.getElementById('udpCount').innerText = s.mensajes_por_protocolo?.UDP || 0;
                document.getElementById('ultimo').innerText = s.ultimo_mensaje ? new Date(s.ultimo_mensaje).toLocaleTimeString() : '-';
            } catch(e) {}
        }
        async function cargarReloj() {
            try {
                let res = await fetch('/reloj');
                let data = await res.json();
                document.getElementById('lamportReloj').innerText = data.lamport_time;
            } catch(e) { console.warn("Error cargando reloj", e); }
        }
        async function borrar(tipo) {
            if (!confirm(`¿Borrar ${tipo === 'todos' ? 'todos los mensajes' : 'solo ' + tipo}?`)) return;
            let url = tipo === 'todos' ? '/mensajes/todos' : `/mensajes/protocolo/${tipo}`;
            await fetch(url, { method: 'DELETE' });
            cargar();
            cargarStats();
        }
        function escape(s) { return s ? s.replace(/[&<>]/g, function(c){ return c==='&'?'&amp;':c==='<'?'&lt;':'&gt;'; }) : ''; }
        cargar();
        cargarStats();
        cargarReloj();
        setInterval(() => { 
            cargar(); 
            cargarStats(); 
            cargarReloj(); 
        }, 5000);
    </script>
</body>
</html>
    """