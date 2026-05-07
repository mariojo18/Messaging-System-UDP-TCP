import threading
import uvicorn
import time
from client.messaging_node import tcp_listener, udp_listener, send_tcp_message, send_udp_message, cargar_mensajes, listar_peers, agregar_peer
from distributed.heartbeat import heartbeat_loop

MY_HOST = "10.14.51.22"
TCP_PORT = 5052  
UDP_PORT = 5055   
API_PORT = 8000   

def iniciar_api():
    uvicorn.run("api_server:app", host=MY_HOST, port=API_PORT, reload=False, log_level="error")

def mostrar_menu():
    print(" SISTEMA DE MENSAJERÍA ")
    print(f"Servidores activos: {MY_HOST}")
    print(f" - TCP: {TCP_PORT}")
    print(f" - UDP: {UDP_PORT}")
    print(f" - API: http://{MY_HOST}:{API_PORT}")
    print("\nOpciones:")
    print("1. Enviar mensaje TCP con ip manual")
    print("2. Enviar mensaje UDP con ip manual")
    print("3. Enviar mensaje TCP a un contacto")
    print("4. Enviar mensaje UDP a un contacto")
    print("5. Listar los contactos registrados")
    print("6. Agregar un nuevo contacto")
    print("0. Salir del sistema")
    

if __name__ == "__main__":
    cargar_mensajes()
    # Lanzar listeners TCP/UDP en hilos daemon
    t_tcp = threading.Thread(target=tcp_listener, args=(MY_HOST, TCP_PORT), daemon=True)
    t_udp = threading.Thread(target=udp_listener, args=(MY_HOST, UDP_PORT), daemon=True)
    t_tcp.start()
    t_udp.start()

    # Lanzar la API en un hilo daemon
    t_api = threading.Thread(target=iniciar_api, daemon=True)
    t_api.start()

    # Lanzar Heartbeats
    t_hb = threading.Thread(target=heartbeat_loop, daemon=True)
    t_hb.start()

    # Pequeña pausa para que los servidores arranquen
    time.sleep(1)
    print(f"[*] TCP listener en puerto {TCP_PORT}")
    print(f"[*] UDP listener en puerto {UDP_PORT}")
    print(f"[*] API iniciada en http://{MY_HOST}:{API_PORT}")
    

    while True:
        mostrar_menu()
        opcion = input("Seleccione una opción: ").strip()
        

        if opcion == "1":
            ip = input("IP destino: ").strip()
            try:
                puerto = int(input("Puerto destino: ").strip())
            except ValueError:
                print("Puerto inválido")
                continue
            remitente = input("Tu nombre: ").strip()
            mensaje = input("Mensaje: ").strip()
            send_tcp_message(ip, puerto, remitente, mensaje)

        elif opcion == "2":
            ip = input("Ingrese la IP del destino: ").strip()
            try:
                puerto = int(input("Puerto destino: ").strip())
            except ValueError:
                print("Puerto inválido")
                continue
            remitente = input("Tu nombre: ").strip()
            mensaje = input("Mensaje: ").strip()
            send_udp_message(ip, puerto, remitente, mensaje)
        
        elif opcion == "3":  
         mis_contactos = listar_peers()
         if not mis_contactos:
            print("No tienes contactos registrados. ")

         else:
            print("Mis Contactos:")
            for p in mis_contactos:
                print(f" {p['nombre']} (IP: {p['ip']}, TCP: {p['puerto_tcp']})")

            nombre_contacto = input("Ingrese el nombre del contacto: ").strip()
            peer_encontrado = None
            for p in mis_contactos:
                if p["nombre"].lower() == nombre_contacto.lower():
                    peer_encontrado = p
                    break
            if peer_encontrado:
                remitente = input("Tu nombre: ")
                mensaje = input("Mensaje: ")
                send_tcp_message(peer_encontrado["ip"], peer_encontrado["puerto_tcp"], remitente, mensaje)
            else:
                print("No se encontró un contacto con ese nombre.")

        elif opcion == "4":
          
          mis_contactos = listar_peers()
          if not mis_contactos:
            print("No Tienes contactos registrados.")
          else:
            print("Mis contactos:")
            for p in mis_contactos:
                print(f" {p['nombre']} (IP: {p['ip']}, UDP: {p['puerto_udp']})")
            nombre_peer = input("Ingrese el nombre del contacto: ").strip()
            peer_encontrado = None
            for p in mis_contactos:
                if p["nombre"].lower() == nombre_peer.lower():
                    peer_encontrado = p
                    break
            if peer_encontrado:
                remitente = input("Tu nombre: ")
                mensaje = input("Mensaje: ")
                send_udp_message(peer_encontrado["ip"], peer_encontrado["puerto_udp"], remitente, mensaje)
            else:
                print("No se encontró un contacto con ese nombre.")

        
        elif opcion == "5":
         contactos = listar_peers()
         if not contactos:
           print("No hay contactos.")
         else:
          print("\nMis contactos:")
         for p in contactos:
            print(f" {p['nombre']} --- IP: {p['ip']} --- TCP: {p['puerto_tcp']} --- UDP: {p['puerto_udp']}")
 
        elif opcion == "6":
         nombre = input("Nombre del contacto que quieres agregar: ").strip()
         ip = input("Ingresa la direccion IP del contacto que quieres aagregar: ").strip()
         try:
          tcp = int(input("Puerto TCP: ").strip())
          udp = int(input("Puerto UDP: ").strip())
         except ValueError:
          print("Puerto inválido. Tienes que ingresar un número entero.")
          input("Presione enter para continuar")
          continue
         if agregar_peer(nombre, ip, tcp, udp):
            print(f"Peer '{nombre}' agregado correctamente.")
         else:
            print(f"Ya existe un peer con el nombre '{nombre}'.")

        elif opcion=="0":
           print("Terminando el sistema")
           break
       