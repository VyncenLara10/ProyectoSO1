import socket
import threading
import os
import json
import shutil
import time
import hashlib
from datetime import datetime


SERVER_HOST = "0.0.0.0"
SERVER_PORT = 9090
SYNC_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sync_folder")
CHECK_INTERVAL = 10

sync_lock = threading.Lock()


state = {
    "client_snapshot": {},   
    "pending_copy": [],      
    "pending_delete": [],
    "running": True
}


def log(hilo, mensaje):
    timestamp = datetime.now().strftime("%H:%M:%S")
    print(f"[{timestamp}] [HILO-{hilo}] {mensaje}")


def get_dir_snapshot(path):
    snapshot = {}
    if not os.path.exists(path):
        return snapshot
    for root, dirs, files in os.walk(path):
        for fname in files:
            full_path = os.path.join(root, fname)
            rel_path = os.path.relpath(full_path, path)
            try:
                with open(full_path, "rb") as f:
                    file_hash = hashlib.md5(f.read()).hexdigest()
                snapshot[rel_path] = file_hash
            except Exception as e:
                log("UTIL", f"No se pudo leer {rel_path}: {e}")
    return snapshot


def handle_client_connection(conn, addr):
    """Maneja una conexion entrante de un cliente. Recibe su snapshot y responde con instrucciones."""
    log("RED", f"Cliente conectado desde {addr}")
    try:
        raw = b""
        while True:
            chunk = conn.recv(4096)
            if not chunk:
                break
            raw += chunk
            if b"__END__" in raw:
                raw = raw.replace(b"__END__", b"")
                break

        client_data = json.loads(raw.decode("utf-8"))
        action = client_data.get("action")

        if action == "snapshot":
            client_snapshot = client_data.get("snapshot", {})
            log("RED", f"Snapshot recibido del cliente: {len(client_snapshot)} archivos")

            server_snapshot = get_dir_snapshot(SYNC_DIR)

            # Calcular diferencias
            archivos_nuevos = []    # estan en cliente, no en servidor
            archivos_borrar = []    # estan en servidor, no en cliente
            archivos_mod = []       # misma ruta, diferente hash

            for rel_path, chash in client_snapshot.items():
                if rel_path not in server_snapshot:
                    archivos_nuevos.append(rel_path)
                elif server_snapshot[rel_path] != chash:
                    archivos_mod.append(rel_path)

            for rel_path in server_snapshot:
                if rel_path not in client_snapshot:
                    archivos_borrar.append(rel_path)

            log("HILO-1", f"Archivos nuevos detectados: {archivos_nuevos}")
            log("HILO-1", f"Archivos modificados detectados: {archivos_mod}")
            log("HILO-1", f"Archivos a eliminar del servidor: {archivos_borrar}")

            # Actualizar estado compartido para los otros hilos
            with sync_lock:
                state["client_snapshot"] = client_snapshot
                state["pending_copy"] = archivos_nuevos + archivos_mod
                state["pending_delete"] = archivos_borrar

            respuesta = {
                "status": "ok",
                "to_send": archivos_nuevos + archivos_mod,
                "to_delete_on_server": archivos_borrar
            }
            conn.sendall(json.dumps(respuesta).encode("utf-8") + b"__END__")

        elif action == "upload":
            rel_path = client_data.get("path")
            content_b64 = client_data.get("content")
            import base64
            content = base64.b64decode(content_b64)
            dest_path = os.path.join(SYNC_DIR, rel_path)
            os.makedirs(os.path.dirname(dest_path), exist_ok=True)
            with open(dest_path, "wb") as f:
                f.write(content)
            log("HILO-2", f"Archivo copiado al servidor: {rel_path} ({len(content)} bytes)")
            conn.sendall(json.dumps({"status": "ok"}).encode("utf-8") + b"__END__")

        elif action == "delete_confirm":
            rel_path = client_data.get("path")
            dest_path = os.path.join(SYNC_DIR, rel_path)
            if os.path.exists(dest_path):
                os.remove(dest_path)
                log("HILO-3", f"Archivo eliminado del servidor: {rel_path}")

                parent = os.path.dirname(dest_path)
                if parent != SYNC_DIR and os.path.isdir(parent) and not os.listdir(parent):
                    os.rmdir(parent)
                    log("HILO-3", f"Carpeta vacia eliminada: {os.path.relpath(parent, SYNC_DIR)}")
            else:
                log("HILO-3", f"Archivo ya no existe, se omite: {rel_path}")
            conn.sendall(json.dumps({"status": "ok"}).encode("utf-8") + b"__END__")

        else:
            log("RED", f"Accion desconocida recibida: {action}")
            conn.sendall(json.dumps({"status": "error", "msg": "accion desconocida"}).encode("utf-8") + b"__END__")

    except Exception as e:
        log("RED", f"Error manejando cliente {addr}: {e}")
    finally:
        conn.close()
        log("RED", f"Conexion cerrada con {addr}")


def hilo_monitor():
    log("1", "Iniciado - escuchando conexiones de clientes")
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_sock.bind((SERVER_HOST, SERVER_PORT))
    server_sock.listen(10)
    server_sock.settimeout(1.0)
    log("1", f"Servidor TCP escuchando en {SERVER_HOST}:{SERVER_PORT}")

    while state["running"]:
        try:
            conn, addr = server_sock.accept()
            t = threading.Thread(target=handle_client_connection, args=(conn, addr), daemon=True)
            t.start()
        except socket.timeout:
            continue
        except Exception as e:
            if state["running"]:
                log("1", f"Error en accept: {e}")

    server_sock.close()
    log("1", "Detenido")


def hilo_sync():
    log("2", "Iniciado - monitoreando archivos copiados al servidor")
    last_seen = []

    while state["running"]:
        time.sleep(CHECK_INTERVAL)
        with sync_lock:
            pending = list(state["pending_copy"])

        if pending and pending != last_seen:
            log("2", f"Archivos pendientes de copia al servidor: {pending}")
            server_snap = get_dir_snapshot(SYNC_DIR)
            copiados = [p for p in pending if p in server_snap]
            if copiados:
                log("2", f"Archivos ya sincronizados con exito: {copiados}")
            else:
                log("2", "Aun esperando que el cliente envie los archivos...")
            last_seen = pending
        else:
            snap = get_dir_snapshot(SYNC_DIR)
            log("2", f"Estado actual del servidor: {len(snap)} archivos en sync_folder")

    log("2", "Detenido")



def hilo_cleanup():
    log("3", "Iniciado - monitoreando eliminaciones en el servidor")
    last_seen = []

    while state["running"]:
        time.sleep(CHECK_INTERVAL + 2)
        with sync_lock:
            pending = list(state["pending_delete"])

        if pending and pending != last_seen:
            log("3", f"Archivos marcados para eliminar del servidor: {pending}")
            server_snap = get_dir_snapshot(SYNC_DIR)
            eliminados = [p for p in pending if p not in server_snap]
            if eliminados:
                log("3", f"Archivos ya eliminados correctamente: {eliminados}")
            aun_presentes = [p for p in pending if p in server_snap]
            if aun_presentes:
                log("3", f"Archivos aun presentes esperando confirmacion del cliente: {aun_presentes}")
            last_seen = pending
        else:
            snap = get_dir_snapshot(SYNC_DIR)
            log("3", f"Sin eliminaciones pendientes. Servidor tiene {len(snap)} archivos.")

    log("3", "Detenido")


def main():
    os.makedirs(SYNC_DIR, exist_ok=True)
    print(f"  Carpeta sincronizada: {SYNC_DIR}")
    print(f"  Puerto: {SERVER_PORT}")
    print(f"  Intervalo de revision: {CHECK_INTERVAL}s")
    print()
    t1 = threading.Thread(target=hilo_monitor, name="Hilo Monitor", daemon=True)
    t2 = threading.Thread(target=hilo_sync, name="Hilo Copiador", daemon=True)
    t3 = threading.Thread(target=hilo_cleanup, name="Hilo Eliminador", daemon=True)

    t1.start()
    log("MAIN", "Hilo 1 Monitor iniciado")
    t2.start()
    log("MAIN", "Hilo 2 Copiador iniciado")
    t3.start()
    log("MAIN", "Hilo 3 Eliminador iniciado")

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        state["running"] = False
        t1.join(timeout=3)
        t2.join(timeout=3)
        t3.join(timeout=3)


main()
