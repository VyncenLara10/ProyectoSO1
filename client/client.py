import socket
import threading
import os
import json
import hashlib
import time
import base64
from datetime import datetime

SERVER_HOST = "127.0.0.1"
SERVER_PORT = 9090
WATCH_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "watch_folder")
CHECK_INTERVAL = 10

state_lock = threading.Lock()

state = {
    "last_snapshot": {},
    "running": True,
    "ciclos": 0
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


def send_recv(payload_dict):
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(15)
        sock.connect((SERVER_HOST, SERVER_PORT))
        data = json.dumps(payload_dict).encode("utf-8") + b"__END__"
        sock.sendall(data)

        raw = b""
        while True:
            chunk = sock.recv(4096)
            if not chunk:
                break
            raw += chunk
            if b"__END__" in raw:
                raw = raw.replace(b"__END__", b"")
                break
        sock.close()
        return json.loads(raw.decode("utf-8"))
    except Exception as e:
        log("RED", f"Error de conexion con el servidor: {e}")
        return None


def hilo_monitor():
    """Hilo 1: Escanea la carpeta vigilada y envia el snapshot al servidor para detectar diferencias."""
    log("1", "Iniciado - vigilando cambios en la carpeta local")

    while state["running"]:
        time.sleep(CHECK_INTERVAL)

        current_snapshot = get_dir_snapshot(WATCH_DIR)

        with state_lock:
            last = state["last_snapshot"]
            ciclo = state["ciclos"] + 1
            state["ciclos"] = ciclo

        nuevos = [p for p in current_snapshot if p not in last]
        eliminados = [p for p in last if p not in current_snapshot]
        modificados = [p for p in current_snapshot if p in last and current_snapshot[p] != last[p]]

        log("1", f"Ciclo #{ciclo} - Escaneando {WATCH_DIR}")
        log("1", f"Archivos en carpeta local: {len(current_snapshot)}")

        if nuevos:
            log("1", f"Archivos nuevos detectados localmente: {nuevos}")
        if modificados:
            log("1", f"Archivos modificados detectados: {modificados}")
        if eliminados:
            log("1", f"Archivos eliminados localmente: {eliminados}")
        if not nuevos and not modificados and not eliminados:
            log("1", "Sin cambios locales detectados en este ciclo")


        log("1", "Enviando snapshot al servidor...")
        respuesta = send_recv({"action": "snapshot", "snapshot": current_snapshot})

        if respuesta is None:
            log("1", "No se pudo contactar al servidor, reintentando en el proximo ciclo")
            continue

        to_send = respuesta.get("to_send", [])
        to_delete = respuesta.get("to_delete_on_server", [])

        log("1", f"Servidor requiere recibir {len(to_send)} archivo(s)")
        log("1", f"Servidor eliminara {len(to_delete)} archivo(s)")

        with state_lock:
            state["last_snapshot"] = current_snapshot
            state["pending_upload"] = to_send
            state["pending_delete_server"] = to_delete

    log("1", "Detenido")


def hilo_sync():
    log("2", "Iniciado - esperando archivos para enviar al servidor")
    time.sleep(2)  # Esperar que el hilo 1 inicie primero

    while state["running"]:
        time.sleep(CHECK_INTERVAL)

        with state_lock:
            pending = list(state.get("pending_upload", []))

        if not pending:
            log("2", "Sin archivos pendientes para subir al servidor")
            continue

        log("2", f"Iniciando subida de {len(pending)} archivo(s): {pending}")

        for rel_path in pending:
            full_path = os.path.join(WATCH_DIR, rel_path)
            if not os.path.exists(full_path):
                log("2", f"Archivo ya no existe localmente, se omite: {rel_path}")
                continue

            try:
                with open(full_path, "rb") as f:
                    content = f.read()
                content_b64 = base64.b64encode(content).decode("utf-8")

                log("2", f"Subiendo archivo: {rel_path} ({len(content)} bytes)...")
                respuesta = send_recv({
                    "action": "upload",
                    "path": rel_path,
                    "content": content_b64
                })

                if respuesta and respuesta.get("status") == "ok":
                    log("2", f"Archivo subido correctamente: {rel_path}")
                else:
                    log("2", f"Error al subir archivo: {rel_path}")

            except Exception as e:
                log("2", f"Error procesando {rel_path}: {e}")

        with state_lock:
            state["pending_upload"] = []

        log("2", "Ciclo de subida completado")

    log("2", "Detenido")



def hilo_cleanup():
    """Hilo 3: Solicita al servidor eliminar archivos que ya no existen en el cliente."""
    log("3", "Iniciado - esperando instrucciones de eliminacion")
    time.sleep(3)

    while state["running"]:
        time.sleep(CHECK_INTERVAL + 1)

        with state_lock:
            pending = list(state.get("pending_delete_server", []))

        if not pending:
            log("3", "Sin archivos para eliminar del servidor")
            continue

        log("3", f"Solicitando eliminacion de {len(pending)} archivo(s) del servidor: {pending}")

        for rel_path in pending:
            log("3", f"Enviando orden de eliminacion: {rel_path}")
            respuesta = send_recv({
                "action": "delete_confirm",
                "path": rel_path
            })
            if respuesta and respuesta.get("status") == "ok":
                log("3", f"Archivo eliminado del servidor: {rel_path}")
            else:
                log("3", f"Error al eliminar {rel_path} del servidor")

        with state_lock:
            state["pending_delete_server"] = []

        log("3", "Ciclo de eliminacion completado")

    log("3", "Detenido")


def crear_archivos_demo():
    os.makedirs(WATCH_DIR, exist_ok=True)
    if not os.listdir(WATCH_DIR):
        log("DEMO", "Carpeta vacia detectada. Creando archivos de ejemplo...")
        with open(os.path.join(WATCH_DIR, "archivo1.txt"), "w") as f:
            f.write("Este es el archivo 1 de prueba.\nCreado automaticamente.\n")
        os.makedirs(os.path.join(WATCH_DIR, "subcarpeta"), exist_ok=True)
        with open(os.path.join(WATCH_DIR, "subcarpeta", "archivo2.txt"), "w") as f:
            f.write("Este archivo esta dentro de una subcarpeta.\n")
        with open(os.path.join(WATCH_DIR, "notas.md"), "w") as f:
            f.write("# Notas\n\nEste es un archivo markdown de prueba.\n")
        log("DEMO", "Archivos de demo creados en watch_folder/")


def main():
    os.makedirs(WATCH_DIR, exist_ok=True)
    print("  CLIENTE")
    print(f"  Carpeta vigilada: {WATCH_DIR}")
    print(f"  Servidor: {SERVER_HOST}:{SERVER_PORT}")
    print(f"  Intervalo de revision: {CHECK_INTERVAL}s")
    print()

    crear_archivos_demo()

    state["pending_upload"] = []
    state["pending_delete_server"] = []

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
        print()
        state["running"] = False
        t1.join(timeout=3)
        t2.join(timeout=3)
        t3.join(timeout=3)


main()
