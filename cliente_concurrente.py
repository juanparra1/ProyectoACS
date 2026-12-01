"""
====================================================================================================
Archivo: cliente_concurrente.py
Propósito:
    Cliente TCP heredado del Taller 2 / Parcial 2 (framing de 4 bytes !I y lanzamiento paralelo
    Fork-Join), extendido para consumir los 3 servicios de la Papelería (CATALOGO, COMPRAR,
    REABASTECER) y ejecutar pruebas de competencia concurrente sobre SQLite.
    Nota: Solo las líneas marcadas con [NUEVO] o [MODIFICADO] cambian respecto a la entrega base.
====================================================================================================
"""

import socket
import struct
import threading
import time
import sys
import json                                                    # Serialización JSON para protocolo multiservicio

HOST_PREDETERMINADO = "127.0.0.1"
PUERTO_PREDETERMINADO = 5000
TAMANO_CABECERA = 4


def enviar_mensaje(sock: socket.socket, mensaje: str) -> None:
    """
    Convierte el texto de la solicitud a bytes UTF-8 y le antepone 4 bytes (!I)
    con su tamaño exacto antes de enviarlo por el socket.
    """
    carga_bytes = mensaje.encode('utf-8')
    cabecera_longitud = struct.pack("!I", len(carga_bytes))
    sock.sendall(cabecera_longitud + carga_bytes)


def recibir_exacto(sock: socket.socket, cantidad_bytes: int) -> bytes:
    """
    Lee del socket en un ciclo while hasta recibir exactamente 'cantidad_bytes'.
    """
    trozos_recolectados = []
    bytes_restantes = cantidad_bytes

    while bytes_restantes > 0:
        trozo = sock.recv(min(65536, bytes_restantes))
        if not trozo:
            raise ConnectionError("El servidor cerró la conexión inesperadamente.")
        trozos_recolectados.append(trozo)
        bytes_restantes -= len(trozo)

    return b"".join(trozos_recolectados)


def recibir_mensaje(sock: socket.socket) -> str | None:
    """
    Lee primero los 4 bytes de cabecera y luego el cuerpo completo de la respuesta.
    """
    try:
        cabecera = recibir_exacto(sock, TAMANO_CABECERA)
    except ConnectionError:
        return None

    (longitud_cuerpo,) = struct.unpack("!I", cabecera)
    cuerpo_bytes = recibir_exacto(sock, longitud_cuerpo)
    return cuerpo_bytes.decode('utf-8', errors='replace')


def enviar_peticion_socket(peticion_dict: dict, host: str, puerto: int) -> dict:  # Cliente genérico JSON sobre framing TCP
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.settimeout(10.0)                                  # Timeout defensivo de respuesta
        sock.connect((host, puerto))
        enviar_mensaje(sock, json.dumps(peticion_dict))        # Envía solicitud estructurada JSON
        raw = recibir_mensaje(sock)
        if not raw:
            return {"exito": False, "mensaje": "Respuesta vacía del servidor"}
        return json.loads(raw)                                 #Decodifica respuesta JSON del servidor
    except OSError as err:                                     #  Manejo limpio si el servidor TCP está apagado
        return {"exito": False, "mensaje": f"No se pudo conectar con {host}:{puerto}: {err}"}
    finally:
        sock.close()


def consultar_catalogo_socket(host: str, puerto: int) -> None:  # Invoca Servicio 1 (CATALOGO) por socket
    peticion = {"accion": "CATALOGO"}                          #  Payload de consulta de catálogo
    print(f"\n[CLIENTE] Consultando catálogo de papelería en {host}:{puerto}...")
    resp = enviar_peticion_socket(peticion, host, puerto)
    if not resp.get("exito"):
        print(f" [!] Error: {resp.get('mensaje')}")
        return
    print("-" * 65)
    print(f" {'CÓDIGO':<8} | {'PRODUCTO':<28} | {'PRECIO':<10} | {'STOCK'}")
    print("-" * 65)
    for p in resp.get("productos", []):                        #  Imprime productos desde SQLite
        print(f" {p['codigo']:<8} | {p['nombre']:<28} | ${p['precio']:<9.2f} | {p['stock']} uds")
    print("-" * 65)


def comprar_producto_socket(codigo: str, cantidad: int, cliente_id: str, host: str, puerto: int) -> None:  # Invoca Servicio 2 (COMPRAR)
    peticion = {                                               #  Payload de compra atómica
        "accion": "COMPRAR",
        "codigo": codigo,
        "cantidad": cantidad,
        "cliente_id": cliente_id
    }
    inicio = time.perf_counter()
    resp = enviar_peticion_socket(peticion, host, puerto)
    duracion = time.perf_counter() - inicio

    print("\n" + "=" * 65)
    print(f" [RESPUESTA DE COMPRA] (Tiempo: {duracion:.2f} s)")
    print(f" Estado   : {'✓ EXITOSA' if resp.get('exito') else '✗ RECHAZADA'}")
    print(f" Mensaje  : {resp.get('mensaje')}")
    factura = resp.get("factura")                              # Muestra factura generada por SQLite
    if factura:
        print(f" Factura  : Venta #{factura['venta_id']} | Total: ${factura['total']:.2f}")
        print(f" Stock restante en BD: {factura['stock_restante']} unidades")
    print("=" * 65)


def reabastecer_producto_socket(codigo: str, cantidad: int, api_key: str, host: str, puerto: int) -> None:  #  Invoca Servicio 3 (REABASTECER) con seguridad
    peticion = {                                               #  Incluye api_key en el payload TCP
        "accion": "REABASTECER",
        "codigo": codigo,
        "cantidad": cantidad,
        "api_key": api_key
    }
    resp = enviar_peticion_socket(peticion, host, puerto)
    print("\n" + "=" * 65)
    print(f" [RESPUESTA DE REABASTECIMIENTO]")
    print(f" Estado   : {'✓ EXITOSO' if resp.get('exito') else '✗ RECHAZADO'}")
    print(f" Mensaje  : {resp.get('mensaje')}")
    if resp.get("exito"):
        print(f" Stock    : {resp.get('stock_anterior')} -> {resp.get('stock_actual')} unidades")
    print("=" * 65)


def simular_compras_concurrentes(cantidad_clientes: int, codigo_producto: str, host: str, puerto: int) -> None:  #  Evolución del lanzador Fork-Join para competir por stock
    print("=" * 75)
    print(f" >>> LANZANDO {cantidad_clientes} CLIENTES EN PARALELO COMPITIENDO POR '{codigo_producto}' <<<")
    print(f" Servidor: {host}:{puerto}")
    print("=" * 75)

    cerrojo_print = threading.Lock()
    resultados = []

    def tarea_cliente(i: int):
        cid = f"Cliente-Paralelo-{i:02d}"
        inicio = time.perf_counter()
        try:
            resp = enviar_peticion_socket({                    #  Cada hilo dispara una compra simultánea por socket
                "accion": "COMPRAR",
                "codigo": codigo_producto,
                "cantidad": 1,
                "cliente_id": cid
            }, host, puerto)
            duracion = time.perf_counter() - inicio
            with cerrojo_print:
                estado = "✓ COMPRÓ" if resp.get("exito") else "✗ AGOTADO/RECHAZADO"
                print(f" [{cid}] {estado:<18} | {resp.get('mensaje')} ({duracion:.2f}s)")
                resultados.append(resp.get("exito", False))
        except Exception as err:
            with cerrojo_print:
                print(f" [{cid}] ERROR de conexión: {err}")
                resultados.append(False)

    hilos = [threading.Thread(target=tarea_cliente, args=(i,)) for i in range(1, cantidad_clientes + 1)]
    tiempo_inicio = time.perf_counter()

    for h in hilos:
        h.start()
    for h in hilos:
        h.join()

    total_tiempo = time.perf_counter() - tiempo_inicio
    exitos = sum(1 for r in resultados if r)
    print("-" * 75)
    print(f" Resumen: {exitos} compras aprobadas, {cantidad_clientes - exitos} rechazadas por falta de stock.")
    print(f" Tiempo total transcurrido: {total_tiempo:.2f} segundos.")
    print("=" * 75)


def menu_interactivo(host: str, puerto: int) -> None:          # Menú interactivo para consumir todos los servicios por socket
    while True:
        print("\n" + "=" * 50)
        print("     PAPELERÍA ACS — CLIENTE POR SOCKETS")
        print("=" * 50)
        print(" 1. Ver catálogo y existencias en SQLite (CATALOGO)")
        print(" 2. Comprar producto (COMPRAR)")
        print(" 3. Reabastecer inventario con clave (REABASTECER)")  # Acceso al 3er servicio desde el cliente CLI
        print(" 4. Simular carrera de clientes concurrentes")
        print(" 0. Salir")
        print("=" * 50)

        opc = input(" Seleccione una opción: ").strip()

        if opc == "1":
            consultar_catalogo_socket(host, puerto)

        elif opc == "2":
            consultar_catalogo_socket(host, puerto)
            cod = input(" Ingrese código del producto [ej: LAP-01]: ").strip().upper() or "LAP-01"
            cant_str = input(" Cantidad a comprar [ej: 1]: ").strip() or "1"
            cid = input(" ID de Cliente [ej: CLI-01]: ").strip() or "CLI-01"
            cant = int(cant_str) if cant_str.isdigit() else 1
            comprar_producto_socket(cod, cant, cid, host, puerto)

        elif opc == "3":                                       # Flujo interactivo para reabastecer por socket
            consultar_catalogo_socket(host, puerto)
            cod = input(" Código del producto a reabastecer [ej: LAP-01]: ").strip().upper() or "LAP-01"
            cant_str = input(" Cantidad a sumar [ej: 10]: ").strip() or "10"
            api_key = input(" Clave administrativa (API Key): ").strip()
            cant = int(cant_str) if cant_str.isdigit() else 10
            reabastecer_producto_socket(cod, cant, api_key, host, puerto)

        elif opc == "4":
            cant_str = input(" ¿Cuántos clientes simultáneos lanzar? [ej: 5]: ").strip() or "5"
            cod = input(" ¿Por cuál producto van a competir? [ej: LAP-01]: ").strip().upper() or "LAP-01"
            num = int(cant_str) if cant_str.isdigit() else 5
            simular_compras_concurrentes(num, cod, host, puerto)

        elif opc == "0":
            print(" Saliendo del cliente. ¡Hasta luego!")
            break
        else:
            print(" [!] Opción inválida.")


if __name__ == "__main__":
    host_destino = HOST_PREDETERMINADO
    puerto_destino = PUERTO_PREDETERMINADO

    if len(sys.argv) > 1 and sys.argv[1].isdigit():            #  Soporta ráfaga directa por CLI o menú interactivo
        num_clientes = int(sys.argv[1])
        simular_compras_concurrentes(num_clientes, "LAP-01", host_destino, puerto_destino)
    else:
        menu_interactivo(host_destino, puerto_destino)
