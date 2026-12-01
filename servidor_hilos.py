"""
====================================================================================================
Archivo: servidor_hilos.py
Propósito:
    Servidor TCP multicliente heredado del Taller 2 / Parcial 2 (patrón Thread-per-Connection
    con framing de 4 bytes !I y threading.Lock), extendido con despacho multiservicio,
    persistencia en SQLite y validación de seguridad.
    Nota: Solo las líneas marcadas con [NUEVO] o [MODIFICADO] cambian respecto a la entrega base.
====================================================================================================
"""

import socket
import struct
import threading
import time
import datetime
import sys
import json                                                    #  Serialización JSON para solicitudes/respuestas multiservicio
import os                                                      # Lectura de clave admin desde variable de entorno
from capa_datos import db, CapaDatosError                      #  Conexión a capa de datos persistente SQLite

HOST_PREDETERMINADO = "127.0.0.1"
PUERTO_PREDETERMINADO = 5000
TAMANO_CABECERA = 4
COLA_BACKLOG = 128
TIEMPO_ATENCION_SEGUNDOS = 0.5                                 # Ajustado de 2.0s a 0.5s para demos ágiles de compras
CLAVE_ADMIN_API = os.getenv("API_KEY_ADMIN", "admin123")       # Clave requerida para reabastecer por socket


def enviar_mensaje(sock: socket.socket, mensaje: str) -> None:
    """
    Convierte un texto a bytes UTF-8 y lo envía precedido de una cabecera de 4 bytes (!I)
    que indica su longitud exacta. Así evitamos que TCP fragmente o mezcle mensajes.
    """
    carga_bytes = mensaje.encode('utf-8')
    cabecera_longitud = struct.pack("!I", len(carga_bytes))
    sock.sendall(cabecera_longitud + carga_bytes)


def recibir_exacto(sock: socket.socket, cantidad_bytes: int) -> bytes:
    """
    Lee del socket en un ciclo while hasta completar exactamente 'cantidad_bytes'.
    Si el cliente cierra la conexión antes de tiempo, lanza ConnectionError.
    """
    trozos_recolectados = []
    bytes_restantes = cantidad_bytes

    while bytes_restantes > 0:
        trozo = sock.recv(min(65536, bytes_restantes))
        if not trozo:
            raise ConnectionError("El cliente cerró la conexión antes de completar el mensaje.")
        trozos_recolectados.append(trozo)
        bytes_restantes -= len(trozo)

    return b"".join(trozos_recolectados)


def recibir_mensaje(sock: socket.socket) -> str | None:
    """
    Lee primero los 4 bytes de cabecera para conocer el tamaño del mensaje,
    y luego lee exactamente esa cantidad de bytes del cuerpo decodificándolos a UTF-8.
    """
    try:
        cabecera = recibir_exacto(sock, TAMANO_CABECERA)
    except ConnectionError:
        return None

    (longitud_cuerpo,) = struct.unpack("!I", cabecera)
    cuerpo_bytes = recibir_exacto(sock, longitud_cuerpo)
    return cuerpo_bytes.decode('utf-8', errors='replace')


class ServidorConcurrente:
    """
    Servidor TCP multicliente que lanza un hilo dedicado por cada conexión entrante
    y sincroniza el acceso a sus recursos compartidos con threading.Lock().
    """

    def __init__(self, host: str = HOST_PREDETERMINADO, puerto: int = PUERTO_PREDETERMINADO):
        self.host = host
        self.puerto = puerto
        self.socket_servidor = None

        self.contador_clientes = 0
        self.cerrojo_estado = threading.Lock()                 # El log en memoria (self.log_conexiones) migró a SQLite

    def procesar_servicio_papeleria(self, solicitud_texto: str, nombre_hilo: str, ip: str, puerto: int) -> dict:  # Despachador multiservicio (Pregunta 12)
        accion = "COMPRAR"                                     # Acción por defecto para compatibilidad
        parametros = {}

        try:
            datos_json = json.loads(solicitud_texto)           #  Decodifica payload JSON del cliente
            if isinstance(datos_json, dict):
                accion = str(datos_json.get("accion", "COMPRAR")).upper().strip()  #Extrae servicio solicitado
                parametros = datos_json
            else:
                parametros = {"descripcion": str(datos_json)}
        except json.JSONDecodeError:                           #  Fallback para solicitudes en texto plano
            sol_lower = solicitud_texto.lower()
            if "catalogo" in sol_lower or "listar" in sol_lower or "productos" in sol_lower:
                accion = "CATALOGO"
            elif "cuaderno" in sol_lower:
                accion = "COMPRAR"
                parametros = {"codigo": "CUA-01", "cantidad": 1, "cliente_id": f"CLI-{puerto}"}
            elif "borrador" in sol_lower:
                accion = "COMPRAR"
                parametros = {"codigo": "BOR-01", "cantidad": 1, "cliente_id": f"CLI-{puerto}"}
            else:
                accion = "COMPRAR"
                parametros = {"codigo": "LAP-01", "cantidad": 1, "cliente_id": f"CLI-{puerto}"}

        try:
            if accion in ("CATALOGO", "LISTAR"):               #Servicio 1: consultar catálogo en SQLite
                productos = db.consultar_catalogo()
                return {
                    "exito": True,
                    "servicio": "CATALOGO",
                    "mensaje": "Catálogo de papelería consultado con éxito.",
                    "productos": productos
                }

            elif accion in ("COMPRAR", "COMPRA"):              # Servicio 2: compra atómica con descuento de stock
                codigo = str(parametros.get("codigo", "LAP-01")).strip()
                cliente_id = str(parametros.get("cliente_id", f"CLI-{puerto}")).strip() or f"CLI-{puerto}"
                try:
                    cantidad = int(parametros.get("cantidad", 1))  #  Validación de tipo numérico
                except (ValueError, TypeError):
                    return {
                        "exito": False,
                        "codigo_estado": 400,
                        "servicio": "COMPRAR",
                        "mensaje": "El campo 'cantidad' debe ser un número entero válido."
                    }

                time.sleep(TIEMPO_ATENCION_SEGUNDOS)           # Pausa fuera del Lock para demostrar paralelismo

                resultado_compra = db.comprar_producto(        # Transacción ACID en SQLite
                    cliente_id=cliente_id,
                    codigo=codigo,
                    cantidad=cantidad,
                    canal="SOCKET",
                    hilo_worker=nombre_hilo
                )
                resultado_compra["servicio"] = "COMPRAR"
                return resultado_compra

            elif accion in ("REABASTECER", "SUMAR_STOCK"):     #Servicio 3: reabastecimiento protegido por clave
                api_key = str(parametros.get("api_key", ""))   #Valida credencial admin en socket
                if api_key != CLAVE_ADMIN_API:
                    return {
                        "exito": False,
                        "codigo_estado": 401,
                        "servicio": "REABASTECER",
                        "mensaje": "Acceso denegado: se requiere 'api_key' válida para reabastecer inventario."
                    }

                codigo = str(parametros.get("codigo", "LAP-01")).strip()
                try:
                    cantidad = int(parametros.get("cantidad", 10))  # Validación de tipo numérico
                except (ValueError, TypeError):
                    return {
                        "exito": False,
                        "codigo_estado": 400,
                        "servicio": "REABASTECER",
                        "mensaje": "El campo 'cantidad' debe ser un número entero válido."
                    }

                resultado_reabastecer = db.reabastecer_stock(codigo, cantidad)  #  Suma atómica en SQLite
                resultado_reabastecer["servicio"] = "REABASTECER"
                return resultado_reabastecer

            else:                                              #  Respuesta controlada ante servicio inexistente
                return {
                    "exito": False,
                    "codigo_estado": 400,
                    "servicio": "DESCONOCIDO",
                    "mensaje": f"Acción '{accion}' no reconocida. Opciones: CATALOGO, COMPRAR, REABASTECER."
                }

        except CapaDatosError as err_db:                       #  Evita que el servidor se cuelgue si cae SQLite
            return {
                "exito": False,
                "codigo_estado": 503,
                "servicio": accion,
                "mensaje": f"Error en capa de datos SQLite: {err_db}"
            }

    def atender_cliente(self, socket_cliente: socket.socket, direccion: tuple[str, int]) -> None:
        """
        Método que ejecuta cada Hilo Trabajador (WorkerThread) de forma independiente
        para atender a un cliente específico sin bloquear a los demás.
        """
        nombre_hilo = threading.current_thread().name
        ip_cliente, puerto_cliente = direccion

        with self.cerrojo_estado:
            self.contador_clientes += 1
            turno_asignado = self.contador_clientes

        print(f"\n [+] [{nombre_hilo}] NUEVA CONEXIÓN desde {ip_cliente}:{puerto_cliente} | Turno #{turno_asignado:03d}")  #  Log de entrada con turno

        try:
            socket_cliente.settimeout(15.0)

            solicitud = recibir_mensaje(socket_cliente)
            if solicitud is None:
                print(f" [!] [{nombre_hilo}] Cliente {ip_cliente}:{puerto_cliente} cerró sin enviar datos.")
                db.registrar_auditoria_socket(nombre_hilo, ip_cliente, puerto_cliente, "DESCONEXION", "FALLO")  #  Auditoría en BD
                return

            solicitud_log = solicitud.replace(CLAVE_ADMIN_API, "***") if CLAVE_ADMIN_API in solicitud else solicitud  # Enmascara la clave en logs de consola
            print(f" -> [{nombre_hilo}] Solicitud recibida: \"{solicitud_log[:80]}\"")

            respuesta_dict = self.procesar_servicio_papeleria(solicitud, nombre_hilo, ip_cliente, puerto_cliente)  #  Despacha servicio
            respuesta_dict["turno_asignado"] = turno_asignado                                                      # Adjunta turno al JSON
            respuesta_dict["atendido_por"] = nombre_hilo                                                           #Adjunta hilo worker al JSON
            respuesta_dict["timestamp"] = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")                    #Adjunta marca de tiempo

            respuesta_json = json.dumps(respuesta_dict, ensure_ascii=False)                                        #Respuesta estructurada en JSON
            enviar_mensaje(socket_cliente, respuesta_json)

            servicio_nombre = respuesta_dict.get("servicio", "GENERAL")                                            # Registra servicio atendido en SQLite
            resultado_status = "EXITOSA" if respuesta_dict.get("exito", False) else "RECHAZADA"                    #Registra resultado en SQLite
            db.registrar_auditoria_socket(nombre_hilo, ip_cliente, puerto_cliente, servicio_nombre, resultado_status)  # Persiste auditoría en tabla conexiones_log

            print(f" <- [{nombre_hilo}] [RESPONDIDO] Turno #{turno_asignado:03d} | Servicio: '{servicio_nombre}' | Resultado: {resultado_status}")

        except socket.timeout:
            print(f" [!] [{nombre_hilo}] AVISO: Cliente {ip_cliente}:{puerto_cliente} inactivo (Timeout).")
            db.registrar_auditoria_socket(nombre_hilo, ip_cliente, puerto_cliente, "TIMEOUT", "ERROR")             # Persiste timeout en BD
        except ConnectionError as err_conexion:
            print(f" [!] [{nombre_hilo}] AVISO: Cliente {ip_cliente}:{puerto_cliente} se desconectó: {err_conexion}")
            db.registrar_auditoria_socket(nombre_hilo, ip_cliente, puerto_cliente, "DESCONEXION", "ERROR")         # Persiste desconexión en BD
        except Exception as err_inesperado:
            print(f" [!] [{nombre_hilo}] ERROR en cliente {ip_cliente}:{puerto_cliente}: {err_inesperado}")
            db.registrar_auditoria_socket(nombre_hilo, ip_cliente, puerto_cliente, "ERROR_GENERAL", "ERROR")       #Persiste error en BD
            try:
                error_json = json.dumps({"exito": False, "codigo_estado": 500, "mensaje": f"Error interno: {err_inesperado}"}, ensure_ascii=False)  # Responde JSON de error antes de cerrar
                enviar_mensaje(socket_cliente, error_json)                                                         # Evita cierre mudo ante error inesperado
            except OSError:
                pass
        finally:
            try:
                socket_cliente.close()
            except OSError:
                pass

    def iniciar(self) -> None:
        """
        Bucle principal del Hilo Aceptador (MainThread). Escucha conexiones nuevas
        y lanza un hilo dedicado por cada cliente.
        """
        self.socket_servidor = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.socket_servidor.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.socket_servidor.bind((self.host, self.puerto))
        self.socket_servidor.listen(COLA_BACKLOG)
        self.socket_servidor.settimeout(1.0)

        print("=" * 88)
        print(" >>> SERVIDOR CONCURRENTE CON HILOS ACTIVO — TIENDA DE PAPELERÍA (ACS) <<<")  #  Banner actualizado del dominio
        print(f" Escuchando en        : {self.host}:{self.puerto}")
        print(" Capa de Datos        : SQLite (papeleria.db) con modo WAL")                  #  Indica capa de datos activa
        print(" Servicios Sockets    : 1. CATALOGO | 2. COMPRAR | 3. REABASTECER (con clave)")  # Lista los 3 servicios soportados
        print(" Para apagar servidor : Presione Ctrl + C en cualquier momento.")
        print("=" * 88)

        contador_hilos_creados = 0

        try:
            while True:
                try:
                    socket_cliente, direccion_cliente = self.socket_servidor.accept()
                except socket.timeout:
                    continue

                contador_hilos_creados += 1

                hilo_trabajador = threading.Thread(
                    target=self.atender_cliente,
                    args=(socket_cliente, direccion_cliente),
                    name=f"WorkerThread-{contador_hilos_creados}",
                    daemon=True
                )
                hilo_trabajador.start()

        except KeyboardInterrupt:
            print("\n\n[SERVIDOR] Señal Ctrl + C recibida. Iniciando apagado ordenado...")
        finally:
            if self.socket_servidor:
                self.socket_servidor.close()
            print("[SERVIDOR] Servidor detenido con éxito.")


if __name__ == "__main__":
    puerto_consola = int(sys.argv[1]) if len(sys.argv) > 1 else PUERTO_PREDETERMINADO
    servidor = ServidorConcurrente(puerto=puerto_consola)
    servidor.iniciar()
