"""
====================================================================================================
Archivo: capa_datos.py  [ARCHIVO NUEVO]
Propósito:
    Capa de Persistencia y Acceso a Datos con SQLite (papeleria.db).
    Reemplaza el estado volátil en memoria por persistencia en disco con garantías ACID
    ante acceso concurrente desde múltiples hilos (Sockets) y procesos (Flask REST).
====================================================================================================
"""

import sqlite3                         #  Motor SQLite embebido para persistencia en disco
import threading                       # Lock intra-proceso para escrituras concurrentes
import datetime
import os
from contextlib import closing       # Garantiza cierre real de cada conexión SQLite
from typing import List, Dict, Any, Optional

RUTA_BD = os.path.join(os.path.dirname(__file__), "papeleria.db")       #  Ruta física de la BD
RUTA_SCHEMA = os.path.join(os.path.dirname(__file__), "schema.sql")     #  Script DDL/semilla

_CERROJO_ESCRITURA = threading.Lock()  # Serializa escrituras entre hilos del mismo proceso


class CapaDatosError(Exception):       # Excepción controlada ante fallos de BD (Pregunta 13)
    """Excepción controlada para errores de conexión, bloqueo o corrupción de SQLite."""
    pass


class GestorPapeleriaDB:               # Repositorio centralizado de acceso a datos
    """Administrador centralizado de la base de datos de la Papelería."""

    def __init__(self, ruta_bd: str = RUTA_BD):
        self.ruta_bd = ruta_bd
        self._inicializar_base_datos()

    def _conectar(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.ruta_bd, timeout=30.0)   #  Conexión aislada por operación + timeout
        conn.row_factory = sqlite3.Row                       #  Acceso a columnas por nombre
        conn.execute("PRAGMA journal_mode = WAL;")           #  WAL: lecturas y escrituras concurrentes
        conn.execute("PRAGMA synchronous = NORMAL;")         #  Equilibrio durabilidad/rendimiento en WAL
        conn.execute("PRAGMA busy_timeout = 30000;")         # Espera inter-proceso (Sockets vs Flask)
        return conn

    def _inicializar_base_datos(self) -> None:
        try:
            with _CERROJO_ESCRITURA:                         #  Evita inicialización simultánea
                with closing(self._conectar()) as conn:      # Cierra la conexión al salir del bloque
                    if os.path.exists(RUTA_SCHEMA):
                        with open(RUTA_SCHEMA, "r", encoding="utf-8") as f:
                            conn.executescript(f.read())     #  Crea tablas e inserta catálogo semilla
                    conn.commit()
        except sqlite3.Error as err:                         # Captura fallo al abrir/crear la BD
            raise CapaDatosError(f"Error al inicializar la base de datos: {err}")

    def consultar_catalogo(self) -> List[Dict[str, Any]]:
        try:
            with closing(self._conectar()) as conn:          #  Conexión dedicada y cerrada al terminar
                cursor = conn.cursor()
                cursor.execute("SELECT id, codigo, nombre, precio, stock FROM productos ORDER BY id ASC;")
                return [dict(fila) for fila in cursor.fetchall()]
        except sqlite3.Error as err:                         #  Resiliencia si la BD falla en lectura
            raise CapaDatosError(f"Error al leer catálogo: {err}")

    def consultar_producto(self, codigo: str) -> Optional[Dict[str, Any]]:
        try:
            with closing(self._conectar()) as conn:          #  Cierre explícito de conexión
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT id, codigo, nombre, precio, stock FROM productos WHERE codigo = ?;",
                    (codigo.upper().strip(),)                # Consulta parametrizada (anti SQLi)
                )
                fila = cursor.fetchone()
                return dict(fila) if fila else None
        except sqlite3.Error as err:                         # Resiliencia ante error de SQLite
            raise CapaDatosError(f"Error al buscar producto {codigo}: {err}")

    def comprar_producto(self, cliente_id: str, codigo: str, cantidad: int,
                         canal: str = "SOCKET", hilo_worker: str = "WorkerThread") -> Dict[str, Any]:
        if cantidad <= 0:                                    # Validación de entrada (cantidad positiva)
            return {"exito": False, "codigo_estado": 400, "mensaje": "La cantidad a comprar debe ser mayor a 0."}

        codigo = codigo.upper().strip()
        ahora = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")

        with _CERROJO_ESCRITURA:                             # Exclusión mutua entre hilos locales
            try:
                with closing(self._conectar()) as conn:      # Garantiza conn.close() siempre
                    try:
                        conn.execute("BEGIN IMMEDIATE;")     # Lock de escritura inmediato entre procesos
                        cursor = conn.cursor()

                        cursor.execute("SELECT id, nombre, precio, stock FROM productos WHERE codigo = ?;", (codigo,))
                        fila = cursor.fetchone()

                        if not fila:
                            conn.rollback()
                            return {"exito": False, "codigo_estado": 404, "mensaje": f"Producto '{codigo}' no encontrado."}

                        stock_actual = fila["stock"]
                        nombre_prod = fila["nombre"]
                        precio_unitario = fila["precio"]

                        if stock_actual < cantidad:          # Previene sobreventa antes de actualizar
                            conn.rollback()
                            return {
                                "exito": False,
                                "codigo_estado": 409,
                                "mensaje": f"Stock insuficiente para '{nombre_prod}'. Solicitó: {cantidad}, Disponibles: {stock_actual}.",
                                "stock_disponible": stock_actual
                            }

                        cursor.execute("""
                            UPDATE productos
                            SET stock = stock - ?
                            WHERE codigo = ? AND stock >= ?;
                        """, (cantidad, codigo, cantidad))   # Guarda atómica SQL anti race-condition

                        if cursor.rowcount == 0:
                            conn.rollback()
                            return {
                                "exito": False,
                                "codigo_estado": 409,
                                "mensaje": "Conflicto de concurrencia: otro cliente adquirió el stock en el mismo instante."
                            }

                        total_compra = round(precio_unitario * cantidad, 2)
                        nuevo_stock = stock_actual - cantidad

                        cursor.execute("""
                            INSERT INTO ventas (cliente_id, codigo_producto, nombre_producto, cantidad, precio_unitario, total, fecha, canal, hilo_worker)
                            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?);
                        """, (cliente_id, codigo, nombre_prod, cantidad, precio_unitario, total_compra, ahora, canal, hilo_worker))  # Persistencia de venta

                        venta_id = cursor.lastrowid
                        conn.commit()                        #Commit atómico (descuento + factura juntos)

                        return {
                            "exito": True,
                            "codigo_estado": 200,
                            "mensaje": f"Compra exitosa de {cantidad}x '{nombre_prod}'.",
                            "factura": {
                                "venta_id": venta_id,
                                "cliente_id": cliente_id,
                                "codigo": codigo,
                                "producto": nombre_prod,
                                "cantidad": cantidad,
                                "precio_unitario": precio_unitario,
                                "total": total_compra,
                                "stock_restante": nuevo_stock,
                                "fecha": ahora,
                                "canal": canal,
                                "atendido_por": hilo_worker
                            }
                        }
                    except sqlite3.Error:
                        conn.rollback()                      # Rollback ante fallo parcial de transacción
                        raise
            except sqlite3.Error as err:                     # Error de BD controlado (no tumba servidor)
                raise CapaDatosError(f"Fallo en transacción de compra: {err}")

    def reabastecer_stock(self, codigo: str, cantidad_a_sumar: int) -> Dict[str, Any]:
        if cantidad_a_sumar <= 0:                            # Validación de cantidad positiva
            return {"exito": False, "codigo_estado": 400, "mensaje": "La cantidad a reabastecer debe ser mayor a 0."}

        codigo = codigo.upper().strip()

        with _CERROJO_ESCRITURA:                             # Serializa escritura intra-proceso
            try:
                with closing(self._conectar()) as conn:      # Cierre seguro de conexión
                    try:
                        conn.execute("BEGIN IMMEDIATE;")     # Transacción atómica inter-proceso
                        cursor = conn.cursor()
                        cursor.execute("SELECT id, nombre, stock FROM productos WHERE codigo = ?;", (codigo,))
                        fila = cursor.fetchone()

                        if not fila:
                            conn.rollback()
                            return {"exito": False, "codigo_estado": 404, "mensaje": f"Producto '{codigo}' no encontrado."}

                        stock_anterior = fila["stock"]
                        cursor.execute("UPDATE productos SET stock = stock + ? WHERE codigo = ?;", (cantidad_a_sumar, codigo))
                        conn.commit()

                        nuevo_stock = stock_anterior + cantidad_a_sumar
                        return {
                            "exito": True,
                            "codigo_estado": 200,
                            "mensaje": f"Inventario reabastecido para '{fila['nombre']}'.",
                            "codigo": codigo,
                            "nombre": fila["nombre"],
                            "stock_anterior": stock_anterior,
                            "cantidad_agregada": cantidad_a_sumar,
                            "stock_actual": nuevo_stock
                        }
                    except sqlite3.Error:
                        conn.rollback()
                        raise
            except sqlite3.Error as err:                     # Resiliencia si la BD falla al reabastecer
                raise CapaDatosError(f"Error al reabastecer inventario: {err}")

    def crear_producto(self, codigo: str, nombre: str, precio: float, stock_inicial: int) -> Dict[str, Any]:
        codigo = codigo.upper().strip()
        nombre = nombre.strip()
        if not codigo or not nombre:                         # Validación de campos obligatorios
            return {"exito": False, "codigo_estado": 400, "mensaje": "Los campos 'codigo' y 'nombre' son obligatorios."}
        if precio <= 0 or stock_inicial < 0:                 # Validación de rangos de negocio
            return {"exito": False, "codigo_estado": 400, "mensaje": "El precio debe ser > 0 y el stock inicial >= 0."}

        with _CERROJO_ESCRITURA:
            try:
                with closing(self._conectar()) as conn:      #Cierre seguro de conexión
                    try:
                        conn.execute("""
                            INSERT INTO productos (codigo, nombre, precio, stock)
                            VALUES (?, ?, ?, ?);
                        """, (codigo, nombre, float(precio), int(stock_inicial)))
                        conn.commit()
                        return {"exito": True, "codigo_estado": 201, "mensaje": f"Producto '{nombre}' creado con éxito."}
                    except sqlite3.IntegrityError:           #Control de código duplicado (UNIQUE)
                        conn.rollback()
                        return {"exito": False, "codigo_estado": 409, "mensaje": f"El código '{codigo}' ya existe en el catálogo."}
                    except sqlite3.Error:
                        conn.rollback()
                        raise
            except sqlite3.Error as err:                     # Resiliencia si SQLite falla al insertar
                raise CapaDatosError(f"Error al crear producto: {err}")

    def listar_ventas(self, limite: int = 50) -> List[Dict[str, Any]]:
        try:
            with closing(self._conectar()) as conn:          # Cierre seguro de conexión
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM ventas ORDER BY id DESC LIMIT ?;", (limite,))
                return [dict(f) for f in cursor.fetchall()]
        except sqlite3.Error as err:                         #Resiliencia si la BD falla en lectura
            raise CapaDatosError(f"Error al consultar historial de ventas: {err}")

    def registrar_auditoria_socket(self, hilo: str, ip: str, puerto: int, servicio: str, resultado: str) -> None:
        ahora = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        try:
            with _CERROJO_ESCRITURA:
                with closing(self._conectar()) as conn:      # Migra log_conexiones de memoria a tabla SQLite
                    conn.execute("""
                        INSERT INTO conexiones_log (timestamp, hilo_worker, ip_origen, puerto_origen, servicio, resultado)
                        VALUES (?, ?, ?, ?, ?, ?);
                    """, (ahora, hilo, ip, puerto, servicio, resultado))
                    conn.commit()
        except sqlite3.Error:                                # Fallo de auditoría no interrumpe al cliente
            pass

    def listar_auditoria_sockets(self, limite: int = 30) -> List[Dict[str, Any]]:
        try:
            with closing(self._conectar()) as conn:          # Cierre seguro de conexión
                cursor = conn.cursor()
                cursor.execute("SELECT * FROM conexiones_log ORDER BY id DESC LIMIT ?;", (limite,))
                return [dict(f) for f in cursor.fetchall()]
        except sqlite3.Error as err:                         # Resiliencia si la BD falla al leer auditoría
            raise CapaDatosError(f"Error al consultar auditoría de sockets: {err}")


db = GestorPapeleriaDB()                                     # Instancia compartida dentro de cada proceso
