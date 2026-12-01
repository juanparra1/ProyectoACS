"""
====================================================================================================
Archivo: servidor_rest.py  [ARCHIVO NUEVO]
Propósito:
    Servidor de Exposición REST (Flask) y Frontend Web para la Tienda de Papelería.
    Permite que clientes externos (Postman, navegador, dashboards) consuman y administren
    la capa de datos SQLite en JSON, aplicando autenticación por X-API-KEY y validación.
====================================================================================================
"""

import sys
import os
import threading
from flask import Flask, jsonify, request, render_template    # Framework web/REST en Python

from capa_datos import db, CapaDatosError                     #  Conexión compartida a SQLite (papeleria.db)
from cliente_concurrente import enviar_peticion_socket        #  Integración real Flask -> Servidor Sockets TCP

PUERTO_REST = 5050                                            #  Puerto HTTP independiente del puerto TCP 5000
HOST_SOCKETS = os.getenv("SOCKETS_HOST", "127.0.0.1")         #  Host del servidor de sockets para simulación
PUERTO_SOCKETS = int(os.getenv("SOCKETS_PORT", "5000"))       #  Puerto del servidor de sockets para simulación
CLAVE_ADMIN_API = os.getenv("API_KEY_ADMIN", "admin123")      #  Clave admin configurable por entorno

app = Flask(__name__, template_folder=os.path.join(os.path.dirname(__file__), "templates"))  # App Flask + vistas HTML


def _verificar_api_key():                                     # Filtro reutilizable de cabecera X-API-KEY
    api_key = request.headers.get("X-API-KEY")
    if api_key != CLAVE_ADMIN_API:
        return jsonify({
            "exito": False,
            "codigo_estado": 401,
            "mensaje": "Acceso denegado: se requiere cabecera 'X-API-KEY' válida."
        }), 401
    return None


@app.route("/")                                               #Frontend web integrado al sistema multicapa
def index():
    return render_template("index.html")


@app.route("/api/productos", methods=["GET"])                 #Endpoint REST: consultar catálogo completo en JSON
def api_consultar_productos():
    try:
        productos = db.consultar_catalogo()
        return jsonify({
            "exito": True,
            "total_productos": len(productos),
            "productos": productos
        }), 200
    except CapaDatosError as err:                             #Responde JSON 503 si cae SQLite
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/productos/<codigo>", methods=["GET"])        #Endpoint REST: consultar producto por código
def api_consultar_un_producto(codigo: str):
    try:
        prod = db.consultar_producto(codigo)
        if not prod:
            return jsonify({"exito": False, "mensaje": f"Producto '{codigo}' no encontrado."}), 404
        return jsonify({"exito": True, "producto": prod}), 200
    except CapaDatosError as err:                             # Evita 500 HTML si SQLite falla
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/inventario/reabastecer", methods=["POST"])   #Endpoint REST protegido para sumar inventario
def api_reabastecer_inventario():
    error_auth = _verificar_api_key()                         #Bloquea peticiones sin X-API-KEY (401)
    if error_auth:
        return error_auth

    if not request.is_json:                                   #Valida Content-Type JSON
        return jsonify({"exito": False, "mensaje": "Se requiere un cuerpo en formato JSON."}), 400

    datos = request.get_json(silent=True) or {}
    codigo = str(datos.get("codigo", "")).strip()
    try:
        cantidad = int(datos.get("cantidad", 0))              #Validación estricta de tipo entero
    except (ValueError, TypeError):
        return jsonify({"exito": False, "mensaje": "El campo 'cantidad' debe ser un número entero."}), 400

    if not codigo or cantidad <= 0:                           #Validación de campos y rango
        return jsonify({"exito": False, "mensaje": "Debe especificar 'codigo' y una 'cantidad' mayor a 0."}), 400

    try:
        resultado = db.reabastecer_stock(codigo, cantidad)
        return jsonify(resultado), resultado.get("codigo_estado", 200)
    except CapaDatosError as err:                             #Error controlado en JSON
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/comprar", methods=["POST"])                  #Endpoint REST para compra atómica
def api_comprar_web():
    if not request.is_json:
        return jsonify({"exito": False, "mensaje": "Se requiere formato JSON."}), 400

    datos = request.get_json(silent=True) or {}
    codigo = str(datos.get("codigo", "")).strip()
    cliente = str(datos.get("cliente_id", "Cliente-Web-Anonimo")).strip() or "Cliente-Web-Anonimo"
    try:
        cantidad = int(datos.get("cantidad", 1))              #Evita crash 500 ante texto en cantidad
    except (ValueError, TypeError):
        return jsonify({"exito": False, "mensaje": "El campo 'cantidad' debe ser un número entero."}), 400

    if not codigo or cantidad <= 0:                           #Valida código y cantidad positiva
        return jsonify({"exito": False, "mensaje": "Debe indicar un 'codigo' válido y una 'cantidad' mayor a 0."}), 400

    try:
        res = db.comprar_producto(
            cliente_id=cliente,
            codigo=codigo,
            cantidad=cantidad,
            canal="REST",
            hilo_worker="Flask-Thread"
        )
        return jsonify(res), res.get("codigo_estado", 200)
    except CapaDatosError as err:                             #Error controlado en JSON
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/productos", methods=["POST"])                # Endpoint REST protegido para crear productos
def api_crear_producto():
    error_auth = _verificar_api_key()                         # Protege creación de catálogo con X-API-KEY
    if error_auth:
        return error_auth

    if not request.is_json:
        return jsonify({"exito": False, "mensaje": "Se requiere formato JSON."}), 400

    datos = request.get_json(silent=True) or {}
    codigo = str(datos.get("codigo", "")).strip()
    nombre = str(datos.get("nombre", "")).strip()
    try:
        precio = float(datos.get("precio", 0.0))              # Validación numérica de precio
        stock = int(datos.get("stock", 0))                    #  Validación numérica de stock
    except (ValueError, TypeError):
        return jsonify({"exito": False, "mensaje": "'precio' debe ser numérico y 'stock' entero."}), 400

    if not codigo or not nombre or precio <= 0 or stock < 0:  # Validación de reglas de negocio
        return jsonify({"exito": False, "mensaje": "Requiere 'codigo', 'nombre', 'precio' > 0 y 'stock' >= 0."}), 400

    try:
        res = db.crear_producto(codigo, nombre, precio, stock)
        return jsonify(res), res.get("codigo_estado", 201)
    except CapaDatosError as err:                             #  Error controlado en JSON
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/ventas", methods=["GET"])                    # Endpoint REST: historial de ventas (Sockets + REST)
def api_listar_ventas():
    try:
        ventas = db.listar_ventas()
        return jsonify({"exito": True, "total_ventas": len(ventas), "ventas": ventas}), 200
    except CapaDatosError as err:                             #  Error controlado en JSON
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/auditoria", methods=["GET"])                 #Expone por REST la tabla conexiones_log de sockets
def api_listar_auditoria():
    try:
        registros = db.listar_auditoria_sockets()
        return jsonify({"exito": True, "total_registros": len(registros), "auditoria": registros}), 200
    except CapaDatosError as err:                             # Error controlado en JSON
        return jsonify({"exito": False, "mensaje": str(err)}), 503


@app.route("/api/simular-concurrencia", methods=["POST"])     # Integración end-to-end: Flask lanza 5 clientes TCP reales
def api_simular_concurrencia():
    codigo = "LAP-01"
    num_clientes = 5
    detalles = []
    cerrojo = threading.Lock()

    def cliente_hilo(num):
        cid = f"Sim-Web-Socket-{num}"
        res = enviar_peticion_socket(                         # Conecta realmente al servidor TCP (puerto 5000)
            {"accion": "COMPRAR", "codigo": codigo, "cantidad": 1, "cliente_id": cid},
            HOST_SOCKETS,
            PUERTO_SOCKETS
        )
        with cerrojo:
            detalles.append({
                "cliente": cid,
                "atendido_por": res.get("atendido_por", "N/A"),
                "resultado": "COMPRÓ ✓" if res.get("exito") else "RECHAZADO/ERROR ✗",
                "mensaje": res.get("mensaje")
            })

    hilos = [threading.Thread(target=cliente_hilo, args=(i,)) for i in range(1, num_clientes + 1)]
    for h in hilos:
        h.start()
    for h in hilos:
        h.join()

    exitosas = sum(1 for d in detalles if "COMPRÓ" in d["resultado"])
    return jsonify({
        "producto": codigo,
        "canal": f"TCP {HOST_SOCKETS}:{PUERTO_SOCKETS}",
        "total_clientes": num_clientes,
        "compras_exitosas": exitosas,
        "compras_rechazadas": num_clientes - exitosas,
        "detalles": detalles
    }), 200


if __name__ == "__main__":
    puerto = int(sys.argv[1]) if len(sys.argv) > 1 else PUERTO_REST
    print("=" * 78)
    print(" >>> SERVIDOR REST Y FRONTEND WEB INICIADO — TIENDA DE PAPELERÍA <<<")
    print(f" URL del Frontend Web   : http://127.0.0.1:{puerto}/")
    print(f" Endpoints para Postman : http://127.0.0.1:{puerto}/api/productos")
    print(f"                        : http://127.0.0.1:{puerto}/api/inventario/reabastecer")
    print(f"                        : http://127.0.0.1:{puerto}/api/ventas")
    print(f"                        : http://127.0.0.1:{puerto}/api/auditoria")
    print(" Seguridad activa       : Cabecera X-API-KEY en operaciones administrativas")
    print(" Presione Ctrl + C para detener.")
    print("=" * 78)

    app.run(host="127.0.0.1", port=puerto, debug=False, threaded=True)  # Servidor WSGI multihilo
