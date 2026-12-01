"""
====================================================================================================
Archivo: probar_todo.py  [ARCHIVO NUEVO]
Propósito:
    Suite de verificación automatizada para la Capa de Datos SQLite, el Servidor de Sockets
    Multiservicio, la concurrencia anti-sobreventa y la resiliencia ante fallos de BD.
    Usa una base de datos temporal aislada para no alterar papeleria.db.
    (Las pruebas de los endpoints REST se ejecutan con Papeleria_ACS.postman_collection.json.)
====================================================================================================
"""

import os
import sys
import json
import time
import tempfile
import threading

import capa_datos                                              # Permite inyectar BD temporal aislada
import servidor_hilos                                          #  Módulo del servidor TCP concurrente
from cliente_concurrente import enviar_peticion_socket         # Reutiliza cliente TCP con framing !I

PUERTO_PRUEBA_SOCKET = 5998
HOST_PRUEBA = "127.0.0.1"


def prueba_base_datos(db_temp: capa_datos.GestorPapeleriaDB):  # Verifica esquema y semilla SQLite
    print("\n[PASO 1/4] Verificando Capa de Datos SQLite (BD temporal aislada)...")
    catalogo = db_temp.consultar_catalogo()
    assert len(catalogo) >= 4, "Debe tener al menos 4 productos iniciales"
    lapiz = db_temp.consultar_producto("LAP-01")
    assert lapiz is not None, "El producto LAP-01 debe existir"
    print(f"  [+] Catálogo semilla cargado: {len(catalogo)} productos (LAP-01 stock={lapiz['stock']}).")


def prueba_servidor_sockets(db_temp: capa_datos.GestorPapeleriaDB):  #  Verifica los 3 servicios TCP y seguridad
    print("\n[PASO 2/4] Verificando Servidor de Sockets Multiservicio (CATALOGO, COMPRAR, REABASTECER)...")

    # 1. CATALOGO
    r_cat = enviar_peticion_socket({"accion": "CATALOGO"}, HOST_PRUEBA, PUERTO_PRUEBA_SOCKET)
    assert r_cat.get("exito") is True and len(r_cat.get("productos", [])) >= 4
    print(f"  [+] Servicio CATALOGO: OK ({len(r_cat['productos'])} productos).")

    # 2. COMPRAR
    stock_antes = db_temp.consultar_producto("LAP-01")["stock"]
    r_comp = enviar_peticion_socket(
        {"accion": "COMPRAR", "codigo": "LAP-01", "cantidad": 2, "cliente_id": "Test-Socket"},
        HOST_PRUEBA,
        PUERTO_PRUEBA_SOCKET
    )
    assert r_comp.get("exito") is True
    assert db_temp.consultar_producto("LAP-01")["stock"] == stock_antes - 2
    print(f"  [+] Servicio COMPRAR: OK (stock LAP-01: {stock_antes} -> {stock_antes - 2}).")

    # 3. Validación de entrada inválida en COMPRAR
    r_inv = enviar_peticion_socket(
        {"accion": "COMPRAR", "codigo": "LAP-01", "cantidad": "abc"},
        HOST_PRUEBA,
        PUERTO_PRUEBA_SOCKET
    )
    assert r_inv.get("exito") is False and r_inv.get("codigo_estado") == 400
    print("  [+] Validación de entrada inválida (cantidad='abc'): rechazada con 400.")

    # 4. REABASTECER sin API Key -> 401
    r_unauth = enviar_peticion_socket(
        {"accion": "REABASTECER", "codigo": "LAP-01", "cantidad": 5},
        HOST_PRUEBA,
        PUERTO_PRUEBA_SOCKET
    )
    assert r_unauth.get("exito") is False and r_unauth.get("codigo_estado") == 401
    print("  [+] Seguridad en socket (REABASTECER sin api_key): bloqueado con 401.")

    # 5. REABASTECER con API Key -> 200
    stock_prev = db_temp.consultar_producto("LAP-01")["stock"]
    r_reab = enviar_peticion_socket(
        {"accion": "REABASTECER", "codigo": "LAP-01", "cantidad": 5, "api_key": servidor_hilos.CLAVE_ADMIN_API},
        HOST_PRUEBA,
        PUERTO_PRUEBA_SOCKET
    )
    assert r_reab.get("exito") is True
    assert db_temp.consultar_producto("LAP-01")["stock"] == stock_prev + 5
    print(f"  [+] Servicio REABASTECER con clave: OK (stock LAP-01: {stock_prev} -> {stock_prev + 5}).")


def prueba_concurrencia_anti_sobreventa(db_temp: capa_datos.GestorPapeleriaDB):  # 10 hilos compitiendo por 3 unidades
    print("\n[PASO 3/4] Verificando Concurrencia Anti-Sobreventa (10 hilos vs stock=3)...")
    res_crear = db_temp.crear_producto("CONC-01", "Marcador Prueba Concurrencia", 2000.0, 3)
    assert res_crear.get("exito") is True

    resultados = []
    cerrojo = threading.Lock()

    def comprador(idx: int):
        resp = enviar_peticion_socket(
            {"accion": "COMPRAR", "codigo": "CONC-01", "cantidad": 1, "cliente_id": f"Carrera-{idx}"},
            HOST_PRUEBA,
            PUERTO_PRUEBA_SOCKET
        )
        with cerrojo:
            resultados.append(resp)

    hilos = [threading.Thread(target=comprador, args=(i,)) for i in range(1, 11)]
    for h in hilos:
        h.start()
    for h in hilos:
        h.join()

    exitos = sum(1 for r in resultados if r.get("exito"))
    rechazos = sum(1 for r in resultados if not r.get("exito") and r.get("codigo_estado") == 409)
    stock_final = db_temp.consultar_producto("CONC-01")["stock"]

    assert exitos == 3, f"Se esperaban exactamente 3 compras exitosas, hubo {exitos}"
    assert rechazos == 7, f"Se esperaban 7 rechazos por stock insuficiente, hubo {rechazos}"
    assert stock_final == 0, f"El stock final debía ser 0, quedó en {stock_final}"
    print(f"  [+] Carrera superada: {exitos} éxitos, {rechazos} rechazos (409), stock final = {stock_final}.")


def prueba_resiliencia_bd():                                   # Verifica Pregunta 13 (fallo de BD sin tumbar servidor)
    print("\n[PASO 4/4] Verificando Resiliencia ante fallo de BD (Pregunta 13)...")
    db_original = servidor_hilos.db

    class DBFallaSimulada:
        def consultar_catalogo(self):
            raise capa_datos.CapaDatosError("Base de datos no disponible (fallo simulado).")
        def registrar_auditoria_socket(self, *args, **kwargs):
            pass

    servidor_hilos.db = DBFallaSimulada()
    try:
        resp_error = enviar_peticion_socket({"accion": "CATALOGO"}, HOST_PRUEBA, PUERTO_PRUEBA_SOCKET)
        assert resp_error.get("exito") is False and resp_error.get("codigo_estado") == 503
        print(f"  [+] Caída de BD controlada: servidor siguió activo y respondió 503 ({resp_error.get('mensaje')}).")
    finally:
        servidor_hilos.db = db_original

    # Confirmar que el servidor sigue vivo tras el fallo
    resp_ok = enviar_peticion_socket({"accion": "CATALOGO"}, HOST_PRUEBA, PUERTO_PRUEBA_SOCKET)
    assert resp_ok.get("exito") is True
    print("  [+] Recuperación confirmada: el servidor atendió la siguiente solicitud normalmente.")


if __name__ == "__main__":
    print("=" * 75)
    print(" SUITE DE PRUEBAS INTERNAS (BD + SOCKETS + CONCURRENCIA + RESILIENCIA)")
    print("=" * 75)

    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as tmpdir:  #Aísla la BD de pruebas de papeleria.db
        ruta_bd_temp = os.path.join(tmpdir, "papeleria_test.db")
        db_temp = capa_datos.GestorPapeleriaDB(ruta_bd=ruta_bd_temp)
        servidor_hilos.db = db_temp

        servidor = servidor_hilos.ServidorConcurrente(host=HOST_PRUEBA, puerto=PUERTO_PRUEBA_SOCKET)
        hilo_srv = threading.Thread(target=servidor.iniciar, daemon=True)
        hilo_srv.start()
        time.sleep(0.4)

        try:
            prueba_base_datos(db_temp)
            prueba_servidor_sockets(db_temp)
            prueba_concurrencia_anti_sobreventa(db_temp)
            prueba_resiliencia_bd()
            time.sleep(0.2)                                    # Permite concluir logs de auditoría antes de limpiar temp

            print("\n" + "=" * 75)
            print(" ¡TODAS LAS PRUEBAS INTERNAS PASARON AL 100%!")
            print(" Nota: Para probar la API REST, ejecuta servidor_rest.py y usa")
            print("       Papeleria_ACS.postman_collection.json en Postman.")
            print("=" * 75)
        except AssertionError as e:
            print(f"\n[!] FALLO DE VERIFICACIÓN: {e}")
            sys.exit(1)
        except Exception as e:
            print(f"\n[!] ERROR INESPERADO: {e}")
            sys.exit(1)
