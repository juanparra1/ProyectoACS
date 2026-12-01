# Tienda de Papelería ACS — Sistema Multicapa Integrado

**Universidad Tecnológica de Pereira (UTP)**  
Facultad de Ingenierías · Programa de Ingeniería de Sistemas y Computación  
**Asignatura:** IS924 — Arquitectura Cliente-Servidor (Semestre 2026-2)  
**Entrega Integrada:** Nota 3 (Taller 2 — Multiservicio, Capa de Datos y API REST) + Nota 4 (Proyecto Final — Sistema Multicapa Integrado)  
**Autor:** Juan David Parra Martínez

---

## 1. Descripción general y evolución del sistema

El proyecto implementa una arquitectura cliente-servidor multicapa para la gestión de inventario, ventas y auditoría de una **Tienda de Papelería**, evolucionando progresivamente sobre las entregas previas de la asignatura:

1. **Parcial 1 (Arquetipo secuencial):** Servidor TCP monoproceso básico atendiendo un único cliente.
2. **Taller 1 / Parcial 2 (Concurrencia con hilos):** Servidor TCP concurrente con patrón *Thread-per-Connection* (`WorkerThread-N`), protocolo de *framing* binario de 4 bytes (`!I`), exclusión mutua con `threading.Lock` y apagado limpio con `Ctrl + C`.
3. **Taller 2 — Nota 3 (Multiservicio, Capa de Datos y API REST):** Extensión del servidor TCP para despachar múltiples servicios en JSON (`CATALOGO`, `COMPRAR`, `REABASTECER`), migración de memoria volátil a **SQLite (`papeleria.db`)** en modo `WAL` y exposición de una **API REST en Flask** en el puerto `5050`.
4. **Proyecto Final — Nota 4 (Integración, Seguridad y Documentación):** Integración *end-to-end* (Frontend Web → Flask → Sockets TCP → SQLite), cierre del hueco de **Seguridad** (autenticación `X-API-KEY` / `api_key` en operaciones administrativas, validación estricta de entradas y enmascarado de credenciales en logs), resiliencia ante fallos de base de datos y documentación formal de arquitectura.

---

## 2. Estructura del repositorio

```text
Proyecto_ACS/
├── capa_datos.py                               # Capa de persistencia SQLite (WAL, ACID, BEGIN IMMEDIATE)
├── schema.sql                                  # Script DDL de tablas (productos, ventas, conexiones_log) + semilla
├── servidor_hilos.py                           # Servidor TCP concurrente multiservicio (puerto 5000)
├── cliente_concurrente.py                      # Cliente CLI TCP (menú 3 servicios + simulación Fork-Join)
├── servidor_rest.py                            # Servidor API REST en Flask y frontend web (puerto 5050)
├── templates/
│   └── index.html                              # Interfaz web (cliente, inventario protegido y simulador TCP)
├── Papeleria_ACS.postman_collection.json       # Colección de pruebas Postman (10 peticiones)
├── probar_todo.py                              # Suite interna automatizada (BD temporal, sockets, concurrencia, resiliencia)
├── requirements.txt                            # Dependencias de Python (Flask)
├── .gitignore                                  # Exclusiones de caché, entornos virtuales y BD local
├── README.md                                   # Instrucciones de instalación, ejecución y documentación REST
└── docs/
    ├── Documento_de_Arquitectura_Proyecto_ACS.docx
    ├── Diagrama de Capas del Taller 2 (Ajustado con lo implementado).png
    └── arquitectura física y lógica completa del sistema multicapa.png
```

---

## 3. Requisitos previos e instalación

* **Python 3.10 o superior** (la biblioteca estándar cubre `socket`, `struct`, `threading`, `sqlite3`, `json`).
* **Flask** (para el servidor REST y el frontend web).
* **Postman** (para ejecutar la colección de pruebas de los endpoints REST).

### Instalación en PowerShell (Windows)

```powershell
# 1. Clonar el repositorio (si aún no está en el equipo)
git clone https://github.com/juanparra1/ProyectoACS.git
cd ProyectoACS

# 2. (Recomendado) Crear y activar un entorno virtual
python -m venv .venv
.\.venv\Scripts\Activate.ps1

# 3. Instalar dependencias
pip install -r requirements.txt
```

> **Nota sobre la base de datos:** No es necesario ejecutar `schema.sql` manualmente. Al iniciar `servidor_hilos.py` o `servidor_rest.py`, el módulo `capa_datos.py` crea `papeleria.db` automáticamente a partir de `schema.sql` y carga los 4 productos iniciales (`LAP-01`, `CUA-01`, `BOR-01`, `REG-01`).

> **Nota sobre la clave administrativa:** Por defecto la clave de seguridad es `admin123`. Si deseas cambiarla sin modificar código, define la variable de entorno `API_KEY_ADMIN` antes de iniciar los servidores:
> ```powershell
> $env:API_KEY_ADMIN = "mi_clave_segura"
> ```

---

## 4. Ejecución del sistema completo

Abre **3 terminales** en la carpeta raíz del proyecto:

### Terminal 1 — Servidor TCP Concurrente Multiservicio (Puerto `5000`)
```powershell
python servidor_hilos.py
```

### Terminal 2 — Servidor API REST y Frontend Web (Puerto `5050`)
```powershell
python servidor_rest.py
```
Una vez iniciado, abre el navegador en:
* **Frontend web:** `http://127.0.0.1:5050/`

### Terminal 3 — Cliente TCP por Sockets (Menú interactivo o ráfaga concurrente)
```powershell
# Modo menú interactivo (CATALOGO, COMPRAR, REABASTECER con clave, Simulación concurrente)
python cliente_concurrente.py

# Modo ráfaga directa: lanza 5 clientes en paralelo compitiendo por LAP-01
python cliente_concurrente.py 5
```

Para apagar cualquiera de los dos servidores ordenadamente, presiona `Ctrl + C` en su terminal correspondiente.

---

## 5. Documentación formal de la API REST y pruebas en Postman

Importa el archivo `Papeleria_ACS.postman_collection.json` en **Postman** (con `servidor_rest.py` activo en `http://127.0.0.1:5050`; para la petición #10 también debe estar activo `servidor_hilos.py` en el puerto `5000`).

| # | Método | Endpoint | Seguridad | Descripción | Códigos HTTP |
| :-: | :---: | :--- | :---: | :--- | :--- |
| 1 | `GET` | `/api/productos` | Pública | Lista todo el catálogo con precios y stock actual desde SQLite. | `200`, `503` |
| 2 | `GET` | `/api/productos/<codigo>` | Pública | Consulta un producto específico por código (ej. `LAP-01`). | `200`, `404`, `503` |
| 3 | `POST` | `/api/inventario/reabastecer` | `X-API-KEY` | Suma unidades de forma atómica (`BEGIN IMMEDIATE`) al stock de un producto. | `200`, `400`, `401`, `404`, `503` |
| 4 | `POST` | `/api/comprar` | Pública | Descuenta stock atómicamente evitando sobreventa y registra la factura en `ventas`. | `200`, `400`, `404`, `409`, `503` |
| 5 | `POST` | `/api/productos` | `X-API-KEY` | Crea un nuevo producto en la tabla `productos`. | `201`, `400`, `401`, `409`, `503` |
| 6 | `GET` | `/api/ventas` | Pública | Lista el historial de ventas efectuadas tanto por Sockets como por REST. | `200`, `503` |
| 7 | `GET` | `/api/auditoria` | Pública | Expone el log de auditoría de conexiones TCP (`conexiones_log`). | `200`, `503` |
| 8 | `POST` | `/api/simular-concurrencia` | Pública | Dispara 5 clientes TCP reales en paralelo hacia `127.0.0.1:5000` para probar concurrencia *end-to-end*. | `200` |

### Ejemplos de payloads JSON

* **Reabastecer inventario** (`POST /api/inventario/reabastecer`, Header `X-API-KEY: admin123`):
  ```json
  {
    "codigo": "LAP-01",
    "cantidad": 20
  }
  ```
* **Comprar producto** (`POST /api/comprar`):
  ```json
  {
    "codigo": "LAP-01",
    "cantidad": 2,
    "cliente_id": "Cliente-Postman"
  }
  ```
* **Crear producto** (`POST /api/productos`, Header `X-API-KEY: admin123`):
  ```json
  {
    "codigo": "RES-01",
    "nombre": "Resaltador Amarillo Flúor",
    "precio": 2500.0,
    "stock": 12
  }
  ```

---

## 6. Pruebas internas automatizadas (BD + Sockets + Concurrencia + Resiliencia)

Para validar la capa de datos, los 3 servicios TCP, la prevención de sobreventa (10 hilos compitiendo por 3 unidades) y la resiliencia ante caída de SQLite sin modificar `papeleria.db`, ejecuta:

```powershell
python probar_todo.py
```

---

## 7. Documentación de arquitectura

En la carpeta [`docs/`](docs/) se encuentran los artefactos formales de arquitectura:
* [`Documento_de_Arquitectura_Proyecto_ACS.docx`](docs/Documento_de_Arquitectura_Proyecto_ACS.docx): Documento formal de arquitectura (capas finales, flujo de solicitudes, decisiones de diseño, seguridad, concurrencia y limitaciones conocidas).
* [`Diagrama de Capas del Taller 2 (Ajustado con lo implementado).png`](docs/Diagrama%20de%20Capas%20del%20Taller%202%20(Ajustado%20con%20lo%20implementado).png)
* [`arquitectura física y lógica completa del sistema multicapa.png`](docs/arquitectura%20f%C3%ADsica%20y%20l%C3%B3gica%20completa%20del%20sistema%20multicapa.png)
