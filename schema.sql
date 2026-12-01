-- ==============================================================================
-- UNIVERSIDAD TECNOLÓGICA DE PEREIRA (UTP)
-- IS924: Arquitectura Cliente-Servidor (Semestre 2026-2)
-- Entrega Integrada: Taller 2 + Proyecto Final
-- ==============================================================================
-- Archivo: schema.sql
-- Propósito: Esquema relacional para la Tienda de Papelería (SQLite)
-- ==============================================================================

-- 1. Catálogo de Productos de Papelería
CREATE TABLE IF NOT EXISTS productos (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    codigo TEXT UNIQUE NOT NULL,
    nombre TEXT NOT NULL,
    precio REAL NOT NULL,
    stock INTEGER NOT NULL CHECK (stock >= 0)
);

-- 2. Historial de Ventas / Compras Realizadas
CREATE TABLE IF NOT EXISTS ventas (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    cliente_id TEXT NOT NULL,
    codigo_producto TEXT NOT NULL,
    nombre_producto TEXT NOT NULL,
    cantidad INTEGER NOT NULL,
    precio_unitario REAL NOT NULL,
    total REAL NOT NULL,
    fecha TEXT NOT NULL,
    canal TEXT NOT NULL,        -- 'SOCKET' o 'REST'
    hilo_worker TEXT
);

-- 3. Log de Auditoría de Conexiones por Sockets (Heredado del Parcial 2)
CREATE TABLE IF NOT EXISTS conexiones_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    hilo_worker TEXT NOT NULL,
    ip_origen TEXT NOT NULL,
    puerto_origen INTEGER NOT NULL,
    servicio TEXT NOT NULL,
    resultado TEXT NOT NULL
);

-- ==============================================================================
-- DATOS INICIALES SEMILLA (Para poder probar en Postman y Sockets de inmediato)
-- ==============================================================================
INSERT OR IGNORE INTO productos (codigo, nombre, precio, stock) VALUES
('LAP-01', 'Lápiz Grafito HB', 1200.0, 15),
('CUA-01', 'Cuaderno Cuadriculado 100h', 5500.0, 8),
('BOR-01', 'Borrador de Nata Grande', 800.0, 20),
('REG-01', 'Regla Metálica 30cm', 3000.0, 10);
