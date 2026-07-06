"""
ETL Biblioteca — Proyecto Unidad 2
Alumno : Cesar Emilio
Archivo: scripts/etl_biblioteca.py

Flujo:
  CSV -> limpieza -> validacion -> carga MySQL (biblioteca_dw) -> reporte
"""

import os
import sys
from pathlib import Path
from datetime import datetime

import pandas as pd
import mysql.connector
from mysql.connector import Error

BASE_DIR    = Path(__file__).resolve().parent.parent
CSV_PATH    = BASE_DIR / "data" / "prestamos_biblioteca_100.csv"
REPORT_PATH = BASE_DIR / "evidencias" / "reporte_ejecucion.txt"

ARCHIVO_ORIGEN = "prestamos_biblioteca_100.csv"

DB_HOST   = os.getenv("DB_HOST",   "localhost")
DB_PORT   = int(os.getenv("DB_PORT",   "3306"))
DB_USER   = os.getenv("DB_USER",   "root")
DB_PASS   = os.getenv("DB_PASS",   "root")
DB_NAME   = os.getenv("DB_NAME",   "biblioteca_dw")


#  Parte 1: Limpieza
def limpiar_dataset(csv_path: Path) -> pd.DataFrame:
    """Lee el CSV y aplica limpieza basica."""

    df = pd.read_csv(csv_path)

    # Estandarizar nombres de columnas
    df.columns = df.columns.str.strip().str.lower().str.replace(" ", "_")

    # Quitar espacios al inicio y final de columnas de texto
    columnas_texto = ["alumno", "carrera", "libro", "categoria", "sede"]
    for col in columnas_texto:
        if col in df.columns:
            df[col] = df[col].str.strip()

    # Convertir fecha_prestamo a fecha
    df["fecha_prestamo"] = pd.to_datetime(df["fecha_prestamo"], errors="coerce")

    # Convertir columnas numericas
    for col in ["dias_prestamo", "multa_diaria", "total_multa", "id_prestamo"]:
        df[col] = pd.to_numeric(df[col], errors="coerce")

    # Verificar nulos en columnas obligatorias
    obligatorias = ["id_prestamo", "fecha_prestamo", "alumno", "carrera",
                    "libro", "categoria", "dias_prestamo", "multa_diaria",
                    "sede", "total_multa"]
    nulos = df[obligatorias].isnull().sum()
    if nulos.any():
        print("[AVISO] Valores nulos detectados:")
        print(nulos[nulos > 0])

    return df


#  Parte 4: Validaciones
def validar_registros(df: pd.DataFrame):
    errores = []
    ids_vistos = set()
    filas_validas = []

    for idx, row in df.iterrows():
        fila_csv   = idx + 2
        id_prestamo = row["id_prestamo"]
        rechazo    = False
        motivo     = None

        # Validacion 1: id_prestamo duplicado
        if id_prestamo in ids_vistos:
            motivo   = "id_prestamo duplicado"
            rechazo  = True
        else:
            ids_vistos.add(id_prestamo)

        # Validacion 2: total_multa incorrecto
        if not rechazo:
            calculado = round(row["dias_prestamo"] * row["multa_diaria"], 2)
            real      = round(float(row["total_multa"]), 2)
            if calculado != real:
                motivo  = (
                    f"total_multa incorrecto "
                    f"(esperado={calculado}, encontrado={real})"
                )
                rechazo = True

        # Acumular resultado
        if rechazo:
            errores.append({
                "fecha_error":     datetime.now(),
                "archivo_origen":  ARCHIVO_ORIGEN,
                "fila_csv":        fila_csv,
                "id_registro":     int(id_prestamo),
                "descripcion_error": motivo,
                "datos_originales": row.to_json(force_ascii=False),
            })
        else:
            filas_validas.append(row)

    df_validos = pd.DataFrame(filas_validas).reset_index(drop=True)
    return df_validos, errores


#  Parte 2: Base de Datos
QUERY_SQL = """
-- Dimensiones

CREATE TABLE IF NOT EXISTS dim_alumno (
    id_alumno   INT          AUTO_INCREMENT PRIMARY KEY,
    alumno      VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_carrera (
    id_carrera  INT          AUTO_INCREMENT PRIMARY KEY,
    carrera     VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_libro (
    id_libro    INT          AUTO_INCREMENT PRIMARY KEY,
    libro       VARCHAR(200) NOT NULL,
    categoria   VARCHAR(100) NOT NULL,
    UNIQUE KEY uq_libro_categoria (libro, categoria)
);

CREATE TABLE IF NOT EXISTS dim_sede (
    id_sede     INT          AUTO_INCREMENT PRIMARY KEY,
    sede        VARCHAR(150) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_fecha (
    id_fecha    INT  AUTO_INCREMENT PRIMARY KEY,
    fecha       DATE NOT NULL UNIQUE,
    anio        INT  NOT NULL,
    mes         INT  NOT NULL,
    dia         INT  NOT NULL
);

CREATE TABLE IF NOT EXISTS fact_prestamos (
    id_prestamo   INT            NOT NULL PRIMARY KEY,
    id_fecha      INT            NOT NULL,
    id_alumno     INT            NOT NULL,
    id_carrera    INT            NOT NULL,
    id_libro      INT            NOT NULL,
    id_sede       INT            NOT NULL,
    dias_prestamo INT            NOT NULL,
    multa_diaria  DECIMAL(10,2)  NOT NULL,
    total_multa   DECIMAL(10,2)  NOT NULL,
    FOREIGN KEY (id_fecha)   REFERENCES dim_fecha   (id_fecha),
    FOREIGN KEY (id_alumno)  REFERENCES dim_alumno  (id_alumno),
    FOREIGN KEY (id_carrera) REFERENCES dim_carrera (id_carrera),
    FOREIGN KEY (id_libro)   REFERENCES dim_libro   (id_libro),
    FOREIGN KEY (id_sede)    REFERENCES dim_sede    (id_sede)
);

CREATE TABLE IF NOT EXISTS etl_errores (
    id_error          INT           AUTO_INCREMENT PRIMARY KEY,
    fecha_error       DATETIME      NOT NULL,
    archivo_origen    VARCHAR(255),
    fila_csv          INT,
    id_registro       INT,
    descripcion_error TEXT,
    datos_originales  TEXT
);

CREATE TABLE IF NOT EXISTS etl_log (
    id_log            INT           AUTO_INCREMENT PRIMARY KEY,
    fecha_ejecucion   DATETIME      NOT NULL,
    archivo_origen    VARCHAR(255),
    filas_leidas      INT,
    filas_cargadas    INT,
    filas_rechazadas  INT,
    estado            VARCHAR(50)
);
"""

TABLAS_A_LIMPIAR = [
    "fact_prestamos",
    "dim_alumno",
    "dim_carrera",
    "dim_libro",
    "dim_sede",
    "dim_fecha",
    "etl_errores",
]


def conectar() -> mysql.connector.MySQLConnection:
    conn = mysql.connector.connect(
        host=DB_HOST,
        port=DB_PORT,
        user=DB_USER,
        password=DB_PASS,
        database=DB_NAME,
    )
    return conn


def crear_tablas(cursor):
    for sentencia in QUERY_SQL.strip().split(";"):
        sentencia = sentencia.strip()
        if sentencia:
            cursor.execute(sentencia)


def limpiar_tablas(cursor):
    cursor.execute("SET FOREIGN_KEY_CHECKS = 0")
    for tabla in TABLAS_A_LIMPIAR:
        cursor.execute(f"TRUNCATE TABLE {tabla}")
    cursor.execute("SET FOREIGN_KEY_CHECKS = 1")

#  Parte 3: Upsert de dimensiones
def _upsert_dim(cursor, tabla: str, campo: str, valor: str) -> int:
    cursor.execute(
        f"INSERT IGNORE INTO {tabla} ({campo}) VALUES (%s)", (valor,)
    )
    cursor.execute(f"SELECT id_{tabla[4:]} FROM {tabla} WHERE {campo} = %s", (valor,))
    return cursor.fetchone()[0]


def _upsert_libro(cursor, libro: str, categoria: str) -> int:
    cursor.execute(
        "INSERT IGNORE INTO dim_libro (libro, categoria) VALUES (%s, %s)",
        (libro, categoria)
    )
    cursor.execute(
        "SELECT id_libro FROM dim_libro WHERE libro = %s AND categoria = %s",
        (libro, categoria)
    )
    return cursor.fetchone()[0]


def _upsert_fecha(cursor, fecha) -> int:
    fecha_str = fecha.strftime("%Y-%m-%d")
    cursor.execute(
        "INSERT IGNORE INTO dim_fecha (fecha, anio, mes, dia) VALUES (%s,%s,%s,%s)",
        (fecha_str, fecha.year, fecha.month, fecha.day)
    )
    cursor.execute("SELECT id_fecha FROM dim_fecha WHERE fecha = %s", (fecha_str,))
    return cursor.fetchone()[0]

#  Parte 4: Carga de datos
def cargar_validos(cursor, df_validos: pd.DataFrame) -> int:
    cargados = 0
    for _, row in df_validos.iterrows():
        id_alumno  = _upsert_dim(cursor, "dim_alumno",  "alumno",  row["alumno"])
        id_carrera = _upsert_dim(cursor, "dim_carrera", "carrera", row["carrera"])
        id_libro   = _upsert_libro(cursor, row["libro"],  row["categoria"])
        id_sede    = _upsert_dim(cursor, "dim_sede",    "sede",    row["sede"])
        id_fecha   = _upsert_fecha(cursor, row["fecha_prestamo"])

        cursor.execute(
            """
            INSERT INTO fact_prestamos
                (id_prestamo, id_fecha, id_alumno, id_carrera, id_libro, id_sede,
                 dias_prestamo, multa_diaria, total_multa)
            VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
            """,
            (
                int(row["id_prestamo"]),
                id_fecha, id_alumno, id_carrera, id_libro, id_sede,
                int(row["dias_prestamo"]),
                float(row["multa_diaria"]),
                float(row["total_multa"]),
            )
        )
        cargados += 1
    return cargados


def cargar_errores(cursor, errores: list):
    for e in errores:
        cursor.execute(
            """
            INSERT INTO etl_errores
                (fecha_error, archivo_origen, fila_csv, id_registro,
                 descripcion_error, datos_originales)
            VALUES (%s,%s,%s,%s,%s,%s)
            """,
            (
                e["fecha_error"],
                e["archivo_origen"],
                e["fila_csv"],
                e["id_registro"],
                e["descripcion_error"],
                e["datos_originales"],
            )
        )


def registrar_log(cursor, filas_leidas: int, filas_cargadas: int,
                  filas_rechazadas: int, estado: str):
    cursor.execute(
        """
        INSERT INTO etl_log
            (fecha_ejecucion, archivo_origen, filas_leidas,
             filas_cargadas, filas_rechazadas, estado)
        VALUES (%s,%s,%s,%s,%s,%s)
        """,
        (datetime.now(), ARCHIVO_ORIGEN, filas_leidas,
         filas_cargadas, filas_rechazadas, estado)
    )

#  Parte 5: Reporte de ejecución
def generar_reporte(filas_leidas: int, filas_cargadas: int,
                    filas_rechazadas: int, estado: str, errores: list):
    REPORT_PATH.parent.mkdir(parents=True, exist_ok=True)
    ahora = datetime.now().strftime("%Y-%m-%d %H:%M:%S")

    lineas = [
        "=" * 60,
        "  REPORTE DE EJECUCION — ETL BIBLIOTECA",
        "=" * 60,
        f"Nombre del alumno  : Cesar Emilio",
        f"Fecha y hora       : {ahora}",
        f"Archivo procesado  : {ARCHIVO_ORIGEN}",
        "-" * 60,
        f"Filas leidas       : {filas_leidas}",
        f"Filas cargadas     : {filas_cargadas}",
        f"Filas rechazadas   : {filas_rechazadas}",
        f"Estado final       : {estado}",
        "-" * 60,
        "Errores detectados :",
    ]

    if errores:
        for i, e in enumerate(errores, 1):
            lineas.append(
                f"  [{i}] Fila CSV {e['fila_csv']} | "
                f"id_prestamo={e['id_registro']} | "
                f"{e['descripcion_error']}"
            )
    else:
        lineas.append("  (ninguno)")

    lineas.append("=" * 60)

    with open(REPORT_PATH, "w", encoding="utf-8") as f:
        f.write("\n".join(lineas) + "\n")

    print(f"\n[OK] Reporte guardado en: {REPORT_PATH}")


#  Main
def main():
    print("=" * 60)
    print("  ETL BIBLIOTECA — Iniciando proceso")
    print("=" * 60)

    #  Limpieza
    print(f"\n[1/5] Leyendo y limpiando: {CSV_PATH.name}")
    df = limpiar_dataset(CSV_PATH)
    filas_leidas = len(df)
    print(f"      Filas leidas: {filas_leidas}")

    #  Validacion
    print("\n[2/5] Validando registros...")
    df_validos, errores = validar_registros(df)
    filas_cargadas  = len(df_validos)
    filas_rechazadas = len(errores)

    print(f"      Registros validos  : {filas_cargadas}")
    print(f"      Registros invalidos: {filas_rechazadas}")
    for e in errores:
        print(f"      -> Fila {e['fila_csv']} | id_prestamo={e['id_registro']} | {e['descripcion_error']}")

    #  Conexion a MySQL
    print(f"\n[3/5] Conectando a MySQL ({DB_HOST}:{DB_PORT}/{DB_NAME})...")
    try:
        conn   = conectar()
        cursor = conn.cursor()
        print("      Conexion exitosa.")
    except Error as exc:
        print(f"\n[ERROR] No se pudo conectar a MySQL: {exc}")
        print("        Verifica que MySQL este corriendo y que la base de datos")
        print(f"        '{DB_NAME}' exista. Puedes crearla con:")
        print(f"          CREATE DATABASE {DB_NAME};")
        sys.exit(1)

    #  Crear tablas y limpiar antes de carga
    print("\n[4/5] Preparando tablas (CREATE IF NOT EXISTS + TRUNCATE)...")
    crear_tablas(cursor)
    conn.commit()
    limpiar_tablas(cursor)
    conn.commit()
    print("      Tablas listas.")

    #  Carga
    print("\n[5/5] Cargando datos...")
    cargados = cargar_validos(cursor, df_validos)
    cargar_errores(cursor, errores)

    estado = "FINALIZADO_CON_ERRORES" if filas_rechazadas > 0 else "FINALIZADO_OK"
    registrar_log(cursor, filas_leidas, cargados, filas_rechazadas, estado)
    conn.commit()

    cursor.close()
    conn.close()

    #  Resumen final
    print("\n" + "=" * 60)
    print("  RESULTADO FINAL")
    print("=" * 60)
    print(f"  Filas leidas      : {filas_leidas}")
    print(f"  Filas cargadas    : {cargados}")
    print(f"  Filas rechazadas  : {filas_rechazadas}")
    print(f"  Estado            : {estado}")
    print("=" * 60)

    #  Reporte de evidencias
    generar_reporte(filas_leidas, cargados, filas_rechazadas, estado, errores)


if __name__ == "__main__":
    main()