# ETL Biblioteca — Unidad 2

## Objetivo del proyecto

Proceso ETL completo que procesa un dataset de préstamos de una biblioteca.
El flujo transforma el CSV crudo en un mini Data Warehouse en MySQL, registrando los errores encontrados y generando un reporte de ejecución automático.

---

## Requisitos

| Herramienta | Versión mínima |
|---|---|
| Python | 3.8+ |
| MySQL Server | 8.0+ |
| pip | cualquiera |

### Librerías Python necesarias

```bash
pip install pandas mysql-connector-python
```

---

## Crear la base de datos

Antes de ejecutar el script, crea la base de datos en MySQL:

```sql
CREATE DATABASE biblioteca_dw
  CHARACTER SET utf8mb4
  COLLATE utf8mb4_unicode_ci;
```

---

## Ejecutar el script

```bash
python scripts/etl_biblioteca.py
```

El script:
1. Lee `data/prestamos_biblioteca_100.csv`
2. Limpia y valida los 100 registros
3. Crea las tablas en `biblioteca_dw` (si no existen)
4. Limpia las tablas antes de cargar (para poder ejecutarlo múltiples veces)
5. Carga 98 registros válidos y registra 2 errores
6. Genera `evidencias/reporte_ejecucion.txt` automáticamente

---

## Resultado esperado

```
============================================================
  RESULTADO FINAL
============================================================
  Filas leidas      : 100
  Filas cargadas    : 98
  Filas rechazadas  : 2
  Estado            : FINALIZADO_CON_ERRORES
============================================================
```

---

## Estructura del repositorio

```
examen_u2/
├── data/
│   └── prestamos_biblioteca_100.csv
├── scripts/
│   └── etl_biblioteca.py
├── sql/
│   └── consultas_verificacion.sql
├── evidencias/
│   ├── evidencias_unidad2.pdf
│   └── reporte_ejecucion.txt
└── README.md
```

---

## Consultas SQL de verificación

El archivo `sql/consultas_verificacion.sql` contiene 10 consultas:

1. Conteo de registros en `fact_prestamos`
2. Conteo de registros en `etl_errores`
3. Detalle de errores registrados
4. Último estado en `etl_log`
5. Total de multas por carrera
6. Total de multas por categoría de libro
7. Promedio de días de préstamo por sede
8. Top 5 libros con mayor total de multa
9. Préstamos detallados (fecha, alumno, carrera, libro, categoría, sede, multa)
10. Conteo de préstamos por sede
