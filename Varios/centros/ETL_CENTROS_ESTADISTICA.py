"""
ETL: SQL Server dbo.DATA_ESTABLECIMIENTO_ESSALUD_FINAL_V2  ->  PostgreSQL dssge.centros_estadistica

- Trae la tabla tal cual (mismas columnas, en minúsculas).
- Agrega:
    * red_abreviada2            -> equivalente al antiguo red_nc2
    * nombre_del_establecimiento -> copia de nombre_establecimiento
- Primera ejecución (la tabla destino aún tiene la estructura antigua):
    renombra la tabla actual a dssge.centros_estadistica_bk_YYYYMMDD, crea la nueva,
    carga los datos y recrea la vista materializada dwsge.centros_estadistica_app.
- Ejecuciones siguientes: TRUNCATE + carga + REFRESH de la vista materializada.
- Todo ocurre en una sola transacción: si algo falla, no cambia nada.

Uso:
    python ETL_CENTROS_ESTADISTICA.py            # carga
    python ETL_CENTROS_ESTADISTICA.py --dry-run  # solo valida, no escribe
"""
import os
import sys
from datetime import datetime
from pathlib import Path

import pyodbc
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv

# ==============================
# 1. Variables de entorno
# ==============================
BASE = Path(__file__).resolve().parent
load_dotenv(BASE / "centros")          # credenciales SQL Server
load_dotenv(BASE.parent / ".env")      # credenciales PostgreSQL (Varios/.env)

DRY_RUN = "--dry-run" in sys.argv

TABLA_ORIGEN = "dbo.DATA_ESTABLECIMIENTO_ESSALUD_FINAL_V2"
TABLA_DESTINO = "dssge.centros_estadistica"
VISTA_APP = "dwsge.centros_estadistica_app"
GRANTS_SELECT = ["app_user", "jhon"]

# ==============================
# 2. Regla red_abreviada2 (antes red_nc2)
# ==============================
RED2_POR_RED = {
    "ORG. PREST. NACIONAL": "AFFESALUD",
    "PREST.DOMIC.": "AFFESALUD",
    "SERV.MED.APOYO.": "AFFESALUD",
}
RED2_POR_COD_SES = {
    "700": "CARDIOVASCULAR",   # INCOR
    "701": "SALUD RENAL",      # Centro Nacional de Salud Renal
    "702": "R.A. PIURA",       # Instituto Peruano de Oftalmología (Piura)
}


def calcular_red2(red_abreviada, cod_ses):
    cod = str(cod_ses).strip() if cod_ses is not None else None
    if cod in RED2_POR_COD_SES:
        return RED2_POR_COD_SES[cod]
    if red_abreviada in RED2_POR_RED:
        return RED2_POR_RED[red_abreviada]
    return red_abreviada


# ==============================
# Vista materializada: conserva los nombres y tipos que ya usaba la vista
# (columnas renombradas con alias; las nuevas de SQL Server van al final)
# ==============================
SQL_VISTA_APP = f"""
CREATE MATERIALIZED VIEW {VISTA_APP} AS
SELECT
    tipo_essalud,
    red_asistencial,
    cod_eess::integer                                     AS cod_eess,
    cod_ses::integer                                      AS cod_ses,
    nivel_essalud                                         AS nivel,
    tipo_centro                                           AS tipo,
    descripcion_tipo,
    numero_resolucion_essalud                             AS numero_resolucion,
    link_resolucion                                       AS link,
    estado_essalud,
    CASE WHEN activo_essalud THEN 'Si' ELSE 'No' END      AS activo_essalud,
    red_abreviada                                         AS red_nc,
    observacion,
    renipress::integer                                    AS codigo_renipres,
    nombre_establecimiento,
    nombre_del_establecimiento,
    departamento,
    provincia,
    distrito,
    ubigeo,
    direccion,
    categoria,
    tipo_doc_categorizacion,
    nro_doc_categorizacion,
    inicio_actividad,
    estado_renipress                                      AS estado,
    latitud::double precision                             AS norte,
    longitud::double precision                            AS este,
    camas,
    observacion_consolidacion,
    id_registro,
    cod_renipres_anterior,
    id_establecimiento,
    id_registro_anterior::text                            AS id_registro_anterior,
    red_abreviada2                                        AS red_nc2,
    condicion_centro,
    -- columnas nuevas que trae SQL Server
    es_version_actual,
    fecha_cambio_renipres,
    resolucion_categorizacion_gcps,
    fuente_renipress,
    aprobado_gcps,
    clasificacion_conciliacion,
    es_oficial,
    entidad_validadora
FROM {TABLA_DESTINO}
WHERE activo_essalud
"""

# ==============================
# 3. Conexiones
# ==============================
def conectar_sqlserver():
    driver = os.getenv("SQLSERVER_DRIVER", "SQL Server")
    if driver not in pyodbc.drivers():
        print(f"Driver '{driver}' no instalado, se usa 'SQL Server'.")
        driver = "SQL Server"
    return pyodbc.connect(
        f"DRIVER={{{driver}}};"
        f"SERVER={os.getenv('SQLSERVER_HOST')},{os.getenv('SQLSERVER_PORT', '1433')};"
        f"DATABASE={os.getenv('SQLSERVER_DATABASE')};"
        f"UID={os.getenv('SQLSERVER_USER')};PWD={os.getenv('SQLSERVER_PASSWORD')}",
        timeout=30,
    )


def conectar_postgres():
    return psycopg2.connect(
        host=os.getenv("PG_HOST"),
        dbname=os.getenv("PG_DB"),
        user=os.getenv("PG_USER"),
        password=os.getenv("PG_PASS"),
        port=os.getenv("PG_PORT", "5433"),
    )


# ==============================
# 4. Tipos SQL Server -> PostgreSQL
# ==============================
def tipo_pg(data_type, precision, scale):
    t = data_type.lower()
    if t in ("int", "smallint", "tinyint"):
        return "integer"
    if t == "bigint":
        return "bigint"
    if t == "bit":
        return "boolean"
    if t in ("decimal", "numeric"):
        return f"numeric({precision},{scale})" if precision else "numeric"
    if t in ("float", "real"):
        return "double precision"
    if t == "date":
        return "date"
    if t in ("datetime", "datetime2", "smalldatetime"):
        return "timestamp"
    return "text"


def main():
    inicio = datetime.now()
    print(f"\nInicio del ETL: {inicio:%Y-%m-%d %H:%M:%S}{'  (DRY-RUN)' if DRY_RUN else ''}")

    # ---------- Extracción ----------
    conn_ss = conectar_sqlserver()
    cur_ss = conn_ss.cursor()
    esquema, tabla = TABLA_ORIGEN.split(".")
    cur_ss.execute(
        """SELECT column_name, data_type, numeric_precision, numeric_scale
           FROM information_schema.columns
           WHERE table_schema = ? AND table_name = ?
           ORDER BY ordinal_position""",
        esquema, tabla,
    )
    columnas_ss = [(c.lower(), tipo_pg(t, p, s)) for c, t, p, s in cur_ss.fetchall()]
    nombres_ss = [c for c, _ in columnas_ss]

    cur_ss.execute(f"SELECT {', '.join(nombres_ss)} FROM {TABLA_ORIGEN} ORDER BY id_registro")
    filas_ss = cur_ss.fetchall()
    conn_ss.close()
    print(f"Filas extraídas de SQL Server: {len(filas_ss)}")

    # ---------- Transformación ----------
    i_red = nombres_ss.index("red_abreviada")
    i_ses = nombres_ss.index("cod_ses")
    i_nom = nombres_ss.index("nombre_establecimiento")

    def limpiar(v):
        if isinstance(v, str):
            v = " ".join(v.split())
            return v or None
        return v

    filas = []
    for f in filas_ss:
        f = [limpiar(v) for v in f]
        filas.append(f + [calcular_red2(f[i_red], f[i_ses]), f[i_nom]])

    columnas = columnas_ss + [("red_abreviada2", "text"), ("nombre_del_establecimiento", "text")]
    nombres = [c for c, _ in columnas]

    # ---------- Carga ----------
    conn_pg = conectar_postgres()
    cur = conn_pg.cursor()

    cur.execute(
        """SELECT count(*) FROM information_schema.columns
           WHERE table_schema = 'dssge' AND table_name = 'centros_estadistica'
             AND column_name = 'red_abreviada2'"""
    )
    estructura_nueva = cur.fetchone()[0] > 0

    if DRY_RUN:
        validar_contra_actual(cur, nombres, filas, estructura_nueva)
        conn_pg.close()
        return

    try:
        if estructura_nueva:
            print(f"Estructura nueva detectada: TRUNCATE + carga en {TABLA_DESTINO}")
            cur.execute(f"TRUNCATE TABLE {TABLA_DESTINO}")
        else:
            backup = f"centros_estadistica_bk_{inicio:%Y%m%d}"
            print(f"Primera ejecución: respaldo de la tabla actual en dssge.{backup}")
            cur.execute(f"DROP MATERIALIZED VIEW IF EXISTS {VISTA_APP}")
            cur.execute(f"DROP TABLE IF EXISTS dssge.{backup}")
            cur.execute(f"ALTER TABLE {TABLA_DESTINO} RENAME TO {backup}")
            ddl = ",\n    ".join(f"{c} {t}" for c, t in columnas)
            cur.execute(f"CREATE TABLE {TABLA_DESTINO} (\n    {ddl}\n)")
            for rol in GRANTS_SELECT:
                cur.execute(f"GRANT SELECT ON {TABLA_DESTINO} TO {rol}")

        execute_values(
            cur,
            f"INSERT INTO {TABLA_DESTINO} ({', '.join(nombres)}) VALUES %s",
            filas,
            page_size=1000,
        )
        print(f"Filas cargadas: {len(filas)}")

        if estructura_nueva:
            cur.execute(f"REFRESH MATERIALIZED VIEW {VISTA_APP}")
        else:
            cur.execute(SQL_VISTA_APP)
        print(f"Vista materializada actualizada: {VISTA_APP}")

        conn_pg.commit()
        print("Transacción confirmada.")
    except Exception as e:
        conn_pg.rollback()
        print(f"ERROR, se revirtieron todos los cambios: {e}")
        raise
    finally:
        cur.close()
        conn_pg.close()

    print(f"Proceso finalizado en {datetime.now() - inicio}")


def validar_contra_actual(cur, nombres, filas, estructura_nueva):
    """Compara red_abreviada2 calculado con red_nc2 de la tabla actual (por cod_ses / id_registro)."""
    col2 = "red_abreviada2" if estructura_nueva else "red_nc2"
    cur.execute(f"SELECT id_registro, cod_ses::text, {col2} FROM {TABLA_DESTINO}")
    actual = cur.fetchall()
    por_id = {r[0]: r[2] for r in actual if r[0] is not None}
    por_ses = {r[1]: r[2] for r in actual if r[1] is not None}

    i_id, i_ses, i_r2 = nombres.index("id_registro"), nombres.index("cod_ses"), nombres.index("red_abreviada2")
    ok, dif, nuevos = 0, [], []
    for f in filas:
        if f[i_id] in por_id:
            esperado = por_id[f[i_id]]
        elif f[i_ses] is not None and str(f[i_ses]) in por_ses:
            esperado = por_ses[str(f[i_ses])]
        else:
            nuevos.append((f[i_id], f[i_ses], f[i_r2]))
            continue
        if (esperado or "") == (f[i_r2] or ""):
            ok += 1
        else:
            dif.append((f[i_id], f[i_ses], esperado, f[i_r2]))

    print(f"\nValidación red_abreviada2 vs {col2} actual:")
    print(f"  Coinciden: {ok}")
    print(f"  Diferentes: {len(dif)}")
    for d in dif:
        print(f"    id_registro={d[0]} cod_ses={d[1]}: actual='{d[2]}' nuevo='{d[3]}'")
    print(f"  Sin equivalente en la tabla actual (nuevos): {len(nuevos)}")
    for n in nuevos:
        print(f"    id_registro={n[0]} cod_ses={n[1]} red_abreviada2='{n[2]}'")
    print("\nDRY-RUN: no se escribió nada en PostgreSQL.")


if __name__ == "__main__":
    main()
