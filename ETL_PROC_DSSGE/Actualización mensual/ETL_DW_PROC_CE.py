import os
import oracledb
import pandas as pd
from io import StringIO
import psycopg2
from dotenv import load_dotenv
from datetime import datetime, timedelta
from dateutil.relativedelta import relativedelta

# ==============================
# 1. Cargar variables desde .env
# ==============================
load_dotenv()

# Oracle
oracle_user = os.getenv("ORACLE_USER")
oracle_pass = os.getenv("ORACLE_PASS")
oracle_host = os.getenv("ORACLE_HOST")
oracle_port = os.getenv("ORACLE_PORT")
oracle_service = os.getenv("ORACLE_SERVICE")

# PostgreSQL
pg_user = os.getenv("PG_USER")
pg_pass = os.getenv("PG_PASS")
pg_host = os.getenv("PG_HOST")
pg_port = os.getenv("PG_PORT", "5433")
pg_db   = os.getenv("PG_DB")

# ==============================
# 3. Conexión Oracle
# ==============================
print(f"Conectando a Oracle en {oracle_host}:{oracle_port}/{oracle_service}...")
dsn = f"{oracle_host}:{oracle_port}/{oracle_service}"
conn_oracle = oracledb.connect(
    user=oracle_user,
    password=oracle_pass,
    dsn=dsn,
    expire_time=2  # keepalive cada 2 min: evita que el firewall corte la conexión durante queries largas
)
conn_oracle.call_timeout = 90 * 60 * 1000  # 90 min máx. por llamada: falla en vez de quedarse colgado
print("Conexión a Oracle establecida.")

# ==============================
# 4. Conexión PostgreSQL
# ==============================
print(f"Conectando a PostgreSQL en {pg_host}:{pg_port}, base de datos: {pg_db}...")
conn_pg = psycopg2.connect(
    host=pg_host,
    database=pg_db,
    user=pg_user,
    password=pg_pass,
    port=pg_port
)
conn_pg.autocommit = True
cursor_pg = conn_pg.cursor()
print("Conexión a PostgreSQL establecida.")

# ==============================
# Función para generar rangos mensuales
# ==============================
def month_range(start_date, end_date):
    current = start_date
    limite = (end_date.replace(day=1) + relativedelta(months=1))
    while current < limite:
        start_mes = current
        end_mes = (current.replace(day=1) + relativedelta(months=1))
        yield start_mes, end_mes
        current = end_mes

# ==============================
# 1. Calcular rango: entre hace dos meses y el mes pasado
# ==============================
hoy = datetime.today()

start_time = datetime.now()
print(f"\n🕒 Inicio del ETL: {start_time.strftime('%Y-%m-%d %H:%M:%S')}")

#start_date = (hoy.replace(day=1) - relativedelta(months=2))  # Primer día del mes hace dos meses
#end_date = (hoy.replace(day=1) - relativedelta(months=1)) + relativedelta(day=31)  # Último día del mes pasado

start_date = datetime(2026, 11, 1)
end_date = datetime(2026, 11, 30)

# ==============================
# 6. Ciclo para extraer y copiar mes a mes
# ==============================
for start_mes, end_mes in month_range(start_date, end_date):
    anio = start_mes.strftime('%Y')
    mes = start_mes.strftime('%m')
    start_mes_str = start_mes.strftime('%d-%m-%Y')
    end_mes_str = end_mes.strftime('%d-%m-%Y')
    print(f"\n--- Procesando mes: {start_mes.strftime('%Y-%m')} ---")

    query = f"""
select
a.atenprooricenasicod                   AS COD_ORICENTRO,
a.atenprocenasicod                   AS COD_CENTRO,
to_char(z.atenproproperfec,'yyyy') AS ANIO,
to_char(z.atenproproperfec,'yyyymm') AS PERIODO,
b.servhoscod                         AS COD_SERVICIO,
a.atenproperasisdocidennum           AS DNI_MEDICO,
p.grupocupcod                     AS GRUPO_OCUPACIONAL,
p.perespcod1                       AS ESPECIALIDAD_PER,
p.perespcod2                       AS ESPECIALIDAD2_PER,
s.perdocidennum                      AS DOC_PACIENTE,
s.pertipdocidencod 	                  AS TIP_DOC_PACIENTE,
(FLOOR(MONTHS_BETWEEN(z.atenproproperfec,s.pernacfec) / 12))                 AS ANIO_EDAD,
decode(s.persexocod,'1','M','0','F','')                                      AS SEXO,
c.pachisclinum                                                               AS H_C,
m.tipsegcod                                                                  AS COD_TIPO_SEGURO,
s.pertipoparecod                                     AS COD_TIPO_PARENTESCO,
n.TIPOPACICOD                                                                 AS COD_TIPO_PACIENTE,
to_char(t.citambsolfec, 'dd/mm/yyyy')                                        AS FECHA_SOLIC,
to_char(z.atenproproperfec, 'dd/mm/yyyy')                                    AS FECHA_ATEN,
t.condcitacod                       AS COD_CONDICION_CITA,
z.atenproactmednum                                                           AS ACTO_MED,
a.atenprcpscod                                                               AS CODPROCED,
a.atenprdcant                                                                AS CANTPROCED,
z1.cenasioricod                                                              AS COD_PRECEDENCIA,
s.percenasiadscod                                                            AS CAS_ADSCRIPCION,
ct.concod                                                                    AS COD_CONSULTORIO,
t.citambactcod                                                               AS COD_ACTIVIDAD,
t.citambactespcod                                                            AS COD_SUBACTIVIDAD,
to_char(pr.properturhorini, 'hh24:mi')                                       AS horaini,
to_char(pr.properturhorfin, 'hh24:mi')                                       AS horafin,
to_char(pr.properturhorini, 'hh24:mi') ||'-'||
to_char(pr.properturhorfin, 'hh24:mi')                                       AS TURNO,
k.actmedestgrav                    AS TIPO_GRAVIDEZ,
s.perrucempnum                                                               AS NUM_RUC,
decode(a.atenprdtipenf,'0','PACIENTE NO COVID','1','PACIENTE COVID')         AS ESTADO_PACIENTE, 
a.atenprdusucrecod                                                           AS USU_REG,  
to_char(a.atenprdcrefec,'dd/mm/yyyy')                                        AS FECH_REG,
to_char(a.atenprdcrefec,'hh24:mi')                                           AS HORA_REG,
a.atenprdusumodcod                                                           AS USU_MODIF,
to_char(a.atenprdmodfec,'dd/mm/yyyy')                                        AS FECH_MODIF,
to_char(a.atenprdmodfec,'hh24:mi')                                           AS HORA_MODIF,
a.atenproarehoscod    AS AREA_HOSP
from SGSS.ctapd10 a
left outer join SGSS.ctapr10 z on z.atenprooricenasicod = a.atenprooricenasicod
                              and z.atenprocenasicod   = a.atenprocenasicod
                              and z.atenproarehoscod   = a.atenproarehoscod
                              and z.atenproservhoscod  = a.atenproservhoscod
                              and z.atenproactcod      = a.atenproactcod
                              and z.atenproactespcod   = a.atenproactespcod
                              and z.atenprotipdocidenpercod   = a.atenprotipdocidenpercod
                              and z.atenproperasisdocidennum  = a.atenproperasisdocidennum
                              and z.atenproproperfec          = a.atenproproperfec
                              and z.atenproturinihor          = a.atenproturinihor
                              and z.atenproturfinhor          = a.atenproturfinhor
                              and z.atenproactmednum          = a.atenproactmednum
left outer join SGSS.cmame10 k on z.atenprooricenasicod = k.oricenasicod
                              and z.atenprocenasicod   = k.cenasicod
                              and z.atenproactmednum   = k.actmednum
left outer join SGSS.cmtse10 m on k.actmedtipsegcod     = m.tipsegcod
left outer join SGSS.cmper10 s on k.actmedpacsecnum     = s.persecnum
left outer join SGSS.ctcam10 t on z.atenprooricenasicod = t.citamboricenasicod
                              and z.atenprocenasicod   = t.citambcenasicod
                              and z.atenproactmednum   = t.citambnum
left outer join SGSS.cmcpp10 f on  a.atenprcpscod              = f.cpscod
left outer join SGSS.cmsho10 b on a.atenproservhoscod          = b.servhoscod
left outer join SGSS.cbtpc10 n on k.actmedtipopacicod          = n.tipopacicod
left outer join SGSS.cmprs10 p on a.atenprotipdocidenpercod    = p.tipdocidenpercod
                              and a.atenproperasisdocidennum  = p.perasisdocidennum
left outer join SGSS.cmpac10 c on c.oricenasicod               = k.oricenasicod
                              and c.cenasicod                 = k.cenasicod
                              and c.pacsecnum                 = k.actmedpacsecnum
LEFT OUTER JOIN SGSS.ctref10 z1 ON k.actmedorirefnum                = z1.refnum
left outer join SGSS.ctpco10 ct on ct.proconoricenasicod = t.citambproconoricenasicod
                          and ct.proconcenasicod   = t.citambcenasicod
                          and ct.proconarehoscod   = t.citambarehoscod
                          and ct.proconservhoscod  = t.citambservhoscod
                          and ct.proconactcod      = t.citambactcod
                          and ct.proconactespcod   = t.citambactespcod
                          and ct.procontipdocidenpercod = t.citambtipdocidenpercod
                          and ct.proconperasisdocidennum = t.citambperasisdocidennum
                          and ct.proconfec               = t.citambproconfec
                          and ct.proconturhorini         = t.citambproconturhorini
                          and ct.proconturhorfin         = t.citambproconturhorfin
left outer join SGSS.ctppe10 pr on pr.oricenasicod       = ct.proconoricenasicod
                          and pr.cenasicod          = ct.proconcenasicod
                          and pr.arehoscod          = ct.proconarehoscod
                          and pr.servhoscod         = ct.proconservhoscod
                          and pr.actcod             = ct.proconactcod
                          and pr.actespcod          = ct.proconactespcod
                          and pr.tipdocidenpercod   = ct.procontipdocidenpercod
                          and pr.perasisdocidennum  = ct.proconperasisdocidennum
                          and pr.properfec          = ct.proconfec
                          and pr.properturhorini    = ct.proconturhorini
                          and pr.properturhorfin    = ct.proconturhorfin
where z.atenproestregcod    = '1'
    and a.atenproarehoscod    in ('01','02','03','04','05','06')
    AND z.atenproproperfec >= :fecha_ini
    AND z.atenproproperfec <  :fecha_fin
    """

    # Truncar la tabla particionada destino en PostgreSQL antes de la carga
    tabla_particion = f"dssge.dw_proc_{anio}_{mes}"
    try:
        print(f"Truncando tabla particionada destino: {tabla_particion}...")
        cursor_pg.execute(f"TRUNCATE TABLE {tabla_particion};")
        conn_pg.commit()
        print(f"Tabla {tabla_particion} truncada correctamente.")
    except Exception as e:
        print(f"Error al truncar la tabla {tabla_particion}: {e}")
        continue

    # Extraer y cargar día por día (no se procesan días futuros)
    fin_dias = min(end_mes, datetime.combine(hoy.date(), datetime.min.time()) + timedelta(days=1))
    total_dias = (fin_dias - start_mes).days
    total_mes = 0
    error_mes = False
    cursor_ora = conn_oracle.cursor()
    cursor_ora.arraysize = 10000

    for n, dia in enumerate((start_mes + timedelta(days=i) for i in range(total_dias)), start=1):
        dia_sig = dia + timedelta(days=1)
        t_dia = datetime.now()
        try:
            cursor_ora.execute(query, fecha_ini=dia, fecha_fin=dia_sig)
            columnas = [d[0].lower() for d in cursor_ora.description]
            df = pd.DataFrame(cursor_ora.fetchall(), columns=columnas)

            if not df.empty:
                csv_buffer = StringIO()
                df.to_csv(csv_buffer, index=False, header=False)
                csv_buffer.seek(0)
                cursor_pg.copy_expert(
                    sql=f"COPY {tabla_particion} ({', '.join(columnas)}) FROM STDIN WITH CSV",
                    file=csv_buffer
                )
                conn_pg.commit()

            total_mes += len(df)
            seg = (datetime.now() - t_dia).total_seconds()
            print(f"  [{n:02d}/{total_dias}] {dia:%Y-%m-%d}: {len(df):>8} filas en {seg:6.1f}s "
                  f"(acumulado mes: {total_mes})", flush=True)
        except Exception as e:
            print(f"  [{n:02d}/{total_dias}] {dia:%Y-%m-%d}: ERROR {e}", flush=True)
            print(f"  ⚠️ Mes {start_mes:%Y-%m} INCOMPLETO: se cargaron los días anteriores a {dia:%Y-%m-%d}. "
                  f"Vuelve a ejecutar el mes.", flush=True)
            error_mes = True
            break

    cursor_ora.close()
    if not error_mes:
        print(f"Mes {start_mes:%Y-%m} cargado correctamente: {total_mes} filas.")

# ==============================
# 7. Cerramos conexiones
# ==============================
print("\nCerrando conexiones a bases de datos...")
cursor_pg.close()
conn_pg.close()
conn_oracle.close()
print("Conexiones cerradas. Proceso finalizado.")