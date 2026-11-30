-- Ejecutar cada sentencia por separado en Athena, región us-east-2.
CREATE EXTERNAL TABLE IF NOT EXISTS sutran.calendario_mes_historico (
    mes string,
    mes_fecha date,
    dias_mes bigint,
    dias_fin_semana bigint,
    feriados_nacionales bigint,
    dias_compensables bigint,
    dias_en_descanso_prolongado bigint,
    dias_restriccion_documentada bigint,
    dias_movilidad_sin_clasificar bigint
)
STORED AS PARQUET
LOCATION 's3://sutran-g5-datos-2026-4821/referencias/calendario/2020-2021/c87e0ad240e7/mensual/';

CREATE OR REPLACE VIEW sutran.indicadores_demo_calendario AS
SELECT
    i.*,
    c.feriados_nacionales,
    c.dias_compensables,
    c.dias_fin_semana
FROM sutran.indicadores_demo AS i
LEFT JOIN sutran.calendario_mes_historico AS c ON i.mes = c.mes;

SELECT
    departamento, mes, registros_accidentes,
    feriados_nacionales, dias_compensables, dias_fin_semana
FROM sutran.indicadores_demo_calendario
WHERE departamento = 'LA LIBERTAD' AND mes = '2021-10';
