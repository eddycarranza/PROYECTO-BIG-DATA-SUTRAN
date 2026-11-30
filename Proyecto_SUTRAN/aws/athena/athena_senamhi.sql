-- Ejecutar por separado en Athena. La tabla requiere el CSV mensual indicado en LOCATION.
CREATE EXTERNAL TABLE IF NOT EXISTS sutran.precipitacion_senamhi_2020_2021_13c1b6a7 (
  departamento string,
  mes string,
  precipitacion_senamhi_mm double,
  cobertura_superficie double
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 's3://sutran-g5-datos-2026-4821/referencias/senamhi/piscop-v3-mensual/2020-2021/13c1b6a7821bbd08/'
TBLPROPERTIES ('skip.header.line.count'='1');

SELECT count(*) AS filas, count(distinct departamento) AS departamentos,
  count(distinct mes) AS meses, count(precipitacion_senamhi_mm) AS precipitaciones,
  min(cobertura_superficie) AS cobertura_minima
FROM sutran.precipitacion_senamhi_2020_2021_13c1b6a7;

CREATE OR REPLACE VIEW sutran.indicadores_demo_calendario_senamhi AS
SELECT c.*, s.precipitacion_senamhi_mm
FROM sutran.indicadores_demo_calendario AS c
LEFT JOIN sutran.precipitacion_senamhi_2020_2021_13c1b6a7 AS s
  ON upper(trim(c.departamento)) = s.departamento AND c.mes = s.mes;

SELECT departamento, mes, registros_accidentes, feriados_nacionales,
  dias_compensables, dias_fin_semana, precipitacion_senamhi_mm
FROM sutran.indicadores_demo_calendario_senamhi
WHERE departamento = 'LA LIBERTAD' AND mes = '2021-10';

WITH
antes AS (
 SELECT count(*) AS filas, sum(registros_accidentes) AS accidentes,
        count(prediccion_accidentes) AS pronosticos
 FROM sutran.indicadores_demo_calendario
),
despues AS (
 SELECT count(*) AS filas, sum(registros_accidentes) AS accidentes,
        count(prediccion_accidentes) AS pronosticos,
        count(precipitacion_senamhi_mm) AS filas_lluvia,
        count_if(mes BETWEEN '2020-01' AND '2021-12' AND precipitacion_senamhi_mm IS NULL) AS sin_cruce
 FROM sutran.indicadores_demo_calendario_senamhi
)
SELECT (SELECT filas FROM antes) AS filas_antes, b.filas AS filas_despues,
  (SELECT accidentes FROM antes) AS accidentes_antes, b.accidentes AS accidentes_despues,
  (SELECT pronosticos FROM antes) AS pronosticos_antes, b.pronosticos AS pronosticos_despues,
  b.filas_lluvia, b.sin_cruce
FROM despues b;
