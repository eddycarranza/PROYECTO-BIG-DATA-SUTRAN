-- Reemplazar MI_BUCKET y el identificador de versión antes de ejecutar.
-- Ejecutar las sentencias por separado. Registrar una tabla por versión inmutable.
CREATE EXTERNAL TABLE IF NOT EXISTS sutran.dim_geografia_departamento_v1 (
  codigo_departamento string,
  departamento string,
  area_departamento_km2 double,
  longitud_red_vial_km double,
  cantidad_rutas int,
  cantidad_elementos_viales int,
  longitud_asfaltada_km double,
  porcentaje_via_asfaltada double,
  densidad_vial_km_por_100km2 double,
  referencia_vial string,
  referencia_limites string
)
STORED AS PARQUET
LOCATION 's3://MI_BUCKET/referencias/geografia_departamental/VERSION/dim_geografia_departamento/';

-- Debe devolver 25 en los tres conteos y cero errores.
SELECT count(*) AS filas,
       count(DISTINCT departamento) AS departamentos,
       count(DISTINCT codigo_departamento) AS codigos,
       count_if(porcentaje_via_asfaltada IS NULL OR
                porcentaje_via_asfaltada NOT BETWEEN 0 AND 100) AS porcentajes_invalidos
FROM sutran.dim_geografia_departamento_v1;

-- El catálogo existente selecciona la publicación incremental vigente.
CREATE OR REPLACE VIEW sutran.indicadores_demo_enriquecidos_geografia AS
SELECT b.*, g.codigo_departamento, g.area_departamento_km2, g.longitud_red_vial_km,
       g.cantidad_rutas, g.cantidad_elementos_viales, g.longitud_asfaltada_km,
       g.porcentaje_via_asfaltada, g.densidad_vial_km_por_100km2,
       g.referencia_vial, g.referencia_limites
FROM sutran.indicadores_demo_calendario_senamhi AS b
LEFT JOIN sutran.dim_geografia_departamento_v1 AS g ON b.departamento = g.departamento;

WITH antes AS (
  SELECT count(*) AS filas, sum(registros_accidentes) AS accidentes,
         sum(fallecidos_reportados) AS fallecidos, sum(heridos_reportados) AS heridos
  FROM sutran.indicadores_demo_calendario_senamhi
), despues AS (
  SELECT count(*) AS filas, sum(registros_accidentes) AS accidentes,
         sum(fallecidos_reportados) AS fallecidos, sum(heridos_reportados) AS heridos,
         count_if(codigo_departamento IS NULL) AS sin_geografia
  FROM sutran.indicadores_demo_enriquecidos_geografia
)
SELECT a.filas AS filas_antes, d.filas AS filas_despues, d.sin_geografia,
       a.filas = d.filas
       AND a.accidentes IS NOT DISTINCT FROM d.accidentes
       AND a.fallecidos IS NOT DISTINCT FROM d.fallecidos
       AND a.heridos IS NOT DISTINCT FROM d.heridos AS conservado
FROM antes a CROSS JOIN despues d;

-- Debe devolver cero filas.
SELECT departamento, mes, count(*) AS filas
FROM sutran.indicadores_demo_enriquecidos_geografia
GROUP BY departamento, mes
HAVING count(*) > 1;
