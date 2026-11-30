# Integración analítica de la dimensión geográfica

## Spark local

Desde la raíz, con Docker Desktop activo y la imagen del laboratorio disponible:

```powershell
./Entorno_SUTRAN_HA/integrar_geografia.ps1
```

El comando copia los dos CSV publicados a `Proyecto_SUTRAN/documentation/geoespacial/entradas/`, que se monta como `/project/documentation/geoespacial/entradas/`. Inicia un contenedor temporal con Spark `local[2]`.

En Linux o WSL con Java 17 y Python 3.11 o 3.12, también se puede reproducir desde la raíz:

```bash
python -m pip install -r requirements-dev.txt -r requirements-test-geo.txt
entrada=Proyecto_SUTRAN/documentation/geoespacial/entradas
mkdir -p "$entrada"
cp docs/evidencias/geoespacial/dim_geografia_departamento.csv "$entrada/"
cp docs/evidencias/pipeline/indicadores_departamento_mes.csv "$entrada/"
spark-submit --master 'local[2]' Proyecto_SUTRAN/scripts/integrar_geografia.py
```

El extracto contiene 218 filas departamento-mes, 25 departamentos, 4.138 accidentes, 696 fallecidos y 5.367 heridos reportados. El cruce valida las claves y prohíbe publicar una salida si encuentra duplicados, departamentos sin cobertura o cambios en las columnas originales. Compara el multiconjunto completo antes y después con `EXCEPT ALL`, incluyendo nulos, y repite la comprobación al releer cada Parquet. Los productos quedan en `Proyecto_SUTRAN/documentation/geoespacial/integracion/<run_id>/`, junto al informe JSON. Cada ejecución crea un directorio nuevo y el estado `passed` confirma que todos los productos solicitados se releyeron.

La corrida en WSL usó Spark 3.5.5 y la corrida en Docker usó la imagen del laboratorio con Spark 3.5.9. Ambas verificaron los mismos conteos y faltantes y releyeron las dos salidas Parquet. [Resultado en WSL](evidencias/geoespacial/integracion_spark_local.json). [Resultado en Docker](evidencias/geoespacial/integracion_spark_docker.json).

## HDFS y YARN

Con el laboratorio activo, reproducir el histórico mediante `cargar_datos.ps1`, `ejecutar_pipeline.ps1`, `verificar_calidad.ps1` y `preparar_almacenamiento.ps1`, en ese orden, desde `Entorno_SUTRAN_HA`. Preparar el dataset si el histórico validado todavía carece de él:

```powershell
docker compose exec -T jupyter spark-submit --master yarn /project/scripts/preparar_modelo_42.py
./integrar_geografia.ps1 -Hdfs
```

El pipeline y el control de calidad publican sus punteros al completar con éxito la corrida estándar del laboratorio. La integración geográfica lee los punteros vigentes de almacenamiento, calidad y modelo. Deben enlazar el mismo pipeline y layout. El script reconstruye las URI a partir de identificadores verificados y las contrasta con los punteros. Los productos quedan en `hdfs://sutran/sutran/geoespacial/run=<run_id>/` y el informe de la corrida se guarda en el directorio local de evidencias privadas.

La corrida `20261130T031347Z_941f6625` terminó como `SUCCEEDED` en YARN con Spark 3.5.9. El pipeline histórico se reconstruyó desde siete originales verificados, el control de calidad tuvo cero bloqueos y el layout conservó 11 tablas Parquet. La salida enriquecida mantuvo 218 indicadores y 446 observaciones del modelo, con 371 en entrenamiento y 75 en prueba. [Informe de YARN con aplicaciones, conciliación y huellas Parquet](evidencias/geoespacial/integracion_yarn.json).

En el equipo de ejecución, los tres Parquet y el manifiesto de PyArrow quedaron en `Proyecto_SUTRAN/documentation/geoespacial/entrega/20261130T031347Z_941f6625/`. La copia del modelo se denomina `dataset_modelo_enriquecido`.

## Dataset del modelo

Para integrar una copia local del Parquet histórico 4.2, conservar su manifiesto de procedencia y colocar el directorio Parquet en `Proyecto_SUTRAN/documentation/geoespacial/entradas/dataset_modelo_42`. Ejecutar el lanzador con `-ModeloLocal` o añadir `--modelo-local` a `spark-submit`. En HDFS se integra automáticamente al usar `-Hdfs`.

La salida `dataset_modelo_enriquecido` conserva `departamento`, `mes_fecha`, `mes_objetivo`, `label`, `particion` y todas las variables originales. La evidencia histórica publicada contiene 446 observaciones, 371 de entrenamiento y 75 de prueba. El informe del nuevo cruce registra filas, fechas extremas y suma de `label` por partición, más el inventario de variables. Las variables numéricas disponibles para comparar un nuevo modelo son:

- `area_departamento_km2`
- `longitud_red_vial_km`
- `cantidad_rutas`
- `cantidad_elementos_viales`
- `longitud_asfaltada_km`
- `porcentaje_via_asfaltada`
- `densidad_vial_km_por_100km2`

El código departamental y los dos períodos de referencia son metadatos del cruce. El modelo guardado usa su contrato original. La comparación con geografía debe tratarse como un nuevo entrenamiento. Si se ajustan hiperparámetros, usar validación cronológica dentro de `train` y mantener `test` para la evaluación final. Los peajes 2024–2025 quedan fuera del modelo. [Comparación previa publicada por Eddy](evidencias/geografia/resultado_geografia.json).

Para comparar sobre el mismo Parquet, importar `NUMERIC_FEATURES` desde `contrato_modelo.py` y `GEO_FEATURES` desde `integrar_geografia.py`. Pasar `NUMERIC_FEATURES` y `NUMERIC_FEATURES + GEO_FEATURES`, respectivamente, a `build_pipeline` de `entrenar_modelo_42.py`. Ajustar ambos pipelines sobre `particion = 'train'` y evaluar sobre las mismas filas de `test`. Usar la dimensión fijada por Eddy para repetir su evaluación publicada.
