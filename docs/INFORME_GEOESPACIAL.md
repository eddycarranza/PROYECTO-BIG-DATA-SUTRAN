# Texto para incorporar al informe final

## 3.3 Arquitectura e integración de datos semiestructurados

El Grupo 5 incorporó la dimensión geográfica departamental al procesamiento Big Data para la identificación del riesgo vial y la priorización de controles operativos en la Red Vial Nacional del Perú. La referencia separa los archivos originales, los GeoJSON intermedios y los agregados analíticos. La red vial nacional del MTC de diciembre de 2018 conserva el identificador F05. Sus geometrías se convirtieron de Shapefile a GeoJSON y se releyeron para calcular las medidas. Los límites censales atribuidos al INEI 2017 provienen de una distribución secundaria y se utilizaron para estimar áreas y contrastar la correspondencia territorial. Se calcularon longitudes y superficies geodésicas sobre el elipsoide WGS84.

El cruce PySpark usa una unión izquierda muchos-a-uno por departamento. La dimensión se prepara como referencia Silver y los indicadores enriquecidos mantienen la granularidad de departamento y mes en Gold. La arquitectura prevista publica la versión de la dimensión en S3 como Parquet, la registra en Glue Data Catalog, valida cobertura y totales en Athena y expone atributos agregados a Power BI. La integración se verificó en Spark local y de manera distribuida en el laboratorio HDFS/YARN. La publicación de esta dimensión en AWS queda pendiente.

## 3.4 y 3.5 Calidad, almacenamiento y resultados

Se validaron 4.546 elementos viales, 156 códigos de ruta y 248 combinaciones ruta-departamento. Tras excluir 39 elementos clasificados como proyectados, se estimaron 27.052,91 km. La dimensión presenta 25 claves únicas. Se identificaron 98 elementos con menos del 99 % de su longitud dentro del departamento declarado. Se conservó esa asignación y se registraron las observaciones. En Spark local se conservaron 218 filas, 25 departamentos, 4.138 registros de accidentes, 696 fallecidos y 5.367 heridos reportados. Se verificó igualdad de filas originales y valores faltantes antes y después del cruce y al releer los Parquet. La corrida distribuida reconstruyó el mismo histórico a partir de siete archivos con SHA-256 verificado y superó el control de calidad sin bloqueos. Conservó los conteos y el contenido de los 218 indicadores durante el cruce. [Evidencia de YARN](evidencias/geoespacial/integracion_yarn.json).

El inventario descriptivo de peajes registró 233 observaciones de 78 códigos en tres cortes de diciembre de 2024, junio de 2025 y diciembre de 2025, con 77, 78 y 78 registros. Rumichaca se mantiene con el código declarado de Ayacucho y el resultado de contraste espacial de Huancavelica. Se excluyó este inventario del entrenamiento con accidentes 2020–2021.

## 4.2 Aporte al dataset y evaluación del modelo

El dataset enriquecido incorpora área, longitud vial, número de rutas, número de elementos viales, longitud asfaltada, proporción asfaltada y densidad vial. El procedimiento conserva las fechas, el objetivo, la partición cronológica y los predictores existentes. Se generó y releyó en YARN el Parquet enriquecido con 446 observaciones. Se conservaron las 371 filas de entrenamiento y las 75 de prueba, con 6.064 y 1.538 accidentes en la variable objetivo, respectivamente. La evaluación previa de Eddy comparó la regresión con y sin geografía sobre la misma partición temporal. El MAE de la regresión pasó de 5,2379 a 5,0847. La persistencia obtuvo RMSE de 6,9186 frente a 7,0392 con geografía. La variante es experimental y el modelo operativo conserva su contrato publicado. Para un nuevo ajuste, la validación cronológica se realiza dentro de entrenamiento.

## 5.2 Catálogo, metadatos y linaje

El linaje enlaza archivos originales, huellas SHA-256, transformaciones geométricas, dimensión agregada, cruce histórico y variables candidatas. Se registraron por separado la entidad institucional, el distribuidor, la referencia temporal y la fecha de adquisición cuando existe evidencia. Falta acreditar la identidad exacta entre el ZIP censal de terceros y una versión institucional. La disponibilidad pública de los archivos no acredita sus términos de redistribución. Se publican agregados y metadatos. Los originales, las geometrías completas y los detalles quedan en almacenamiento local controlado.

## 5.3 Sesgos y cobertura territorial

La auditoría territorial de las predicciones publicadas encontró menor MAE en 15 departamentos y mayor MAE en 10. El error medio con signo pasó de −1,8421 a −2,0341 registros, lo que muestra una mayor subestimación media en esta muestra. Cada departamento aporta tres meses y los hallazgos se interpretan como diagnóstico descriptivo. [Auditoría territorial](evidencias/gobierno/auditoria_sesgos_geografia.json).

## 5.4 Restricciones de uso y limitaciones

Las longitudes representan elementos cartográficos de diciembre de 2018 agrupados por departamento declarado. Pueden contener solapamientos parciales y no constituyen certificación de operación, longitud oficial vigente ni límites jurídicos. El cruce departamental no permite asignar causalidad, estimar riesgo por vehículo ni identificar el riesgo de un tramo individual. La publicación de este componente en AWS requiere la intervención del responsable del entorno.

## Declaración académica de uso de IA

Se utilizó asistencia de IA para revisar e implementar el código, documentar la integración y organizar las comprobaciones de reproducibilidad. La selección de fuentes, la interpretación de resultados y la validación del informe son responsabilidad de los integrantes del grupo.
