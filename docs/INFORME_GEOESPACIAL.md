# Texto para incorporar al informe final

## Capítulo 3. Arquitectura e integración de datos semiestructurados

El Grupo 5 incorporó la dimensión geográfica departamental al procesamiento Big Data para la identificación del riesgo vial y la priorización de controles operativos en la Red Vial Nacional del Perú. La referencia separa los archivos originales, los GeoJSON intermedios y los agregados analíticos. La red vial nacional del MTC de diciembre de 2018 conserva el identificador F05. Sus geometrías se convirtieron de Shapefile a GeoJSON y se releyeron para calcular las medidas. Los límites censales atribuidos al INEI 2017 provienen de una distribución secundaria y se utilizaron para estimar áreas y contrastar la correspondencia territorial. Se calcularon longitudes y superficies geodésicas sobre el elipsoide WGS84.

El cruce PySpark usa una unión izquierda muchos-a-uno por departamento. La dimensión se prepara como referencia Silver y los indicadores enriquecidos mantienen la granularidad de departamento y mes en Gold. La arquitectura prevista publica la versión de la dimensión en S3 como Parquet, la registra en Glue Data Catalog, valida cobertura y totales en Athena y expone atributos agregados a Power BI. La ejecución verificada en Spark local y los pasos de publicación AWS cuentan con evidencias separadas.

## Capítulo 3. Calidad y resultados

Se validaron 4.546 elementos viales, 156 códigos de ruta y 248 combinaciones ruta-departamento. Tras excluir 39 elementos clasificados como proyectados, se estimaron 27.052,91 km. La dimensión presenta 25 claves únicas. Se identificaron 98 elementos con menos del 99 % de su longitud dentro del departamento declarado. Se conservó esa asignación y se registraron las observaciones. En Spark local se conservaron 218 filas, 25 departamentos, 4.138 registros de accidentes, 696 fallecidos y 5.367 heridos reportados. Se verificó igualdad de filas originales y valores faltantes antes y después del cruce y al releer los Parquet.

El inventario descriptivo de peajes registró 233 observaciones de 78 códigos en tres cortes de diciembre de 2024, junio de 2025 y diciembre de 2025, con 77, 78 y 78 registros. Rumichaca se mantiene con el código declarado de Ayacucho y el resultado de contraste espacial de Huancavelica. Se excluyó este inventario del entrenamiento con accidentes 2020–2021.

## Capítulo 4. Aporte al modelo

El dataset enriquecido incorpora área, longitud vial, número de rutas, número de elementos viales, longitud asfaltada, proporción asfaltada y densidad vial. El procedimiento conserva las fechas, el objetivo, la partición cronológica y los predictores existentes. La evaluación previa del equipo sobre 446 filas comparó el mismo modelo base con y sin geografía, con 371 observaciones de entrenamiento y 75 de prueba. El MAE de la regresión pasó de 5,2379 a 5,0847. La persistencia obtuvo RMSE de 6,9186 frente a 7,0392 con geografía. La variante es experimental y el modelo operativo conserva su contrato publicado. Para un nuevo ajuste, la validación cronológica se realiza dentro de entrenamiento.

La auditoría territorial de las predicciones publicadas encontró menor MAE en 15 departamentos y mayor MAE en 10. El error medio con signo pasó de −1,8421 a −2,0341 registros, lo que muestra una mayor subestimación media en esta muestra. Cada departamento aporta tres meses y los hallazgos se interpretan como diagnóstico descriptivo. [Auditoría territorial](evidencias/gobierno/auditoria_sesgos_geografia.json).

## Capítulo 5. Gobierno, linaje y limitaciones

El linaje enlaza archivos originales, huellas SHA-256, transformaciones geométricas, dimensión agregada, cruce histórico y variables candidatas. Se registraron por separado la entidad institucional, el distribuidor, la referencia temporal y la fecha de adquisición cuando existe evidencia. Falta acreditar la identidad exacta entre el ZIP censal de terceros y una versión institucional. La disponibilidad pública de los archivos no acredita sus términos de redistribución. Se publican agregados y metadatos. Los originales, las geometrías completas y los detalles quedan en almacenamiento local controlado.

Las longitudes representan elementos cartográficos de diciembre de 2018 agrupados por departamento declarado. Pueden contener solapamientos parciales y no constituyen certificación de operación, longitud oficial vigente ni límites jurídicos. El cruce departamental no permite asignar causalidad, estimar riesgo por vehículo ni identificar el riesgo de un tramo individual. La publicación de este componente en AWS requiere la intervención del responsable del entorno.

## Declaración académica de uso de IA

Se utilizó asistencia de IA para revisar e implementar el código, documentar la integración y organizar las comprobaciones de reproducibilidad. La selección de fuentes, la interpretación de resultados y la validación del informe son responsabilidad de los integrantes del grupo.
