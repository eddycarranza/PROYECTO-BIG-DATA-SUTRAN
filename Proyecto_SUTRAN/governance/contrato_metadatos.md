# Contrato de metadatos para incrementalidad y linaje — v0.1

**Estado: PROPUESTO.** Diseño para revisión del equipo; no implementa Glue, no habilita bookmarks y no certifica incrementalidad. Basado en los scripts y reportes del ZIP de evidencias AWS y los manifiestos del Hito 1. La ubicación física, motor de tablas y mecanismo de exclusión mutua quedan por acordar. Los identificadores y campos existentes se reutilizan siempre que tengan la misma semántica.

## 1. Grano y registros de control

| Registro lógico | Grano / clave | Propósito |
|---|---|---|
| catalogo_fuentes | fuente_id | Procedencia, formato, uso, licencia, vigencia |
| control_ingesta | fuente_id + SHA-256 del contenido | Estado persistente de un lote lógico de contenido |
| control_ejecuciones | run_id | Una corrida o intento de procesamiento |
| linaje_transformaciones | run_id + etapa + id_salida | Entradas, transformación, versiones, salidas |
| publicacion_gold | version_gold | Conjunto coherente de salidas publicadas y consultables |

El catálogo ya existe como evidencia local JSON/CSV. Los otros registros son componentes propuestos. No basta almacenar JSON aislados por corrida: el control de ingesta debe consultarse entre corridas y actualizarse con protección frente a concurrencia. Se conserva el historial de intentos, incluso los ignorados o fallidos.

## 2. Campos mínimos

### control_ingesta

| Campo | Tipo | Regla |
|---|---|---|
| lote_id | texto | Identificador estable derivado de fuente_id y sha256_fuente (sin ruta ni fecha) |
| fuente_id | texto | Referencia al catálogo |
| sha256_fuente | texto | 64 caracteres hexadecimales, calculado sobre bytes originales |
| archivo_origen | texto | URI y, si existe, versión del objeto; guardar alias en registro de intentos |
| raw_uri | texto | Original inmutable; no sobrescribir versiones anteriores |
| bytes | entero >= 0 | Tamaño comprobado del contenido |
| fecha_ingesta_utc | fecha-hora | Momento real de recepción, separado de fecha del evento |
| estado | enum | recibido, procesando, publicado, rechazado, fallido |
| run_id_publicado | texto o null | Corrida que incorporó efectivamente el contenido |
| filas_recibidas | entero >= 0 o null | Conteo bajo regla de lectura de la fuente |
| filas_aceptadas | entero >= 0 o null | Filas válidas incorporadas |
| filas_cuarentena | entero >= 0 o null | Filas rechazadas únicas |
| filas_duplicadas_excluidas | entero >= 0 o null | Solo exclusiones reales, no alertas por repeticiones |

Para archivos tabulares procesados y contabilizados, recibidas = aceptadas + cuarentena + duplicadas excluidas, con categorías mutuamente excluyentes. Si el pipeline incluye correcciones o supresiones, documentar esos movimientos por separado. Para PDF/geometrías, registrar la unidad de conteo (páginas, eventos extraídos, features, etc.); no sumar unidades distintas como si fueran filas equivalentes. Un archivo inválido sin conteo fiable conserva null y motivo. La ruta de S3 y el hash de fila no son identificadores de accidente.

### control_ejecuciones

| Campo | Tipo / semántica |
|---|---|
| run_id | Identificador único de intento (existente) |
| application_id | Identificador Spark si disponible (existente) |
| glue_job_run_id | Identificador de Glue, obtenido del contexto o registro de Lambda |
| lotes | Lista de lotes con disposición por intento: incorporado, duplicado de archivo, rechazado, fallido |
| codigo_version | Commit Git o hash de los scripts ejecutados |
| esquema_version | Versión de esquema y reglas de normalización |
| inicio_utc, fin_utc | Instantes reales de inicio/fin |
| estado | iniciada, validada, publicada, fallida, sin_cambios |
| entradas_leidas | URI/versiones y bytes leídos medidos, o null con explicación |
| unidades_afectadas | Claves unidad geográfica + período; distinguir observaciones y objetivos de predicción |
| calidad | URI/hash del reporte, run_id asociado, bloqueos, advertencias |
| modelo_version | URI inmutable o identificador y hash/manifiesto del modelo; null si no se ejecuta inferencia |
| version_gold | Identificador de publicación o null |

### linaje_transformaciones

| Campo | Tipo / semántica |
|---|---|
| run_id | Referencia a control_ejecuciones |
| etapa, id_salida | Clave compuesta con run_id |
| entradas | Lista de referencias a lotes, tablas y versiones |
| regla_transformacion | Identificador de función o consulta y versión del código |
| salida_uri, salida_version | Tabla o partición materializada; versión inmutable |
| granularidad, claves | Grano de la salida y claves analíticas |
| conteos, calidad | Conteos de entrada/salida según etapa, filtros, rechazos y validaciones |
| dependencias | Unidades y períodos afectados, incluidas dependencias de inferencia |

En Silver de accidentes, conservar `fuente_id`, `sha256_fuente`, `fecha_obtencion`, `fila_hash` y `lote_s3` cuando existan. Proponer un localizador estable del registro original: número de registro lógico obtenido al leer el archivo con reglas deterministas (no usar monotonically_increasing_id de Spark como número de fila original). Para PDF registrar página y método de extracción; para geoespacial, identificador de feature, CRS y versión de geometría. El indicador puede rastrearse a los registros de Silver mediante la misma clave y filtros, y a Raw mediante el localizador y versión del archivo. Para inferencia registrar también fecha de corte, versión de features y modelo; para ranking, versión de reglas/pesos y universo comparado.

### publicacion_gold

| Campo | Tipo / semántica |
|---|---|
| version_gold | Identificador único de versión publicada |
| version_anterior | Versión previa, null en carga inicial |
| run_id | Corrida responsable de la publicación |
| tablas | Lista de URI/versiones de cada salida y sus particiones |
| calidad_run_id | Corrida de procesamiento a la que corresponde el reporte de calidad |
| publicada_utc | Fecha-hora de publicación efectiva |

Power BI y Athena deben consumir exclusivamente una versión validada y coherente. Si hay varias tablas, un commit por tabla no garantiza atomicidad del conjunto: definir un manifiesto de publicación o mecanismo equivalente y una estrategia de recuperación antes de cambiar el puntero de consumo. Verificar la actualización de Power BI por separado.

## 3. Protocolo incremental propuesto

1. Registrar el intento de recepción con clave S3, fuente y hash de contenido; conservar Raw inmutable.
2. Consultar el registro persistente por fuente + hash. Si ya está publicado, no volver a aplicar sus filas; registrar intento duplicado. Si está fallido, reintentar de forma controlada. Reservar el lote mediante operación condicional o bloqueo compatible con el almacenamiento elegido. No depender solo de la lista de archivos de una corrida.
3. Validar y transformar únicamente archivos nuevos o corregidos. Conservar los aceptados de lotes anteriores en Silver. La detección de archivo idéntico no equivale a deduplicación de accidentes: mantener la política histórica de señalar filas ambiguas sin eliminarlas automáticamente. Para una fuente que publica una fotografía completa o corrige registros, definir reemplazo versionado y claves antes de aplicar cambios; un nuevo hash no implica que todas sus filas sean eventos nuevos.
4. Identificar unidades y períodos afectados, leer únicamente las particiones históricas necesarias y recalcular agregados. Si cambia el mes t, recalcular predicciones cuyo conjunto de variables dependa de t (t+1 en el modelo base), así como el ranking del universo de comparación. El grano definitivo debe acordarse tras validar cobertura; actualmente es departamento-mes.
5. Ejecutar inferencia con versión fija del modelo; reentrenar como actividad separada. Ejecutar calidad sobre la misma corrida y verificar claves, conteos y conservación de particiones no afectadas.
6. Publicar salidas verificadas de forma recuperable y cambiar la versión de consumo solo al finalizar. Marcar los lotes como publicados al confirmar la publicación; ante fallo conservar la versión anterior, conciliar el manifiesto y permitir reintento idempotente. Diseñar explícitamente recuperación si se interrumpe el proceso entre publicación y actualización del registro de lotes.
7. Refrescar/consultar el dashboard y registrar la versión publicada, hora y resultado. No confundir fin de Glue con actualización de Power BI.

Con Parquet convencional, preparar una nueva versión o particiones controladas sin exponer salidas parciales; con un formato de tabla transaccional, usar las operaciones compatibles y comprobar su comportamiento. La decisión tecnológica no está tomada por este contrato.

## 4. Pruebas de aceptación para el equipo

| Prueba | Evidencia mínima |
|---|---|
| Carga inicial | Historial publicado, conciliación y run_id |
| Lote A válido | Nuevos aceptados, particiones afectadas, indicadores antes/después |
| Lote B válido posterior | A y B presentes simultáneamente sin perder el histórico |
| Repetición de A | Mismo hash aun con nombre distinto, cero incorporación adicional, versión sin cambios o métricas equivalentes |
| Dato tardío | Corrección del mes afectado y de sus dependencias de predicción/ranking |
| Archivo inválido | Cuarentena o rechazo con motivo; versión de consumo no contaminada |
| Fallo/reintento | No se publica estado parcial ni se duplican aceptados |
| Control de lectura | Archivos, particiones y bytes leídos; evidencia de que no se reconstruyó todo el histórico |
| Linaje | Indicador de Gold → agregación → registros Silver → Raw y manifiesto; modelo si aplica |
| Consumo | Consulta Athena y dashboard con versión y resultados nuevos |

Utilizar lotes reales válidos reservados del histórico en un entorno de demo aislado, con manifiesto de reserva y conteos esperados. No incorporar datos sintéticos al análisis ni al modelo. Guardar versiones del código, reportes de calidad de la misma corrida y evidencia de conservación de períodos no afectados.

## 5. Relación con la auditoría actual

El ZIP de Eddy documenta `run_id`, `application_id`, `accident_batches`, `outputs`, `serving_path`, `current_parquet` e `inferencia.modelo` en reportes. Lambda pasa `--demo-entrada` para identificar el archivo. Esos campos son puntos de partida; no se afirma que exista un registro persistente de lotes o una publicación coherente. El LEEME del ZIP declara pendientes la acumulación sucesiva y la incrementalidad. La auditoría histórica de 45 controles y la de AWS de 114 controles validan consistencia documental, no ejecución incremental.

**Pendiente para cerrar 5.2:** integrar este contrato al código final, verificar licencias, incorporar metadatos de nuevas fuentes, ejecutar pruebas A/B/A y obtener evidencia a nivel de registro para al menos un indicador.

## Versiones geoespaciales

Registrar `run_id`, motor y modo de ejecución, SHA-256 y bytes de los originales y derivados, período de referencia, versión de la dimensión, contratos de columnas, cobertura y discrepancias. Para HDFS registrar los identificadores de pipeline, layout y dataset. Para Glue registrar URI de referencia inmutable, identificador de ejecución, esquema y salida Gold. Clasificar el inventario posterior de peajes como exclusivamente descriptivo. Vincular los informes de validación sin sustituir sus evidencias históricas.
