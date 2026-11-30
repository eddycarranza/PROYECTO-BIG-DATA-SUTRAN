# 5.4 — Matriz de aplicación normativa y brechas de seguridad

**Proyecto:** Big Data y Analítica para SUTRAN, Grupo 5.  
**Fecha de revisión:** 29 de noviembre de 2026.  
**Alcance:** prototipo académico; evidencias históricas HDFS y paquete AWS facilitado por el equipo. No constituye certificación jurídica, prueba de penetración ni auditoría de la cuenta AWS activa.

## Criterios de evaluación

- Evidenciado: existe respaldo documental o código que acredita el control indicado, dentro del alcance descrito.
- Parcial: existe un control, pero no cubre toda la obligación o no se comprobó su operación efectiva.
- Pendiente: falta una medida o evidencia para verificarla.
- Condicional: depende de si se tratan datos de personas identificadas o identificables y de quién determina el tratamiento.

## Matriz normativa

| ID | Norma / disposición | Aplicación al proyecto | Evidencia y estado | Acción pendiente / responsable propuesto |
|---|---|---|---|---|
| N01 | Ley 29733, arts. 4–6, 13–14; Reglamento art. 11 | Finalidad de seguridad vial y base lícita si existe tratamiento personal; el acceso público no exime de principios de protección. | Objetivos 1.5, catálogo y fichas de procedencia. Finalidad documentada; base jurídica de eventuales datos personales, condicional. | Revisar campos y contenido de cada nueva fuente; documentar base aplicable o excluir/anonimizar datos identificables. Gobierno de datos. |
| N02 | Ley 29733, art. 7 | Minimizar atributos en cada capa según finalidad. | Gold agregado por departamento-mes; esquema de carga de accidentes de nueve columnas. Parcial: detalle conserva fecha/hora/vía/km. | Evaluar combinación con información externa, restringir detalle y celdas pequeñas; validar filtros y exportaciones de BI. Analítica y Gobierno. |
| N03 | Ley 29733, art. 8 | Calidad, pertinencia y conservación limitada a lo necesario. | Auditorías 5.2, 287415 originales, 287330 aceptados, 85 rechazados; 75 reglas HDFS y 76 AWS de corridas distintas. Parcial: no existe política de retención acreditada. | Vincular calidad al run_id publicado; definir períodos de retención y eliminación según propósito y obligación aplicable. Ingeniería y Gobierno. |
| N04 | Ley 29733, arts. 9, 16–17; Reglamento arts. 46–48 | Seguridad y confidencialidad del tratamiento. | SHA-256 de originales y hashes de fila; validación CSV; rol del portal con operaciones acotadas en stack.json. Parcial: no acredita permisos efectivos de todos los servicios ni cifrado específico. | Revisar IAM, bloqueo de acceso público S3, cifrado de objetos y configuración Glue, TLS, copias y restauración; verificar acceso permitido/denegado sin exponer secretos. Administración AWS. |
| N05 | Reglamento arts. 46–47 | Accesos individuales, revisión de privilegios y trazabilidad de acciones cuando proceda. | portal.py comprueba un código compartido; stack.json establece AuthType NONE. Reportes enlazan lotes y corridas, no personas autenticadas. Parcial. | Identidad individual, permisos por rol, limitación de intentos, registro de acciones y documento de seguridad formalmente aprobado si aplica. Administración AWS. |
| N06 | Ley 29733, arts. 11 y 15; Reglamento arts. 18–21 y 28–30 | Alojamiento y tratamiento tercerizado fuera de Perú si los datos son personales. | Región us-east-2 (Ohio) documentada en LEEME.txt. Condicional: no se acreditaron clasificación de todos los contenidos, adecuación del país ni garantías contractuales. | Antes de continuar tratamiento personal, determinar responsables, destinatarios, garantías y comunicación/registro del flujo cuando corresponda; preferir anonimizar antes de transferir. Gobierno y Administración AWS. |
| N07 | Reglamento arts. 34–36 | Documentar y gestionar incidentes; notificar a ANPD en 48 horas desde conocimiento en supuestos del art. 34.1; otras comunicaciones según supuesto. | Logs de ejecución existentes; protocolo de incidentes personales no acreditado. Pendiente/condicional. | Establecer responsables, registro, contención, escalamiento y notificaciones aplicables (incluido CNSD cuando corresponda). Gobierno y Administración AWS. |
| N08 | Ley 29733, arts. 18–23, 34; Reglamento arts. 42–45 | Derechos de titulares e inscripción cuando exista banco de datos personales sujeto al registro. | Prototipo de análisis agregado; no se acredita banco personal registrado. Condicional. | Evaluar naturaleza del dato y rol jurídico; documentar canal de derechos e inscripción si corresponde. Responsable del tratamiento. |
| N09 | Ley 29733, art. 23 | Evitar decisiones significativas sobre personas basadas únicamente en tratamiento personal automatizado en los supuestos legales. | Predicción territorial, no decisión sancionadora individual; auditoría de sesgos 5.3. Referencia preventiva. | Mantener evaluación humana y no usar predicción como prueba de infracción; registrar justificación y revisión. Responsable operativo institucional propuesto. |
| N10 | TUO Ley 27806, art. 17.5 (DS 021-2019-JUS); DS 016-2017-PCM (Modelo de Datos Abiertos); ODC-By 1.0 | Reutilización responsable, atribución y límites por intimidad. | matriz_licencias.md: cinco fichas con ODC-By, F03 y F05 pendientes. Parcial. | Atribuir publicadores y licencias en salidas; verificar términos antes de redistribuir F03/F05 y fuentes nuevas. Gobierno y procedencia. |
| N11 | Ley 29380 | Contexto institucional de supervisión, fiscalización y sanción. | Objetivo de apoyo a priorización territorial. No implica autorización ni delegación de potestades al equipo. | Mantener recomendación no vinculante y aprobación institucional ante uso real. Responsable operativo propuesto. |
| N12 | RGPD, art. 3 | Referencia internacional; aplicar obligaciones directas solo si concurren criterios territoriales. | No se ha identificado establecimiento en UE, oferta dirigida ni seguimiento de conducta de personas en UE. Aplicabilidad directa no acreditada. | Reevaluar si cambia el alcance. Gobierno. |

## Evidencias técnicas revisadas

- `Proyecto_SUTRAN/scripts/generar_catalogo_fuentes.py`, `auditar_linaje_52.py`, `auditar_linaje_aws_52.py`, `auditar_sesgos_53.py` y sus salidas en `docs/evidencias/gobierno/` (ejecuciones comunicadas por la integrante).
- `Proyecto_SUTRAN/governance/matriz_responsabilidades.md`, `contrato_metadatos.md`, `matriz_licencias.md`, `revision_licencias.json`.
- Paquete de evidencias AWS: `01_scripts/glue/sutran_pipeline_glue.py` (verificación de tamaño y hash); `01_scripts/portal/portal.py` (columnas admitidas, máximo 2 MiB, comprobación de código para carga y estado); `01_scripts/portal/stack.json` (AuthType NONE y política de rol acotada para el portal); `02_configuracion/Job details - Glue.json` (resumen sin evidencia suficiente de configuración de seguridad); `LEEME.txt` (región). Revisión estática, no prueba sobre recursos activos.
- El informe anterior documenta que en los encabezados revisados de las siete fuentes no se identificaron nombres, DNI o placas. Esto no descarta datos personales indirectos o contenidos identificables; el hashing no equivale a anonimización.

## Evidencias a solicitar al administrador AWS (sin credenciales)

1. Configuración de cifrado S3 y seguridad de Glue, y comprobación del cifrado de objetos representativos.
2. Bloqueo de acceso público, política efectiva del bucket, permisos de roles de Glue, Lambda y consumidor Athena; prueba autorizada de acceso al agregado y denegación al detalle con perfil lector.
3. Configuración de registros, retención y permisos de Power BI, evitando exposición de identificadores de cuenta, códigos de acceso o valores secretos.
4. Evaluación de riesgo de reidentificación antes de publicar; evitar divulgar detalle o celdas de baja frecuencia cuando exista riesgo. No se establece un umbral arbitrario como garantía legal.

## Referencias oficiales y técnicas

- Congreso de la República del Perú. (2011). *Ley N.º 29733, Ley de Protección de Datos Personales*. https://www.gob.pe/institucion/anpd/normas-legales/2018427-29733-2011
- Ministerio de Justicia y Derechos Humanos. (2024). *Decreto Supremo N.º 016-2024-JUS, Reglamento de la Ley N.º 29733*. https://www.gob.pe/institucion/anpd/normas-legales/6554453-n-016-2024-jus
- Autoridad Nacional de Protección de Datos Personales. (s. f.). *Nuevo Reglamento de Protección de Datos Personales*. https://www.gob.pe/institucion/anpd/campa%C3%B1as/128319-nuevo-reglamento-de-proteccion-de-datos-personales
- Ministerio de Justicia y Derechos Humanos. (2019). *Decreto Supremo N.º 021-2019-JUS, Texto Único Ordenado de la Ley N.º 27806*. https://www.gob.pe/institucion/minjus/normas-legales/1434443-021-2019-jus
- Presidencia del Consejo de Ministros. (2017). *Decreto Supremo N.º 016-2017-PCM*. https://www.gob.pe/institucion/pcm/normas-legales/292314-016-2017-pcm
- Congreso de la República del Perú. (2009). *Ley N.º 29380, Ley de creación de la SUTRAN*. https://www.gob.pe/institucion/sutran/normas-legales/2947191
- Parlamento Europeo y Consejo de la Unión Europea. (2016). *Reglamento (UE) 2016/679*. https://eur-lex.europa.eu/eli/reg/2016/679/oj/spa
- Open Data Commons. (s. f.). *Open Data Commons Attribution License (ODC-By) v1.0*. https://opendatacommons.org/licenses/by/1-0/
- Amazon Web Services. (s. f.). *Protecting data with encryption*. https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingEncryption.html

**Conclusión:** los controles documentados son parciales y de alcance académico. No se acredita cumplimiento integral de la normativa ni se ha certificado la anonimización de los datos. La evaluación se actualizará para las fuentes nuevas y para el despliegue definitivo.

## Riesgos geoespaciales

Los límites censales se usan con fines analíticos. Su contraste con el trazado MTC no determina jurisdicción legal. Mantener las geometrías originales y los detalles en almacenamiento de acceso controlado. Gobierno de Datos revisa procedencia y derechos con cada cambio de fuente. La prueba de sesgo del modelo base sigue siendo histórica. Para una variante geográfica, calcular MAE, cobertura y residuo por departamento y mes con las mismas particiones, separar hallazgos de los datos disponibles y contrastar con persistencia.

La [auditoría territorial de la variante geográfica](../../docs/evidencias/gobierno/auditoria_sesgos_geografia.json) compara error absoluto y residuo con el mismo conjunto de prueba de Eddy. Se reproduce con `python Proyecto_SUTRAN/scripts/auditar_sesgos_geografia.py`.
