# Matriz de responsabilidades — Gobierno de datos (5.2)

**Estado:** propuesta para aprobación del equipo. No acredita asignaciones institucionales ni tareas ejecutadas.
**Alcance:** proyecto académico SUTRAN, Hito 2. Mantiene las secciones del informe ya distribuidas.

R = ejecuta; A = responde por el resultado y aprueba; C = consultado; I = informado. R/A = ambos roles. Se establece un único A por actividad.

| Actividad | Eddy | Melissa | Grezia | Renzo | Evidencia esperada |
|---|---|---|---|---|---|
| Adquisición y procedencia | C | A | R | C | Ficha de fuente, URL, fecha, período, licencia y hash |
| Catálogo de datos | C | R/A | C | I | Catálogo JSON/CSV y script |
| Pipeline incremental | C | C | I | R/A | Código versionado, control de lotes y prueba A/B/A |
| Calidad y conciliación | C | R/A | I | R | Reportes por run_id, conteos y cuarentena |
| Linaje y auditoría | C | R/A | C | C | Manifiestos y consulta reproducible de un indicador |
| Entrenamiento y evaluación | R/A | C | I | C | Dataset, métricas, versión del modelo y predicciones |
| Auditoría de sesgos | C | R/A | I | I | Cobertura y errores desagregados |
| Privacidad y marco normativo | R | R/A | C | I | Evidencia de protección y matriz normativa |
| Modelo dimensional y dashboard | R/A | C | C | C | Definiciones, consultas y pruebas de actualización |
| Valor generado y conclusiones | C | C | R/A | C | Matriz de valor y evaluación de objetivos |
| Recomendaciones y anexos | C | C | C | R/A | Recomendaciones alineadas a 6.1, evidencias y anexos |
| Despliegue y reproducibilidad | R | C | I | R/A | README, configuración saneada, pruebas y versiones |

## Responsabilidad por conjunto

| Fuente | Publicador documentado | Custodia técnica propuesta | Validación propuesta | Responsable analítico propuesto |
|---|---|---|---|---|
| F01 Accidentes 2020–2021 | SUTRAN | Renzo | Melissa | Eddy |
| F02 Velocidad 2019–2021 | SUTRAN | Renzo | Melissa | Eddy |
| F03 Flujo de peajes | MTC | Renzo | Melissa | Eddy |
| F04 Pesaje 2021 | SUTRAN | Renzo | Melissa | Eddy |
| F05 Red vial 2018 | MTC | Renzo | Melissa | Eddy |
| F06 Velocidad 2022 | SUTRAN | Renzo | Melissa | Eddy |
| F07 Pesaje 2022 | SUTRAN | Renzo | Melissa | Eddy |
| Meteorología, calendario, geometrías, emergencias y PDF | Por confirmar según cada recurso adquirido | Renzo | Melissa | Eddy (si procede) |

Grezia documenta procedencia y condiciones de reutilización de las nuevas fuentes; la custodia incluye registrar cambios y proteger originales. Las asignaciones anteriores son propuestas para el despliegue objetivo; no identifican retrospectivamente al autor de cada etapa. Eddy desarrolló la versión AWS auditada; cualquier transferencia de responsabilidad de despliegue requiere acuerdo.

La entidad publicadora no equivale necesariamente al titular jurídico de un banco de datos ni a un responsable del tratamiento. Las funciones institucionales de fiscalización y aprobación de decisiones operativas corresponden a SUTRAN y deben validarse con la entidad antes de una adopción real. El equipo no ejecuta fiscalización ni asigna recursos oficiales.

## Reglas de coordinación

- No publicar una nueva versión de Gold si hay fallos bloqueantes, falta conciliación o falta trazabilidad de su corrida.
- Todo cambio de esquema, clave, período o definición de KPI se registra y comunica a los cuatro integrantes.
- Cada resultado reportado incluye versión de código, evidencia y alcance. Las propuestas se diferencian de las implementaciones.
- La revisión técnica de Melissa valida evidencias disponibles; no implica certificación jurídica o de seguridad.
- Grezia y Renzo mantienen correspondencia entre la matriz 6.1, las recomendaciones 6.3 y las evidencias.

## Referencias internas

- `Proyecto_SUTRAN/config/sources_hdfs.json`
- `docs/PIPELINE.md`
- `docs/evidencias/gobierno/catalogo_fuentes.json`
- `docs/evidencias/gobierno/auditoria_linaje_aws_52.json`
- Guía del docente, sección 5.2.

## Responsables de la referencia geoespacial

| Acción | Ejecuta | Valida o aprueba |
|---|---|---|
| Registrar fuente, versión y huellas | Ingeniería de Datos | Calidad y Gobierno de Datos |
| Revisar términos y trazabilidad de F05, F08 y F09 | Calidad y Gobierno de Datos | Coordinación del equipo |
| Resolver incidencias de límite o peaje | Ingeniería de Datos | Entidad publicadora con apoyo del equipo |
| Publicar la dimensión y fijar versión de Glue | Responsable AWS | Calidad y Gobierno de Datos |
| Comparar modelos y revisar error territorial | Responsable de Modelado | Calidad y Gobierno de Datos |
