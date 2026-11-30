# Calendario histórico del Perú · Grupo 5 UPAO
**Fase 2 · Hito 2 SUTRAN · 29 de noviembre de 2026**

## Archivos para el equipo

| Quién y para qué | Archivo en 03_Datos_Procesados | Clave |
|---|---|---|
| Renzo, enriquecer indicadores históricos | calendario_mes.parquet | mes como texto AAAA-MM, único; mes_fecha es su equivalente fecha |
| Eddy, evaluar predicción a un mes | calendario_mes_al_origen.parquet | mes_objetivo como fecha del primer día del mes; una fila por mes |
| Grezia, revisar una fecha o explicar excepciones | dim_calendario.csv | fecha única, 01/01/2020–31/12/2021 |
| Comprobar la norma, ámbito y población | eventos_fecha.csv y 02_Datos_Originales/normas.csv | evento_id × fecha; después id_norma |
| Revisión rápida sin instalar herramientas | versión CSV de cada tabla | mismos nombres y valores que Parquet; campo vacío representa nulo |

La dimensión tiene 731 fechas continuas, 22 feriados nacionales efectivos y siete días compensables nacionales para el sector público. Las dos cancelaciones de feriados de 2020 y las dos de días compensables permanecen visibles en eventos_fecha con vigente_en_fecha falso. La tabla de eventos admite varias medidas para una fecha. Filtrar por vigencia y territorio antes de resumir. El segmento regional contempla las fechas legales de La Libertad y Ayacucho. La asistencia laboral efectiva depende de régimen, actividad y excepciones.

## Qué cambia según el momento de la decisión

Al cierre de junio de 2020 estaban previstos dos feriados nacionales en julio. El D.U. 081 dejó sin efecto el 29 de julio durante el propio mes. El agregado histórico devuelve uno y el disponible al origen devuelve dos. En octubre de 2020 la diferencia es cero frente a uno. En octubre de 2021 se anunció el día compensable del 11 cuando el mes ya había empezado. La reconstrucción considera conocida una publicación fechada a más tardar el último día del mes anterior, en horario peruano, suponiendo acceso a las normas publicadas hasta el cierre de ese día. Si el origen operativo es anterior, reconstruir con ese corte.

Para el modelo del proyecto se deben respetar las 371 unidades de entrenamiento y las 75 de prueba ya definidas. Las fechas de octubre a diciembre de 2021 se entregan para consulta y ampliación. Su presencia en el calendario no amplía la cobertura del objetivo observado. El calendario nacional aporta variación entre meses; por sí solo no distingue departamentos dentro de un mes.

## Cobertura de movilidad y descansos

El indicador de movilidad documenta 115 fechas distintas con al menos una disposición nacional identificada. Incluye el aislamiento de marzo a junio de 2020 con sus prórrogas, fechas de fin de año y medidas de Semana Santa. Dentro de los intervalos coexistieron actividades y desplazamientos exceptuados. Las 616 fechas restantes se mantienen como nulas. El agregado mensual contiene tanto las fechas acreditadas como las pendientes de clasificación. Un cero en el primer conteo significa cero fechas acreditadas por este catálogo. Quedan pendientes la serie completa por provincia, nivel de alerta, horarios y modificaciones posteriores. El archivo para pronóstico omite movilidad mientras su cobertura sea parcial.

El 29 de diciembre registra la conmemoración establecida para La Libertad y el 9 de diciembre la fecha regional de Ayacucho en la versión histórica. La Ley 31381 se publicó el 31/12/2021. La fecha regional no incrementa el conteo nacional del 9 de diciembre de ese año. El informe MTPE 005-2021 desarrolla el traslado del descanso y los usos locales. La fecha regional del catálogo sirve como contexto territorial y no garantiza que toda actividad cesara ese día. El catálogo de compensables cubre los días nacionales de alcance general en el sector público; se excluyen permisos condicionados a desempeñar funciones concretas, turnos personales y regímenes gremiales.

## Reproducir en Linux o Manjaro

Desde la raíz extraída, con Python 3.11 o 3.12 y acceso al índice de paquetes para la instalación inicial:

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r 04_Scripts/requirements.txt
python 04_Scripts/calendario.py
python 04_Scripts/validar.py
```

Para repetir las pruebas con una copia local de la rama analizada, sustituir la ruta de ejemplo:

```bash
repo=/ruta/al/PROYECTO-BIG-DATA-SUTRAN
python 04_Scripts/validar.py --indicadores "$repo/docs/evidencias/pipeline/indicadores_departamento_mes.csv" --predicciones "$repo/docs/evidencias/modelo/predicciones_prueba.csv"
```

La ejecución contrastó los contenidos de esas dos exportaciones del commit f94684c999e7830c0ccf258da32fec2ccfa03db7. Los hashes del reporte corresponden a las copias locales leídas y pueden variar si cambian los saltos de línea. El registro de validación preserva todas las filas de cada archivo. Las dos pruebas adicionales son opcionales cuando no se tiene esa copia. Para consultar los tipos y reproducir exactamente la lectura en Spark basta con spark.read.parquet sobre el archivo correspondiente.

El generador despliega las reglas fechadas, conserva cancelaciones, agrupa por mes y escribe CSV UTF-8 y Parquet/Snappy. Python y PyArrow permiten ejecutar estas operaciones sobre 731 fechas en una laptop; ejecutar un clúster para este volumen añadiría una dependencia innecesaria. El código de validación revisa continuidad, bisiesto, semana ISO, tipos, claves, feriados esperados, cancelaciones y cardinalidad de uniones. El registro en 06_Evidencias corresponde a datos reales. El repositorio remoto y AWS no recibieron cambios.

## Procedencia y límites

En 02_Datos_Originales, normas.csv enlaza el documento utilizado, identifica publicación, consulta, institución y alcance; reglas.csv es la transcripción estructurada elaborada para este paquete. inicio y fin son inclusivos. Las únicas reglas de enero de 2022 sirven para cerrar el período prolongado del 31/12/2021. Los originales están enlazados en normas.csv. Para la Ley 4185 y la Ley 24682 se identificó la promulgación histórica y queda sin verificar el día exacto de publicación. IF005 es orientación del MTPE y queda fuera del cálculo predictivo.

El registro adquisicion.csv documenta las descargas directas, incluso cuando la consulta de lectura se completó por otra vía. Algunos servidores devolvieron 403 o 404. Los HTML y documentos de contexto de terceros quedan referenciados. Para los textos oficiales conservados se respeta la integridad y la atribución según el art. 9.b del D. Leg. 822. [Texto oficial consultado](https://cdn.www.gob.pe/uploads/document/file/1669698/DL%20822.pdf.pdf?v=1613082608)

**Estado al cierre.** Implementados y probados el calendario diario, los dos agregados mensuales y el registro de eventos. Verificadas las uniones locales de 218 indicadores y 75 predicciones. Documentación parcial de restricciones de movilidad y fechas regionales. La medición de mejoras del modelo y la incorporación al pipeline corresponden a Eddy y Renzo en sus componentes.
