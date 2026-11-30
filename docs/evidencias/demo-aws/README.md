# Evidencias del portal y Power BI

Las dos cargas de octubre de 2021 incorporaron tres registros cada una. El total visible para La Libertad pasó de [182](01_Antes_La_Libertad_182.png) a [185](05_Despues_La_Libertad_185.png) y a [188](10_Despues_segundo_lote_La_Libertad_188.png).

Al repetir el segundo CSV, el [portal mostró el fin del procesamiento](Portal_recarga.png) y el [total regional siguió en 188](PowerBI_recarga.png). El [reporte de procesamiento](Recarga_resultado_pipeline.json) y el [reporte de calidad](Recarga_resultado_calidad.json) comparten el identificador `20261129T234313Z_e71c9391`. Glue detectó tres filas duplicadas, aceptó cero nuevas y releyó cero fuentes originales.

## Verificación de calidad de la recarga

Para auditar esta prueba, abrir los dos JSON de la recarga y comprobar que el identificador de ejecución coincide en ambos. Después, conciliar las filas de entrada con las aceptadas, duplicadas y enviadas a cuarentena.

| Control | Resultado verificado | Dónde comprobarlo |
|---|---:|---|
| Filas recibidas | 3 | Ambos reportes |
| Filas nuevas, duplicadas y en cuarentena | 0 nuevas, 3 duplicadas, 0 en cuarentena | Ambos reportes |
| Estado de calidad | Aprobado | Reporte de calidad |
| Fuentes originales releídas | 0 | Reporte de procesamiento |
| Filas de la tabla de demostración | 219 | Reporte de procesamiento |
| Total general de registros de accidentes | 4 144 antes y después | Reporte de procesamiento |
| Total de La Libertad | 188 antes y después | Capturas de Power BI |

Los 4 144 registros corresponden al acumulado general de la demo. Los 188 corresponden al filtro de La Libertad en Power BI. Para repetir la comprobación se puede cargar de nuevo el segundo CSV ya procesado y comparar el tablero con el mismo filtro.

La [verificación de Athena](Verificacion_SENAMHI.json) y la [captura de Power BI](PowerBI_La_Libertad_octubre_2021.jpg) muestran la lluvia de La Libertad para octubre de 2021. El [mapa del MTC](PowerBI_Red_Vial_La_Libertad.jpg) muestra las rutas nacionales de esa región.

Los [CSV de los ensayos](../../../Proyecto_SUTRAN/ejemplos/portal/) son muestras de un [recurso público de SUTRAN](https://www.datosabiertos.gob.pe/sites/default/files/dataSSE_17122021_c.csv) con encabezados adaptados al portal. Se documentan los cambios de formato y la selección en el [archivo de procedencia](procedencia.json). Ambos lotes ya se procesaron en la demo.
