# Demo de ingesta incremental SUTRAN

El portal recibe CSV de accidentes con las nueve columnas de F01 y deja el archivo en `demo/entradas/accidentes/`. S3 invoca `sutran-disparador-demo`, que encola una ejecución de Glue con la clave del lote. Glue usa el modelo guardado y publica los indicadores de la demo para `sutran.indicadores_demo` en Athena.

El proceso inicia con una línea base de Silver y Gold en S3. En las siguientes corridas recupera el estado persistido, reconoce archivos repetidos por SHA-256, conserva los lotes aceptados y recalcula la inferencia de las claves departamento-mes afectadas. Materializa un Parquet de consumo completo y conserva las salidas de cada corrida. El prefijo `resultados/demo/incremental/ejecuciones/` guarda los reportes de procesamiento y calidad con el mismo `run_id`. La configuración existente de Glue permite una sola corrida simultánea para que los lotes se apliquen de forma serial.

## Publicación del procesador

1. Configurar un perfil AWS autorizado para el proyecto en Ohio.
2. Desde esta carpeta ejecutar `python desplegar_incremental.py --profile sutran --region us-east-2`. El script sube la versión identificada por su hash, guarda un respaldo del código activo del disparador y verifica el paquete que queda activo.
3. Mantener la notificación S3 de la demo y el acceso del portal. El código de acceso se entrega por separado.

Para una nueva instalación del portal, empaquetar `portal.py`, `index.html`, `site.js` y `site.css` en la raíz de un ZIP y subirlo a S3. Desplegar `stack.json` con el bucket, la clave del ZIP y el código de acceso mediante los parámetros `Bucket`, `ObjectKey` y `AccessCode`.

## Verificación

- Abrir `Proyecto_SUTRAN/powerbi/SUTRAN_DirectQuery/SUTRAN_DirectQuery.pbip` en Power BI Desktop con el DSN de Athena `SUTRAN_Athena`. La página tiene actualización automática de 30 segundos mientras está abierta.
- Subir un CSV por el portal y esperar el estado de Glue. Consultar `sutran.indicadores_demo` en Athena y los JSON de procesamiento y calidad de la corrida.
- La prueba aislada A → B → A usó dos registros reales reservados de F01. Conservó 218 indicadores históricos, incorporó ambos lotes y descartó la copia repetida. [Reporte de verificación en S3](https://s3.console.aws.amazon.com/s3/object/sutran-g5-datos-2026-4821?region=us-east-2&prefix=resultados/demo/incremental/pruebas/20261129T195944Z_a5339cf5/verificacion.json)
- La ruta de carga incremental cubre los CSV de accidentes. El tablero final incorpora el calendario y la precipitación como referencias de Athena, la red vial como mapa y el PDF oficial como evidencia para las recomendaciones. [Referencias del tablero](../../referencias/README.md)
