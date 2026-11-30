# Publicar la referencia geográfica en AWS

La publicación geográfica en AWS está pendiente. El responsable AWS ejecuta este procedimiento con sus propios permisos una vez revisadas las condiciones de publicación de los derivados.

1. Ejecutar la [reproducción Spark](GEOGRAFIA_INTEGRACION.md) y usar una corrida cuyo JSON marque `passed`. Guardar el identificador y SHA-256 de la dimensión. La corrida distribuida verificada también dejó una copia local de la dimensión bajo `Proyecto_SUTRAN/documentation/geoespacial/entrega/20261130T031347Z_941f6625/`.
2. Elegir una versión inmutable, por ejemplo `v1-<primeros-12-caracteres-del-sha256>`. Copiar los archivos `part-*.parquet` de la subcarpeta `dim_geografia_departamento` a este prefijo aislado, reemplazando los marcadores.

   ```powershell
   aws s3 cp "<salida>/dim_geografia_departamento/" "s3://MI_BUCKET/referencias/geografia_departamental/VERSION/dim_geografia_departamento/" --recursive --exclude "*" --include "part-*.parquet"
   ```

3. Registrar la dimensión en Glue Data Catalog mediante el DDL de [Athena](../Proyecto_SUTRAN/aws/athena/athena_geografia.sql). Ejecutar la validación de 25 filas y dos claves únicas antes de cambiar la versión activa.
4. Si se quiere una vista Gold que siga la referencia incremental vigente, ejecutar la creación de vista y sus consultas de validación. El SQL usa la vista existente de calendario y SENAMHI como entrada. En un catálogo que solo tenga el histórico, sustituir esa vista de entrada por la tabla departamental mensual. Verificar `conservado=true`, cero faltantes y ninguna clave duplicada.
5. Si se requiere materializar Gold en Glue, añadir `Proyecto_SUTRAN/scripts/integrar_geografia.py` del commit revisado a `--extra-py-files` en S3. En la etapa posterior a la agregación e inferencia del job, convertir la tabla Silver de indicadores al DataFrame `indicadores` y ejecutar:

   ```python
   from integrar_geografia import INDICATOR_KEYS, enriquecer_geografia, validate_dimension

   # URI fija del manifiesto de despliegue de este job.
   dimension = spark.read.parquet(
       "s3://MI_BUCKET/referencias/geografia_departamental/VERSION/dim_geografia_departamento/"
   )
   validate_dimension(dimension)
   gold_geo = enriquecer_geografia(indicadores, dimension, INDICATOR_KEYS)
   # Prefijo por corrida generado por el job, independiente del original.
   gold_geo.write.mode("errorifexists").parquet(gold_geo_uri)
   ```

Silver conserva los accidentes y los insumos depurados, y la dimensión se registra como referencia Silver independiente. Gold conserva el grano departamento-mes y el pronóstico existente, y expone siete medidas, código departamental de dos dígitos y las dos referencias. Para Power BI, usar `indicadores_demo_enriquecidos_geografia` o la tabla Gold materializada. Las medidas estáticas se repiten por mes. Mostrar por departamento con `MAX` u otra agregación adecuada para evitar sumar el mismo activo entre meses.

El portal incremental reemplaza el puntero a una publicación de Gold. Para la opción vista, fijar la tabla de dimensión versionada y consultar la entrada que sigue ese puntero. Para la opción materializada, ejecutar el cruce sobre todo el Gold de cada corrida, incluso los departamentos históricos intactos. Promover la salida solo después de comprobar cobertura, cardinalidad y lectura en Athena. Versionar la dimensión y el Gold juntos cuando cambie la referencia y conservar los prefijos previos para reproducir corridas. El inventario posterior de peajes pertenece únicamente a la capa descriptiva.
