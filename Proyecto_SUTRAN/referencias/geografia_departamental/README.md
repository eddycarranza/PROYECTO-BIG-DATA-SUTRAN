# Dimensión geográfica por departamento

Melissa Yengle preparó la dimensión con la Red Vial Nacional del MTC de diciembre de 2018 y los límites departamentales INEI 2017 indicados en su entrega. Tiene una fila por cada uno de los 25 departamentos y usa un código de dos dígitos. Los campos numéricos describen superficie, longitud vial, rutas, elementos viales, asfaltado y densidad. Para La Libertad, la dimensión registra 11 rutas y 241 elementos viales. El mapa muestra 247 segmentos. Para comparar ambos conteos hace falta confirmar la regla de recorte y agregación de la dimensión.

## Evaluación con el mismo conjunto histórico

Se hizo un `LEFT JOIN` por departamento sobre las 446 filas del conjunto original. Se conservaron las 371 filas de entrenamiento de febrero de 2020 a junio de 2021 y las 75 filas de evaluación de julio a septiembre de 2021. Los 446 registros encontraron correspondencia y el cruce conservó una fila por departamento y mes objetivo.

Se ajustó la misma regresión lineal regularizada de Spark MLlib con los mismos hiperparámetros, una vez con las entradas originales y otra con las siete variables geográficas. La imputación y la codificación se ajustaron en entrenamiento. Se reprodujeron las 75 predicciones base publicadas. La persistencia usa el número de accidentes registrados el mes anterior.

| Método | MAE | RMSE |
|---|---:|---:|
| Persistencia | 5,2533 | 6,9186 |
| Regresión base | 5,2379 | 7,1051 |
| Regresión con geografía | 5,0847 | 7,0392 |

Con la geografía, el MAE bajó 0,1532 registros y el RMSE bajó 0,0658 respecto de la regresión base. El MAE quedó por encima de la meta del proyecto de 4,73. La persistencia conserva el menor RMSE. La geografía queda como variante experimental y el portal sigue usando el modelo publicado. La comparación cubre tres meses retrospectivos. Una evaluación con meses posteriores permitiría comprobar si la mejora se mantiene.

- [Resultado de la comparación, incluidos los errores por mes](../../../docs/evidencias/geografia/resultado_geografia.json)
- [Predicciones individuales de los tres métodos](../../../docs/evidencias/geografia/predicciones_geografia.csv)

## Reproducir la prueba

Con los servicios HDFS y Jupyter del laboratorio activos, ejecutar desde `Entorno_SUTRAN_HA`. El dataset de entrada debe corresponder a las particiones del informe original. Si la preparación de la sección 4.2 generó otro identificador en la instalación local, tomar la ruta desde `Proyecto_SUTRAN/config/ultimo_dataset_modelo.json`.

```powershell
$dataset = (Get-Content '..\Proyecto_SUTRAN\config\ultimo_dataset_modelo.json' -Raw | ConvertFrom-Json).path
docker compose cp ../docs/evidencias/modelo/predicciones_prueba.csv jupyter:/tmp/sutran_predicciones_base.csv
docker compose exec -T jupyter spark-submit --master 'local[2]' /project/scripts/evaluar_geografia.py `
  --dataset $dataset `
  --geografia /project/referencias/geografia_departamental/dim_geografia_departamento.csv `
  --predicciones-base /tmp/sutran_predicciones_base.csv
```

El script guarda los resultados en `Proyecto_SUTRAN/documentation/geografia` y los contrasta con [las predicciones originales](../../../docs/evidencias/modelo/predicciones_prueba.csv). Si las filas o las predicciones base difieren, detiene la evaluación.
