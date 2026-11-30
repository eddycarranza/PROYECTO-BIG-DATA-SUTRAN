# SUTRAN en AWS

Proyecto del Grupo 5 de Big Data y Analítica de Datos de la Universidad Privada Antenor Orrego. Integramos datos públicos de accidentes, excesos de velocidad y flujo vehicular, junto con referencias de pesaje y red vial. El tablero permite comparar registros por departamento y mes y consultar un pronóstico para el mes siguiente.

El despliegue final está en AWS, en la región de Ohio (`us-east-2`). El laboratorio con Hadoop, YARN y Spark corresponde al Hito 1. Lo usamos para entrenar el modelo y medir la escalabilidad con volúmenes de 1×, 10× y 100×.

## Probar la carga desde Chrome

En la prueba del equipo, el CSV se cargó desde el portal, AWS lo procesó y el resultado se vio en **Power BI Desktop en la computadora del equipo**. Para repetir la demo, el docente puede cargar el archivo desde su Chrome y el equipo muestra el tablero conectado a Athena.

1. En la computadora del equipo, abrir [SUTRAN_MTC](Proyecto_SUTRAN/powerbi/SUTRAN_MTC/SUTRAN_MTC.pbip). Seleccionar el departamento del lote y anotar el valor de **Accidentes registrados**. Mantener los filtros para comparar el resultado.
2. Desde Chrome, abrir el [portal de carga SUTRAN](https://4hxevsoquqox3etpemp5xcf6ii0rfzkv.lambda-url.us-east-2.on.aws/), ingresar el código que entrega el equipo por separado y seleccionar el CSV. Para esta carga basta el código del portal.
3. Pulsar **Subir archivo** y esperar **Procesamiento completado**. Cuando Power BI vuelva a consultar Athena, comparar el conteo en la computadora del equipo con los mismos filtros.
4. Para comprobar duplicados, repetir el mismo CSV y verificar que el total se mantenga. Revisar las filas nuevas y duplicadas en los reportes de Glue.

El portal admite CSV de hasta **2 MiB**. La muestra usa punto y coma como separador:

```text
FECHA_CORTE;FECHA;HORA;DEPARTAMENTO;CODIGO_VIA;KILOMETRO;MODALIDAD;FALLECIDOS;HERIDOS
```

Para ver subir el conteo, usar un CSV del docente con ese esquema y registros válidos todavía ausentes del histórico. Los [dos CSV ya procesados](Proyecto_SUTRAN/ejemplos/portal/) sirven para probar la deduplicación. [entrada_modelo.csv](Proyecto_SUTRAN/ejemplos/entrada_modelo.csv) corresponde a la prueba local del modelo y usa sus propias columnas. [Procedencia de las fuentes originales](Datos_originales/README.md)

## Qué ocurre en AWS

**Portal → Amazon S3 → AWS Lambda → AWS Glue → Amazon Athena → Power BI**

El portal guarda el CSV en `demo/entradas/accidentes/`. La notificación de S3 activa Lambda, que inicia el trabajo `sutran-pipeline-completo` con la clave del lote. La primera ejecución parte de una línea base ya procesada. Las siguientes recuperan el estado guardado, validan el CSV y comparan las huellas del archivo y de sus filas con el histórico.

Glue agrega las filas nuevas a los indicadores del departamento y mes correspondientes y recalcula la predicción para las claves afectadas con el modelo guardado. Después publica el Parquet que lee Athena. Los reportes de procesamiento y calidad de la corrida tienen el mismo `run_id` y se guardan en S3, bajo `resultados/demo/incremental/ejecuciones/`.

### Qué comprobamos

| Prueba en La Libertad | Accidentes registrados en Power BI | Resultado de Glue |
|---|---:|---|
| Primer CSV de octubre de 2021 | 182 → 185 | 3 filas nuevas |
| Segundo CSV de octubre de 2021 | 185 → 188 | 3 filas nuevas |
| Recarga del segundo CSV | 188 → 188 | 3 filas duplicadas, 0 nuevas y 0 fuentes originales releídas |

La corrida de recarga `20261129T234313Z_e71c9391` mantuvo las **219 filas** de la tabla de demostración y el total general de **4 144 registros de accidentes**. Los reportes de procesamiento y calidad comparten ese identificador. [Capturas de la demo](docs/evidencias/demo-aws/) · [Reporte de procesamiento](docs/evidencias/demo-aws/Recarga_resultado_pipeline.json) · [Reporte de calidad](docs/evidencias/demo-aws/Recarga_resultado_calidad.json)

## Abrir Power BI en otra computadora

1. Instalar Power BI Desktop y el controlador ODBC de Amazon Athena de 64 bits en Windows.
2. Configurar el origen ODBC `SUTRAN_Athena` con la región `us-east-2`, el catálogo `AwsDataCatalog`, la base `sutran`, el grupo de trabajo `primary` y una ruta de resultados de consultas autorizada en S3. Probar el origen con credenciales propias con permisos de lectura y consulta.
3. Abrir [SUTRAN_MTC.pbip](Proyecto_SUTRAN/powerbi/SUTRAN_MTC/SUTRAN_MTC.pbip) con sus carpetas `.Report` y `.SemanticModel`. En Windows, usar una ruta corta para guardar el proyecto con el visual del mapa. Cuando se solicite autenticación, elegir **Use Data Source Configuration**. El informe consulta `sutran.indicadores_demo_calendario_senamhi` y tiene configurado un intervalo de actualización de 30 segundos con la página abierta.

Estos pasos permiten preparar Power BI Desktop en otro equipo con acceso a Athena. La visualización del tablero desde Chrome en la laptop del docente queda pendiente. [Requisitos del conector de Athena](https://learn.microsoft.com/es-es/power-query/connectors/amazon-athena)

### Informe de la sustentación

El archivo `SUTRAN_MTC.pbip` tiene las páginas **Seguridad vial SUTRAN**, **Accidentes y calendario** y **Red vial de La Libertad**. Los datos de referencia, la procedencia y los pasos para regenerar los archivos están en [Referencias del tablero](Proyecto_SUTRAN/referencias/README.md).

- **Calendario y lluvia.** Athena cruza las referencias con los indicadores por departamento y mes. En octubre de 2021, La Libertad muestra 6 accidentes registrados y **53,76 mm** de lluvia acumulada durante el mes, promediada sobre el departamento. La lluvia y el calendario aportan contexto al tablero. La predicción usa el modelo ya entrenado. [Datos mensuales de SENAMHI](https://doi.org/10.6084/m9.figshare.32411886.v2)
- **Red vial.** El mapa de La Libertad muestra 247 segmentos de 11 rutas nacionales del MTC. El visual permite destacar una ruta por código. La geometría proviene de la edición de diciembre de 2018 y se usa como referencia cartográfica. Para ubicar un accidente en un tramo se necesita validar su código de vía y su kilómetro. [Datos espaciales del MTC](https://portal.mtc.gob.pe/estadisticas/descarga.html)
- **Informe oficial.** Las recomendaciones para Huanchaco citan la tabla 1 del estudio de siniestros fatales de La Libertad de 2021 a 2023. El PDF se consulta como evidencia documental en el anexo. [Publicación del Observatorio Nacional de Seguridad Vial](https://www.onsv.gob.pe/post/informe-de-victimas-fatales-en-siniestros-de-transito-e-identificacion-de-puntos-de-alta-siniestralidad-en-la-region-la-libertad-2021-2023/)

La [dimensión geográfica de los 25 departamentos](Proyecto_SUTRAN/referencias/geografia_departamental/README.md) se evaluó por separado. Bajó el MAE y el RMSE frente a la regresión base, con un RMSE mayor que la persistencia. La demo usa el modelo guardado original.

## Reproducir el despliegue

La prueba se verificó en el entorno AWS del equipo. El repositorio documenta el portal, el procesador incremental, el modelo guardado y las vistas complementarias. Crear el entorno desde una cuenta vacía sigue pendiente de validación. Estos son los recursos que se deben preparar, en orden:

1. **S3 y permisos.** Crear el bucket de trabajo y los roles con acceso a los prefijos correspondientes. Generar o recuperar la línea base Silver y Gold y colocar en S3 el modelo guardado. Comprobar la procedencia de [las siete fuentes](Datos_originales/README.md).
2. **Glue.** Crear el trabajo y su rol de ejecución. El entorno verificado usa Glue 6.0, dos trabajadores G.1X, una ejecución simultánea, 20 minutos de tiempo máximo y cero reintentos. Adaptar al entorno los identificadores de bucket y cuenta del [procesador incremental](Proyecto_SUTRAN/aws/portal/sutran_pipeline_incremental.py). El script `desplegar_incremental.py` actualiza un entorno ya aprovisionado.
3. **Portal y Lambda.** Empaquetar y desplegar el portal con su plantilla. Configurar la notificación de objetos CSV de `demo/entradas/accidentes/` hacia la Lambda de la demo y verificar que esta pase la clave del lote a Glue. [Guía del portal](Proyecto_SUTRAN/aws/portal/README.md)
4. **Athena y Power BI.** Crear las tablas base, publicar las referencias de calendario y lluvia y ejecutar [athena_calendario.sql](Proyecto_SUTRAN/aws/athena/athena_calendario.sql) y [athena_senamhi.sql](Proyecto_SUTRAN/aws/athena/athena_senamhi.sql) en ese orden. Configurar el origen ODBC y probar la consulta con Power BI Desktop.
5. **Prueba de aceptación.** Cargar dos lotes distintos y repetir el segundo. Confirmar que ambos lotes queden incorporados, que la recarga mantenga el total y que los reportes compartan el identificador de corrida. [Contrato de metadatos](Proyecto_SUTRAN/governance/contrato_metadatos.md)

Para reproducir el procesamiento histórico en la ruta local, seguir el [laboratorio del Hito 1](#laboratorio-local-del-hito-1).

## Carpetas del proyecto

| Carpeta | Contenido |
|---|---|
| [Proyecto_SUTRAN/aws](Proyecto_SUTRAN/aws/) | Portal, Lambda y procesamiento incremental en Glue. |
| [Proyecto_SUTRAN/powerbi](Proyecto_SUTRAN/powerbi/) | Proyecto Power BI de la vista de indicadores en DirectQuery. |
| [Proyecto_SUTRAN/governance](Proyecto_SUTRAN/governance/) | Contrato de metadatos, responsabilidades, licencias y marco normativo. |
| [Proyecto_SUTRAN/scripts](Proyecto_SUTRAN/scripts/) | Ingesta, calidad, análisis y entrenamiento del modelo. |
| [Entorno_SUTRAN_HA](Entorno_SUTRAN_HA/) | Laboratorio local con Docker, Hadoop y Spark. |
| [Datos_originales](Datos_originales/) | Inventario y procedencia de los siete archivos fuente. |
| [docs/evidencias](docs/evidencias/) | Resultados del pipeline, calidad, escalabilidad, modelo y auditorías. |

## Laboratorio local del Hito 1

`Entorno_SUTRAN_HA` y `Proyecto_SUTRAN` deben mantenerse juntas. Desde la primera carpeta se ejecutan los scripts que usan el código y los datos de la segunda.

### Qué necesitas

Las instrucciones usan Windows 10/11, **Visual Studio Code** y **Docker Desktop con contenedores Linux**. La virtualización debe estar habilitada y Docker debe estar abierto durante las pruebas.

Para probar el modelo guardado basta un contenedor. Para el laboratorio completo usamos una PC con 16 GB de RAM y unos 8 GB disponibles para Docker/WSL. Como referencia, reservar al menos 15 GB de disco; la prueba de escalabilidad 100x requiere espacio adicional.

La primera construcción necesita Internet. Docker instala Java 11, Python 3.11, Hadoop 3.4.3, Spark 3.5.9 y las bibliotecas del proyecto. No hace falta instalarlos por separado en Windows. Python 3.11 en Windows se necesita para las pruebas de código y el coordinador de escalabilidad.

### Abrirlo en Visual Studio Code

1. Si el proyecto está en un ZIP, extraerlo primero.
2. Abrir Visual Studio Code y seleccionar **Archivo → Abrir carpeta…**.
3. Elegir la carpeta que contiene este README, `Entorno_SUTRAN_HA` y `Proyecto_SUTRAN`.
4. Seleccionar **Terminal → Nueva terminal** y usar el perfil **PowerShell**. Se puede elegir desde la flecha junto al botón **+** del panel de terminal.

En la terminal integrada, comprobar que estamos en la carpeta correcta:

```powershell
Get-ChildItem README.md, Entorno_SUTRAN_HA, Proyecto_SUTRAN
```

Los siguientes bloques se copian en esa terminal. Ejecutar uno a la vez y esperar a que termine antes de continuar. La etiqueta `powershell` solo indica el tipo de comandos.

### Preparar el entorno

Con Docker Desktop abierto, entrar en la carpeta del entorno:

```powershell
cd .\Entorno_SUTRAN_HA
docker info
```

La primera vez, crear la configuración local y construir la imagen. Este bloque conserva un `.env` existente:

```powershell
if (-not (Test-Path -LiteralPath .env)) {
    $tokenLocal = [guid]::NewGuid().ToString('N') + [guid]::NewGuid().ToString('N')
    $configLocal = "JUPYTER_TOKEN=$tokenLocal`r`nCOMPOSE_PROJECT_NAME=sutran-ha`r`n"
    [IO.File]::WriteAllText((Join-Path (Get-Location) '.env'), $configLocal,
        [Text.UTF8Encoding]::new($false))
}
docker compose config --quiet
docker compose build jupyter
```

Si la configuración es correcta, `config --quiet` termina sin mostrar contenido. La construcción puede tardar por las descargas. `.env` contiene la configuración privada del equipo y no se comparte.

**Mantener la terminal en `Entorno_SUTRAN_HA` para los pasos siguientes.** Si se abre otra terminal en la raíz del proyecto, volver a ejecutar `cd .\Entorno_SUTRAN_HA`.

Si Windows bloquea un script por la política de ejecución, ejecutar una vez en esa terminal y volver a intentar el comando:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Este ajuste dura hasta que se cierre la terminal.

### Probar el modelo guardado

Esta es la forma más rápida de comprobar que el modelo funciona. Genera cinco predicciones sin descargar las fuentes ni repetir el entrenamiento:

```powershell
.\probar_modelo.ps1
```

Al terminar debe aparecer un mensaje parecido a este:

```text
PREDICCIONES_OK: 5 filas en /project/documentation/predicciones_ejemplo_<version>.csv
```

Cada prueba guarda un archivo nuevo en `Proyecto_SUTRAN/documentation`. Para ver el último resultado en la misma terminal:

```powershell
$archivo = Get-ChildItem '..\Proyecto_SUTRAN\documentation' -Filter 'predicciones_ejemplo_*.csv' |
    Sort-Object LastWriteTime -Descending | Select-Object -First 1
Import-Csv -LiteralPath $archivo.FullName | Format-Table -AutoSize
```

También se puede abrir desde el Explorador de Visual Studio Code, dentro de `Proyecto_SUTRAN → documentation`.

El ejemplo usa información de junio de 2021 para predecir julio. Los resultados aproximados son Amazonas 8,56; Áncash 29,98; Apurímac 10,30; Arequipa 40,50 y Ayacucho 8,21. Son conteos estimados y pueden tener decimales: **8,56 no significa 8,56 % de riesgo**.

Las predicciones esperadas están en `Proyecto_SUTRAN/ejemplos/predicciones_esperadas.csv`. Coincidir con ellas comprueba que se cargó el modelo correcto. Su precisión se evalúa por separado, comparando con los valores reales.

Para preparar otro CSV, consultar la [guía de entradas del modelo](docs/MODELO.md).

### Ejecutar el procesamiento completo

Esta parte utiliza HDFS y YARN. Requiere las siete fuentes originales, que no están incluidas en el repositorio. Sus nombres y procedencia están en [Datos_originales/README.md](Datos_originales/README.md).

Colocar los archivos directamente en `Datos_originales`, respetando el inventario. La ingesta comprueba su tamaño y SHA-256. Para reproducir las métricas del informe se necesitan las mismas versiones; si los portales entregan archivos distintos, hay que revisar esa actualización. Si las versiones originales ya no están disponibles, solicitarlas al equipo.

En la terminal de Visual Studio Code, desde `Entorno_SUTRAN_HA`, iniciar y verificar el laboratorio:

```powershell
.\iniciar.ps1
.\verificar.ps1
```

La verificación consulta Hadoop y ejecuta una prueba de Spark. Debe aparecer `PRUEBA_OK`. Después, ejecutar estas etapas en orden:

```powershell
.\cargar_datos.ps1
.\ejecutar_pipeline.ps1
.\verificar_calidad.ps1
.\preparar_almacenamiento.ps1
```

Estos pasos cargan los originales, limpian e integran las fuentes, verifican la calidad y guardan las tablas en Parquet. El control de calidad debe terminar con estado `passed` antes de continuar.

Los informes quedan en `Proyecto_SUTRAN/documentation`. Los archivos `ultimo_*.json` de `config` indican qué resultados usará la siguiente etapa. Se generan en cada instalación; no deben sustituirse por referencias de otra computadora.

### Entrenar el modelo base

Después de completar el procesamiento:

```powershell
.\entrenar_modelo.ps1
```

La primera ejecución prepara los datos y entrena el modelo. En `Proyecto_SUTRAN/documentation/modelo_42/entrenamiento` se crea una carpeta con `resultado_modelo.json` y `predicciones_prueba.csv`. `config/ultimo_modelo.json` identifica el modelo guardado en HDFS.

Si se cambió el procesamiento de los datos, regenerar el conjunto antes de entrenar:

```powershell
docker compose exec -T jupyter spark-submit --master yarn /project/scripts/preparar_modelo_42.py
.\entrenar_modelo.ps1
```

Para usar el último modelo entrenado:

```powershell
.\predecir_modelo.ps1
```

Este comando predice las filas del conjunto de prueba y guarda `Proyecto_SUTRAN/documentation/predicciones.csv`. Si ya existe, elegir otro nombre con `-Salida`. Para un CSV propio:

```powershell
.\predecir_modelo.ps1 `
    -Entrada /project/ejemplos/entrada_modelo.csv `
    -Salida /project/documentation/predicciones_nuevas.csv
```

`/project` corresponde a `Proyecto_SUTRAN` dentro del contenedor.

#### Resultados de la evaluación del modelo

Entrenamos con 371 unidades departamento-mes, con meses objetivo de febrero de 2020 a junio de 2021. La prueba contiene 75 unidades de julio a septiembre de 2021. La imputación y la codificación del departamento se ajustaron solo con entrenamiento.

Como referencia usamos el conteo del mes anterior.

| Método | MAE | RMSE |
|---|---:|---:|
| Modelo base | 5,238 | 7,105 |
| Conteo del mes anterior | 5,253 | 6,919 |

Ambas métricas se expresan en número de registros y un valor menor indica menos error. La regresión redujo el MAE en 0,29 %, aumentó el RMSE en 2,70 % y quedó por encima de la meta de MAE de 4,73. Se conserva para demostrar la inferencia en AWS. Los resultados completos están en [las evidencias del modelo](docs/evidencias/modelo/).

La evaluación pronostica un mes cada vez usando el mes anterior observado. No predice los tres meses simultáneamente desde junio.

### Análisis y pruebas del informe

Después del procesamiento, la calidad y el almacenamiento:

```powershell
.\ejecutar_eda.ps1
.\comparar_velocidad.ps1
.\medir_optimizacion.ps1
.\auditar_seguridad_38.ps1
```

Para la prueba de escalabilidad:

```powershell
.\probar_escalabilidad.ps1
```

Esta prueba requiere Python 3.11 en Windows, disponible con el comando `python`. Usa réplicas 1x, 10x y 100x para medir tiempos y recursos. Las réplicas quedan fuera del análisis y del entrenamiento. La velocidad de 2022 se analiza por separado: aquí no contamos con etiquetas de accidentes de ese año para entrenar.

### Consultar y detener el laboratorio

| Servicio | Dirección |
|---|---|
| HDFS | `http://localhost:9870` y `http://localhost:9871` |
| YARN | `http://localhost:8088` y `http://localhost:8089` |
| JupyterLab | `http://localhost:8888` |

Desde `Entorno_SUTRAN_HA`:

```powershell
docker compose ps
docker compose logs --tail 80 jupyter nn1 rm1
docker compose stop
```

`stop` detiene los servicios y conserva los datos. Para reanudarlos, usar `docker compose start`. El comando `docker compose down -v` elimina los volúmenes del laboratorio.

Todos los servicios funcionan en una misma PC. La replicación de HDFS no protege frente a la pérdida de ese equipo. Si se cambia de carpeta, detener la copia anterior antes de iniciar otra con el mismo `COMPOSE_PROJECT_NAME`.

### Si aparece un error

| Situación | Qué revisar |
|---|---|
| `docker` no se reconoce | Instalar Docker Desktop y volver a abrir Visual Studio Code. |
| No hay conexión con Docker | Abrir Docker Desktop y esperar a que `docker info` responda. |
| Falta `.env` o `JUPYTER_TOKEN` | Ejecutar la configuración inicial. Si `.env` existe, comprobar que el token tenga un valor. |
| El script está bloqueado | Aplicar el ajuste temporal indicado en «Preparar el entorno» y volver a ejecutar el script. |
| La salida ya existe | Elegir otro nombre con `-Salida`. `probar_modelo.ps1` lo hace automáticamente. |
| El CSV aparece en una sola columna en Excel | Importar desde **Datos → Desde texto/CSV** y elegir coma como separador. |
| El SHA-256 no coincide | Revisar la versión del original; no cambiar el hash para saltarse la validación. |
| Un puerto está ocupado | Comprobar si hay otra copia del laboratorio en ejecución. |
| Falta una ruta de HDFS indicada en `ultimo_*.json` | Ejecutar las etapas previas en esta instalación. |

## Alcance de los resultados

El pronóstico estima un conteo mensual de registros por departamento. La cobertura de peajes y velocidad es parcial. Para priorizar controles en un tramo específico hacen falta datos de exposición, ubicación y vigencia de la red. El portal carga lotes de accidentes y el resto de las fuentes se gestiona por separado.

## Revisar el código

La [guía del código](docs/CODIGO.md) indica qué script corresponde a cada etapa. También están disponibles la [descripción del pipeline](docs/PIPELINE.md) y la [guía del modelo](docs/MODELO.md).

Para las comprobaciones de código, abrir una terminal en la raíz del proyecto, en Linux o WSL con Python 3.11 y Java 17. Si la terminal está en `Entorno_SUTRAN_HA`, volver con `cd ..`.

```bash
python -m pip install -r requirements-dev.txt -r requirements-test-geo.txt
python -m ruff check .
python -m ruff format --check .
python -m unittest discover -s tests -v
```

Las pruebas de geografía requieren Java 17 y Spark local. En Windows se pueden ejecutar desde WSL. Las pruebas revisan el código, las entradas del modelo, las métricas guardadas y el cruce geográfico con relectura de Parquet. La ejecución completa de Hadoop y Spark se verifica con los pasos del laboratorio.

## Integración geoespacial y gobierno de datos

La referencia departamental combina la red vial del MTC de diciembre de 2018 y límites censales atribuidos al INEI 2017. PySpark integra la dimensión por departamento y genera Parquet independientes para indicadores y preparación del modelo. El inventario de peajes 2024–2025 se procesa en una etapa descriptiva.

- [Preparación de originales y evidencia geográfica](docs/GEOGRAFIA.md)
- [Ejecutar el cruce histórico en local o HDFS/YARN](docs/GEOGRAFIA_INTEGRACION.md)
- [Publicación versionada para Glue, Athena y Power BI](docs/GEOGRAFIA_AWS.md)
- [Catálogo, términos y transformaciones geográficas](Proyecto_SUTRAN/governance/catalogo_geoespacial.json)
- [Redacción para el informe final](docs/INFORME_GEOESPACIAL.md)
