# Referencias del tablero SUTRAN

## Calendario peruano de 2020 y 2021

El Grupo 5 preparó la referencia mensual a partir de normas y reglas con fechas de vigencia. Athena lee `calendario_mes.parquet` y cruza por `mes`. El tablero muestra feriados nacionales, días compensables y fines de semana. La columna de días compensables corresponde al calendario nacional del sector público.

El [inventario de normas](calendario/02_Datos_Originales/normas.csv) documenta las disposiciones y sus enlaces. Desde la raíz del repositorio, ejecutar lo siguiente para regenerar las tablas a partir de las reglas:

```bash
python -m pip install -r Proyecto_SUTRAN/referencias/calendario/04_Scripts/requirements.txt
python Proyecto_SUTRAN/referencias/calendario/04_Scripts/calendario.py
python Proyecto_SUTRAN/referencias/calendario/04_Scripts/validar.py
```

## Precipitación mensual de SENAMHI

Usamos PISCOp v3.0 mensual y los límites departamentales referenciales publicados por el IGN. Para 2020 y 2021 se obtuvieron 600 filas, una por departamento y mes. Cada valor representa precipitación acumulada en el mes, promediada según el área de las celdas de la cuadrícula que intersectan el departamento. `cobertura_superficie` registra la proporción del área con datos utilizables. En La Libertad, octubre de 2021 dio 53,761924 mm.

- Leonardo Gutierrez y Waldo Lavado-Casimiro, [PISCOp v3.0, versión 2](https://doi.org/10.6084/m9.figshare.32411886.v2). La ficha marca la licencia [GPL 3.0+](https://www.gnu.org/licenses/gpl-3.0.html). La tabla derivada de precipitación conserva esa atribución y licencia.
- [Descargar PISCOp_m.nc](https://ndownloader.figshare.com/files/71457586) y [límites departamentales del IGN](https://www.datosabiertos.gob.pe/dataset/limites-departamentales).

```bash
python -m pip install netCDF4 numpy pyshp "shapely>=2.1" pyproj
python Proyecto_SUTRAN/referencias/senamhi/agregar_precipitacion.py PISCOp_m.nc DEPARTAMENTOS_LIMITES.zip precipitacion_mensual.csv
```

## Red Vial Nacional de La Libertad

El GeoJSON deriva de la Red Vial Nacional del MTC de diciembre de 2018. Filtra La Libertad por código departamental 13, conserva 247 segmentos de 11 rutas y aplica una simplificación de 60 m para la visualización. El mapa usa el límite del IGN y permite destacar rutas por código.

- [Ficha de descarga del MTC](https://portal.mtc.gob.pe/estadisticas/descarga.html)
- [Shapefile original de la Red Vial Nacional](https://portal.mtc.gob.pe/estadisticas/files/shapefiles/red_vial_nacional_dic18.zip)

```bash
python Proyecto_SUTRAN/referencias/red_vial/preparar_geojson.py red_vial_nacional_dic18.zip > Red_Vial_Nacional_MTC_La_Libertad.geojson
```

El [código del visual](red_vial/visual_powerbi/) incluye las geometrías que usa el mapa. Para compilar ese paquete desde su carpeta, ejecutar `npm ci` y `npm run package`. El proyecto de Power BI ya tiene el visual integrado.

## Dimensión geográfica departamental

La [dimensión y su evaluación](geografia_departamental/README.md) documentan la propuesta de Melissa Yengle y el cruce por departamento con el conjunto histórico del modelo.

## Informe oficial sobre siniestralidad fatal

Ministerio de Transportes y Comunicaciones. (2024). *Informe de víctimas fatales en siniestros de tránsito e identificación de puntos de alta siniestralidad en la región La Libertad, 2021–2023*. [Publicación del Observatorio Nacional de Seguridad Vial](https://www.onsv.gob.pe/post/informe-de-victimas-fatales-en-siniestros-de-transito-e-identificacion-de-puntos-de-alta-siniestralidad-en-la-region-la-libertad-2021-2023/) · [PDF](https://drive.google.com/file/d/1uXLdvrTSsCd4aq4cMEsrWQ-KdD-IPpDy/view)

La tabla 1 (p. 33) identifica puntos de la Panamericana a la altura de los kilómetros 576, 580, 585 y 586 en Huanchaco. El informe sirve para respaldar la recomendación de verificar esos puntos con registros recientes y observaciones en campo. Se usa como referencia documental.
