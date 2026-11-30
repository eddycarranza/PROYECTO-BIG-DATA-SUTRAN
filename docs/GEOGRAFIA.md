# Referencia geoespacial SUTRAN

## Fuentes y reproducción

Desde la raíz, con Python 3.11 o 3.12, instalar `python -m pip install -r requirements-geo.txt`. Mantener los originales bajo `Datos_originales/` con estas rutas:

| Fuente | Archivo | Referencia y procedencia |
|---|---|---|
| F05 | `red_vial_nacional_dic18.zip` | Diciembre de 2018. [Catálogo del MTC](https://portal.mtc.gob.pe/estadisticas/descarga.html) |
| F08 | `geoespacial/Departamento_INEI_2017.zip` | Límites censales 2017. [Distribución IDESPACE](https://www.geoidespace.com/descargas-limites-politicos) y [referencia institucional INEI](https://ide.inei.gob.pe/assets/pdf/cataMeta-manual.pdf) |
| F09 | `geoespacial/unidades_peaje_2024-2025.geojson` | Tres cortes entre diciembre de 2024 y diciembre de 2025. [Ficha oficial MTC](https://www.datosabiertos.gob.pe/dataset/unidades-de-peaje-de-la-red-vial-nacional-2024-%E2%80%93-2025-ministerio-de-transportes-y) |

Ejecutar `python Proyecto_SUTRAN/scripts/preparar_geoespacial.py`. El script valida geometrías y EPSG:4326, serializa F05 y F08 a GeoJSON y vuelve a leer sus geometrías para el cálculo geodésico sobre el elipsoide WGS84. El GeoJSON vial es un derivado de F05. Se conserva localmente bajo `Datos_originales/geoespacial/derivados/`. Se excluyó `LIM_DEPARTAMENTAL_PERU.txt` por la geometría inválida indicada para Cajamarca y su procedencia pendiente.

La documentación oficial del INEI identifica una capa censal departamental CPV 2017. La huella SHA-256 del ZIP local coincide con la descarga enlazada por IDESPACE. El QMD de esa distribución carece de identificador, enlaces y términos. Sigue pendiente demostrar equivalencia de versión con el archivo institucional. El [catálogo geoespacial](../Proyecto_SUTRAN/governance/catalogo_geoespacial.json) registra licencias y fechas de adquisición disponibles. La ficha de F09 indica `License Not Specified`.

## Resultados y control

La [evidencia de procesamiento](evidencias/geoespacial/resultado_geoespacial.json) registra SHA-256, bytes, CRS, controles geométricos, conteos, superficie y rango de porcentajes. Se obtuvieron 4.546 elementos, 156 rutas y 248 combinaciones ruta-departamento. Se excluyeron 39 elementos proyectados de los agregados y se calcularon 27.052,91 km de elementos no proyectados. El porcentaje calcula el cociente antes de multiplicarlo por 100 y verifica el rango sin recortar resultados.

La [dimensión departamental](evidencias/geoespacial/dim_geografia_departamento.csv) publica 25 filas agregadas. Git conserva los bytes del CSV empleado por las corridas, incluidos sus finales de línea CRLF, para reproducir la huella SHA-256. La longitud y el conteo se atribuyen al departamento declarado por MTC. Los 98 elementos con menos del 99 % de su longitud dentro del polígono declarado quedan marcados para revisión local, incluidos 39 por debajo del 90 % y cinco sin intersección lineal apreciable. El cruce no reasigna esos elementos. El umbral sirve para revisión exploratoria y el cálculo puede incluir solapamientos parciales. La longitud no certifica que todos los elementos estén operativos.

Se validaron 233 registros de peajes asociados a 78 códigos distintos. Los cortes 2024-12-30, 2025-06-30 y 2025-12-31 contienen 77, 78 y 78 registros. Rumichaca figura en Ayacucho (05) y su punto cae dentro del polígono referencial de Huancavelica (09) en los tres cortes. Se conservan ambos códigos y la marca de discrepancia. Los CSV detallados de revisión y peajes quedan en el directorio local de evidencias y Git los excluye.

La dimensión regenerada y la copia fijada por Eddy tienen huellas distintas. En la comparación de sus CSV, el único valor numérico distinto fue el área de Ayacucho al octavo decimal. Para reproducir la evaluación de Eddy, usar la copia fijada en `Proyecto_SUTRAN/referencias/geografia_departamental/`.

## Etapas siguientes

- [Integración PySpark y dataset para modelado](GEOGRAFIA_INTEGRACION.md)
- [Publicación en AWS y validación en Athena](GEOGRAFIA_AWS.md)
- [Linaje geoespacial y fuentes verificadas](evidencias/gobierno/linaje_geoespacial.json)
