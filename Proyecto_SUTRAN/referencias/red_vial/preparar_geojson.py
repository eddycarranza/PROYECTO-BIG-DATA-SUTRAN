import argparse
import json
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import shapefile
import shapely
from pyproj import Transformer
from shapely.geometry import mapping, shape

parser = argparse.ArgumentParser(description="Convierte la red vial de La Libertad a GeoJSON")
parser.add_argument("archivo_mtc", type=Path)
parser.add_argument("salida", type=Path)
args = parser.parse_args()
source = args.archivo_mtc
stem = "red_vial_nacional_dic18"
to_metric = Transformer.from_crs(4326, 32717, always_xy=True).transform
to_wgs84 = Transformer.from_crs(32717, 4326, always_xy=True).transform

with ZipFile(source) as data:
    reader = shapefile.Reader(
        shp=BytesIO(data.read(stem + ".shp")),
        shx=BytesIO(data.read(stem + ".shx")),
        dbf=BytesIO(data.read(stem + ".dbf")),
        encoding=data.read(stem + ".cpg").decode().strip(),
        encodingErrors="replace",
    )
    features = []
    for record in reader.iterShapeRecords(
        fields=["OBJECTID", "CODDEP", "DEPARTAMEN", "CODRUTA", "LONGITUD"]
    ):
        props = record.record.as_dict()
        if props["CODDEP"].strip() != "13":
            continue
        if props["DEPARTAMEN"].strip() != "LA LIBERTAD":
            raise ValueError(f"El código departamental no corresponde a La Libertad: {props}")
        geom = shapely.transform(
            shape(record.shape.__geo_interface__), to_metric, interleaved=False
        )
        geom = shapely.simplify(geom, tolerance=60, preserve_topology=True)
        geom = shapely.transform(geom, to_wgs84, interleaved=False)
        geom = shapely.set_precision(geom, 0.000001, mode="pointwise")
        if geom.geom_type not in {"LineString", "MultiLineString"} or geom.is_empty:
            raise ValueError(f"Geometría inesperada: {geom.geom_type}")
        feature = {
            "type": "Feature",
            "id": props["OBJECTID"],
            "geometry": mapping(geom),
            "properties": {
                "ruta": props["CODRUTA"].strip(),
                "departamento": "LA LIBERTAD",
                "ubigeo_departamento": "13",
                "longitud_km_mtc": props["LONGITUD"],
                "source": "MTC Red Vial Nacional, diciembre de 2018",
                "stroke": "#005F93",
                "stroke-width": 2.5,
            },
        }
        features.append(feature)

result = {"type": "FeatureCollection", "features": features}
assert len(features) == len({f["id"] for f in features}) == 247
routes = sorted({f["properties"]["ruta"] for f in features})
assert len(routes) == 11
file = args.salida
file.write_text(json.dumps(result, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
print(len(features), routes, file.stat().st_size)
