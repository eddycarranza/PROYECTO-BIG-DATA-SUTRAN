"""Prepara una referencia vial historica y un inventario posterior de peajes."""

import hashlib
import json
from pathlib import Path

import geopandas as gpd
from pyproj import Geod
from shapely.geometry.polygon import orient

ROOT = Path(__file__).resolve().parents[2]
RAW = ROOT / "Datos_originales"
GEO = RAW / "geoespacial"
DERIVED = GEO / "derivados"
OUT = ROOT / "docs/evidencias/geoespacial"
ROAD = RAW / "red_vial_nacional_dic18.zip"
DEPT = GEO / "Departamento_INEI_2017.zip"
TOLL = GEO / "unidades_peaje_2024-2025.geojson"
GEOD = Geod(ellps="WGS84")
ROAD_GEOJSON = "red_vial_nacional_2018.geojson"
DEPT_GEOJSON = "limites_departamentales_2017.geojson"
DIMENSION_CSV = "dim_geografia_departamento.csv"
ROAD_COLUMNS = ["OBJECTID", "CODRUTA", "CODDEP", "DEPARTAMEN", "SUPERFIC_L", "ESTADO_L"]


def fingerprint(path):
    """Devuelve la huella de los bytes originales."""
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_geometry(frame, allowed):
    require(frame.crs is not None and frame.crs.to_epsg() == 4326, "CRS inesperado")
    require(frame.geometry.notna().all(), "Geometrias ausentes")
    require((~frame.is_empty).all(), "Geometrias vacias")
    require(frame.is_valid.all(), "Geometrias invalidas")
    require(frame.geom_type.isin(allowed).all(), "Tipo de geometria inesperado")


def area_km2(geometry):
    if geometry.geom_type == "Polygon":
        return abs(GEOD.geometry_area_perimeter(orient(geometry, sign=1.0))[0]) / 1e6
    return sum(area_km2(part) for part in geometry.geoms)


def to_geojson(frame, name):
    destination = DERIVED / name
    frame.to_file(destination, driver="GeoJSON", index=False)
    return gpd.read_file(destination)


def load_history():
    roads = gpd.read_file(f"zip://{ROAD.as_posix()}")
    departments = gpd.read_file(f"zip://{DEPT.as_posix()}")
    check_geometry(roads, {"LineString", "MultiLineString"})
    check_geometry(departments, {"Polygon", "MultiPolygon"})
    require(len(roads) == 4546, "Version F05 distinta de la revisada")
    require(len(departments) == 25, "Se esperaban 25 departamentos")
    require(roads.OBJECTID.is_unique, "OBJECTID vial repetido")
    require(not roads.geometry.to_wkb().duplicated().any(), "Geometria vial identica repetida")
    require(departments.ccdd.is_unique, "Codigo departamental repetido")
    require(departments.nombdep.is_unique, "Nombre departamental repetido")
    require(roads[ROAD_COLUMNS].notna().all().all(), "Atributos viales criticos ausentes")
    require(set(roads.CODDEP) == set(departments.ccdd), "Cobertura departamental distinta")
    # Se vuelve a leer el formato semiestructurado derivado para las transformaciones.
    roads = to_geojson(roads[ROAD_COLUMNS + ["geometry"]], ROAD_GEOJSON)
    departments = to_geojson(departments[["ccdd", "nombdep", "geometry"]], DEPT_GEOJSON)
    check_geometry(roads, {"LineString", "MultiLineString"})
    check_geometry(departments, {"Polygon", "MultiPolygon"})
    return roads, departments


def length_km(geometry):
    if geometry.is_empty:
        return 0.0
    if geometry.geom_type in {"LineString", "MultiLineString"}:
        return GEOD.geometry_length(geometry) / 1000
    if geometry.geom_type == "GeometryCollection":
        return sum(length_km(part) for part in geometry.geoms)
    return 0.0


def enrich_roads(roads, departments):
    names = departments.set_index("ccdd").nombdep
    require(roads.CODDEP.map(names).eq(roads.DEPARTAMEN).all(), "Nombre y codigo no coinciden")
    polygons = departments.set_index("ccdd").geometry
    roads["longitud_km"] = roads.geometry.map(length_km)
    require(roads.longitud_km.gt(0).all(), "Longitud no positiva")
    inside = [
        length_km(geometry.intersection(polygons[code]))
        for geometry, code in zip(roads.geometry, roads.CODDEP, strict=True)
    ]
    roads["longitud_en_depto_km"] = inside
    roads["fraccion_en_depto"] = roads.longitud_en_depto_km / roads.longitud_km
    roads["proyectado"] = roads.SUPERFIC_L.eq("Proyectado")
    roads["asfaltado"] = roads.SUPERFIC_L.isin({"Asfaltado", "Asfaltado económico"})
    return roads


def summarize_history(roads, departments):
    # Longitud por codigo declarado MTC; no redistribuir lineas de frontera sin revision.
    included = roads.loc[~roads.proyectado].copy()
    included["km_asfaltados"] = included.longitud_km.where(included.asfaltado, 0.0)
    result = included.groupby("CODDEP", as_index=False).agg(
        longitud_red_vial_km=("longitud_km", "sum"),
        cantidad_rutas=("CODRUTA", "nunique"),
        cantidad_elementos_viales=("OBJECTID", "size"),
        longitud_asfaltada_km=("km_asfaltados", "sum"),
    )
    dim = departments[["ccdd", "nombdep"]].rename(
        columns={"ccdd": "codigo_departamento", "nombdep": "departamento"}
    )
    dim["area_departamento_km2"] = departments.geometry.map(area_km2)
    require(dim.area_departamento_km2.gt(0).all(), "Area departamental no positiva")
    dim = dim.merge(
        result.rename(columns={"CODDEP": "codigo_departamento"}),
        on="codigo_departamento",
        how="left",
        validate="one_to_one",
    )
    require(dim.longitud_red_vial_km.notna().all(), "Departamento sin cobertura vial")
    require(dim.longitud_red_vial_km.gt(0).all(), "Longitud departamental no positiva")
    require(
        (
            dim.longitud_asfaltada_km.ge(0) & dim.longitud_asfaltada_km.le(dim.longitud_red_vial_km)
        ).all(),
        "Longitud asfaltada fuera de rango",
    )
    dim["porcentaje_via_asfaltada"] = (dim.longitud_asfaltada_km / dim.longitud_red_vial_km) * 100.0
    dim["densidad_vial_km_por_100km2"] = 100 * dim.longitud_red_vial_km / dim.area_departamento_km2
    dim["referencia_vial"] = "2018-12"
    dim["referencia_limites"] = "2017"
    require(dim.departamento.is_unique and len(dim) == 25, "Clave de dimension invalida")
    require(dim.porcentaje_via_asfaltada.between(0, 100).all(), "Porcentaje invalido")
    return dim.sort_values("codigo_departamento")


def summarize_tolls(departments):
    tolls = gpd.read_file(TOLL)
    check_geometry(tolls, {"Point"})
    require(tolls[["CODPEAJE", "FECCORTE", "IDDPTO"]].notna().all().all(), "Peaje incompleto")
    require(not tolls.duplicated(["CODPEAJE", "FECCORTE"]).any(), "Peaje y corte repetidos")
    joined = gpd.sjoin(tolls, departments[["ccdd", "geometry"]], how="left", predicate="within")
    require(joined.index.is_unique, "Peaje asociado a varios departamentos")
    joined["coincide_departamento"] = joined.IDDPTO.eq(joined.ccdd)
    joined["longitud"] = joined.geometry.x
    joined["latitud"] = joined.geometry.y
    fields = [
        "CODPEAJE",
        "NOMBRE",
        "CODRUTA",
        "DEPARTAMEN",
        "IDDPTO",
        "ccdd",
        "FECCORTE",
        "ESTADO",
        "coincide_departamento",
        "longitud",
        "latitud",
    ]
    detail = joined[fields].sort_values(["FECCORTE", "CODPEAJE"])
    detail.to_csv(OUT / "peajes_2024_2025_referencia.csv", index=False)
    latest = detail.loc[detail.FECCORTE.eq(detail.FECCORTE.max())]
    summary = {
        "filas": len(detail),
        "codigos_distintos": int(detail.CODPEAJE.nunique()),
        "filas_por_corte": detail.groupby("FECCORTE").size().to_dict(),
        "discrepancias": detail.loc[~detail.coincide_departamento, fields[:7]].to_dict("records"),
        "ultimo_corte": str(latest.FECCORTE.iloc[0]),
        "peajes_ultimo_corte": len(latest),
        "uso_predictivo_2020_2021": False,
    }
    return summary


def main():
    for path in (ROAD, DEPT, TOLL):
        require(path.is_file(), f"Falta archivo: {path.name}")
    for path in (
        ROAD,
        DEPT,
        TOLL,
        DERIVED / ROAD_GEOJSON,
        DERIVED / DEPT_GEOJSON,
        *(
            OUT / name
            for name in (
                DIMENSION_CSV,
                "resultado_geoespacial.json",
                "revision_correspondencia_vial.csv",
                "peajes_2024_2025_referencia.csv",
            )
        ),
    ):
        require(path.resolve().is_relative_to(ROOT), "Ruta geografica fuera del repositorio")
    DERIVED.mkdir(parents=True, exist_ok=True)
    OUT.mkdir(parents=True, exist_ok=True)
    roads, departments = load_history()
    roads = enrich_roads(roads, departments)
    dim = summarize_history(roads, departments)
    dim.to_csv(OUT / DIMENSION_CSV, index=False, float_format="%.8f", lineterminator="\r\n")
    review = roads.loc[roads.fraccion_en_depto.lt(0.99)].drop(columns="geometry")
    review.to_csv(OUT / "revision_correspondencia_vial.csv", index=False)
    peajes = summarize_tolls(departments)
    report = {
        "motor_geopandas": gpd.__version__,
        "geometrias_validadas": {
            "crs": "EPSG:4326",
            "red_vial": len(roads),
            "limites": len(departments),
            "peajes": peajes["filas"],
            "invalidas_vacias_o_ausentes": 0,
        },
        "geojson_derivados": {
            name: {"sha256": fingerprint(DERIVED / name), "bytes": (DERIVED / name).stat().st_size}
            for name in (ROAD_GEOJSON, DEPT_GEOJSON)
        },
        "dimension_sha256": fingerprint(OUT / DIMENSION_CSV),
        "estado": "generado_con_observaciones",
        "entradas": {
            path.name: {"sha256": fingerprint(path), "bytes": path.stat().st_size}
            for path in (ROAD, DEPT, TOLL)
        },
        "red_vial": {
            "filas": len(roads),
            "rutas": int(roads.CODRUTA.nunique()),
            "pares_ruta_departamento": len(roads[["CODRUTA", "CODDEP"]].drop_duplicates()),
            "longitud_total_km": float(roads.longitud_km.sum()),
            "elementos_proyectados": int(roads.proyectado.sum()),
            "longitud_proyectada_km": float(roads.loc[roads.proyectado, "longitud_km"].sum()),
            "longitud_no_proyectada_km": float(dim.longitud_red_vial_km.sum()),
            "elementos_menos_99pct_en_depto": int(roads.fraccion_en_depto.lt(0.99).sum()),
            "elementos_menos_90pct_en_depto": int(roads.fraccion_en_depto.lt(0.90).sum()),
            "elementos_sin_longitud_en_depto": int(roads.longitud_en_depto_km.lt(1e-8).sum()),
            "metodo": "Suma geodesica WGS84 por codigo declarado MTC, sin vias proyectadas",
        },
        "dimension": {
            "filas": len(dim),
            "clave": "departamento",
            "duplicados": 0,
            "porcentaje_asfaltado_min": float(dim.porcentaje_via_asfaltada.min()),
            "porcentaje_asfaltado_max": float(dim.porcentaje_via_asfaltada.max()),
            "area_total_km2": float(dim.area_departamento_km2.sum()),
            "referencia_vial": "2018-12",
            "referencia_limites": "2017",
        },
        "peajes": peajes,
        "limitaciones": [
            "GeoJSON vial derivado de F05; no es una nueva fuente independiente.",
            "Limites INEI CPV2017 distribuidos por tercero; revisar licencia antes de redistribuir.",
            "Longitud de elementos cartograficos, no longitud oficial certificada ni longitud 2021.",
            "No se reasignan los elementos discrepantes; consultar revision_correspondencia_vial.csv.",
            "Sin validacion de solapamientos parciales entre segmentos; la suma puede incluirlos.",
            "Peajes 2024-2025 separados del entrenamiento historico.",
        ],
    }
    (OUT / "resultado_geoespacial.json").write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    print(
        f"GEOGRAFIA_OK: {len(dim)} departamentos, {len(roads)} elementos viales, "
        f"{dim.longitud_red_vial_km.sum():.2f} km no proyectados"
    )


if __name__ == "__main__":
    main()
