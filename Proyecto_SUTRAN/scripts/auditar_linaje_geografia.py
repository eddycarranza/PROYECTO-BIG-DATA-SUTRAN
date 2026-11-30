"""Verifica y publica el linaje geográfico a partir de las evidencias agregadas."""

import hashlib
import json
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
REPO = PROJECT.parent
GEO = REPO / "docs/evidencias/geoespacial"
CATALOG = PROJECT / "governance/catalogo_geoespacial.json"
OUTPUT = REPO / "docs/evidencias/gobierno/linaje_geoespacial.json"


def safe_path(path):
    if not path.resolve().is_relative_to(REPO):
        raise ValueError("Ruta de evidencia fuera del repositorio")
    return path


def digest(path):
    return hashlib.sha256(safe_path(path).read_bytes()).hexdigest()


def read_json(path):
    return json.loads(safe_path(path).read_text(encoding="utf-8-sig"))


def verify_inputs(catalog, geographical):
    inventory = read_json(PROJECT / "config/sources_hdfs.json")
    f05 = next(row for row in inventory["sources"] if row["id"] == "F05")
    roads = geographical["entradas"][f05["original_name"]]
    if roads["sha256"] != f05["sha256"] or roads["bytes"] != f05["bytes"]:
        raise ValueError("F05 difiere del inventario histórico")
    return [
        {**source, **geographical["entradas"][source["archivo"]]} for source in catalog["fuentes"]
    ]


def integration_evidence(dimension_hash):
    evidence = []
    for name in (
        "integracion_spark_local.json",
        "integracion_spark_docker.json",
        "integracion_yarn.json",
    ):
        path = GEO / name
        if not path.is_file():
            continue
        report = read_json(path)
        if report["estado"] != "passed" or report["dimension_sha256"] != dimension_hash:
            raise ValueError(f"Corrida sin validar o con otra dimensión: {name}")
        evidence.append(
            {
                "archivo": path.relative_to(REPO).as_posix(),
                "sha256": digest(path),
                "run_id": report["run_id"],
                "spark_master": report["spark_master"],
                "productos_verificados": list(report["salidas"]),
            }
        )
    return evidence


def main():
    catalog = read_json(CATALOG)
    geographical = read_json(GEO / "resultado_geoespacial.json")
    dimension_hash = digest(GEO / "dim_geografia_departamento.csv")
    if dimension_hash != geographical["dimension_sha256"]:
        raise ValueError("El SHA-256 del CSV difiere del informe de preparación")
    report = {
        "alcance": "Evidencias geográficas del Hito 2; conserva las auditorías históricas",
        "catalogo_sha256": digest(CATALOG),
        "fuentes": verify_inputs(catalog, geographical),
        "productos": catalog["productos"],
        "geojson_derivados": geographical["geojson_derivados"],
        "dimension_sha256": dimension_hash,
        "corridas_integracion": integration_evidence(dimension_hash),
        "evaluacion_previa": {
            "archivo": "docs/evidencias/geografia/resultado_geografia.json",
            "observacion": "Evaluación publicada por Eddy con su propia huella de la dimensión",
        },
    }
    safe_path(OUTPUT).write_text(
        json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8", newline="\n"
    )
    print("LINAJE_GEOESPACIAL_OK")


if __name__ == "__main__":
    main()
