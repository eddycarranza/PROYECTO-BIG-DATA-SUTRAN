"""Sección 5.2: catálogo de gobierno a partir del inventario del proyecto.

No requiere AWS, Docker, Spark ni los archivos de datos originales.
El catálogo documenta metadatos; no certifica licencias, integridad física ni linaje.
"""

import argparse
import csv
import hashlib
import json
import re
from datetime import date
from pathlib import Path
from urllib.parse import urlparse

# Ruta por defecto al instalar este script en Proyecto_SUTRAN/scripts/.
PROJECT = Path(__file__).resolve().parents[1]
REPO = PROJECT.parent

REQUIRED = (
    "id", "slug", "original_name", "stored_name", "sha256", "bytes",
    "records_before_cleaning", "period", "publisher", "source_url",
    "acquisition_date", "format", "encoding", "planned_use",
)

# Clasificación histórica documentada en docs/PIPELINE.md y el contrato del equipo.
# Es una referencia del Hito 1, no una verificación de la ejecución vigente en AWS.
CONTEXT = {
    "accidentes": ("estructurado", "integracion_modelo_base", "siniestralidad"),
    "velocidad_2019_2021": ("estructurado", "integracion_modelo_base", "velocidad"),
    "flujo_peajes": ("estructurado", "integracion_modelo_base", "exposicion_observada"),
    "pesaje_2021": ("estructurado", "referencia_fuera_del_modelo", "infraestructura_fija"),
    "red_vial_2018": ("geoespacial_shapefile", "atributos_dbf_sin_geometria", "referencia_vial"),
    "velocidad_2022": ("estructurado", "analisis_descriptivo_separado", "velocidad"),
    "pesaje_2022": ("estructurado", "referencia_fuera_del_modelo", "infraestructura_fija"),
}


def build_catalog(inventory: dict) -> list[dict]:
    sources = inventory.get("sources")
    if not isinstance(sources, list) or not sources:
        raise ValueError("El inventario debe contener una lista 'sources' no vacía.")
    ids, slugs = set(), set()
    catalog = []
    for i, src in enumerate(sources, start=1):
        if not isinstance(src, dict):
            raise ValueError(f"Fuente {i}: se esperaba un objeto JSON.")
        missing = [k for k in REQUIRED if k not in src or src[k] is None or src[k] == ""]
        if missing:
            raise ValueError(f"Fuente {i}: faltan campos: {', '.join(missing)}")
        for key in ("id", "slug", "original_name", "stored_name", "sha256", "period",
                    "publisher", "source_url", "acquisition_date", "format", "encoding",
                    "planned_use"):
            if not isinstance(src[key], str) or not src[key].strip():
                raise ValueError(f"Fuente {i}: {key} debe ser texto no vacío.")
        sid, slug = src["id"], src["slug"]
        if sid in ids or slug in slugs:
            raise ValueError(f"Identificador o slug duplicado: {sid} / {slug}")
        ids.add(sid)
        slugs.add(slug)
        if not re.fullmatch(r"[0-9a-fA-F]{64}", src["sha256"]):
            raise ValueError(f"{sid}: SHA-256 declarado inválido.")
        for key in ("bytes", "records_before_cleaning"):
            if type(src[key]) is not int or src[key] < 0:
                raise ValueError(f"{sid}: {key} debe ser entero no negativo.")
        try:
            date.fromisoformat(src["acquisition_date"])
        except ValueError as exc:
            raise ValueError(f"{sid}: fecha de adquisición inválida.") from exc
        url = urlparse(src["source_url"])
        if url.scheme not in ("https", "http") or not url.netloc:
            raise ValueError(f"{sid}: URL de procedencia inválida.")
        family, state, purpose = CONTEXT.get(
            slug, ("por_clasificar", "inventariada_sin_evidencia_revisada", "por_definir")
        )
        license_value = src.get("license") or src.get("licencia")
        row = {
            **src,
            "tipo_dato": family,
            "estado_analitico_hito1": state,
            "finalidad_analitica": purpose,
            "responsable_tecnico_propuesto": "Ingenieria de Datos",
            "responsable_validacion_propuesto": "Calidad y Gobierno de Datos",
            "licencia_declarada": license_value or None,
            "estado_revision_licencia": "pendiente_de_verificar",
            "estado_verificacion_archivo": "no_comprobado_en_esta_auditoria",
        }
        catalog.append(row)
    return sorted(catalog, key=lambda row: row["id"])


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--inventario", type=Path, default=PROJECT / "config/sources_hdfs.json")
    parser.add_argument("--salida", type=Path, default=REPO / "docs/evidencias/gobierno")
    args = parser.parse_args()
    raw = args.inventario.read_bytes()
    rows = build_catalog(json.loads(raw.decode("utf-8-sig")))
    summary = {
        "fuentes_inventariadas": len(rows),
        "registros_originales_declarados": sum(r["records_before_cleaning"] for r in rows),
        "bytes_originales_declarados": sum(r["bytes"] for r in rows),
        "fuentes_sin_licencia_declarada": sum(r["licencia_declarada"] is None for r in rows),
    }
    report = {
        "alcance": "Inventario declarado y uso analítico histórico; no valida AWS ni archivos físicos.",
        "inventario_archivo": args.inventario.name,
        "inventario_sha256": hashlib.sha256(raw).hexdigest(),
        "resumen": summary,
        "fuentes": rows,
    }
    args.salida.mkdir(parents=True, exist_ok=True)
    json_path = args.salida / "catalogo_fuentes.json"
    csv_path = args.salida / "catalogo_fuentes.csv"
    json_path.write_text(json.dumps(report, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    fields = list(dict.fromkeys(key for row in rows for key in row))
    with csv_path.open("w", encoding="utf-8-sig", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    print("CATALOGO_OK")
    for key, value in summary.items():
        print(f"{key}: {value}")
    print(f"JSON: {json_path}")
    print(f"CSV: {csv_path}")


if __name__ == "__main__":
    main()
