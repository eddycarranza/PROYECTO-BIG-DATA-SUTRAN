"""Comprueba cardinalidad, reglas históricas, cortes temporales y uniones de muestra."""

import argparse
import calendar
import csv
import hashlib
import json
import platform
from collections import Counter
from datetime import date, timedelta
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from calendario import OUTPUT


def read(name):
    return pq.read_table(OUTPUT / (name + ".parquet"))


def verify():
    parser = argparse.ArgumentParser()
    parser.add_argument("--indicadores", type=Path)
    parser.add_argument("--predicciones", type=Path)
    args = parser.parse_args()
    table = read("dim_calendario")
    rows = table.to_pylist()
    d = {r["fecha"].isoformat(): r for r in rows}
    m = {r["mes"]: r for r in read("calendario_mes").to_pylist()}
    prior = {str(r["mes_objetivo"])[:7]: r for r in read("calendario_mes_al_origen").to_pylist()}
    events = read("eventos_fecha").to_pylist()
    assert len(d) == len(rows) == 731
    assert [r["fecha"] for r in rows] == [date(2020, 1, 1) + timedelta(days=i) for i in range(731)]
    assert all(r["fecha_id"] == int(r["fecha"].strftime("%Y%m%d")) for r in rows)
    assert d["2020-02-29"]["dia_semana"] == 6
    assert d["2021-01-01"]["anio_iso"] == 2020 and d["2021-01-01"]["semana_anio"] == 53
    assert table.schema.field("fecha").type == pa.date32()
    assert all(
        table.schema.field(k).type == pa.bool_()
        for k in ("es_feriado", "es_fin_semana", "es_dia_no_laborable", "restriccion_movilidad")
    )
    expected = {
        "2020": "01-01 04-09 04-10 05-01 06-29 07-28 08-30 11-01 12-08 12-25",
        "2021": "01-01 04-01 04-02 05-01 06-29 07-28 07-29 08-30 10-08 11-01 12-08 12-25",
    }
    assert {k for k, v in d.items() if v["es_feriado"]} == {
        year + "-" + md for year, days in expected.items() for md in days.split()
    }
    assert {k for k, v in d.items() if v["es_dia_no_laborable"]} == set(
        "2020-12-24 2020-12-31 2021-10-11 2021-11-02 2021-12-24 2021-12-27 2021-12-31".split()
    )
    assert not d["2021-12-29"]["es_feriado"] and d["2021-12-31"]["es_feriado_prolongado"]
    assert len(set((e["fecha"], e["evento_id"]) for e in events)) == len(events)
    assert all(e["fecha"].isoformat() in d for e in events)
    assert all(
        v["restriccion_movilidad"] is None or v["restriccion_movilidad"] is True for v in rows
    )
    for month, record in m.items():
        y, mo = map(int, month.split("-"))
        assert record["dias_mes"] == calendar.monthrange(y, mo)[1]
        assert (
            record["dias_mes"]
            == record["dias_restriccion_documentada"] + record["dias_movilidad_sin_clasificar"]
        )
    assert len(prior) == len(m) == 24
    assert prior["2020-07"]["feriados_previstos"] == 2 and m["2020-07"]["feriados_nacionales"] == 1
    assert prior["2020-10"]["feriados_previstos"] == 1 and m["2020-10"]["feriados_nacionales"] == 0
    assert (
        prior["2020-07"]["compensables_previstos"] == 1
        and prior["2021-10"]["compensables_previstos"] == 0
    )
    assert sum(r["dias_mes"] for r in m.values()) == 731
    evidence = {
        "python": platform.python_version(),
        "pyarrow": pa.__version__,
        "dias": len(rows),
        "meses": len(m),
        "eventos_fecha": len(events),
        "fechas_restriccion_documentada": sum(v["restriccion_movilidad"] is True for v in rows),
        "feriados_por_anio": dict(Counter(r["anio"] for r in rows if r["es_feriado"])),
        "uniones": [],
    }
    for path, key, target in [
        (args.indicadores, "mes", m),
        (args.predicciones, "mes_objetivo", prior),
    ]:
        if path is None:
            continue
        with path.open(encoding="utf-8-sig", newline="") as f:
            reference = list(csv.DictReader(f))
        # Cada clave tiene exactamente una fila de calendario; el emparejamiento preserva todas las filas.
        matched = [(r, target[r[key][:7]]) for r in reference]
        assert len({(r["departamento"], r[key]) for r in reference}) == len(matched)
        evidence["uniones"].append(
            {
                "archivo": path.name,
                "clave": key,
                "entrada": len(reference),
                "salida": len(matched),
                "sin_correspondencia": 0,
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    evidence["estado"] = "aprobado"
    print(json.dumps(evidence, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    verify()
