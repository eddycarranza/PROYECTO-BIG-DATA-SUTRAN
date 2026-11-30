"""Reconstruye el calendario SUTRAN desde las reglas normativas revisadas."""

import csv
from collections import defaultdict
from datetime import date, timedelta
from itertools import groupby
from pathlib import Path

import pyarrow as pa
import pyarrow.csv as acsv
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
INPUT = ROOT / "02_Datos_Originales"
OUTPUT = ROOT / "03_Datos_Procesados"
START, END = date(2020, 1, 1), date(2021, 12, 31)
DAY = timedelta(days=1)
MONTHS = "enero febrero marzo abril mayo junio julio agosto septiembre octubre noviembre diciembre".split()
DAYS = "lunes martes miércoles jueves viernes sábado domingo".split()


def read_csv(name):
    with (INPUT / name).open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def dates(start, end):
    for offset in range((end - start).days + 1):
        yield start + offset * DAY


def export(name, records, overrides=None):
    table = pa.Table.from_pylist(records)
    for key, dtype in (overrides or {}).items():
        i = table.schema.get_field_index(key)
        table = table.set_column(i, key, table.column(i).cast(dtype))
    pq.write_table(table, OUTPUT / (name + ".parquet"), compression="snappy")
    acsv.write_csv(table, OUTPUT / (name + ".csv"))
    assert pq.read_table(OUTPUT / (name + ".parquet")).equals(table)


def build_events():
    norms = {r["id_norma"]: r for r in read_csv("normas.csv")}
    indexed = defaultdict(list)
    events = []
    for rule in read_csv("reglas.csv"):
        n, cancel = rule["id_norma"], rule["anulacion"]
        published = norms[n]["publicacion"]
        annulled = norms[cancel]["publicacion"] if cancel else ""
        for d in dates(date.fromisoformat(rule["inicio"]), date.fromisoformat(rule["fin"])):
            event = {
                "fecha": d,
                "evento_id": rule["evento_id"],
                "territorio": rule["territorio"],
                "clase": rule["clase"],
                "nombre": rule["nombre"],
                "poblacion": rule["poblacion"],
                "id_norma": n,
                "publicacion": date.fromisoformat(published) if published else None,
                "norma_anulacion": cancel or None,
                "publicacion_anulacion": date.fromisoformat(annulled) if annulled else None,
                "vigente_en_fecha": not cancel,
            }
            indexed[d].append(event)
            if START <= d <= END:
                events.append(event)
    return indexed, events


def extended_breaks(indexed):
    long_rest = set()
    # Contexto de enero 2022 únicamente para resolver el extremo del intervalo.
    breaks = []
    for d in dates(START, END + 5 * DAY):
        classes = {r["clase"] for r in indexed[d] if r["vigente_en_fecha"]}
        breaks.append((d, d.isoweekday() >= 6 or bool(classes & {"feriado", "compensable"})))
    for enabled, block in groupby(breaks, key=lambda item: item[1]):
        batch = [item[0] for item in block]
        if enabled and len(batch) >= 3:
            long_rest.update(batch)
    return long_rest


def build_daily(indexed, long_rest):
    daily = []
    for d in dates(START, END):
        all_national = [e for e in indexed[d] if e["territorio"] == "PERU"]
        active = [e for e in all_national if e["vigente_en_fecha"]]
        holidays = [e["nombre"] for e in active if e["clase"] == "feriado"]
        classes = {e["clase"] for e in active}
        refs = sorted({e["norma_anulacion"] or e["id_norma"] for e in all_national})
        daily.append(
            {
                "fecha_id": int(d.strftime("%Y%m%d")),
                "fecha": d,
                "anio": d.year,
                "semestre": 1 + (d.month - 1) // 6,
                "trimestre": 1 + (d.month - 1) // 3,
                "mes": d.month,
                "nombre_mes": MONTHS[d.month - 1],
                "anio_iso": d.isocalendar().year,
                "semana_anio": d.isocalendar().week,
                "dia_mes": d.day,
                "dia_semana": d.isoweekday(),
                "nombre_dia": DAYS[d.weekday()],
                "es_fin_semana": d.weekday() >= 5,
                "es_feriado": bool(holidays),
                "nombre_feriado": " | ".join(holidays) or None,
                "tipo_feriado": "nacional" if holidays else None,
                "es_dia_no_laborable": "compensable" in classes,
                "es_feriado_prolongado": d in long_rest,
                "restriccion_movilidad": True if "movilidad" in classes else None,
                "fuente_normativa": "|".join(refs) or None,
            }
        )
    return daily


def build_monthly(daily, indexed):
    monthly, at_origin = [], []
    for month, batch in groupby(daily, key=lambda r: r["fecha"].replace(day=1)):
        rows = list(batch)
        monthly.append(
            {
                "mes": month.strftime("%Y-%m"),
                "mes_fecha": month,
                "dias_mes": len(rows),
                "dias_fin_semana": sum(r["es_fin_semana"] for r in rows),
                "feriados_nacionales": sum(r["es_feriado"] for r in rows),
                "dias_compensables": sum(r["es_dia_no_laborable"] for r in rows),
                "dias_en_descanso_prolongado": sum(r["es_feriado_prolongado"] for r in rows),
                "dias_restriccion_documentada": sum(
                    r["restriccion_movilidad"] is True for r in rows
                ),
                "dias_movilidad_sin_clasificar": sum(
                    r["restriccion_movilidad"] is None for r in rows
                ),
            }
        )
        # Un cambio publicado durante el mes no se conoce al cierre del mes previo.
        counts = defaultdict(int)
        for r in rows:
            known = {
                e["clase"]
                for e in indexed[r["fecha"]]
                if e["territorio"] == "PERU"
                and e["publicacion"]
                and e["publicacion"] < month
                and (not e["publicacion_anulacion"] or e["publicacion_anulacion"] >= month)
            }
            for kind in known:
                counts[kind] += 1
        at_origin.append(
            {
                "mes_objetivo": month,
                "fecha_corte": month - DAY,
                "dias_mes": len(rows),
                "dias_fin_semana": monthly[-1]["dias_fin_semana"],
                "feriados_previstos": counts["feriado"],
                "compensables_previstos": counts["compensable"],
            }
        )
    return monthly, at_origin


def main():
    OUTPUT.mkdir(exist_ok=True)
    indexed, events = build_events()
    daily = build_daily(indexed, extended_breaks(indexed))
    monthly, at_origin = build_monthly(daily, indexed)
    export("eventos_fecha", events)
    export("dim_calendario", daily)
    export("calendario_mes", monthly)
    export("calendario_mes_al_origen", at_origin)


if __name__ == "__main__":
    main()
