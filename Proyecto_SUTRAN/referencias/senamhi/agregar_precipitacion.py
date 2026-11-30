"""Aggregate SENAMHI PISCOp monthly cells by official Peruvian departments."""

import argparse
import csv
import unicodedata
from io import BytesIO
from pathlib import Path
from zipfile import ZipFile

import netCDF4
import numpy as np
import shapefile
import shapely
from pyproj import CRS, Transformer
from shapely.geometry import shape

RELEASE_START = 1981
RELEASE_END = 2025


def department_geometries(boundaries):
    with ZipFile(boundaries) as archive:
        projection = CRS.from_wkt(archive.read("DEPARTAMENTOS.prj").decode())
        project = Transformer.from_crs(projection, 6933, always_xy=True).transform
        reader = shapefile.Reader(
            shp=BytesIO(archive.read("DEPARTAMENTOS.shp")),
            dbf=BytesIO(archive.read("DEPARTAMENTOS.dbf")),
            encoding=archive.read("DEPARTAMENTOS.CPG").decode().strip(),
        )
        for item in reader.iterShapeRecords():
            name = "".join(
                char
                for char in unicodedata.normalize("NFD", item.record["DEPARTAMEN"].strip().upper())
                if not unicodedata.combining(char)
            )
            geometry = shape(item.shape.__geo_interface__)
            yield name, shapely.transform(shapely.make_valid(geometry), project, interleaved=False)


def grid_cells(ds):
    longitude = np.asarray(ds["longitude"][:])
    latitude = np.asarray(ds["latitude"][:])
    dx = abs(longitude[1] - longitude[0]) / 2
    dy = abs(latitude[1] - latitude[0]) / 2
    project = Transformer.from_crs(4326, 6933, always_xy=True).transform
    x, y = np.meshgrid(longitude, latitude)
    left, bottom = project(x - dx, y - dy)
    right, top = project(x + dx, y + dy)
    return shapely.box(left.ravel(), bottom.ravel(), right.ravel(), top.ravel())


def aggregate(precipitation, boundaries, output, year_from, year_to):
    start = (year_from - RELEASE_START) * 12
    end = (year_to - RELEASE_START + 1) * 12
    months = [f"{i // 12 + RELEASE_START:04}-{i % 12 + 1:02}" for i in range(start, end)]
    with netCDF4.Dataset(precipitation) as ds:
        variable = ds["precipitation"]
        if (
            len(ds["Z1"]) != (RELEASE_END - RELEASE_START + 1) * 12
            or variable.dimensions != ("Z1", "latitude", "longitude")
            or variable.units != "mm"
        ):
            raise ValueError("Expected PISCOp v3.0 monthly grid for 1981–2025 in millimeters")
        if not np.array_equal(ds["Z1"][:], np.arange(1, 541)):
            raise ValueError("Unexpected month indices")
        rain = np.ma.asarray(variable[start:end]).filled(np.nan).reshape(len(months), -1)
        if np.any(rain[np.isfinite(rain)] < 0):
            raise ValueError("Negative precipitation")
        cells = grid_cells(ds)

    index = shapely.STRtree(cells)
    rows = []
    departments = dict(department_geometries(boundaries))
    if len(departments) != 25:
        raise ValueError("Expected 25 unique jurisdictions")
    for name, department in sorted(departments.items()):
        matching = index.query(department, predicate="intersects")
        weights = shapely.area(shapely.intersection(cells[matching], department))
        valid = np.isfinite(rain[:, matching])
        observed_area = valid @ weights
        totals = np.nan_to_num(rain[:, matching], nan=0) @ weights
        for month, total, area in zip(months, totals, observed_area):
            if area <= 0:
                raise ValueError(f"No PISCOp coverage for {name} {month}")
            rows.append(
                (name, month, f"{total / area:.6f}", f"{min(1, area / department.area):.6f}")
            )

    with output.open("w", newline="", encoding="utf-8") as stream:
        writer = csv.writer(stream, lineterminator="\n")
        writer.writerow(("departamento", "mes", "precipitacion_senamhi_mm", "cobertura_superficie"))
        writer.writerows(rows)
    print(f"{len(rows)} department-month records")
    print(next(row for row in rows if row[:2] == ("LA LIBERTAD", "2021-10")))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("precipitation", type=Path)
    parser.add_argument("boundaries", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    aggregate(args.precipitation, args.boundaries, args.output, 2020, 2021)
