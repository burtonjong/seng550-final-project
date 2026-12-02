"""Read local EIA-930 Balance and Subregion CSVs for both runners."""

import csv
import hashlib
import os
from collections import defaultdict
from datetime import date, datetime, timedelta
from pathlib import Path

from renewflow.eia import SERIES
from renewflow.replay import replay_path
from renewflow.transform import _parse_mwh

#extract helpers: read the raw EIA-930 CSVs.
#two file families:
#balance   CSVs: one row per authority-hour -> solar, wind, demand columns
#subregion CSVs: one row per zone-hour      -> demand for each load zone

#[skim] exact EIA-930 column names we read.
AUTHORITY = "Balancing Authority"
HOUR_END = "UTC Time at End of Hour"
ZONE = "Sub-Region"
DEMAND = "Demand (MW)"
FUEL = "Net Generation (MW) from {} {} Integrated Battery Storage"
COLUMNS = {metric: FUEL.format(metric.title(), "without") for metric in ("solar", "wind")}
COLUMNS["demand"] = DEMAND
BATTERY = tuple(FUEL.format(metric.title(), "with") for metric in ("solar", "wind"))
#the scope of the project: 4 balancing authorities and their 36 load zones.
#CISO = California ISO, ERCO = ERCOT (Texas), MISO = Midcontinent, PJM = Eastern US.
ZONES = {
    "CISO": ("PGAE", "SCE", "SDGE", "VEA"),
    "ERCO": ("EAST", "NCEN", "NRTH", "SCEN", "SOUT", "WEST"),
    "MISO": ("0001", "0004", "0006", "0027", "0035", "8910"),
    "PJM": ("AE", "AEP", "AP", "ATSI", "BC", "CE", "DAY", "DEOK", "DOM", "DPL", "DUQ",
            "EKPC", "JC", "ME", "PE", "PEP", "PL", "PN", "PS", "RECO"),
}
ZONE_SERIES = "subregional_demand"
ONE_HOUR = timedelta(hours=1)


#[skim] fingerprint one CSV: name, size, SHA-256. Stored in the manifest.
def describe_source(path: Path) -> dict:
    with path.open("rb") as source:
        return {
            "filename": path.name, "bytes": path.stat().st_size,
            "sha256": hashlib.file_digest(source, "sha256").hexdigest(),
        }


#[skim] find the manifest's CSVs under RENEWFLOW_CSV_DIR and do a quick size check.
def csv_paths(sources: tuple[dict, ...]) -> tuple[Path, ...]:
    root = Path(os.environ.get("RENEWFLOW_CSV_DIR") or "data")
    paths = tuple(replay_path(root, source["filename"]) for source in sources)
    for path, source in zip(paths, sources, strict=True):
        if path.stat().st_size != source["bytes"]:
            raise ValueError(f"{source['filename']}: CSV size differs from the benchmark manifest")
    return paths


#[skim] slower, full check: recompute SHA-256 and compare with the manifest.
def verify_sources(sources: tuple[dict, ...]) -> None:
    for path, source in zip(csv_paths(sources), sources, strict=True):
        if describe_source(path)["sha256"] != source["sha256"]:
            raise ValueError(f"{source['filename']}: CSV checksum differs from the benchmark manifest")


def collect_rows(
    paths: tuple[Path, ...], start: date, end: date, *,
    zones: dict[str, tuple[str, ...]] = ZONES, dates: set[date] | None = None,
) -> dict:
    """Scan both CSV families and retain only the selected authority, zone and UTC keys."""
    #result shape: records[(authority, day)] = {(code, hour): "value as text"}
    #code is "solar" / "wind" / "demand" for Balance rows, or a zone code like "PGAE".
    #the CSVs hold every US authority (~290 MB); we stream them row by row and keep only our slice.
    records = defaultdict(dict)
    kinds = set()
    for path in paths:
        with path.open(encoding="utf-8-sig", newline="") as source:
            reader = csv.reader(source)
            header = next(reader, [])
            columns = {name: index for index, name in enumerate(header)}
            #tell the two file types apart by their header: Subregion files have a "Sub-Region" column.
            is_zone = ZONE in columns
            #[skim] older files name the generation columns without the battery-storage suffix.
            balance = {
                metric: column if column in columns else column.removesuffix(" without Integrated Battery Storage")
                for metric, column in COLUMNS.items()
            }
            required = {AUTHORITY, HOUR_END, ZONE, DEMAND} if is_zone else {AUTHORITY, HOUR_END, *balance.values()}
            if not required <= columns.keys() or len(columns) != len(header):
                raise ValueError(f"{path.name}: unrecognized EIA-930 CSV header")
            kind = "subregion" if is_zone else "balance"
            kinds.add(kind)
            for row in reader:
                if not row:
                    continue
                location = f"{path.name}:{reader.line_num}"
                if len(row) != len(header):
                    raise ValueError(f"{location}: unexpected column count")
                #filter: skip authorities and zones outside our scope.
                authority = row[columns[AUTHORITY]].strip()
                if authority not in zones:
                    continue
                zone = row[columns[ZONE]].strip() if is_zone else None
                if is_zone and zone not in zones[authority]:
                    continue
                try:
                    hour_end = datetime.strptime(row[columns[HOUR_END]], "%m/%d/%Y %I:%M:%S %p")
                    if hour_end.minute or hour_end.second:
                        raise ValueError
                except ValueError:
                    raise ValueError(f"{location}: invalid UTC hour ending for {authority}") from None
                #EIA timestamps are hour-ENDING. The 00:00 reading covers 23:00-24:00 of the
                #previous day, so subtract one hour before deciding which UTC day the row belongs to.
                day = (hour_end - ONE_HOUR).date()
                if not start <= day < end or (dates is not None and day not in dates):
                    continue
                period = hour_end.isoformat(timespec="hours")
                #[skim] we only support "without battery storage" generation; a non-zero
                #"with battery storage" value would mean our numbers are incomplete, so fail.
                for column in BATTERY if not is_zone else ():
                    if column in columns:
                        value = row[columns[column]].strip()
                        if value and _parse_mwh(value) != 0:
                            raise ValueError(f"{location}: unsupported integrated-storage value for {authority} {period}")
                #store the value(s) from this row. The six-month files overlap at their edges,
                #so the same hour can appear twice: identical values are fine, different
                #values are a data error and stop the import.
                selected = {zone: DEMAND} if is_zone else balance
                for code, column in selected.items():
                    value = row[columns[column]].strip()
                    key = (code, period)
                    daily = records[authority, day]
                    if key in daily:
                        previous = daily[key]
                        numeric = _parse_mwh(value)
                        if value != previous and (numeric is None or numeric != _parse_mwh(previous)):
                            raise ValueError(f"{location}: conflicting overlap for {authority} {day} {code} {period}")
                    else:
                        daily[key] = value
    if kinds != {"balance", "subregion"} or not records:
        raise ValueError("provide both Balance and Subregion CSVs containing data in the requested range")
    return records


#package one authority-day into the JSON written to raw/{day}.json by Extract.
#the shape mimics the EIA API's JSON response (the project originally pulled from the API),
#which lets the same Transform code validate it.
def day_payload(day: date, authority: str, values: dict) -> dict:
    rows = defaultdict(list)
    zones = []
    for (code, period), value in sorted(values.items()):
        row = {"period": period, "value": value, "value-units": "megawatthours"}
        if code in SERIES:
            identifier, identifier_value = SERIES[code]
            rows[code].append(row | {"respondent": authority, identifier: identifier_value})
        else:
            zones.append(row | {"parent": authority, "subba": code})

    return {
        "utc_date": str(day), "frequency": "hourly",
        "series": {metric: {"response": {"data": rows[metric]}} for metric in SERIES},
        ZONE_SERIES: {"response": {"data": zones}},
    }
