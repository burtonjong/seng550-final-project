"""Build immutable replay manifests from local EIA-930 CSV files."""

import argparse
import csv
import json
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from renewflow.batch import START_DATE, normalize_batch_rows, read_batch_replay, replay_cohorts
from renewflow.eia import SERIES
from renewflow.eia930_csv import ZONES, collect_rows, day_payload, describe_source
from renewflow.replay import snapshot_rows
from renewflow.transform import ValidationError

ONE_DAY = timedelta(days=1)

#data prep (step 2 in docs/BENCHMARKS.md). Run ONCE before any benchmark.
#input:  the 8 downloaded EIA-930 CSVs in data/ (Balance + Subregion, 2024-2025).
#output: replay/manifest.json, the single "contract" both runners read:
#- which CSV files to use (+ size and SHA-256 so nobody can swap the data)
#- which UTC days are usable (complete for ALL four authorities)
#- the workload sizes ("cohorts") to benchmark: 1, 7, 30, ... days
#the manifest only lists days; it does not copy the data. Each runner re-reads the CSVs itself.


def import_csv(
    input_dir: Path, output: Path, start: date, end: date | None = None, *,
    extra_cohorts: tuple[int, ...] = (),
) -> dict:
    #[skim] argument sanity checks: only completed UTC days, start before end.
    extra_cohorts = tuple(sorted(set(extra_cohorts)))
    today = datetime.now(UTC).date()
    if end is not None and end > today:
        raise ValueError("choose completed UTC days")
    if start >= (end or today):
        raise ValueError("end date must be later than start date")
    paths = tuple(sorted(input_dir.glob("*.csv")))
    #fingerprint every CSV (filename, byte size, SHA-256) so the benchmark can prove
    #both runners used exactly the same input files.
    sources = [describe_source(path) for path in paths]
    #[skim] with no --end-date, scan the CSVs once to find the last day that has data.
    records = None if end is not None else collect_rows(paths, start, today)
    stop = end if end is not None else max(day for _, day in records) + ONE_DAY
    #[skim] re-running with identical inputs returns the existing manifest instead of
    #overwriting it; anything else refuses to touch an existing directory.
    if output.exists():
        manifest = output / "manifest.json"
        if manifest.is_file():
            saved = json.loads(manifest.read_text(encoding="utf-8"))
            if (
                isinstance(saved, dict) and saved.get("version") == 2 and saved.get("source_files") == sources
                and saved.get("requested_start_date") == str(start) and saved.get("requested_end_date") == str(stop)
                and saved.get("subregions") == {authority: list(zones) for authority, zones in ZONES.items()}
                and saved.get("extra_cohorts", []) == list(extra_cohorts)
                and isinstance(saved.get("cohort_observations"), dict)
            ):
                read_batch_replay(manifest)
                return saved
        raise ValueError("existing directory does not contain a matching benchmark manifest; choose a new output directory")
    #read the CSVs (eia930_csv.collect_rows) for the whole date range.
    if records is None:
        records = collect_rows(paths, start, stop)
    #decide which days are usable. A day is "complete" for an authority only if it passes
    #the SAME validation the pipeline's Transform stage uses (normalize_batch_rows):
    #all 24 hours present for solar, wind, demand and every load zone, numeric values, etc.
    #days that fail are recorded in `exclusions` with the reason.
    dates = [start + timedelta(days=index) for index in range((stop - start).days)]
    coverage = {}
    shared = set(dates)
    for authority in ZONES:
        complete, exclusions = set(), {}
        for day in dates:
            label = day.isoformat()
            values = records.get((authority, day))
            if not values:
                exclusions[label] = "no selected observations"
                continue
            try:
                payload = day_payload(day, authority, values)
                rows = snapshot_rows(payload, include_subregions=True)
                normalize_batch_rows(rows, day, authority, ZONES[authority])
            except ValidationError as error:
                exclusions[label] = str(error)
                continue
            complete.add(day)
        coverage[authority] = {"complete_days": len(complete), "exclusions": exclusions}
        #keep only days that are complete for EVERY authority, so all four chains
        #always process the same days. For 2024-2025 this leaves 700 of 731 days.
        shared.intersection_update(complete)
    if not shared:
        raise ValueError("the four authorities have no shared complete UTC days")
    selected = sorted(shared)
    #workload sizes: always 1, 7, 30 and "all available days" (700), plus any --extra-cohort (334).
    cohorts = list(replay_cohorts(len(selected), extra_cohorts))
    result = {
        "version": 2, "source_files": sources, "authorities": list(ZONES),
        "requested_start_date": str(start), "requested_end_date": str(stop),
        "start_date": str(selected[0]), "utc_dates": [str(day) for day in selected],
        "cohorts": cohorts, "subregions": ZONES,
        **({"extra_cohorts": extra_cohorts} if extra_cohorts else {}),
        "excluded_utc_dates": [str(day) for day in dates if day not in shared],
        "coverage": coverage,
        #expected observation count per workload:
        #days * 24 hours * (3 series per authority * 4 authorities + 36 zones)
        #= days * 1,152  ->  1 day = 1,152, 700 days = 806,400.
        "cohort_observations": {
            str(size): size * 24 * sum(len(SERIES) + len(zones) for zones in ZONES.values())
            for size in cohorts
        },
    }
    #[skim] write to a temp directory and rename it into place, so a crash never
    #leaves a half-written manifest behind.
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as scratch:
        directory = Path(scratch) / "replay"
        directory.mkdir()
        (directory / "manifest.json").write_text(json.dumps(result, indent=2) + "\n")
        directory.rename(output)
    return result


#[skim] command-line wrapper: parse flags, call import_csv, print observations per workload.
def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input-dir", type=Path, default=Path("data"))
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--start-date", type=date.fromisoformat, default=START_DATE)
    parser.add_argument("--end-date", type=date.fromisoformat, help="exclusive UTC end")
    # Accept the previous benchmark command now that this is the only import mode.
    parser.add_argument("--manifest-only", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument(
        "--extra-cohort", type=int, action="append", default=[],
        help="add a benchmark workload of N complete UTC days (repeatable)",
    )
    args = parser.parse_args()
    try:
        result = import_csv(
            args.input_dir, args.output_dir, args.start_date, args.end_date,
            extra_cohorts=tuple(args.extra_cohort),
        )
    except (KeyError, OSError, TypeError, ValueError, csv.Error) as error:
        parser.exit(1, f"{error}\n")
    print(f"Manifest ready at {args.output_dir / 'manifest.json'}")
    for size, count in result["cohort_observations"].items():
        print(f"{size} UTC days | {count:,} observations")


if __name__ == "__main__":
    main()
