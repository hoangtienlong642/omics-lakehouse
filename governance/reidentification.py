"""Re-identification risk of the clinical table as each role sees it (k-anonymity, l-diversity).

The masks of governance/policy.yaml coarsen quasi-identifiers (age in decades, diagnosis year in
5-year bins) but keep sex, race, ethnicity and cancer type in clear. Whether that is enough is a
number, not an opinion: group people by the quasi-identifiers a viewer sees; a person in a group of
size k is indistinguishable from k-1 others. Small groups (k < 5) are the re-identifiable ones.
l-diversity adds: a group whose members all share the same vital status gives that status away
even when k is large.

Inputs (either):
  --landing PATH   the landing zip (data/bucket-landing.zip) or a folder of Xena *.clinical.tsv.gz:
                   offline, no stack; the same parsing and NULL rules as silver.clinical (dbt).
  --trino USER     read iceberg.silver.clinical through Trino as USER (masks already applied by Trino).
Output: a markdown report (stdout or --out) and, with --json, the numbers per scenario.

    python -m governance.reidentification --landing data/bucket-landing.zip --out report.md
"""
from __future__ import annotations

import argparse
import csv
import gzip
import io
import json
import math
import re
import statistics
import sys
import zipfile
from collections import defaultdict
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Callable, Iterable

from governance.policy import load_policy, catalog

CLINICAL = "silver.clinical"
SENSITIVE = "vital_status"            # attribute checked for l-diversity (visible to every masked role)
THRESHOLDS = (2, 5, 11)               # k < 2: unique; 5: common rule of thumb; 11: CMS small-cell rule
# Same spellings of "no value" as dbt/omics/macros/null_if_unknown.sql.
NULLS = {"", "--", "na", "n/a", "nan", "not reported", "unknown", "not available", "[not available]", "[unknown]",
         "[not evaluated]", "not evaluated", "[discrepancy]", "unknown tumor status"}
# silver.clinical column <- Xena clinical field (dbt/omics/models/silver/clinical.sql)
FIELDS = {
    "gender": "gender.demographic",
    "race": "race.demographic",
    "ethnicity": "ethnicity.demographic",
    "vital_status": "vital_status.demographic",
    "age_at_diagnosis_years": "age_at_earliest_diagnosis_in_years.diagnoses.xena_derived",
    "age_at_index": "age_at_index.demographic",
    "year_of_diagnosis": "year_of_diagnosis.diagnoses",
}
NUMERIC = {"age_at_diagnosis_years": float, "age_at_index": int, "year_of_diagnosis": int}
PARTICIPANT = re.compile(r"^(TCGA-[A-Z0-9]{2}-[A-Z0-9]{4})")


# Python twins of the SQL techniques in governance/policy.yaml (a test keeps the two lists equal).
def _int_div(step: int) -> Callable:
    return lambda v: None if v is None else int(v / step) * step          # Trino integer '/' truncates


TECHNIQUES: dict[str, Callable | None] = {
    "pseudonym_participant": None,     # identifiers are not quasi-identifiers: never grouped on
    "pseudonym_sample": None,
    "decade_floor": lambda v: None if v is None else math.floor(v / 10) * 10,
    "decade_int": _int_div(10),
    "five_year_bin": _int_div(5),
    "keep": lambda v: v,
}
# Coarser generalisations, only for the candidate scenarios (not in the policy yet).
CANDIDATE_TECHNIQUES: dict[str, Callable] = {
    "ten_year_bin": _int_div(10),
    "twenty_year_band": _int_div(20),
}


# ---------------------------------------------------------------- input

def _clean(value: str | None) -> str | None:
    if value is None or value.strip().lower() in NULLS:
        return None
    return value.strip()


def _typed(column: str, value: str | None):
    value = _clean(value)
    if value is None or column not in NUMERIC:
        return value
    try:
        return NUMERIC[column](float(value))
    except ValueError:
        return None


def parse_clinical(handle: io.TextIOBase, project_id: str) -> list[dict]:
    """One Xena clinical file -> silver.clinical-like rows (one per sample, first non-empty value wins)."""
    rows: dict[str, dict] = {}
    for rec in csv.DictReader(handle, delimiter="\t"):
        sample = rec.get("sample")
        if not sample:
            continue
        row = rows.setdefault(sample, {"sample_id": sample, "project_id": project_id,
                                       "participant_id": (m.group(1) if (m := PARTICIPANT.match(sample)) else None)})
        for column, fld in FIELDS.items():
            if row.get(column) is None:
                row[column] = _typed(column, rec.get(fld))
    return list(rows.values())


def from_landing(path: Path) -> list[dict]:
    rows: list[dict] = []
    if path.is_dir():
        files = [(p.name, p.read_bytes) for p in sorted(path.rglob("*.clinical.tsv.gz"))]
    else:
        archive = zipfile.ZipFile(path)
        files = [(Path(n).name, (lambda n=n: archive.read(n))) for n in sorted(archive.namelist())
                 if n.endswith(".clinical.tsv.gz")]
    if not files:
        raise SystemExit(f"no *.clinical.tsv.gz under {path}")
    for name, read in files:
        project = name.split(".")[0]
        with gzip.open(io.BytesIO(read()), "rt", encoding="utf-8", newline="") as handle:
            rows += parse_clinical(handle, project)
    return rows


def from_trino(user: str) -> list[dict]:
    from tests.helpers import trino_connect

    columns = ["participant_id", "project_id", *FIELDS]
    cur = trino_connect(user).cursor()
    cur.execute(f"SELECT {', '.join(columns)} FROM iceberg.silver.clinical")
    return [dict(zip(columns, r)) for r in cur.fetchall()]


# ---------------------------------------------------------------- measures

@dataclass(frozen=True)
class Scenario:
    name: str
    description: str
    view: dict[str, str]               # quasi-identifier column -> technique applied before grouping


@dataclass(frozen=True)
class Risk:
    scenario: str
    quasi_identifiers: list[str]
    people: int
    groups: int
    k_min: int
    k_median: float
    pct_below: dict[int, float]        # threshold -> % of people in a group smaller than it
    pct_single_status: float           # % of people in groups (k >= 2) where every vital status is the same


def people(rows: Iterable[dict]) -> list[dict]:
    """One row per participant: a tumor and a normal sample of the same person share their demographics."""
    seen: dict[str, dict] = {}
    for row in rows:
        key = row.get("participant_id") or row.get("sample_id")
        seen.setdefault(key, row)
    return list(seen.values())


def measure(rows: list[dict], scenario: Scenario) -> Risk:
    groups: dict[tuple, list[dict]] = defaultdict(list)
    apply = {**TECHNIQUES, **CANDIDATE_TECHNIQUES}
    for row in rows:
        key = tuple(apply[t](row.get(c)) for c, t in scenario.view.items())
        groups[key].append(row)
    size_of = {k: len(v) for k, v in groups.items()}
    sizes = [size_of[k] for k, v in groups.items() for _ in v]          # per person: size of their group
    n = len(sizes)
    single = sum(len(v) for v in groups.values()
                 if len(v) >= 2 and len({r.get(SENSITIVE) for r in v}) == 1)
    return Risk(scenario.name, list(scenario.view), n, len(groups), min(sizes), statistics.median(sizes),
                {t: round(100 * sum(s < t for s in sizes) / n, 2) for t in THRESHOLDS}, round(100 * single / n, 2))


def scenarios() -> list[Scenario]:
    """What each viewer sees, read from the policy, plus coarser candidates to compare against."""
    policy = load_policy()
    table = catalog(policy)[CLINICAL]
    qi = {c.name: c.mask for c in table.columns if c.classification == "quasi_identifier"}
    unmasked = {c: "keep" for c in qi}
    masked = dict(qi)
    no_year = {c: t for c, t in masked.items() if c != "year_of_diagnosis"}
    one_age = {c: t for c, t in no_year.items() if c != "age_at_diagnosis_years"}   # same fact, twice
    hide = ("race", "ethnicity", "year_of_diagnosis", "age_at_diagnosis_years")
    return [
        Scenario("clear", "bioinformatician: every quasi-identifier exactly as recorded", unmasked),
        Scenario("policy_masked", "analyst / data_steward today: ages in decades, diagnosis year in 5-year bins",
                 masked),
        Scenario("masked_without_year", "candidate: as today, diagnosis year hidden", no_year),
        Scenario("masked_one_age_no_year", "candidate: one age column only, diagnosis year hidden", one_age),
        Scenario("masked_no_race_ethnicity", "candidate: as today, race and ethnicity hidden",
                 {c: t for c, t in masked.items() if c not in ("race", "ethnicity")}),
        Scenario("masked_year_10", "candidate: as today, diagnosis year in 10-year bins",
                 {**masked, "year_of_diagnosis": "ten_year_bin"} if "year_of_diagnosis" in masked else masked),
        Scenario("recommended", "candidate: cancer type, sex, age in decades only (race, ethnicity, diagnosis "
                 "year and the second age column hidden)", {c: t for c, t in masked.items() if c not in hide}),
        Scenario("recommended_age_20", "candidate: as recommended, age in 20-year bands",
                 {c: ("twenty_year_band" if c == "age_at_index" else t) for c, t in masked.items() if c not in hide}),
    ]


# ---------------------------------------------------------------- report

def report(rows: list[dict], source: str) -> tuple[str, list[Risk]]:
    persons = people(rows)
    risks = [measure(persons, s) for s in scenarios()]
    by_name = {s.name: s for s in scenarios()}
    out = ["# Re-identification risk of silver.clinical", "",
           f"Source: {source}. {len(rows):,} clinical rows, **{len(persons):,} people** (one row per participant).",
           "k = size of the group of people sharing the same quasi-identifier values. "
           f"l-diversity on `{SENSITIVE}`: a group where everybody has the same status reveals it.", "",
           "| Scenario | Quasi-identifiers | Groups | k min | k median | % k<2 (unique) | % k<5 | % k<11 "
           f"| % same {SENSITIVE} |", "|---|---|---|---|---|---|---|---|---|"]
    for r in risks:
        qi = ", ".join(f"{c} ({t})" if t != "keep" else c for c, t in by_name[r.scenario].view.items())
        out.append(f"| `{r.scenario}` | {qi} | {r.groups:,} | {r.k_min} | {r.k_median:g} | {r.pct_below[2]} | "
                   f"{r.pct_below[5]} | {r.pct_below[11]} | {r.pct_single_status} |")
    out += ["", "Scenarios:", *[f"- `{s.name}`: {s.description}" for s in scenarios()], ""]
    return "\n".join(out) + "\n", risks


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--landing", type=Path, help="landing zip or folder of *.clinical.tsv.gz")
    source.add_argument("--trino", metavar="USER", help="read silver.clinical through Trino as USER")
    parser.add_argument("--out", type=Path)
    parser.add_argument("--json", type=Path, help="also write the numbers as JSON")
    args = parser.parse_args(argv)
    rows = from_landing(args.landing) if args.landing else from_trino(args.trino)
    text, risks = report(rows, str(args.landing) if args.landing else f"Trino as {args.trino}")
    if args.json:
        args.json.write_text(json.dumps([asdict(r) for r in risks], indent=2))
    if args.out:
        args.out.write_text(text)
    else:
        sys.stdout.write(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
