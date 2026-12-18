"""Masking policy as code: classifications (dbt column meta) + role policy (governance/policy.yaml)
-> Trino column rules for the protected tables.

    classification of a column   dbt/omics/models/**/schema*.yml   config.meta.classification (+ mask technique)
    decision per role and class  governance/policy.yaml            roles.<role>.<class> = allow | mask | deny
    enforcement                  infra/trino/etc/rules.json        rendered by `make trino-secrets`

The compiler fails closed: anything it cannot decide raises PolicyError, so rules.json is never
written with a hole in it. Pure Python (PyYAML only), testable without the stack.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
POLICY_FILE = ROOT / "governance" / "policy.yaml"
DBT_MODELS = ROOT / "dbt" / "omics" / "models"
# dbt folder -> Trino schema (dbt_project.yml: +schema per folder, generate_schema_name keeps it as is)
DBT_LAYERS = ("silver", "gold")
ACTIONS = ("allow", "mask", "deny")
GENERATED_MARKER = "_generated_from"
# Column names that hold a person's identity wherever they appear; each one must be classified.
IDENTIFIER_NAME = re.compile(r"(^|_)(participant_id|sample_id|sample_barcode|barcode|patient_id)$")


class PolicyError(ValueError):
    """The policy cannot be compiled without guessing; the message says what to fix."""


@dataclass(frozen=True)
class Column:
    name: str
    classification: str | None = None
    mask: str | None = None            # technique name from policy.yaml `techniques`


@dataclass
class Table:
    name: str                          # "<schema>.<table>"
    columns: list[Column] = field(default_factory=list)
    source: str = ""                   # where the classification was read
    complete: bool = True              # False for external tables: only sensitive columns are listed

    def column(self, name: str) -> Column | None:
        return next((c for c in self.columns if c.name == name), None)


@dataclass
class Policy:
    classes: dict[str, str]
    techniques: dict[str, str | None]
    roles: dict[str, dict[str, str]]
    protected_tables: list[str]
    external_tables: dict[str, dict[str, dict]]


def load_policy(path: Path = POLICY_FILE) -> Policy:
    raw = yaml.safe_load(path.read_text())
    policy = Policy(classes=raw["classes"], techniques=raw["techniques"], roles=raw["roles"],
                    protected_tables=list(raw.get("protected_tables", [])),
                    external_tables=raw.get("external_tables", {}) or {})
    validate_policy(policy)
    return policy


def validate_policy(policy: Policy) -> None:
    for role, decisions in policy.roles.items():
        missing = set(policy.classes) - set(decisions)
        if missing:
            raise PolicyError(f"role {role!r} has no decision for class(es) {sorted(missing)}")
        unknown = set(decisions) - set(policy.classes)
        if unknown:
            raise PolicyError(f"role {role!r} decides unknown class(es) {sorted(unknown)}")
        bad = {c: a for c, a in decisions.items() if a not in ACTIONS}
        if bad:
            raise PolicyError(f"role {role!r}: actions must be one of {ACTIONS}, got {bad}")
    for name, sql in policy.techniques.items():
        if sql is not None and "{col}" not in sql:
            raise PolicyError(f"technique {name!r} does not use {{col}}")


# ---------------------------------------------------------------- classification catalog

def _column_meta(col: dict) -> dict:
    """dbt >= 1.10 reads column meta from `config.meta`; the older top-level `meta` is accepted too."""
    return {**(col.get("meta") or {}), **((col.get("config") or {}).get("meta") or {})}


def dbt_tables(models_dir: Path = DBT_MODELS) -> dict[str, Table]:
    tables: dict[str, Table] = {}
    for layer in DBT_LAYERS:
        for path in sorted((models_dir / layer).glob("*.yml")):
            doc = yaml.safe_load(path.read_text()) or {}
            for model in doc.get("models", []) or []:
                cols = []
                for col in model.get("columns", []) or []:
                    meta = _column_meta(col)
                    cols.append(Column(col["name"], meta.get("classification"), meta.get("mask")))
                source = str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path)
                tables[f"{layer}.{model['name']}"] = Table(f"{layer}.{model['name']}", cols, source)
    return tables


def catalog(policy: Policy, models_dir: Path = DBT_MODELS) -> dict[str, Table]:
    """Every table the policy knows about, dbt models plus the external ones."""
    tables = dbt_tables(models_dir)
    for name, cols in policy.external_tables.items():
        if name in tables:
            raise PolicyError(f"{name} is a dbt model: classify it in its schema.yml, not in policy.yaml")
        tables[name] = Table(name, [Column(c, m.get("classification"), m.get("mask")) for c, m in cols.items()],
                             "governance/policy.yaml", complete=False)
    return tables


def unclassified_identifiers(tables: dict[str, Table]) -> list[str]:
    """Identifier-looking columns with no classification: the masks cannot protect what nobody labelled."""
    return sorted(f"{t.name}.{c.name}" for t in tables.values() for c in t.columns
                  if IDENTIFIER_NAME.search(c.name) and not c.classification)


# ---------------------------------------------------------------- compile to Trino rules

def _mask_entry(policy: Policy, table: Table, col: Column, action: str) -> dict | None:
    if action == "allow":
        return None
    if action == "deny":
        return {"name": col.name, "allow": False}
    if col.mask is None:
        raise PolicyError(f"{table.name}.{col.name} ({col.classification}) must be masked but has no `mask` "
                          f"technique in {table.source}; use `mask: keep` to leave it in clear on purpose")
    if col.mask not in policy.techniques:
        raise PolicyError(f"{table.name}.{col.name}: unknown mask technique {col.mask!r}")
    sql = policy.techniques[col.mask]
    return None if sql is None else {"name": col.name, "mask": sql.replace("{col}", col.name)}


def compile_rules(policy: Policy | None = None, models_dir: Path = DBT_MODELS) -> list[dict]:
    """Trino `tables` rules (one per role and protected table) granting SELECT with masks."""
    policy = policy or load_policy()
    tables = catalog(policy, models_dir)
    rules = []
    for role, decisions in policy.roles.items():
        for name in policy.protected_tables:
            table = tables.get(name)
            if table is None:
                raise PolicyError(f"protected table {name} is neither a dbt model nor in external_tables")
            if not table.complete:
                raise PolicyError(f"protected table {name} must be fully classified (a dbt model)")
            unclassified = [c.name for c in table.columns if not c.classification]
            if unclassified:
                raise PolicyError(f"{name}: columns without classification in {table.source}: {unclassified}")
            unknown = {c.classification for c in table.columns} - set(policy.classes)
            if unknown:
                raise PolicyError(f"{name}: unknown classification(s) {sorted(unknown)}")
            columns = [e for c in table.columns
                       if (e := _mask_entry(policy, table, c, decisions[c.classification])) is not None]
            schema, tbl = name.split(".")
            rules.append({"user": role, "catalog": "iceberg", "schema": schema, "table": tbl,
                          "privileges": ["SELECT"], "columns": columns})
    return rules


def expand_template(template: dict, generated: list[dict]) -> dict:
    """Replace the marker object in the template's `tables` list with the generated rules, in place.
    The marker sits before the broad per-role rules, so the column rules match first (first match wins)."""
    tables = template.get("tables", [])
    at = [i for i, r in enumerate(tables) if GENERATED_MARKER in r]
    if len(at) != 1:
        raise PolicyError(f"rules template needs exactly one {{\"{GENERATED_MARKER}\": ...}} entry in `tables`")
    template["tables"] = tables[:at[0]] + generated + tables[at[0] + 1:]
    return template
