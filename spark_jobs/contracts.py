"""Apply a YAML data contract to a DataFrame -> (valid rows, rejected rows).

Order of operations (each step is visible in the contract file):
1. aliases      renamed source fields mapped back (riderId -> rider_id)
2. missing cols declared-but-absent columns added as NULL (stable schema despite drift)
3. normalize    trim + upper/lower case
4. value_maps   known bad values corrected (DELIVERD -> DELIVERED)
5. try_cast     to the declared type; a value that fails to cast is a `bad_type` reject
                (Spark 4 runs in ANSI mode, where a plain cast would crash the job)
6. checks       required, allowed_values, custom rules (reject or flag)

Every reason a row fails is collected, not just the first, so quarantine shows
the full picture: e.g. "required:order_id,bad_type:event_ts".
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml
from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

CONTRACTS_DIR = Path(__file__).resolve().parent.parent / "contracts"
AUDIT_COLUMNS = ["_batch_id", "_ingested_at", "_source_system", "_source_file"]


@dataclass
class Contract:
    table: str
    bronze_path: str
    primary_key: list[str]
    columns: dict[str, dict]
    max_reject_pct: float = 5.0
    aliases: dict[str, str] = field(default_factory=dict)
    value_maps: dict[str, dict[str, str]] = field(default_factory=dict)
    rules: list[dict] = field(default_factory=list)
    scd2_tracked_columns: list[str] = field(default_factory=list)


def load_contract(name: str, directory: Path = CONTRACTS_DIR) -> Contract:
    raw = yaml.safe_load((directory / f"{name}.yml").read_text())
    return Contract(**raw)


def _normalize(col: Column, how: str | None) -> Column:
    if how == "upper":
        return F.upper(F.trim(col))
    if how == "lower":
        return F.lower(F.trim(col))
    return col


def _value_map(col: Column, mapping: dict[str, str]) -> Column:
    expr = col
    for bad, good in mapping.items():
        expr = F.when(col == F.lit(bad), F.lit(good)).otherwise(expr)
    return expr


def prepare(df: DataFrame, c: Contract) -> DataFrame:
    """Steps 1-4: aliases, missing columns, normalisation, value maps (still uncast)."""
    for alias, target in c.aliases.items():
        if alias in df.columns:
            df = (df.withColumn(target, F.coalesce(F.col(target), F.col(alias))) if target in df.columns
                  else df.withColumnRenamed(alias, target))
            if alias in df.columns:
                df = df.drop(alias)
    for name, spec in c.columns.items():
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast("string"))
        col = _normalize(F.col(name), spec.get("normalize"))
        if name in c.value_maps:
            col = _value_map(col, c.value_maps[name])
        df = df.withColumn(name, col)
    return df


def _non_null_array(cols: list[Column]) -> Column:
    return F.filter(F.array(*cols), lambda x: x.isNotNull()) if cols else F.array().cast("array<string>")


def apply_contract(df: DataFrame, c: Contract) -> tuple[DataFrame, DataFrame]:
    df = prepare(df, c)

    # checks that need the ORIGINAL (uncast) value: required + castability
    pre: list[Column] = []
    for name, spec in c.columns.items():
        pre.append(F.when(F.col(name).isNotNull() & F.col(name).try_cast(spec["type"]).isNull(), F.lit(f"bad_type:{name}")))
        if spec.get("required"):
            pre.append(F.when(F.col(name).isNull(), F.lit(f"required:{name}")))
    df = df.withColumn("_pre_reasons", _non_null_array(pre))
    df = df.select(*[F.col(n).try_cast(spec["type"]).alias(n) for n, spec in c.columns.items()],
                   *[F.col(n) for n in df.columns if n not in c.columns])

    # checks on the typed values
    post: list[Column] = []
    flags: list[Column] = []
    for name, spec in c.columns.items():
        if spec.get("allowed_values"):
            ok = F.col(name).isin(spec["allowed_values"]) | F.col(name).isNull()
            post.append(F.when(~ok, F.lit(f"not_allowed:{name}")))
    for rule in c.rules:
        passed = F.coalesce(F.expr(rule["expr"]), F.lit(False))
        (flags if rule.get("action") == "flag" else post).append(F.when(~passed, F.lit(rule["name"])))

    df = (df.withColumn("_rule_failed", F.concat_ws(",", F.concat(F.col("_pre_reasons"), _non_null_array(post))))
            .withColumn("dq_flags", F.concat_ws(",", _non_null_array(flags)))
            .drop("_pre_reasons"))
    keep = list(c.columns) + [a for a in AUDIT_COLUMNS if a in df.columns] + ["dq_flags"]
    valid = df.where(F.col("_rule_failed") == "").select(*keep)
    rejected = df.where(F.col("_rule_failed") != "").withColumnRenamed("_rule_failed", "rule_failed")
    return valid, rejected
