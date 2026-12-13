"""Delta Lake writes: upsert (MERGE), insert-if-new, SCD Type 2, quarantine.

All writes are idempotent: running the same batch twice gives the same table.
"""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def _is_delta(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return DeltaTable.isDeltaTable(spark, path)


def upsert(spark: SparkSession, df: DataFrame, path: str, keys: list[str], newer_than: str | None = None) -> None:
    """MERGE on keys. With `newer_than`, an incoming row only overwrites a target row
    that is older, so a replayed or late batch can never move a row backwards in time."""
    from delta.tables import DeltaTable

    if not _is_delta(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    merge = DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
    merge = merge.whenMatchedUpdateAll(condition=f"s.{newer_than} > t.{newer_than}" if newer_than else None)
    merge.whenNotMatchedInsertAll().execute()


def insert_new(spark: SparkSession, df: DataFrame, path: str, keys: list[str]) -> None:
    """Append-only facts (events): insert rows whose key is not in the table yet."""
    from delta.tables import DeltaTable

    if not _is_delta(spark, path):
        df.write.format("delta").mode("overwrite").save(path)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond).whenNotMatchedInsertAll().execute()


def with_row_hash(df: DataFrame, tracked: list[str]) -> DataFrame:
    return df.withColumn("row_hash", F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("~"))
                                                               for c in tracked]), 256))


def scd2_merge(spark: SparkSession, incoming: DataFrame, path: str, key: str, tracked: list[str],
               effective_col: str = "updated_at") -> dict:
    """SCD Type 2 with a single MERGE (the "staged updates" pattern).

    For every key whose tracked attributes changed we need TWO actions:
    close the current version AND insert a new one. A MERGE row can do only one,
    so each changed row is sent twice:
      * merge_key = key  -> matches the current version -> UPDATE (close it)
      * merge_key = NULL -> matches nothing            -> INSERT (new version)
    Brand-new keys match nothing and are inserted. Unchanged rows match with the
    same hash and are left alone.
    """
    from delta.tables import DeltaTable

    incoming = with_row_hash(incoming, tracked)
    new_versions = (incoming.withColumn("valid_from", F.col(effective_col))
                    .withColumn("valid_to", F.lit(None).cast("timestamp"))
                    .withColumn("is_current", F.lit(True)))
    if not _is_delta(spark, path):
        new_versions.write.format("delta").mode("overwrite").save(path)
        return {"inserted": new_versions.count(), "closed": 0}

    target = DeltaTable.forPath(spark, path)
    current = target.toDF().where("is_current").select(key, F.col("row_hash").alias("_cur_hash"))
    changed = (new_versions.join(current, key)
               .where(F.col("row_hash") != F.col("_cur_hash")).drop("_cur_hash"))
    staged = (changed.withColumn("merge_key", F.lit(None).cast(incoming.schema[key].dataType))
              .unionByName(new_versions.withColumn("merge_key", F.col(key))))

    insert_values = {c: f"s.{c}" for c in new_versions.columns}
    (target.alias("t")
     .merge(staged.alias("s"), f"t.{key} = s.merge_key AND t.is_current = true")
     .whenMatchedUpdate(condition="t.row_hash <> s.row_hash",
                        set={"is_current": "false", "valid_to": f"s.{effective_col}"})
     .whenNotMatchedInsert(values=insert_values)
     .execute())
    n_changed = changed.count()
    return {"closed": n_changed, "inserted": n_changed}


def write_quarantine(rejected: DataFrame, path: str) -> int:
    """Rejected rows as strings (schema-proof), overwritten per batch -> idempotent."""
    n = rejected.count()
    if n:
        rejected.select(*[F.col(c).cast("string") for c in rejected.columns]) \
            .coalesce(1).write.mode("overwrite").parquet(path)
    return n
