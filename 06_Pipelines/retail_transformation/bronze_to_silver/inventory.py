# Reads inventory records from the bronze table, validates and standardizes
# them, keeps one current stock record per product and store in silver, and
# sends every invalid or conflicting record to a quarantine table.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from bronze_to_silver.silver_utils import clean_string, try_cast, lookup_map, canonical, failed_rules

SOURCE_TABLE = "retail_q.postgres_bronze.inventory"                # raw input table
TARGET_TABLE = "retail_q.retail_silver.inventory"                   # cleaned output
QUARANTINE_TABLE = "retail_q.retail_silver.inventory_quarantine"    # invalid records
PRODUCT_TABLE = "retail_q.retail_silver.product_catalog"            # reference table

# ---------------------------------------------------------------------------
# Rule configuration. Edit these values to allow new warehouse locations
# or name corrections without touching the logic below.
# ---------------------------------------------------------------------------

# Approved warehouse locations; unknown values are rejected, never guessed.
ALLOWED_WAREHOUSES = [
    "North Warehouse", "West Warehouse", "South Warehouse",
    "East Warehouse", "Central Warehouse",
]

# Equivalent warehouse values rewritten to the approved name, matched
# ignoring case and extra spaces (lower-case key).
WAREHOUSE_SYNONYMS = {}

# Business rule: reject stock updates timestamped in the future.
REJECT_FUTURE_STOCK_UPDATES = True

# Columns of the raw bronze record, in output order. The cleaned values
# keep the same names in silver.
RAW_COLUMNS = [
    "inventory_id", "product_id", "store_id", "stock_quantity",
    "reorder_level", "warehouse_location", "last_stock_update",
]

WAREHOUSE_MAP = lookup_map({w.lower(): w for w in ALLOWED_WAREHOUSES})
SYNONYM_MAP = lookup_map(WAREHOUSE_SYNONYMS)


# Step 1: standardize every field. IDs are upper-cased, warehouses are
# canonicalized, numbers and timestamps are safely cast. The untouched raw
# record is preserved for the quarantine table.
@dp.temporary_view(
    name="inventory_standardized",
    comment="Bronze records with standardized values and the raw record",
)
def inventory_standardized():
    raw = spark.read.table(SOURCE_TABLE)

    warehouse = canonical(canonical(clean_string("warehouse_location"), SYNONYM_MAP), WAREHOUSE_MAP)

    return raw.select(
        F.struct(*RAW_COLUMNS).alias("raw_record"),  # original values, untouched
        F.upper(clean_string("inventory_id")).alias("inventory_id"),
        F.upper(clean_string("product_id")).alias("product_id"),
        F.upper(clean_string("store_id")).alias("store_id"),
        try_cast("stock_quantity", "INT").alias("stock_quantity"),
        try_cast("reorder_level", "INT").alias("reorder_level"),
        warehouse.alias("warehouse_location"),
        # Timestamps are preserved as UTC timestamps.
        try_cast("last_stock_update", "TIMESTAMP").alias("last_stock_update"),
    )


# Step 2: apply every validation rule and record ALL failures per record.
@dp.temporary_view(
    name="inventory_screened",
    comment="Bronze records with all validation failures captured",
)
def inventory_screened():
    # Rule: exact duplicate records (identical raw records) are removed.
    df = spark.read.table("inventory_standardized").dropDuplicates(["raw_record"])

    # Referential integrity: a product must exist in the silver catalog.
    # Only current versions count (__END_AT IS NULL in SCD Type 2 history;
    # the snapshot-style table has no such column yet), and the distinct
    # product list keeps history from duplicating joined rows. Store ids
    # are format-checked only until a silver store table exists.
    products = spark.read.table(PRODUCT_TABLE)
    if "__END_AT" in products.columns:
        products = products.filter(F.col("__END_AT").isNull())
    df = df.join(
        products.select("product_id").distinct().withColumn("_product_known", F.lit(True)),
        on="product_id",
        how="left",
    )

    raw = F.col("raw_record").getField
    df = df.withColumn("_row_rules", failed_rules([
        # Rule: a value is present but cannot be converted.
        ("invalid_stock_quantity_type", raw("stock_quantity").isNotNull() & F.col("stock_quantity").isNull()),
        ("invalid_reorder_level_type", raw("reorder_level").isNotNull() & F.col("reorder_level").isNull()),
        ("invalid_last_stock_update_type", raw("last_stock_update").isNotNull() & F.col("last_stock_update").isNull()),
        # Rule: mandatory values.
        ("missing_inventory_id", F.col("inventory_id").isNull()),
        ("missing_product_id", F.col("product_id").isNull()),
        ("missing_store_id", F.col("store_id").isNull()),
        ("missing_stock_quantity", raw("stock_quantity").isNull()),
        ("missing_reorder_level", raw("reorder_level").isNull()),
        ("missing_warehouse_location", F.col("warehouse_location").isNull()),
        ("missing_last_stock_update", raw("last_stock_update").isNull()),
        # Rule: id formats (INV0001, P0001, S001).
        ("invalid_inventory_id_format", F.col("inventory_id").isNotNull() & ~F.col("inventory_id").rlike("^INV\\d{4}$")),
        ("invalid_product_id_format", F.col("product_id").isNotNull() & ~F.col("product_id").rlike("^P\\d{4}$")),
        ("invalid_store_id_format", F.col("store_id").isNotNull() & ~F.col("store_id").rlike("^S\\d{3}$")),
        # Rule: the product must exist in the silver catalog.
        ("unknown_product_id", F.col("product_id").isNotNull() & F.col("_product_known").isNull()),
        # Rule: quantities are non-negative integers (zero allowed).
        ("invalid_stock_quantity", F.col("stock_quantity").isNotNull() & (F.col("stock_quantity") < 0)),
        ("invalid_reorder_level", F.col("reorder_level").isNotNull() & (F.col("reorder_level") < 0)),
        # Rule: only approved warehouse locations pass.
        ("invalid_warehouse_location", F.col("warehouse_location").isNotNull() & ~F.col("warehouse_location").isin(ALLOWED_WAREHOUSES)),
        # Rule: stock updates in the future are rejected by default.
        ("future_stock_update", F.lit(REJECT_FUTURE_STOCK_UPDATES) & F.col("last_stock_update").isNotNull() & (F.col("last_stock_update") > F.current_timestamp())),
    ]))

    # Records that fail a row-level rule never reach the silver checks.
    row_invalid = df.filter(F.size("_row_rules") > 0)
    row_valid = df.filter(F.size("_row_rules") == 0)

    # Rule: conflicting records for the same product and store. The newest
    # last_stock_update wins when it is unambiguous; superseded records are
    # quarantined, and ambiguous conflicts quarantine the whole pair.
    w_pair = Window.partitionBy("product_id", "store_id")
    pairs = (
        row_valid.withColumn("_pair_rows", F.count(F.lit(1)).over(w_pair))
        .withColumn("_latest_update", F.max("last_stock_update").over(w_pair))
        .withColumn(
            "_latest_ties",
            F.sum(F.when(F.col("last_stock_update") == F.col("_latest_update"), F.lit(1)).otherwise(F.lit(0))).over(w_pair),
        )
    )
    pair_resolved = pairs.filter(
        (F.col("_pair_rows") == 1)
        | ((F.col("_latest_ties") == 1) & (F.col("last_stock_update") == F.col("_latest_update")))
    )
    pair_superseded = pairs.filter(
        (F.col("_pair_rows") > 1) & (F.col("_latest_ties") == 1) & (F.col("last_stock_update") != F.col("_latest_update"))
    ).withColumn("_set_rules", F.array(F.lit("superseded_inventory_record")))
    pair_conflict = pairs.filter(
        (F.col("_pair_rows") > 1) & (F.col("_latest_ties") > 1)
    ).withColumn("_set_rules", F.array(F.lit("unresolved_inventory_conflict")))

    def _finalize(frame, set_rules):
        """Common output: raw record, cleaned values and all rule failures."""
        return frame.select(
            F.col("raw_record"),
            *RAW_COLUMNS,
            F.col("_row_rules"),
            set_rules.alias("_set_rules"),
        )

    # One row per record, carrying every rule it broke (if any).
    return (
        _finalize(row_invalid, F.array().cast("array<string>"))
        .unionByName(_finalize(pair_superseded, F.col("_set_rules")))
        .unionByName(_finalize(pair_conflict, F.col("_set_rules")))
        .unionByName(_finalize(pair_resolved, F.array().cast("array<string>")))
    )


# Step 3a: the cleaned inventory in silver, one current record per product
# and store.
@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Silver inventory: validated, standardized current stock per product and store",
)
def inventory():
    screened = spark.read.table("inventory_screened")
    return (
        screened.filter((F.size("_row_rules") == 0) & (F.size("_set_rules") == 0))
        .select(*RAW_COLUMNS)
    )


# Step 3b: every rejected record with the original raw values and the full
# list of rules it broke. Invalid records are never silently deleted.
# Note: rejected_at re-stamps on each refresh (full recompute of this small
# table) because current_timestamp() is not deterministic.
@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment="Quarantined inventory records with all rejection reasons",
)
def inventory_quarantine():
    screened = spark.read.table("inventory_screened")
    rejected = screened.filter(
        (F.size("_row_rules") > 0) | (F.size("_set_rules") > 0)
    )
    all_rules = F.concat(F.col("_row_rules"), F.col("_set_rules"))
    raw_columns = [F.col("raw_record").getField(c).alias(c) for c in RAW_COLUMNS]
    return rejected.select(
        *raw_columns,  # the original raw record, preserved as it arrived
        F.array_join(all_rules, ", ").alias("rejection_reason"),
        all_rules.alias("failed_rules"),
        F.current_timestamp().alias("rejected_at"),
        F.lit(SOURCE_TABLE).alias("source_table"),
    )
