# Reads product records from the bronze product catalog, standardizes
# and validates them, keeps the bronze SCD Type 2 history in silver, and
# quarantines every invalid record with all its failure reasons.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from silver_utils import canonical, clean_string, failed_rules, lookup_map, try_cast

SOURCE_TABLE = "retail_q.postgres_bronze.product_catalog"                # raw input table
TARGET_TABLE = "retail_q.retail_silver.product_catalog"                  # cleaned SCD Type 2 output
QUARANTINE_TABLE = "retail_q.retail_silver.product_catalog_quarantine"   # invalid records

ALLOWED_CATEGORIES = ["Electronics", "Fashion", "Groceries", "Home"]
CATEGORY_SUBCATEGORIES = {
    "Electronics": ["Mobile", "Accessories", "Laptop", "TV"],
    "Fashion": ["Footwear", "Clothing"],
    "Groceries": ["Dairy", "Beverages", "Snacks"],
    "Home": ["Kitchen", "Furniture", "Decor"],
}
SUBCATEGORY_SYNONYMS = {"shoes": "Footwear"}  # lower-case key -> standard name
REJECT_FUTURE_LAUNCH_DATES = True

BUSINESS_COLUMNS = [
    "product_id", "product_name", "category", "subcategory", "brand",
    "unit_price", "supplier_name", "launch_date", "is_active",
    "updated_at", "__START_AT", "__END_AT",
]
MANDATORY_COLUMNS = [c for c in BUSINESS_COLUMNS if c != "__END_AT"]

ALL_SUBCATEGORIES = sorted({s for subs in CATEGORY_SUBCATEGORIES.values() for s in subs})
CATEGORY_LOOKUP = lookup_map({c.lower(): c for c in ALLOWED_CATEGORIES})
SUBCATEGORY_LOOKUP = lookup_map({s.lower(): s for s in ALL_SUBCATEGORIES} | SUBCATEGORY_SYNONYMS)
CATEGORY_SUBCATEGORY_LOOKUP = lookup_map(CATEGORY_SUBCATEGORIES)


def product_rules():
    """Row-level validation rules as (rule name, failure condition) pairs."""
    rules = [(f"missing_{c.lower().lstrip('_')}", F.col(c).isNull()) for c in MANDATORY_COLUMNS]
    rules += [
        ("invalid_product_id_format", ~F.col("product_id").rlike("^P\\d{4}$")),
        ("invalid_category", ~F.col("category").isin(ALLOWED_CATEGORIES)),
        ("invalid_subcategory", ~F.col("subcategory").isin(ALL_SUBCATEGORIES)),
        ("invalid_category_subcategory",
         ~F.array_contains(CATEGORY_SUBCATEGORY_LOOKUP[F.col("category")], F.col("subcategory"))),
        ("invalid_unit_price", F.col("unit_price") <= F.lit(0)),
        ("invalid_validity_period", F.col("__END_AT") <= F.col("__START_AT")),
    ]
    if REJECT_FUTURE_LAUNCH_DATES:
        rules.append(("future_launch_date", F.col("launch_date") > F.current_date()))
    return rules


@dp.temporary_view(
    name="product_catalog_standardized",
    comment="Bronze records with standardized values and the raw record",
)
def product_catalog_standardized():
    return spark.read.table(SOURCE_TABLE).select(
        F.struct(*BUSINESS_COLUMNS).alias("raw_record"),
        F.upper(clean_string("product_id")).alias("product_id"),
        clean_string("product_name").alias("product_name"),
        canonical(clean_string("category"), CATEGORY_LOOKUP).alias("category"),
        canonical(clean_string("subcategory"), SUBCATEGORY_LOOKUP).alias("subcategory"),
        clean_string("brand").alias("brand"),
        try_cast("unit_price", "DECIMAL(12,2)").alias("unit_price"),
        clean_string("supplier_name").alias("supplier_name"),
        try_cast("launch_date", "DATE").alias("launch_date"),
        try_cast("is_active", "BOOLEAN").alias("is_active"),
        try_cast("updated_at", "TIMESTAMP").alias("updated_at"),
        try_cast("__START_AT", "TIMESTAMP").alias("__START_AT"),
        # A NULL __END_AT is the current version and stays NULL on purpose.
        try_cast("__END_AT", "TIMESTAMP").alias("__END_AT"),
    )


@dp.temporary_view(
    name="product_catalog_validated",
    comment="Standardized records with every failed validation rule",
)
def product_catalog_validated():
    # Exact duplicate records are removed; SCD conflicts are reported, not
    # resolved: every involved record is quarantined, never guessed away.
    df = (
        spark.read.table("product_catalog_standardized")
        .dropDuplicates(BUSINESS_COLUMNS)
        .withColumn("failed_rules", failed_rules(product_rules()))
    )
    valid = df.filter(F.size("failed_rules") == 0)
    duplicate_versions = (
        valid.groupBy("product_id", "__START_AT").count()
        .filter(F.col("count") > 1)
        .select("product_id", "__START_AT", F.lit(True).alias("dup_version"))
    )
    multiple_currents = (
        valid.filter(F.col("__END_AT").isNull()).groupBy("product_id").count()
        .filter(F.col("count") > 1)
        .select("product_id", F.lit(True).alias("dup_current"))
    )
    return (
        df.join(duplicate_versions, ["product_id", "__START_AT"], "left")
        .join(multiple_currents, ["product_id"], "left")
        .withColumn(
            "failed_rules",
            F.array_compact(
                F.array_union(
                    F.col("failed_rules"),
                    F.array(
                        F.when(F.col("dup_version"), F.lit("conflicting_version_records")),
                        F.when(F.col("dup_current") & F.col("__END_AT").isNull(),
                               F.lit("multiple_current_versions")),
                    ),
                )
            ),
        )
        .drop("dup_version", "dup_current")
    )


@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Silver product catalog: validated SCD Type 2 history from bronze",
)
def product_catalog():
    validated = spark.read.table("product_catalog_validated")
    return validated.filter(F.size("failed_rules") == 0).select(*BUSINESS_COLUMNS)


@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment="Rejected product catalog records with all rejection reasons",
)
def product_catalog_quarantine():
    rejected = spark.read.table("product_catalog_validated").filter(F.size("failed_rules") > 0)
    return rejected.select(
        *[F.col("raw_record").getField(c).alias(c) for c in BUSINESS_COLUMNS],
        F.array_join("failed_rules", ", ").alias("rejection_reason"),
        F.col("failed_rules"),
        F.current_timestamp().alias("rejected_at"),
        F.lit(SOURCE_TABLE).alias("source_table"),
    )