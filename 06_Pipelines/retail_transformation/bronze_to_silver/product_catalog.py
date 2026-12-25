# Reads product changes from bronze, cleans them,
# and saves the latest version of each product into silver.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.functions import expr

SOURCE_TABLE = "retail_q.postgres_bronze.product_catalog"  # raw input table
TARGET_TABLE = "retail_q.retail_silver.product_catalog"    # cleaned output table


# Cleaning step: read product changes from bronze and tidy up every field.
@dp.temporary_view(
    name="product_catalog_changes",
    comment="Standardized change feed read from the bronze product_catalog streaming table",
)

# Quality rules: serious problems drop the row, minor ones are only reported.
@dp.expect_or_drop("valid_product_id", "product_id IS NOT NULL AND length(product_id) > 0")  # drop rows without an id
@dp.expect_or_drop("valid_unit_price", "unit_price IS NULL OR unit_price >= 0")  # drop negative prices
@dp.expect_or_drop("valid_product_name", "product_name IS NOT NULL AND length(product_name) > 0")  # drop rows without a name
@dp.expect("valid_category", "category IS NOT NULL AND length(category) > 0")  # report missing category
@dp.expect("valid_launch_date", "launch_date IS NULL OR launch_date <= current_date()")  # report future launch date
def product_catalog_changes():
    """Read the bronze change data feed and apply generic standardization."""
    raw_changes = (
        # Bronze gets edits and deletions, so we read its list of changes
        # instead of the table itself.
        spark.readStream
        .option("readChangeFeed", "true")
        .table(SOURCE_TABLE)
        # Keep new rows, updated rows and deletions;
        # skip the duplicate "before update" copies.
        .filter(F.col("_change_type").isin("insert", "update_postimage", "delete"))
    )

    # Clean-up applied to each field:
    return raw_changes.select(
        F.trim(F.col("product_id")).alias("product_id"),                 # remove extra spaces
        F.trim(F.col("product_name")).alias("product_name"),              # remove extra spaces
        F.lower(F.trim(F.col("category"))).alias("category"),              # spaces removed + lowercase
        F.lower(F.trim(F.col("subcategory"))).alias("subcategory"),        # spaces removed + lowercase
        F.lower(F.trim(F.col("brand"))).alias("brand"),                   # spaces removed + lowercase
        F.col("unit_price").cast("decimal(10,2)").alias("unit_price"),    # keep price a number
        F.trim(F.col("supplier_name")).alias("supplier_name"),            # remove extra spaces
        F.col("launch_date").cast("date").alias("launch_date"),           # keep date format
        F.coalesce(F.col("is_active"), F.lit(False)).alias("is_active"),  # missing flag = not active
        F.col("updated_at").cast("timestamp").alias("updated_at"),      # keep timestamp format
        # Two technical columns used below, not saved into silver:
        F.col("__START_AT"),    # shows the order of changes
        F.col("_change_type"),  # shows if a row was deleted
    )


# The cleaned product table in silver.
dp.create_streaming_table(
    name=TARGET_TABLE,
    comment="Silver product catalog: standardized, deduplicated latest state from bronze CDC",
)

# Save the cleaned changes into silver: one row per product,
# always keeping the newest version and removing deleted products.
dp.create_auto_cdc_flow(
    target=TARGET_TABLE,
    source="product_catalog_changes",
    keys=["product_id"],            # a product is identified by its id
    sequence_by="__START_AT",       # newest change wins
    apply_as_deletes=expr("_change_type = 'delete'"),   # deleted products are removed
    except_column_list=["_change_type", "__START_AT"],  # technical columns not saved
    stored_as_scd_type=1,           # keep only the latest version
    name="product_catalog_cdc",
)