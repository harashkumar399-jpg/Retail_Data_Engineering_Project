# Reads sales transactions from the bronze table, validates and standardizes
# them into the future fact_sales source in silver, and sends every invalid
# or conflicting record to a quarantine table.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException

from bronze_to_silver.silver_utils import canonical, clean_string, failed_rules, lookup_map, try_cast

SOURCE_TABLE = "retail_q.blob_bronze.transactions"                 # raw input table
TARGET_TABLE = "retail_q.retail_silver.transactions"                # cleaned output
QUARANTINE_TABLE = "retail_q.retail_silver.transactions_quarantine"  # invalid records
PRODUCT_TABLE = "retail_q.retail_silver.product_catalog"            # reference table
OPPORTUNITY_TABLE = "retail_q.retail_silver.opportunity"            # future reference table

# ---------------------------------------------------------------------------
# Rule configuration. Edit these values to allow new payment modes or sales
# channels without touching the logic below.
# ---------------------------------------------------------------------------

# Approved payment modes and sales channels; unknown values are rejected,
# never guessed. Lower-case synonym keys rewrite to the approved name.
ALLOWED_PAYMENT_MODES = ["Cash", "Card", "UPI", "Net Banking"]
ALLOWED_SALES_CHANNELS = ["Online", "Store"]
PAYMENT_SYNONYMS = {}
CHANNEL_SYNONYMS = {}

PAYMENT_MAP = lookup_map({p.lower(): p for p in ALLOWED_PAYMENT_MODES} | PAYMENT_SYNONYMS)
CHANNEL_MAP = lookup_map({c.lower(): c for c in ALLOWED_SALES_CHANNELS} | CHANNEL_SYNONYMS)

# Bronze timestamp layout, e.g. 17-Mar-2026 05.09.51 PM. The strings carry
# no timezone, so they are parsed as-is in the session timezone and no UTC
# conversion is applied.
TIMESTAMP_FORMAT = "dd-MMM-yyyy hh.mm.ss a"

# Business rule: reject transactions timestamped in the future.
REJECT_FUTURE_TRANSACTIONS = True

# Columns of the raw bronze record, in output order. _rescued_data is kept
# here so quarantine preserves it; the silver table keeps only the ten
# business columns.
RAW_COLUMNS = [
    "transaction_id", "opportunity_name", "product_id", "store_id",
    "quantity", "selling_price", "discount_amount", "transaction_timestamp",
    "payment_mode", "sales_channel", "_rescued_data",
]
BUSINESS_COLUMNS = RAW_COLUMNS[:-1]


# Step 1: standardize every field. IDs are upper-cased, payment mode and
# sales channel are canonicalized, numbers and timestamps are safely cast.
# The untouched raw record is preserved for the quarantine table.
@dp.temporary_view(
    name="transactions_standardized",
    comment="Bronze transactions with standardized values and the raw record",
)
def transactions_standardized():
    raw = spark.read.table(SOURCE_TABLE)

    payment_mode = canonical(canonical(clean_string("payment_mode"), PAYMENT_MAP), PAYMENT_MAP)
    sales_channel = canonical(canonical(clean_string("sales_channel"), CHANNEL_MAP), CHANNEL_MAP)

    return raw.select(
        F.struct(*RAW_COLUMNS).alias("raw_record"),  # original values, untouched
        F.upper(clean_string("transaction_id")).alias("transaction_id"),
        clean_string("opportunity_name").alias("opportunity_name"),
        F.upper(clean_string("product_id")).alias("product_id"),
        F.upper(clean_string("store_id")).alias("store_id"),
        try_cast("quantity", "INT").alias("quantity"),
        try_cast("selling_price", "DECIMAL(18,2)").alias("selling_price"),
        try_cast("discount_amount", "DECIMAL(18,2)").alias("discount_amount"),
        F.expr(f"try_to_timestamp(trim(`transaction_timestamp`), '{TIMESTAMP_FORMAT}')").alias("transaction_timestamp"),
        payment_mode.alias("payment_mode"),
        sales_channel.alias("sales_channel"),
    )


def transaction_rules():
    """Row-level rejection rules as (rule name, failure condition) pairs."""
    raw = F.col("raw_record").getField
    mandatory = [
        (f"missing_{c}", F.col(c).isNull() | (F.trim(F.col(c)) == ""))
        for c in ["transaction_id", "opportunity_name", "product_id", "store_id",
                  "payment_mode", "sales_channel"]
    ]
    return [
        # Rule: populated _rescued_data means the CSV row had parsing issues.
        ("rescued_data_present", raw("_rescued_data").isNotNull() & (F.trim(raw("_rescued_data")) != "")),
        # Rule: a value is present but cannot be converted.
        ("invalid_quantity_type", raw("quantity").isNotNull() & F.col("quantity").isNull()),
        ("invalid_selling_price_type", raw("selling_price").isNotNull() & F.col("selling_price").isNull()),
        ("invalid_discount_amount_type", raw("discount_amount").isNotNull() & F.col("discount_amount").isNull()),
        ("invalid_transaction_timestamp", raw("transaction_timestamp").isNotNull() & F.col("transaction_timestamp").isNull()),
        # Rule: all ten business columns are mandatory.
        *mandatory,
        ("missing_quantity", raw("quantity").isNull() | (F.trim(raw("quantity")) == "")),
        ("missing_selling_price", raw("selling_price").isNull() | (F.trim(raw("selling_price")) == "")),
        ("missing_discount_amount", raw("discount_amount").isNull() | (F.trim(raw("discount_amount")) == "")),
        ("missing_transaction_timestamp", raw("transaction_timestamp").isNull() | (F.trim(raw("transaction_timestamp")) == "")),
        # Rule: id formats (TXN000001, TXN_NEW_0001, P0001, S001).
        ("invalid_transaction_id_format", F.col("transaction_id").isNotNull() & ~F.col("transaction_id").rlike(r"^TXN(\d{6}|_NEW_\d{4})$")),
        ("invalid_product_id_format", F.col("product_id").isNotNull() & ~F.col("product_id").rlike(r"^P\d{4}$")),
        ("invalid_store_id_format", F.col("store_id").isNotNull() & ~F.col("store_id").rlike(r"^S\d{3}$")),
        # Rule: the product must exist in the silver catalog.
        ("unknown_product_id", F.col("product_id").isNotNull() & F.col("_product_known").isNull()),
        # Rule: quantity is a positive integer, prices are positive, discounts
        # are non-negative and never exceed quantity * selling price.
        ("invalid_quantity", F.col("quantity").isNotNull() & (F.col("quantity") <= 0)),
        ("invalid_selling_price", F.col("selling_price").isNotNull() & (F.col("selling_price") <= 0)),
        ("invalid_discount_amount", F.col("discount_amount").isNotNull() & (F.col("discount_amount") < 0)),
        ("discount_exceeds_transaction",
         F.col("discount_amount").isNotNull() & (F.col("quantity") > 0) & (F.col("selling_price") > 0)
         & (F.col("discount_amount") > F.col("quantity") * F.col("selling_price"))),
        # Rule: only approved payment modes and sales channels pass.
        ("invalid_payment_mode", F.col("payment_mode").isNotNull() & ~F.col("payment_mode").isin(ALLOWED_PAYMENT_MODES)),
        ("invalid_sales_channel", F.col("sales_channel").isNotNull() & ~F.col("sales_channel").isin(ALLOWED_SALES_CHANNELS)),
        # Rule: transactions in the future are rejected by default.
        ("future_transaction_timestamp",
         F.lit(REJECT_FUTURE_TRANSACTIONS) & F.col("transaction_timestamp").isNotNull()
         & (F.col("transaction_timestamp") > F.current_timestamp())),
    ]


def read_opportunity_reference():
    """Current silver opportunities, or None while the table does not exist."""
    try:
        opportunities = spark.read.table(OPPORTUNITY_TABLE)
    except AnalysisException:
        return None
    if "__END_AT" in opportunities.columns:
        opportunities = opportunities.filter(F.col("__END_AT").isNull())
    return opportunities


def transaction_warnings(opportunities):
    """Data quality warnings: reported on the record, never a rejection.

    The opportunity relationship (customer_id resolution) is checked only
    when the silver opportunity table exists; it stays separate from the
    transaction validation.
    """
    if opportunities is None:
        return []
    return [
        ("unmatched_opportunity_name", F.col("opportunity_name").isNotNull() & F.col("_opportunity_matches").isNull()),
        ("ambiguous_opportunity_name", F.col("_opportunity_matches").isNotNull() & (F.col("_opportunity_matches") > 1)),
    ]


# Step 2: apply every validation rule, capture ALL failures per record, and
# quarantine conflicting records that share a transaction_id instead of
# picking a winner.
@dp.temporary_view(
    name="transactions_screened",
    comment="Standardized transactions with all validation failures and warnings captured",
)
def transactions_screened():
    # Rule: exact duplicate records (identical raw records) are removed.
    df = spark.read.table("transactions_standardized").dropDuplicates(["raw_record"])

    # Referential integrity: the product must exist in the silver catalog.
    # Only current versions count, and the distinct product list keeps SCD
    # Type 2 history from duplicating joined rows. Store ids are format-
    # checked only until a silver store table exists.
    products = spark.read.table(PRODUCT_TABLE)
    if "__END_AT" in products.columns:
        products = products.filter(F.col("__END_AT").isNull())
    df = df.join(
        products.select("product_id").distinct().withColumn("_product_known", F.lit(True)),
        on="product_id",
        how="left",
    )

    # Opportunity matching is a warning, not a rejection, and only runs once
    # the silver opportunity table exists. Current opportunities are counted
    # per name; several current matches make the customer ambiguous.
    opportunities = read_opportunity_reference()
    if opportunities is not None:
        df = df.join(
            opportunities.groupBy("opportunity_name").agg(F.count(F.lit(1)).alias("_opportunity_matches")),
            on="opportunity_name",
            how="left",
        )

    df = df.withColumn("failed_rules", failed_rules(transaction_rules()))

    # Rule: conflicting records sharing a transaction_id are all rejected;
    # no record is arbitrarily selected.
    valid = df.filter(F.size("failed_rules") == 0)
    conflicts = (
        valid.groupBy("transaction_id").count().filter(F.col("count") > 1)
        .select("transaction_id", F.lit(True).alias("_txn_conflict"))
    )
    return (
        df.join(conflicts, on="transaction_id", how="left")
        .withColumn(
            "failed_rules",
            F.array_compact(F.array_union(
                F.col("failed_rules"),
                F.array(F.when(F.col("_txn_conflict"), F.lit("conflicting_transaction_records"))),
            )),
        )
        .withColumn("dq_warnings", failed_rules(transaction_warnings(opportunities)))
        .select("raw_record", *BUSINESS_COLUMNS, "failed_rules", "dq_warnings")
    )


# Step 3a: the cleaned transactions in silver, the future fact_sales source.
# The ten business columns are kept as-is; net_sales_amount is derived in
# gold once the discount business definition is confirmed.
@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Silver transactions: validated, standardized sales records for fact_sales",
)
def transactions():
    screened = spark.read.table("transactions_screened")
    return (
        screened.filter(F.size("failed_rules") == 0)
        .select(*BUSINESS_COLUMNS, "dq_warnings")
    )


# Step 3b: every rejected record with the original raw values and the full
# list of rules it broke. Invalid records are never silently deleted.
# Note: rejected_at re-stamps on each refresh (full recompute of this small
# table) because current_timestamp() is not deterministic.
@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment="Quarantined transactions with all rejection reasons",
)
def transactions_quarantine():
    rejected = spark.read.table("transactions_screened").filter(F.size("failed_rules") > 0)
    raw_columns = [F.col("raw_record").getField(c).alias(c) for c in RAW_COLUMNS]
    return rejected.select(
        *raw_columns,  # the original raw record, preserved as it arrived
        F.array_join("failed_rules", ", ").alias("rejection_reason"),
        F.col("failed_rules"),
        F.current_timestamp().alias("rejected_at"),
        F.lit(SOURCE_TABLE).alias("source_table"),
    )
