# Reads Salesforce Account records from the bronze table, standardizes and
# validates them, keeps the SCD Type 2 history in silver for the future
# dim_customer, and quarantines every invalid record with all its reasons.

from pyspark import pipelines as dp
from pyspark.sql import functions as F

from bronze_to_silver.silver_utils import canonical, clean_string, failed_rules, lookup_map, try_cast

SOURCE_TABLE = "retail_q.salesforce_bronze.account"              # raw input table
TARGET_TABLE = "retail_q.retail_silver.account"                   # cleaned SCD Type 2 output
QUARANTINE_TABLE = "retail_q.retail_silver.account_quarantine"    # invalid records

# Observed account types, standardized case-insensitively. New Salesforce
# types pass through unchanged; they are never rejected just for being new.
ACCOUNT_TYPES = ["Customer", "Customer - Direct", "Customer - Channel", "Prospect"]
TYPE_SYNONYMS = {}  # lower-case key -> standard name
TYPE_LOOKUP = lookup_map({t.lower(): t for t in ACCOUNT_TYPES} | TYPE_SYNONYMS)

# Salesforce column -> silver column, in output order. All 43 source columns
# are kept, SCD Type 2 metadata included, for future use.
COLUMN_MAP = {
    "Id": "account_id", "IsDeleted": "is_deleted", "MasterRecordId": "master_record_id",
    "Name": "account_name", "Type": "account_type", "ParentId": "parent_id",
    "BillingStreet": "billing_street", "BillingCity": "billing_city",
    "BillingState": "billing_state", "BillingPostalCode": "billing_postal_code",
    "BillingCountry": "billing_country", "BillingLatitude": "billing_latitude",
    "BillingLongitude": "billing_longitude", "BillingGeocodeAccuracy": "billing_geocode_accuracy",
    "ShippingStreet": "shipping_street", "ShippingCity": "shipping_city",
    "ShippingState": "shipping_state", "ShippingPostalCode": "shipping_postal_code",
    "ShippingCountry": "shipping_country", "ShippingLatitude": "shipping_latitude",
    "ShippingLongitude": "shipping_longitude", "ShippingGeocodeAccuracy": "shipping_geocode_accuracy",
    "Phone": "phone", "Website": "website", "PhotoUrl": "photo_url",
    "Industry": "industry", "NumberOfEmployees": "number_of_employees",
    "Description": "description", "OwnerId": "owner_id",
    "CreatedDate": "created_date", "CreatedById": "created_by_id",
    "LastModifiedDate": "last_modified_date", "LastModifiedById": "last_modified_by_id",
    "SystemModstamp": "system_modstamp", "LastActivityDate": "last_activity_date",
    "LastViewedDate": "last_viewed_date", "LastReferencedDate": "last_referenced_date",
    "Jigsaw": "jigsaw", "JigsawCompanyId": "jigsaw_company_id",
    "AccountSource": "account_source", "SicDesc": "sic_desc",
    "__START_AT": "__START_AT", "__END_AT": "__END_AT",
}
SILVER_COLUMNS = list(COLUMN_MAP.values())
SOURCE_OF = {tgt: src for src, tgt in COLUMN_MAP.items()}  # silver -> Salesforce

# Safe type conversions; every other column is cleaned as STRING. Postal
# codes and phone numbers stay STRING to keep country-specific formats.
TYPE_CASTS = {
    "IsDeleted": "BOOLEAN", "NumberOfEmployees": "INT",
    "BillingLatitude": "DOUBLE", "BillingLongitude": "DOUBLE",
    "ShippingLatitude": "DOUBLE", "ShippingLongitude": "DOUBLE",
    "CreatedDate": "TIMESTAMP", "LastModifiedDate": "TIMESTAMP",
    "SystemModstamp": "TIMESTAMP", "LastViewedDate": "TIMESTAMP",
    "LastReferencedDate": "TIMESTAMP", "LastActivityDate": "DATE",
    "__START_AT": "TIMESTAMP", "__END_AT": "TIMESTAMP",
}
# System timestamps that must convert when populated; a failure is a rejection.
CORE_TIMESTAMPS = ["CreatedDate", "LastModifiedDate", "SystemModstamp",
                   "LastViewedDate", "LastReferencedDate"]

# Salesforce Account id: 001 prefix and 15 or 18 case-sensitive characters.
# Ids keep their original case everywhere; only the format is checked.
ACCOUNT_ID_PATTERN = r"^001[A-Za-z0-9]{12}([A-Za-z0-9]{3})?$"
END_AT_PLACEHOLDER = F.lit("9999-01-01").cast("timestamp")  # sentinel for "current"

MANDATORY_COLUMNS = ["account_id", "account_name", "is_deleted", "__START_AT"]
GOLD_DIMENSION_COLUMNS = ["account_type", "industry", "billing_city", "billing_state", "billing_country"]
COORDINATE_RANGES = {"billing_latitude": 90, "shipping_latitude": 90,
                     "billing_longitude": 180, "shipping_longitude": 180}


def account_rules():
    """Row-level rejection rules as (rule name, failure condition) pairs."""
    raw = F.col("raw_record").getField
    rules = [(f"missing_{c.lower().lstrip('_')}", F.col(c).isNull()) for c in MANDATORY_COLUMNS]
    rules += [(f"invalid_{COLUMN_MAP[s].lower()}_type", raw(s).isNotNull() & F.col(COLUMN_MAP[s]).isNull())
              for s in CORE_TIMESTAMPS]
    rules += [
        ("invalid_account_id_format", F.col("account_id").isNotNull() & ~F.col("account_id").rlike(ACCOUNT_ID_PATTERN)),
        # A malformed non-null __END_AT is never silently turned into a current record.
        ("invalid_end_at_type", raw("__END_AT").isNotNull() & F.col("__END_AT").isNull()
         & (raw("__END_AT") < END_AT_PLACEHOLDER)),
        ("invalid_validity_period", F.col("__END_AT").isNotNull() & (F.col("__END_AT") <= F.col("__START_AT"))),
    ]
    return rules


def account_warnings():
    """Data quality warnings: reported on the record, never a rejection."""
    raw = F.col("raw_record").getField
    warnings = [
        ("future_last_activity_date", F.col("last_activity_date") > F.current_date()),
        ("invalid_last_activity_date_type", raw("LastActivityDate").isNotNull() & F.col("last_activity_date").isNull()),
        ("invalid_employee_count", raw("NumberOfEmployees").isNotNull()
         & (F.col("number_of_employees").isNull() | (F.col("number_of_employees") < 0))),
    ]
    warnings += [
        (f"invalid_{c}", raw(SOURCE_OF[c]).isNotNull()
         & (F.col(c).isNull() | (F.col(c) < F.lit(-limit)) | (F.col(c) > F.lit(limit))))
        for c, limit in COORDINATE_RANGES.items()
    ]
    # Attributes the future dim_customer derives from; missing ones only warn.
    warnings += [(f"missing_dim_{c}", F.col(c).isNull()) for c in GOLD_DIMENSION_COLUMNS]
    return warnings


# Step 1: standardize every field. Text is trimmed with placeholders nulled,
# account types are canonicalized, numbers and dates are safely cast. The
# untouched raw record is preserved for the quarantine table.
@dp.temporary_view(
    name="account_standardized",
    comment="Bronze records with standardized values and the raw record",
)
def account_standardized():
    selects = [F.struct(*COLUMN_MAP.keys()).alias("raw_record")]  # original values, untouched
    for src, tgt in COLUMN_MAP.items():
        if tgt == "account_type":
            column = canonical(clean_string(src), TYPE_LOOKUP)  # case-insensitive standard names
        elif src in TYPE_CASTS:
            column = try_cast(src, TYPE_CASTS[src])
        else:
            column = clean_string(src)  # ids keep their original case
        if src == "__END_AT":
            # Genuine far-future end-date placeholders mean "still current" -> NULL.
            column = F.when(column >= END_AT_PLACEHOLDER, F.lit(None).cast("timestamp")).otherwise(column)
        selects.append(column.alias(tgt))
    return spark.read.table(SOURCE_TABLE).select(*selects)


# Step 2: apply every rule, record all failures and warnings per record, and
# flag SCD conflicts. Exact duplicates are removed; conflicts are reported,
# never guessed away.
@dp.temporary_view(
    name="account_validated",
    comment="Standardized records with failed rules and data quality warnings",
)
def account_validated():
    df = (
        spark.read.table("account_standardized")
        .dropDuplicates(SILVER_COLUMNS)
        .withColumn("failed_rules", failed_rules(account_rules()))
        .withColumn("dq_warnings", failed_rules(account_warnings()))
    )
    valid = df.filter(F.size("failed_rules") == 0)
    duplicate_versions = (
        valid.groupBy("account_id", "__START_AT").count()
        .filter(F.col("count") > 1)
        .select("account_id", "__START_AT", F.lit(True).alias("dup_version"))
    )
    multiple_currents = (
        valid.filter(F.col("__END_AT").isNull()).groupBy("account_id").count()
        .filter(F.col("count") > 1)
        .select("account_id", F.lit(True).alias("dup_current"))
    )
    return (
        df.join(duplicate_versions, ["account_id", "__START_AT"], "left")
        .join(multiple_currents, ["account_id"], "left")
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
                ),
            ),
        )
        .drop("dup_version", "dup_current")
    )


# Step 3a: the cleaned accounts in silver: SCD Type 2 history from bronze,
# plus a data quality warning list per record.
@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Silver accounts: validated SCD Type 2 history from bronze",
)
def account():
    validated = spark.read.table("account_validated")
    return validated.filter(F.size("failed_rules") == 0).select(*SILVER_COLUMNS, "dq_warnings")


# Step 3b: every rejected record with the original raw values and the full
# list of rules it broke. Invalid records are never silently deleted.
# Note: rejected_at re-stamps on each refresh (full recompute of this small
# table) because current_timestamp() is not deterministic.
@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment="Rejected account records with all rejection reasons",
)
def account_quarantine():
    rejected = spark.read.table("account_validated").filter(F.size("failed_rules") > 0)
    raw_columns = [F.col("raw_record").getField(s).alias(t) for s, t in COLUMN_MAP.items()]
    return rejected.select(
        *raw_columns,  # the original raw record, preserved as it arrived
        F.array_join("failed_rules", ", ").alias("rejection_reason"),
        F.col("failed_rules"),
        F.current_timestamp().alias("rejected_at"),
        F.lit(SOURCE_TABLE).alias("source_table"),
    )