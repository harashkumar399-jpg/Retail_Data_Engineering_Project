# Reads Salesforce opportunity records from the bronze table, validates and
# standardizes them, keeps the latest version of every opportunity in silver,
# and sends every invalid record to a quarantine table. Warning-only records
# stay in silver, flagged in warning_flags for review.

from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from bronze_to_silver.silver_utils import clean_string, try_cast, lookup_map, canonical, failed_rules

SOURCE_TABLE = "retail_q.salesforce_bronze.opportunity"              # raw input table
TARGET_TABLE = "retail_q.retail_silver.opportunity"                   # cleaned output
QUARANTINE_TABLE = "retail_q.retail_silver.opportunity_quarantine"   # invalid records
# Foreign-key reference for account_id. The silver account table is not
# published yet, so the distinct Ids of the bronze account (all SCD2
# versions, deleted accounts included) are used; repoint this constant when
# retail_silver.account exists.
ACCOUNT_TABLE = "retail_q.salesforce_bronze.account"

# ---------------------------------------------------------------------------
# Rule configuration. Edit these values to approve new Salesforce stages or
# name corrections without touching the logic below.
# ---------------------------------------------------------------------------

# Approved stages. New legitimate picklist values are standardized, never
# rejected: add them here. Closed stages map to their is_won expectation.
OPEN_STAGES = ["Prospecting", "Qualification", "Needs Analysis",
               "Proposal/Price Quote", "Negotiation/Review"]
STAGES = OPEN_STAGES + ["Closed Won", "Closed Lost"]
STAGE_MAP = lookup_map({s.lower(): s for s in STAGES})

# Salesforce column -> snake_case silver name. All 48 source columns are
# retained for downstream analytics.
COLUMN_MAP = {
    "Id": "opportunity_id", "IsDeleted": "is_deleted", "AccountId": "account_id",
    "Name": "opportunity_name", "Type": "opportunity_type", "StageName": "stage_name",
    "Amount": "amount", "Probability": "probability", "CloseDate": "close_date",
    "IsClosed": "is_closed", "IsWon": "is_won", "LeadSource": "lead_source",
    "Description": "description", "NextStep": "next_step", "Fiscal": "fiscal",
    "ForecastCategory": "forecast_category",
    "ForecastCategoryName": "forecast_category_name",
    "CampaignId": "campaign_id", "ContactId": "contact_id", "ContractId": "contract_id",
    "SyncedQuoteId": "synced_quote_id", "Pricebook2Id": "pricebook2_id",
    "OwnerId": "owner_id", "CreatedById": "created_by_id",
    "LastModifiedById": "last_modified_by_id",
    "LastAmountChangedHistoryId": "last_amount_changed_history_id",
    "LastCloseDateChangedHistoryId": "last_close_date_changed_history_id",
    "HasOpportunityLineItem": "has_opportunity_line_item",
    "HasOpenActivity": "has_open_activity", "HasOverdueTask": "has_overdue_task",
    "IsPriorityRecord": "is_priority_record",
    "Budget_Confirmed__c": "budget_confirmed",
    "Discovery_Completed__c": "discovery_completed",
    "ROI_Analysis_Completed__c": "roi_analysis_completed",
    "Loss_Reason__c": "loss_reason",
    "CreatedDate": "created_date", "LastModifiedDate": "last_modified_date",
    "SystemModstamp": "system_modstamp", "LastStageChangeDate": "last_stage_change_date",
    "LastViewedDate": "last_viewed_date", "LastReferencedDate": "last_referenced_date",
    "LastActivityDate": "last_activity_date", "AgeInDays": "age_in_days",
    "LastActivityInDays": "last_activity_in_days", "PushCount": "push_count",
    "LastStageChangeInDays": "last_stage_change_in_days",
    "FiscalQuarter": "fiscal_quarter", "FiscalYear": "fiscal_year",
}
TARGET_COLUMNS = list(COLUMN_MAP.values())

# Type conversions during standardization; everything else is a string.
DECIMAL_COLUMNS = {"Amount": "DECIMAL(18,2)", "Probability": "DECIMAL(5,2)"}
INT_COLUMNS = ["AgeInDays", "LastActivityInDays", "PushCount",
               "LastStageChangeInDays", "FiscalQuarter", "FiscalYear"]
DATE_COLUMNS = ["CloseDate", "LastActivityDate"]
TIMESTAMP_COLUMNS = ["CreatedDate", "LastModifiedDate", "SystemModstamp",
                     "LastStageChangeDate", "LastViewedDate", "LastReferencedDate"]
BOOLEAN_COLUMNS = ["IsDeleted", "IsClosed", "IsWon", "HasOpportunityLineItem",
                   "HasOpenActivity", "HasOverdueTask", "IsPriorityRecord",
                   "Budget_Confirmed__c", "Discovery_Completed__c",
                   "ROI_Analysis_Completed__c"]
COUNT_COLUMNS = ["AgeInDays", "LastActivityInDays", "PushCount", "LastStageChangeInDays"]

# Fields every record must carry a usable value for.
MANDATORY_COLUMNS = ["Id", "AccountId", "Name", "StageName", "CloseDate",
                      "IsClosed", "IsWon", "IsDeleted"]

# Salesforce id formats: fixed 3-char prefix, 15 or 18 alphanumeric
# characters, original case preserved (never upper- or lower-cased).
OPPORTUNITY_ID_PATTERN = "^006[A-Za-z0-9]{12}([A-Za-z0-9]{3})?$"
ACCOUNT_ID_PATTERN = "^001[A-Za-z0-9]{12}([A-Za-z0-9]{3})?$"


# Step 1-2: standardize every field, then apply all validation rules and
# warnings. Strings are trimmed with placeholders removed, stages are
# canonicalized, typed fields are safely cast. The untouched raw record is
# preserved for the quarantine table.
@dp.temporary_view(
    name="opportunity_screened",
    comment="Bronze opportunity records with standardized values, validation failures and warnings",
)
def opportunity_screened():
    columns = [F.struct(*[F.col(c) for c in COLUMN_MAP]).alias("raw_record")]
    for source, target in COLUMN_MAP.items():
        if source == "StageName":
            expr = canonical(clean_string(source), STAGE_MAP)
        elif source in DECIMAL_COLUMNS:
            expr = try_cast(source, DECIMAL_COLUMNS[source])
        elif source in INT_COLUMNS:
            expr = try_cast(source, "INT")
        elif source in DATE_COLUMNS:
            expr = try_cast(source, "DATE")
        elif source in TIMESTAMP_COLUMNS:
            expr = try_cast(source, "TIMESTAMP")
        elif source in BOOLEAN_COLUMNS:
            expr = try_cast(source, "BOOLEAN")
        else:
            expr = clean_string(source)
        columns.append(expr.alias(target))
    df = spark.read.table(SOURCE_TABLE).select(*columns)

    # Rule: exact duplicate records (identical raw records) are removed.
    df = df.dropDuplicates(["raw_record"])

    # Referential integrity: an account is known when its Id appears in any
    # bronze SCD2 version (deleted accounts included), which preserves
    # historical references and cannot multiply joined rows.
    accounts = (
        spark.read.table(ACCOUNT_TABLE)
        .select(F.col("Id").alias("account_id"))
        .distinct()
        .withColumn("_account_known", F.lit(True))
    )
    df = df.join(accounts, on="account_id", how="left")

    raw = F.col("raw_record").getField
    reject_rules = [
        # Rule: mandatory values.
        *[(f"missing_{COLUMN_MAP[c]}", F.col(COLUMN_MAP[c]).isNull()) for c in MANDATORY_COLUMNS],
        # Rule: Salesforce id formats.
        ("invalid_opportunity_id_format", F.col("opportunity_id").isNotNull() & ~F.col("opportunity_id").rlike(OPPORTUNITY_ID_PATTERN)),
        ("invalid_account_id_format", F.col("account_id").isNotNull() & ~F.col("account_id").rlike(ACCOUNT_ID_PATTERN)),
        ("unknown_account_id", F.col("account_id").isNotNull() & F.col("_account_known").isNull()),
        # Rule: amounts are valid decimals, negative values are rejected, zero
        # is allowed, and Closed Won needs a valid amount.
        ("invalid_amount_type", raw("Amount").isNotNull() & F.col("amount").isNull()),
        ("negative_amount", F.col("amount").isNotNull() & (F.col("amount") < 0)),
        ("missing_amount_for_closed_won", (F.col("stage_name") == "Closed Won") & F.col("amount").isNull()),
        # Rule: probabilities are valid decimals between 0 and 100 when populated.
        ("invalid_probability_type", raw("Probability").isNotNull() & F.col("probability").isNull()),
        ("invalid_probability", F.col("probability").isNotNull() & ~F.col("probability").between(0, 100)),
        # Rule: stage and status must agree. Unknown stages are only checked
        # against the universal won-but-not-closed contradiction.
        ("contradictory_stage_status",
            F.col("stage_name").isNotNull() & F.col("is_closed").isNotNull() & F.col("is_won").isNotNull() & (
                ((F.col("stage_name") == "Closed Won") & ~(F.col("is_closed") & F.col("is_won")))
                | ((F.col("stage_name") == "Closed Lost") & ~(F.col("is_closed") & ~F.col("is_won")))
                | (F.col("stage_name").isin(OPEN_STAGES) & (F.col("is_closed") | F.col("is_won")))
            )),
        ("contradictory_won_open_status", F.col("is_won") & ~F.col("is_closed")),
        # Rule: a record cannot be modified before it was created.
        ("last_modified_before_created",
            F.col("last_modified_date").isNotNull() & F.col("created_date").isNotNull()
            & (F.col("last_modified_date") < F.col("created_date"))),
    ]

    warning_rules = [
        # Open opportunities may miss amount or probability: flagged, not rejected.
        ("missing_amount_for_open_opportunity", (F.col("is_closed") == F.lit(False)) & F.col("amount").isNull()),
        ("missing_probability_for_open_opportunity", (F.col("is_closed") == F.lit(False)) & F.col("probability").isNull()),
        # Closed-stage probabilities are flagged for review, never corrected.
        ("probability_mismatch",
            ((F.col("stage_name") == "Closed Won") & F.col("probability").isNotNull() & (F.col("probability") != 100))
            | ((F.col("stage_name") == "Closed Lost") & F.col("probability").isNotNull() & (F.col("probability") != 0))),
        # Historical imports may close before creation: flagged, not rejected.
        ("close_date_before_created_date",
            F.col("close_date").isNotNull() & F.col("created_date").isNotNull()
            & (F.col("close_date") < F.col("created_date"))),
        # Optional integer sanity: counts non-negative, fiscal quarter 1-4.
        # Salesforce fiscal values are preserved as delivered.
        *[(f"negative_{COLUMN_MAP[c]}", F.col(COLUMN_MAP[c]).isNotNull() & (F.col(COLUMN_MAP[c]) < 0)) for c in COUNT_COLUMNS],
        ("invalid_fiscal_quarter", F.col("fiscal_quarter").isNotNull() & ~F.col("fiscal_quarter").between(1, 4)),
        # Malformed optional typed fields are warnings; originals stay in bronze.
        *[(f"invalid_{COLUMN_MAP[c]}_type", raw(c).isNotNull() & F.col(COLUMN_MAP[c]).isNull())
          for c in INT_COLUMNS + DATE_COLUMNS + TIMESTAMP_COLUMNS + BOOLEAN_COLUMNS
          if c not in MANDATORY_COLUMNS],
    ]

    df = (df.withColumn("_row_rules", failed_rules(reject_rules))
            .withColumn("_warning_rules", failed_rules(warning_rules)))

    # Records that fail a row-level rule never reach the version checks.
    row_invalid = df.filter(F.size("_row_rules") > 0)
    row_valid = df.filter(F.size("_row_rules") == 0)

    # Rule: multiple versions of the same opportunity keep the newest
    # system_modstamp (last_modified_date fallback); superseded versions are
    # quarantined and timestamp ties quarantine the whole group.
    seq = F.coalesce(F.col("system_modstamp"), F.col("last_modified_date"))
    w_key = Window.partitionBy("opportunity_id")
    versions = (
        row_valid.withColumn("_key_rows", F.count(F.lit(1)).over(w_key))
        .withColumn("_latest_seq", F.max(seq).over(w_key))
        .withColumn("_latest_ties",
                    F.sum(F.when(seq == F.col("_latest_seq"), F.lit(1)).otherwise(F.lit(0))).over(w_key))
    )
    is_latest = F.coalesce(
        (F.col("_latest_ties") == 1) & (seq == F.col("_latest_seq")) & F.col("_latest_seq").isNotNull(),
        F.lit(False),
    )
    version_resolved = versions.filter((F.col("_key_rows") == 1) | is_latest)
    version_superseded = versions.filter(
        (F.col("_key_rows") > 1) & F.col("_latest_seq").isNotNull() & (F.col("_latest_ties") == 1) & ~is_latest
    ).withColumn("_set_rules", F.array(F.lit("superseded_opportunity_record")))
    version_conflict = versions.filter(
        (F.col("_key_rows") > 1) & ((F.col("_latest_ties") > 1) | F.col("_latest_seq").isNull())
    ).withColumn("_set_rules", F.array(F.lit("unresolved_opportunity_version_conflict")))

    def _finalize(frame, set_rules):
        """Common output: raw record, cleaned values and all rule failures."""
        return frame.select(
            "raw_record", *TARGET_COLUMNS,
            F.col("_row_rules"), F.col("_warning_rules"),
            set_rules.alias("_set_rules"),
        )

    # One row per record, carrying every rule it broke (if any).
    return (
        _finalize(row_invalid, F.array().cast("array<string>"))
        .unionByName(_finalize(version_superseded, F.col("_set_rules")))
        .unionByName(_finalize(version_conflict, F.col("_set_rules")))
        .unionByName(_finalize(version_resolved, F.array().cast("array<string>")))
    )


# Step 3a: the cleaned opportunities in silver, one row per opportunity.
# Warning-only records stay, flagged in warning_flags for review.
@dp.materialized_view(
    name=TARGET_TABLE,
    comment="Silver opportunities: validated, standardized, latest version per opportunity",
)
def opportunity():
    screened = spark.read.table("opportunity_screened")
    return (
        screened.filter((F.size("_row_rules") == 0) & (F.size("_set_rules") == 0))
        .select(*TARGET_COLUMNS, F.col("_warning_rules").alias("warning_flags"))
    )


# Step 3b: every rejected record with the original raw values and the full
# list of rules it broke. Invalid records are never silently deleted.
# Note: rejected_at re-stamps on each refresh (full recompute of this small
# table) because current_timestamp() is not deterministic.
@dp.materialized_view(
    name=QUARANTINE_TABLE,
    comment="Quarantined opportunity records with all rejection reasons",
)
def opportunity_quarantine():
    screened = spark.read.table("opportunity_screened")
    rejected = screened.filter((F.size("_row_rules") > 0) | (F.size("_set_rules") > 0))
    all_rules = F.concat(F.col("_row_rules"), F.col("_set_rules"))
    raw_columns = [F.col("raw_record").getField(c).alias(c) for c in COLUMN_MAP]
    return rejected.select(
        *raw_columns,  # the original raw record, preserved as it arrived
        F.array_join(all_rules, ", ").alias("rejection_reason"),
        all_rules.alias("failed_rules"),
        F.current_timestamp().alias("rejected_at"),
        F.lit(SOURCE_TABLE).alias("source_table"),
    )
