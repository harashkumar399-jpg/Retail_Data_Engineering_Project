# Shared cleaning and validation helpers for bronze-to-silver
# transformations. Dataset definitions stay in the pipeline files.

from pyspark.sql import functions as F

# Values treated as "no value" in string columns: empty or
# whitespace-only after trimming, literal null strings and placeholders.
PLACEHOLDER_VALUES = ["", "null", "n/a", "none", "-"]


def clean_string(name):
    """Cast to STRING, trim, collapse repeated spaces, map placeholders to NULL."""
    cleaned = F.regexp_replace(F.trim(F.col(name).cast("string")), "\\s+", " ")
    return F.when(
        cleaned.isNull() | F.lower(cleaned).isin(PLACEHOLDER_VALUES),
        F.lit(None).cast("string"),
    ).otherwise(cleaned)


def try_cast(name, data_type):
    """Safe cast: NULL when the value cannot be converted to the target type."""
    return F.expr(f"try_cast(`{name}` AS {data_type})")


def lookup_map(mapping):
    """Turn a python dict into a Spark map; empty maps stay typed."""
    if not mapping:
        return F.create_map().cast("map<string,string>")
    pairs = [F.lit(item) for key, value in mapping.items() for item in (key, value)]
    return F.create_map(*pairs)


def canonical(value, mapping):
    """Standardize a cleaned value case-insensitively; unknowns pass through."""
    return F.coalesce(mapping[F.lower(value)], value)


def failed_rules(rules):
    """Array with the name of every validation rule the row failed."""
    return F.array_compact(F.array(*[F.when(cond, F.lit(name)) for name, cond in rules]))