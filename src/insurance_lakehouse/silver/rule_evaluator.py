
from pyspark.sql import DataFrame, Column
from pyspark.sql import functions as F


SUPPORTED_RULE_TYPES = {
    "NOT_NULL",
    "NOT_BLANK",
    "REGEX",
    "POSITIVE",
    "NON_NEGATIVE",
    "DATE_AFTER",
    "IN_SET",
    "MIN_VALUE",
    "MAX_VALUE",
}

SUPPORTED_SEVERITIES = {"CRITICAL", "WARNING"}


def build_rule_condition(rule: dict) -> Column:
    """
    Build a Spark boolean expression for a DQ rule.

    The returned expression represents a PASS condition.
    """

    rule_type = rule["rule_type"]
    column_name = rule["column"]
    params = rule.get("parameters", {})

    col = F.col(column_name)

    if rule_type == "NOT_NULL":
        return col.isNotNull()

    if rule_type == "NOT_BLANK":
        return (
            col.isNotNull()
            & (F.length(F.trim(col.cast("string"))) > 0)
        )

    if rule_type == "REGEX":
        pattern = params["pattern"]

        return (
            col.isNotNull()
            & col.cast("string").rlike(pattern)
        )

    if rule_type == "POSITIVE":
        return (
            col.isNotNull()
            & (col.cast("double") > 0)
        )

    if rule_type == "NON_NEGATIVE":
        return (
            col.isNotNull()
            & (col.cast("double") >= 0)
        )

    if rule_type == "DATE_AFTER":
        compare_column = params["compare_column"]

        return (
            col.isNotNull()
            & F.col(compare_column).isNotNull()
            & (col > F.col(compare_column))
        )

    if rule_type == "IN_SET":
        allowed_values = params["allowed_values"]

        return (
            col.isNotNull()
            & col.isin(allowed_values)
        )

    if rule_type == "MIN_VALUE":
        minimum = params["value"]

        return (
            col.isNotNull()
            & (col.cast("double") >= float(minimum))
        )

    if rule_type == "MAX_VALUE":
        maximum = params["value"]

        return (
            col.isNotNull()
            & (col.cast("double") <= float(maximum))
        )

    raise ValueError(
        f"Unsupported DQ rule type: {rule_type}"
    )


def validate_rule_definition(rule: dict) -> None:
    """Validate an individual DQ rule definition."""

    required_fields = [
        "rule_id",
        "description",
        "column",
        "rule_type",
        "severity",
        "enabled",
    ]

    for field in required_fields:
        if field not in rule:
            raise ValueError(
                f"Missing field '{field}' in DQ rule."
            )

    if not isinstance(rule["enabled"], bool):
        raise ValueError(
            f"Rule '{rule['rule_id']}' enabled must be boolean."
        )

    if rule["rule_type"] not in SUPPORTED_RULE_TYPES:
        raise ValueError(
            f"Unsupported rule type: {rule['rule_type']}"
        )

    if rule["severity"] not in SUPPORTED_SEVERITIES:
        raise ValueError(
            f"Unsupported severity: {rule['severity']}"
        )

    if not rule["column"]:
        raise ValueError(
            f"Rule '{rule['rule_id']}' requires a column."
        )

    params = rule.get("parameters", {})

    if rule["rule_type"] == "REGEX":
        if not params.get("pattern"):
            raise ValueError(
                f"REGEX rule {rule['rule_id']} requires a pattern."
            )

    elif rule["rule_type"] == "DATE_AFTER":
        if not params.get("compare_column"):
            raise ValueError(
                f"DATE_AFTER rule {rule['rule_id']} "
                "requires compare_column."
            )

    elif rule["rule_type"] == "IN_SET":
        if not params.get("allowed_values"):
            raise ValueError(
                f"IN_SET rule {rule['rule_id']} "
                "requires allowed_values."
            )

    elif rule["rule_type"] in {"MIN_VALUE", "MAX_VALUE"}:
        if "value" not in params:
            raise ValueError(
                f"{rule['rule_type']} rule "
                f"{rule['rule_id']} requires value."
            )

        try:
            float(params["value"])
        except (TypeError, ValueError) as exc:
            raise ValueError(
                f"{rule['rule_type']} rule "
                f"{rule['rule_id']} requires a numeric value."
            ) from exc


def _empty_string_array() -> Column:
    """Return a correctly typed empty Spark string array."""

    return F.lit([]).cast("array<string>")


def evaluate_data_quality(
    df: DataFrame,
    rules: list[dict],
) -> DataFrame:
    """
    Evaluate configured DQ rules and attach:

      _dq_failed_rules
      _dq_warnings
      _dq_warning_count
      _dq_is_valid

    Critical failures determine record validity.
    Warning failures are retained separately and do
    not cause records to be quarantined.
    """

    if df is None:
        raise ValueError(
            "Input DataFrame cannot be None."
        )

    if not isinstance(rules, list):
        raise ValueError(
            "DQ rules must be provided as a list."
        )

    critical_failures = []
    warning_failures = []

    # --------------------------------------------------
    # 1. Validate and build enabled rule expressions
    # --------------------------------------------------

    for rule in rules:

        validate_rule_definition(rule)

        if not rule["enabled"]:
            continue

        required_columns = [
            rule["column"]
        ]

        if rule["rule_type"] == "DATE_AFTER":
            required_columns.append(
                rule["parameters"]["compare_column"]
            )

        for required_column in required_columns:
            if required_column not in df.columns:
                raise ValueError(
                    f"Column '{required_column}' required by "
                    f"rule '{rule['rule_id']}' does not exist."
                )

        pass_condition = build_rule_condition(rule)

        # NULL conditions are treated as failures.
        failure_expression = ~F.coalesce(
            pass_condition,
            F.lit(False),
        )

        failure_message = F.lit(
            f"{rule['rule_id']}: {rule['description']}"
        )

        failure_item = F.when(
            failure_expression,
            failure_message,
        )

        if rule["severity"] == "CRITICAL":
            critical_failures.append(failure_item)
        else:
            warning_failures.append(failure_item)

    # --------------------------------------------------
    # 2. Build critical failure array
    # --------------------------------------------------

    if critical_failures:
        critical_array = F.filter(
            F.array(*critical_failures),
            lambda item: item.isNotNull(),
        )
    else:
        critical_array = _empty_string_array()

    # --------------------------------------------------
    # 3. Build warning failure array
    # --------------------------------------------------

    if warning_failures:
        warning_array = F.filter(
            F.array(*warning_failures),
            lambda item: item.isNotNull(),
        )
    else:
        warning_array = _empty_string_array()

    # --------------------------------------------------
    # 4. Attach DQ results
    # --------------------------------------------------

    result = (
        df
        .withColumn(
            "_dq_failed_rules",
            critical_array,
        )
        .withColumn(
            "_dq_warnings",
            warning_array,
        )
        .withColumn(
            "_dq_warning_count",
            F.size(F.col("_dq_warnings")),
        )
        .withColumn(
            "_dq_is_valid",
            F.size(F.col("_dq_failed_rules")) == 0,
        )
    )

    return result
