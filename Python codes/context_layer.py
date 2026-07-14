"""
Context Layer — Informatica to BigQuery translation rules.
Serialized to JSON and injected into each LLM prompt alongside the KG subgraph.
"""

# Informatica datatype → BigQuery datatype
BQ_DATATYPE_MAP = {
    "string":    "STRING",
    "varchar":   "STRING",
    "char":      "STRING",
    "nvarchar":  "STRING",
    "nchar":     "STRING",
    "text":      "STRING",
    "integer":   "INT64",
    "int":       "INT64",
    "bigint":    "INT64",
    "smallint":  "INT64",
    "decimal":   "NUMERIC",
    "double":    "FLOAT64",
    "float":     "FLOAT64",
    "real":      "FLOAT64",
    "date/time": "TIMESTAMP",
    "timestamp": "TIMESTAMP",
    "datetime":  "DATETIME",
    "datetime2": "DATETIME",
    "date":      "DATE",
    "time":      "TIME",
    "binary":    "BYTES",
    "bit":       "BOOL",
}

# Informatica expression function → BigQuery equivalent
FUNCTION_MAP = {
    # Conditional
    "IIF":           "IF(cond, true_val, false_val)",
    "DECODE":        "CASE WHEN ... THEN ... ELSE ... END",
    "NVL":           "IFNULL(expr, replacement)",
    "NVL2":          "IF(expr IS NOT NULL, a, b)",
    "COALESCE":      "COALESCE(a, b, ...)",

    # Null checks
    "ISNULL":        "expr IS NULL",
    "IS_NULL":       "expr IS NULL",

    # String
    "SUBSTR":        "SUBSTR(str, pos, len)",
    "LENGTH":        "LENGTH(str)",
    "LTRIM":         "LTRIM(str)",
    "RTRIM":         "RTRIM(str)",
    "TRIM":          "TRIM(str)",
    "UPPER":         "UPPER(str)",
    "LOWER":         "LOWER(str)",
    "CONCAT":        "CONCAT(a, b)",
    "INSTR":         "STRPOS(str, substr)",
    "LPAD":          "LPAD(str, len, pad)",
    "RPAD":          "RPAD(str, len, pad)",
    "REPLACECHR":    "REGEXP_REPLACE(str, pattern, replacement)",
    "REPLACESTR":    "REPLACE(str, from, to)",
    "REG_REPLACE":   "REGEXP_REPLACE(str, pattern, replacement)",
    "IS_SPACES":     "REGEXP_CONTAINS(str, r'^\\s+$')",
    "TO_CHAR":       "FORMAT_DATETIME(fmt, dt) or CAST(x AS STRING)",

    # Date / time
    "TO_DATE":       "PARSE_DATETIME(fmt, str) or PARSE_DATE(fmt, str)",
    "TRUNC":         "DATE_TRUNC(date, part) or TRUNC(number, scale)",
    "ADD_TO_DATE":   "DATETIME_ADD(dt, INTERVAL n part)",
    "DATE_DIFF":     "TIMESTAMP_DIFF(a, b, part) or DATE_DIFF(a, b, part)",
    "ADD_MONTHS":    "DATE_ADD(date, INTERVAL n MONTH)",
    "LAST_DAY":      "LAST_DAY(date)",
    "SYSDATE":       "CURRENT_DATETIME()",
    "SESSSTARTTIME": "CURRENT_TIMESTAMP()",

    # Type casting
    "TO_INTEGER":    "CAST(expr AS INT64)",
    "TO_FLOAT":      "CAST(expr AS FLOAT64)",
    "TO_DECIMAL":    "CAST(expr AS NUMERIC)",

    # Math
    "ABS":           "ABS(expr)",
    "MOD":           "MOD(a, b)",
    "POWER":         "POWER(base, exp)",
    "SQRT":          "SQRT(expr)",
    "ROUND":         "ROUND(expr, scale)",
    "CEIL":          "CEIL(expr)",
    "FLOOR":         "FLOOR(expr)",
    "GREATEST":      "GREATEST(a, b, ...)",
    "LEAST":         "LEAST(a, b, ...)",

    # Aggregate
    "COUNT":         "COUNT(expr)",
    "SUM":           "SUM(expr)",
    "AVG":           "AVG(expr)",
    "MIN":           "MIN(expr)",
    "MAX":           "MAX(expr)",
    "FIRST":         "FIRST_VALUE(expr) OVER (...)",
    "LAST":          "LAST_VALUE(expr) OVER (...)",
    "MEDIAN":        "PERCENTILE_CONT(expr, 0.5) OVER ()",
    "STDDEV":        "STDDEV(expr)",
    "VARIANCE":      "VARIANCE(expr)",

    # Sequence
    "NEXTVAL":       "ROW_NUMBER() OVER (ORDER BY (SELECT NULL))",
}

# Informatica transformation type → BigQuery SQL pattern
TRANSFORM_PATTERN_MAP = {
    "Source Qualifier": {
        "bq_pattern": "CTE or subquery",
        "no_override": "SELECT <connected_fields> FROM `project.dataset.table` WHERE <source_filter>",
        "with_override": "Use the sql_override as a CTE — translate Teradata syntax to BigQuery syntax",
        "select_distinct": "Add DISTINCT keyword when select_distinct=true",
        "teradata_to_bq": {
            "QUALIFY ROW_NUMBER() OVER (...)":     "Use subquery with ROW_NUMBER()",
            "CURRENT_DATE":                         "CURRENT_DATE()",
            "CURRENT_TIMESTAMP":                    "CURRENT_TIMESTAMP()",
            "CAST(x AS DATE FORMAT 'YYYYMMDD')":   "PARSE_DATE('%Y%m%d', CAST(x AS STRING))",
            "TO_CHAR(dt, 'YYYYMM')":               "FORMAT_DATETIME('%Y%m', dt)",
            "CHAR_LENGTH / CHARACTER_LENGTH":       "LENGTH",
            "INDEX(str, substr)":                   "STRPOS(str, substr)",
            "TRIM(BOTH ' ' FROM str)":              "TRIM(str)",
            "ZEROIFNULL":                           "IFNULL(expr, 0)",
            "NULLIFZERO":                           "NULLIF(expr, 0)",
        },
    },
    "Expression": {
        "bq_pattern": "SELECT column aliases in CTE",
        "INPUT/OUTPUT": "pass-through — include as-is in SELECT",
        "OUTPUT": "computed column — apply expression translation",
        "LOCAL VARIABLE": "intermediate value — use as CTE column or subexpression",
    },
    "Lookup Procedure": {
        "bq_pattern": "LEFT JOIN on lookup table",
        "template": "LEFT JOIN `project.dataset.<lookup_table>` lkp ON <lookup_condition>",
        "LOOKUP/OUTPUT ports": "columns returned from the join",
        "INPUT ports": "join key columns fed in from upstream",
        "LOOKUP ports": "match columns on the lookup table side",
        "cached": "standard LEFT JOIN (BQ always reads full table)",
    },
    "Router": {
        "bq_pattern": "MERGE statement",
        "INSERT_group": "WHEN NOT MATCHED THEN INSERT",
        "UPDATE_group": "WHEN MATCHED THEN UPDATE SET",
        "DEFAULT_group": "WHEN MATCHED AND NOT <other_conditions> THEN UPDATE SET",
        "template": "MERGE `project.dataset.target` T USING (<source_cte>) S ON <key_condition> WHEN NOT MATCHED THEN INSERT (...) VALUES (...) WHEN MATCHED THEN UPDATE SET ...",
    },
    "Update Strategy": {
        "DD_UPDATE": "MERGE ... WHEN MATCHED THEN UPDATE SET ...",
        "DD_INSERT": "INSERT INTO `project.dataset.target` (...) VALUES (...)",
        "DD_DELETE": "MERGE ... WHEN MATCHED THEN DELETE",
        "DD_REJECT": "# TODO: route rejected rows — manual review required",
    },
    "Aggregator": {
        "bq_pattern": "SELECT ... GROUP BY ...",
        "GROUPBY fields": "EXPRESSIONTYPE=GROUPBY → add to GROUP BY clause",
        "other fields":   "aggregate function expressions (SUM, COUNT, etc.)",
    },
    "Filter": {
        "bq_pattern": "WHERE clause added to upstream CTE",
        "template": "WHERE <filter_condition translated to BQ>",
    },
    "Joiner": {
        "bq_pattern": "JOIN",
        "MASTER": "left-hand table",
        "DETAIL": "right-hand table",
        "template": "JOIN `project.dataset.<detail_table>` ON <join_condition>",
    },
    "Sequence": {
        "bq_pattern": "ROW_NUMBER() window function",
        "NEXTVAL": "ROW_NUMBER() OVER (ORDER BY (SELECT NULL))",
        "CURRVAL": "ROW_NUMBER() OVER (ORDER BY (SELECT NULL)) - 1",
    },
    "Stored Procedure": {
        "bq_pattern": "CALL `project.dataset.procedure_name`(...)",
        "note": "Map to BQ stored procedure if it exists, else flag as TODO",
    },
}

# Airflow operator mapping per Informatica task type
DAG_OPERATOR_MAP = {
    "Session":  "BigQueryInsertJobOperator",
    "Command":  "BashOperator",
    "Worklet":  "TaskGroup",
    "Email":    "on_failure_callback with send_email utility",
    "Start":    "skip — DAG start is implicit in Airflow",
}

# WORKFLOWLINK condition_type → Airflow TriggerRule
TRIGGER_RULE_MAP = {
    "unconditional":       "none needed — default Airflow upstream dependency",
    "success_only":        "none needed — TriggerRule.ALL_SUCCESS is the default",
    "success_or_disabled": "TriggerRule.ALL_DONE",
    "on_failure":          "TriggerRule.ONE_FAILED",
    "custom":              "TriggerRule.ALL_DONE — add TODO comment to review condition",
}


def get_sql_context() -> dict:
    return {
        "function_map": FUNCTION_MAP,
        "datatype_map": BQ_DATATYPE_MAP,
        "transform_patterns": TRANSFORM_PATTERN_MAP,
        "timezone": "America/New_York",
        "param_syntax": "Replace $$PARAM_NAME with @PARAM_NAME in BQ scripting syntax",
        "project_placeholder": "@{PROJECT_ID}",
        "dataset_placeholder": "@{DATASET}",
    }


def get_yaml_context() -> dict:
    return {
        "datatype_map": BQ_DATATYPE_MAP,
        "key_convention": "snake_case for all YAML keys",
        "param_prefix": "$$",
        "connection_prefix": "$DBConnection",
        "airflow_variable_pattern": "Variable.get('<key>')",
        "placeholder_value": "<FILL_IN>",
    }


def get_dag_context() -> dict:
    return {
        "operator_map": DAG_OPERATOR_MAP,
        "trigger_rule_map": TRIGGER_RULE_MAP,
        "airflow_version": "2.x",
        "composer_version": "Cloud Composer 2",
        "default_schedule": "None  # all Informatica workflows are ONDEMAND",
        "timezone": "America/New_York",
        "bq_operator": "BigQueryInsertJobOperator",
        "bq_operator_import": "from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator",
    }
