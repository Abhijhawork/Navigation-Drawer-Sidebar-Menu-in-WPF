#!/usr/bin/env bash
set -euo pipefail

# Usage: ./scripts/run_snowflake_to_sql.sh [extra spark-submit args --] [etl args]
# Required env vars for packages (override to pin versions):
#   SF_SPARK_CONNECTOR_VERSION (default: 2.11.0-spark_3.5)
#   SF_JDBC_VERSION (default: 3.16.2)
#   JDBC_DRIVER_COORD (default: empty; e.g., com.microsoft.sqlserver:mssql-jdbc:12.6.1.jre11)

SF_SPARK_CONNECTOR_VERSION=${SF_SPARK_CONNECTOR_VERSION:-2.11.0-spark_3.5}
SF_JDBC_VERSION=${SF_JDBC_VERSION:-3.16.2}
JDBC_DRIVER_COORD=${JDBC_DRIVER_COORD:-}

PACKAGES=(
  "net.snowflake:spark-snowflake_${SF_SPARK_CONNECTOR_VERSION}"
  "net.snowflake:snowflake-jdbc:${SF_JDBC_VERSION}"
)

if [[ -n "${JDBC_DRIVER_COORD}" ]]; then
  PACKAGES+=("${JDBC_DRIVER_COORD}")
fi

SPARK_PACKAGES=$(IFS=,; echo "${PACKAGES[*]}")

# Allow passing extra spark-submit args before a '--'
EXTRA_SPARK_ARGS=()
ETL_ARGS=()
PASSTHRU=0
for arg in "$@"; do
  if [[ "${arg}" == "--" ]]; then
    PASSTHRU=1
    continue
  fi
  if [[ ${PASSTHRU} -eq 0 ]]; then
    EXTRA_SPARK_ARGS+=("${arg}")
  else
    ETL_ARGS+=("${arg}")
  fi
done

exec spark-submit \
  --packages "${SPARK_PACKAGES}" \
  "$(dirname "$0")/../etl/pyspark_snowflake_to_sql.py" \
  "${ETL_ARGS[@]}" \
  "${EXTRA_SPARK_ARGS[@]}"
