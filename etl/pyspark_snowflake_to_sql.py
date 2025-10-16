import os
import sys
import argparse
from typing import Dict, Any

from pyspark.sql import SparkSession, DataFrame


def build_spark(app_name: str,
                extra_conf: Dict[str, str] | None = None) -> SparkSession:
    builder = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SQL_SHUFFLE_PARTITIONS", "200"))
    )

    if extra_conf:
        for k, v in extra_conf.items():
            builder = builder.config(k, v)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return spark


def read_from_snowflake(spark: SparkSession, options: Dict[str, Any]) -> DataFrame:
    required = [
        "sfURL", "sfUser", "sfPassword", "sfDatabase", "sfSchema", "sfWarehouse", "dbtable"
    ]
    missing = [k for k in required if k not in options or not options[k]]
    if missing:
        raise ValueError(f"Missing Snowflake options: {missing}")

    return (
        spark.read
        .format("net.snowflake.spark.snowflake")
        .options(**options)
        .load()
    )


def write_to_jdbc(df: DataFrame, url: str, table: str, mode: str, properties: Dict[str, str]) -> None:
    if not url or not table:
        raise ValueError("JDBC url and table are required")

    (
        df.write
        .format("jdbc")
        .mode(mode)
        .option("url", url)
        .option("dbtable", table)
        .options(**{k: v for k, v in properties.items() if k not in {"url", "dbtable"}})
        .save()
    )


def parse_args(argv: list[str]):
    parser = argparse.ArgumentParser(description="PySpark ETL: Snowflake -> SQL via JDBC")

    # General
    parser.add_argument("--app-name", default=os.getenv("APP_NAME", "SnowflakeToSQL"))
    parser.add_argument("--mode", default=os.getenv("WRITE_MODE", "append"), choices=["append", "overwrite", "error", "ignore"])

    # Snowflake
    parser.add_argument("--sf-url", default=os.getenv("SF_URL"))
    parser.add_argument("--sf-user", default=os.getenv("SF_USER"))
    parser.add_argument("--sf-password", default=os.getenv("SF_PASSWORD"))
    parser.add_argument("--sf-role", default=os.getenv("SF_ROLE"))
    parser.add_argument("--sf-warehouse", default=os.getenv("SF_WAREHOUSE"))
    parser.add_argument("--sf-database", default=os.getenv("SF_DATABASE"))
    parser.add_argument("--sf-schema", default=os.getenv("SF_SCHEMA"))
    parser.add_argument("--sf-dbtable", default=os.getenv("SF_DBTABLE"), help="Snowflake table or query (use (SELECT ...) alias)")

    # Target JDBC
    parser.add_argument("--jdbc-url", default=os.getenv("JDBC_URL"), help="e.g., jdbc:sqlserver://host:1433;databaseName=db or jdbc:postgresql://host:5432/db")
    parser.add_argument("--jdbc-driver", default=os.getenv("JDBC_DRIVER"), help="e.g., com.microsoft.sqlserver.jdbc.SQLServerDriver or org.postgresql.Driver")
    parser.add_argument("--jdbc-user", default=os.getenv("JDBC_USER"))
    parser.add_argument("--jdbc-password", default=os.getenv("JDBC_PASSWORD"))
    parser.add_argument("--jdbc-table", default=os.getenv("JDBC_TABLE"))

    # Optional transform
    parser.add_argument("--select-columns", default=os.getenv("SELECT_COLUMNS"), help="Comma-separated column list to select")
    parser.add_argument("--filter", default=os.getenv("FILTER_CONDITION"), help="Spark SQL filter condition")

    return parser.parse_args(argv)


def main(argv: list[str]) -> int:
    args = parse_args(argv)

    snowflake_options = {
        "sfURL": args.sf_url,
        "sfUser": args.sf_user,
        "sfPassword": args.sf_password,
        "sfRole": args.sf_role,
        "sfWarehouse": args.sf_warehouse,
        "sfDatabase": args.sf_database,
        "sfSchema": args.sf_schema,
        "dbtable": args.sf_dbtable,
    }

    extra_conf = {
        # Required for Snowflake Spark connector
        "spark.sql.catalogImplementation": "in-memory",
    }

    spark = build_spark(args.app_name, extra_conf=extra_conf)

    try:
        df = read_from_snowflake(spark, snowflake_options)

        if args.select_columns:
            cols = [c.strip() for c in args.select_columns.split(",") if c.strip()]
            if cols:
                df = df.select(*cols)

        if args.filter:
            df = df.filter(args.filter)

        jdbc_props = {
            "driver": args.jdbc_driver or "",
            "user": args.jdbc_user or "",
            "password": args.jdbc_password or "",
        }

        if not args.jdbc_url or not args.jdbc_table:
            raise ValueError("JDBC_URL and JDBC_TABLE must be provided via flags or env vars")

        write_to_jdbc(
            df=df,
            url=args.jdbc_url,
            table=args.jdbc_table,
            mode=args.mode,
            properties=jdbc_props,
        )

        return 0
    finally:
        spark.stop()


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
