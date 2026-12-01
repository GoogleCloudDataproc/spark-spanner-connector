# Release Notes

## Next

*   Add row-level deletes (`mutationType=delete`). A delete DataFrame needs only
    the primary key columns, in any order, and supports
    `assumeIdempotentRows=true`.
*   Support generated columns: reads return them, and writes can omit them.
*   Write strings to `JSON` and `jsonb` columns, and write integer and float
    values to wider `INT64` and `FLOAT64` columns.
*   Validate `mutationType` before writing, reject `SaveMode.Overwrite` for
    deletes and updates, and empty or recreate the table when the write starts
    instead of when Spark plans the query. `recreate` keeps the Spanner types
    of the columns and the order of the primary key, and builds the new table
    definition before dropping the table.
*   Reject DataFrame columns whose names differ only by case, and find unquoted
    PostgreSQL tables from a mixed-case `table` option.
*   Add change data capture (CDC) writes. `operationColumn` applies inserts,
    updates, and deletes from one DataFrame, `versionColumn` and
    `deduplicateByPrimaryKey` write only the latest row for each primary key,
    and `commitTimestampColumns` sets commit timestamp columns.
*   On Spark 3.2 and later, cluster CDC and deduplicating writes by primary key
    and sort them by `versionColumn` (`clusterByPrimaryKey`).
*   Support incremental writes to `SpannerCatalog` tables (`df.writeTo` and
    `INSERT INTO` with the write options; partial-row, delete, and CDC writes
    need the catalog option `acceptAnySchema=true`), Spark SQL `DELETE FROM`,
    and Structured Streaming writes in append mode.

## 1.6.0 - 2026-11-18

*   Add Spark 4.2 support (`spark-4.2-spanner`, Scala 2.13, Java 17).

## 1.5.1 - 2026-11-12

*   Upgrade gRPC to 1.85.1 (bundles Netty 4.2.17), Guava to 33.7.2-jre and
    OpenTelemetry to 1.67.0 to fix known vulnerabilities.
*   Relocate the bundled OpenTelemetry (`io.opentelemetry`) and CEL (`dev.cel`)
    classes under `com.google.cloud.spark.spanner.repackaged`.

## 1.5.0 - 2026-09-02

*   Add a `query` option for reading partitionable SQL query results as Spark DataFrames.
*   Add a `readTimestamp` option for reading tables from a consistent database snapshot.
*   Add support for TPC-H benchmarking (framework integration and Databricks execution).
*   Add integration test support for Spanner Omni.
*   Add join pushdown support when enabled by option.
*   Add Spark 4.1 support.
*   Add UUID data type support.
*   Add index hint support to enable use of secondary indexes:
    *   Enabled for table reads and join reads.
    *   README.md updated with minimum criteria required to use index hints.
*   Testing enhancements:
    *   Upgrade acceptance testing for read operations.
    *   Explicitly configure the service account in acceptance tests for Dataproc Serverless 3.0+.
    *   Configure Google Cloud Build to run integration tests using the Spanner emulator.

## 1.4.0 - 2026-05-08

*   Add Spark 4.0 support.
*   Fix the acceptance test flakiness.

## 1.3.0 - 2026-03-13

*   Add a tool to run write-only performance benchmarks.
*   Support array type and add a solution for struct type in the write
    connector.
*   Add support for different mutation modes (INSERT, UPDATE, UPSERT, REPLACE).
*   Add Spark Catalog support and `ErrorIfExists`, `Ignore`, `Override` save
    modes.

## 1.2.2 - 2026-02-05

*   Artifacts are now published to Maven Central.

## 1.2.1 - 2026-02-04

*   Add spanner spark 3.5 connector support.

## 1.2.0 - 2026-01-20

*   Add write support to Spanner.

## 1.1.1 - 2025-12-18

*   Prefix column names with table name to avoid ambiguity
*   Make table name lookup case-insensitive for GoogleSQL

## 1.1.0 - 2024-12-20

*   Add support for exporting graphs from Spanner

## 1.0.0 - 2023-11-13

*   Initial release.
