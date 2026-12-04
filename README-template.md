# Apache Spark SQL Connector for Google Cloud Spanner

The connector supports reading
[Google Cloud Spanner](https://cloud.google.com/spanner) tables and
[graphs](https://cloud.google.com/spanner/docs/graph/overview) into Spark
[DataFrames](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/dataframe.html)
and
[GraphFrames](https://graphframes.github.io/graphframes/docs/_site/user-guide.html).

## Unreleased Changes

This Readme may include documentation for changes that haven't been released yet.  The latest release's documentation and source code are found here.

https://github.com/GoogleCloudDataproc/spark-spanner-connector/blob/master/README.md

## Requirements

### Enable the Cloud Spanner API
Follow the [instructions](https://cloud.google.com/spanner/docs/create-query-database-console) to create a project or Spanner table if you don't have an existing one.

### Create a Google Cloud Dataproc cluster (Optional)

If you do not have an Apache Spark environment you can create a Cloud Dataproc cluster with pre-configured auth. The following examples assume you are using Cloud Dataproc, but you can use `spark-submit` on any cluster.

Any Dataproc cluster using the API needs the 'Spanner' or 'cloud-platform' [scopes](https://developers.google.com/identity/protocols/oauth2/scopes#spanner). Dataproc clusters don't have the 'spanner' scope by default, but you can create a cluster with the scope. For example:

```
MY_CLUSTER=...
gcloud dataproc clusters create "$MY_CLUSTER" --scopes https://www.googleapis.com/auth/cloud-platform
```

### Permission

If you run a Spark job on the Dataproc cluster, you'll have to assign corresponding [Spanner permission](https://cloud.google.com/spanner/docs/iam#permissions) to the [Dataproc VM service account](https://cloud.google.com/dataproc/docs/concepts/configuring-clusters/service-accounts#dataproc_service_accounts_2). If you choose to use Dataproc Serverless, you'll have to make sure the [Serverless service account](https://cloud.google.com/dataproc-serverless/docs/concepts/service-account#console) has the permission.

## Downloading and Using the Connector

You can find the released jar file from the Releases tag on right of the github page. The name pattern is spark-3.1-spanner-x.x.x.jar. The 3.1 indicates the driver depends on the Spark 3.1 and x.x.x is the Spark Spanner connector version. The alternative way is to use `gs://spark-lib/spanner/spark-3.1-spanner-${next-release-tag}.jar` directly.

### Connector to Spark Compatibility Matrix
| Connector \ Spark | 2.3     | 2.4<br>(Scala 2.11) | 2.4<br>(Scala 2.12) | 3.0     | 3.1     | 3.2     | 3.3     | 3.4     | 3.5     | 4.0     | 4.1     | 4.2     |
|-------------------|---------|---------------------|---------------------|---------|---------|---------|---------|---------|---------|---------|---------|---------|
| spark-3.1-spanner |         |                     |                     |         | &check; | &check; | &check; | &check; | &check; | Note 1  | Note 1  | Note 1  |
| spark-3.2-spanner |         |                     |                     |         |         | &check; | &check; | &check; | &check; | Note 1  | Note 1  | Note 1  |
| spark-3.3-spanner |         |                     |                     |         |         |         | &check; | &check; | &check; | Note 1  | Note 1  | Note 1  |
| spark-3.5-spanner |         |                     |                     |         |         |         |         |         | &check; | Note 1  | Note 1  | Note 1  |
| spark-4.0-spanner |         |                     |                     |         |         |         |         |         |         | &check; | Note 1  | Note 1  |
| spark-4.1-spanner |         |                     |                     |         |         |         |         |         |         |         | &check; | Note 1  |
| spark-4.2-spanner |         |                     |                     |         |         |         |         |         |         |         |         | &check; |

Note 1: Spark compatibility to be tested.

### Connector to Dataproc Image Compatibility Matrix
| Connector \ Dataproc Image | 1.3     | 1.4     | 1.5     | 2.0     | 2.1     | 2.2     | 3.0            | 4.0     | Serverless<br>Image 1.1 | Serverless<br>Image 1.2 | Serverless<br>Image 2.0 | Serverless<br>Image 2.1 | Serverless<br>Image 2.2 | Serverless<br>Image 3.0 | Serverless<br>Image 4.0 |
|----------------------------|---------|---------|---------|---------|---------|---------|----------------|---------|-------------------------|-------------------------|-------------------------|-------------------------|-------------------------|-------------------------|-------------------------|
| spark-3.1-spanner          |         |         |         | &check; | &check; | &check; | Note 1         | Note 1  | &check;                 | Note 1                  | &check;                 | &check;                 | Note 1                  | Note 1                  | Note 1                  |
| spark-3.2-spanner          |         |         |         | &check; | &check; | &check; | Note 1         | Note 1  | &check;                 | Note 1                  | &check;                 | &check;                 | Note 1                  | Note 1                  | Note 1                  |
| spark-3.3-spanner          |         |         |         | &check; | &check; | &check; | Note 1         | Note 1  | &check;                 | Note 1                  | &check;                 | &check;                 | Note 1                  | Note 1                  | Note 1                  |
| spark-3.5-spanner          |         |         |         |         |         | &check; | Note 1         | Note 1  |                         | &check;                 |                         |                         | &check;                 | Note 1                  | Note 1                  |
| spark-4.0-spanner          |         |         |         |         |         |         | &check;        | Note 1  |                         |                         |                         |                         |                         | &check;                 | Note 1                  |
| spark-4.1-spanner          |         |         |         |         |         |         | &check; Note 2 | Note 1  |                         |                         |                         |                         |                         | &check; Note 2          | Note 1                  |
| spark-4.2-spanner          |         |         |         |         |         |         |                | Note 1  |                         |                         |                         |                         |                         |                         | Note 1                  |

Note 1: Dataproc compatibility to be tested.
Note 2: SupportsPushDownJoin requires Managed Service for Apache Spark Dataproc image 3.0-debian13 or 4.0, or Serverless image 4.0. Serverless image 3.0 supports Spark 4.0.1 (not Spark 4.1+), so SupportsPushDownJoin is not available in Serverless image 3.0.

### Connector to Java Compatibility

| Spark/connector version | Compatible Java version |
|-------------------------|-------------------------|
| 3.1, 3.2                | 8 or 11                 |
| 3.3, 3.5                | 8, 11 or 17             |
| 4.x                     | 17+                     |

### Maven / Ivy Package

The connector is published to
[Maven Central](https://repo1.maven.org/maven2/com/google/cloud/spark/spanner/).
You can browse all available versions at
[mvnrepository.com](https://mvnrepository.com/artifact/com.google.cloud.spark.spanner).

Using published packages is the recommended way to consume the connector —
no need to build from source. Supply the artifact coordinates via the
`--packages` option or the `spark.jars.packages` configuration property:

| version   | Connector Artifact                                                     |
|-----------|------------------------------------------------------------------------|
| Spark 4.2 | `com.google.cloud.spark.spanner:spark-4.2-spanner:${next-release-tag}` |
| Spark 4.1 | `com.google.cloud.spark.spanner:spark-4.1-spanner:${next-release-tag}` |
| Spark 4.0 | `com.google.cloud.spark.spanner:spark-4.0-spanner:${next-release-tag}` |
| Spark 3.5 | `com.google.cloud.spark.spanner:spark-3.5-spanner:${next-release-tag}` |
| Spark 3.3 | `com.google.cloud.spark.spanner:spark-3.3-spanner:${next-release-tag}` |
| Spark 3.2 | `com.google.cloud.spark.spanner:spark-3.2-spanner:${next-release-tag}` |
| Spark 3.1 | `com.google.cloud.spark.spanner:spark-3.1-spanner:${next-release-tag}` |

For example, to start a PySpark shell with the connector:

```shell
pyspark --packages com.google.cloud.spark.spanner:spark-3.5-spanner:${next-release-tag}
```

Or in a `spark-submit` job:

```shell
spark-submit --packages com.google.cloud.spark.spanner:spark-3.5-spanner:${next-release-tag} \
    my_job.py
```

You can also set it programmatically when creating a `SparkSession`:

```python
spark = (SparkSession.builder
         .config("spark.jars.packages",
                 "com.google.cloud.spark.spanner:spark-3.5-spanner:${next-release-tag}")
         .getOrCreate())
```

### Specifying the Spark Spanner connector version in a Dataproc cluster

You can use the standard `--packages` or `--jars` (or alternatively, the `spark.jars.packages`/`spark.jars` configuration) to specify the Spark Spanner connector.

Using Maven coordinates (recommended):

```shell
gcloud dataproc jobs submit pyspark --cluster "$MY_CLUSTER" \
    --packages=com.google.cloud.spark.spanner:spark-3.5-spanner:${next-release-tag} \
    --region us-central1 examples/SpannerSpark.py
```

Using a JAR from Google Cloud Storage:

```shell
gcloud dataproc jobs submit pyspark --cluster "$MY_CLUSTER" \
    --jars=gs://spark-lib/spanner/spark-3.5-spanner-${next-release-tag}.jar \
    --region us-central1 examples/SpannerSpark.py
```
## Usage

The connector supports exporting both tables and graphs from Spanner, and importing to Spanner.
It uses the cross language
[Spark SQL Data Source API](https://spark.apache.org/docs/latest/sql-data-sources.html)
to communicate with the
[Spanner Java library](https://github.com/googleapis/java-spanner).

### Exporting Spanner Tables
This is an example of using Python code to connect to a Spanner table. You can find more examples or documentations on the [usage](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.html).

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('Spanner Connect App').getOrCreate()
df = spark.read.format('cloud-spanner') \
   .option("projectId", "$YourProjectId") \
   .option("instanceId", "$YourInstanceId") \
   .option("databaseId", "$YourDatabaseId") \
   .option("table", "$YourTable") \
   .load()
df.show()
```

For support of other languages, you can refer to
[Scala](https://spark.apache.org/docs/latest/api/scala/org/apache/spark/sql/Dataset.html),
[Java](https://spark.apache.org/docs/latest/api/java/index.html?org/apache/spark/sql/Dataset.html),
and
[R](https://spark.apache.org/docs/latest/api/R/reference/SparkDataFrame.html).
You can also refer to
[Scala, Java](https://cloud.google.com/sdk/gcloud/reference/dataproc/jobs/submit/spark),
and
[R](https://cloud.google.com/sdk/gcloud/reference/dataproc/jobs/submit/spark-r)
about how to submit a job for other languages.

#### Table Connector Options

Here are the options supported in the Spark Spanner connector for reading
tables.

Variable|Validation|Comments
---|---|---
projectId|String|The projectID containing the Cloud Spanner database. For Spanner Omni this should always be `default`.
instanceId|String|The instanceID of the Cloud Spanner database. For Spanner Omni this should always be `default`.
databaseId|String|The databaseID of the Cloud Spanner database
table|String|The Table of the Cloud Spanner database that you are reading from. Mutually exclusive with `query`.
query|String|A root-partitionable, read-only SQL query whose results should be loaded as a Spark DataFrame. Mutually exclusive with `table`.
enableDataboost|Boolean|Enable the [Data Boost](https://cloud.google.com/spanner/docs/databoost/databoost-overview), which provides independent compute resources to query Spanner with near-zero impact to existing workloads. Note1: the option may trigger [extra charge](https://cloud.google.com/spanner/pricing#spanner-data-boost-pricing). Note2: this feature is not supported in Spanner Omni.
grpcCompression|String|Compression for gRPC requests and responses. Use `gzip` to enable compression or `identity` to disable it. By default, the Spanner client uses its normal compression settings.
readTimestamp|String|An RFC 3339 timestamp identifying the database snapshot to read. Multiple table reads using the same timestamp observe a consistent snapshot. By default, each table read uses the time when its scan is created.
emulatorHost|String|The host and port of the Spanner emulator (e.g. `localhost:9010`) or a Spanner Omni instance (e.g. `localhost:15000`). When set, the connector connects to the emulator or Spanner Omni instead of Cloud Spanner. Useful for local development and testing.
enablePredicateSql|Boolean|Enable SQL generation for Spark Predicates
indexHint|String|The name of the secondary index to use. This overrides Google Cloud Spanner's automatic query optimizer and forces the database engine to use a specific secondary index.

#### Reading a SQL Query

Provide `query` instead of `table` to load the results of a root-partitionable
Spanner SQL query. The connector infers the DataFrame schema from the query
result, partitions the query across Spark tasks, and supports the same
`readTimestamp`, `enableDataBoost`, and `emulatorHost` options as table reads.
Every output column must have a unique name, so computed expressions need aliases.

Spark filters and column projections applied to the resulting DataFrame are not
pushed into a user-provided query. Include filters and select only the needed
columns in the SQL query itself to have Spanner perform that work.

```python
df = spark.read.format('cloud-spanner') \
   .option("projectId", "$YourProjectId") \
   .option("instanceId", "$YourInstanceId") \
   .option("databaseId", "$YourDatabaseId") \
   .option("query", "SELECT UserId AS id, Name FROM Users WHERE Active") \
   .load()
```

### Writing to Spanner Tables

Here is an example of using Python to write to a Spanner table.
```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName('Spanner Write App').getOrCreate()

columns = ['id', 'name', 'email']
data = [(1, 'John Doe', 'john.doe@example.com'), (2, 'Jane Doe', 'jane.doe@example.com')]
df = spark.createDataFrame(data, columns)

df.write.format('cloud-spanner') \
   .option("projectId", "$YourProjectId") \
   .option("instanceId", "$YourInstanceId") \
   .option("databaseId", "$YourDatabaseId") \
   .option("table", "$YourTable") \
   .mode("append") \
   .save()
```

#### Save Modes

The connector supports the following Spark save modes:

Save Mode|Behavior
---|---
`Append`|Inserts rows into the existing Spanner table (default).
`Overwrite`|Clears the existing data before writing. The behavior can be modified by the `overwriteMode` option (see below). Not supported with `mutationType=delete`, `mutationType=update`, or `operationColumn`, because those writes need the existing rows. With `enablePartialRowUpdates=true`, the columns that the DataFrame omits get their default values.
`ErrorIfExists`|Creates a new table and writes data. Fails if the table already exists. Requires [Spark Catalog support](#spark-catalog-support).
`Ignore`|Creates the table and writes data only if the table does not already exist. A no-op if the table exists. Requires [Spark Catalog support](#spark-catalog-support).

> **Note:** Writing a DataFrame to Spanner from Spark is not a single atomic operation. The connector splits large DataFrames into multiple transactions based on the `bytesPerTransaction` and `mutationsPerTransaction` limits.
>
> Similarly, actions in `Overwrite` are not atomic either - truncate or recreate actions cannot be undone if subsequent write fails.

#### Write Connector Options

These are the options supported in the Spark Spanner connector for writing
tables.

Variable| Validation |Comments
---|------------|---
projectId| String     |The projectID containing the Cloud Spanner database. For Spanner Omni this should always be `default`.
instanceId| String     |The instanceID of the Cloud Spanner database. For Spanner Omni this should always be `default`.
databaseId| String     |The databaseID of the Cloud Spanner database
table| String     |The name of the destination Cloud Spanner table
mutationsPerTransaction| Integer    |The number of mutations to send in a single transaction. Default: 1000
bytesPerTransaction | Long       |Maximum size of each transaction. Default: 1048576 (1MB)
numWriteThreads| Integer    |The number of threads to use for writing per Spark worker.  Default: 8
assumeIdempotentRows| Boolean    |When `true`, the connector uses a higher-throughput 'at-least-once' write mode. See [Spanner documentation](https://docs.cloud.google.com/spanner/docs/batch-write) for use cases and limitations. Default: `false`
maxPendingTransactions| Integer    |The maximum number of concurrent batches that can be in-flight. This is used to control backpressure. Default: 20
mutationType| String     |The row write mode used. Valid values are: `insert`, `insert_or_update` (or `upsert`), `replace`, `update`, and `delete`. With `delete`, each row deletes the Spanner row with the same primary key: the DataFrame needs only the primary key columns, in any order, and `assumeIdempotentRows=true` is supported. The connector rejects other values before it writes anything. Default: `insert_or_update`
overwriteMode| String     |Controls behavior when using `mode("overwrite")`. `truncate` (default) deletes all rows but keeps the table schema. `recreate` drops and recreates the table from the DataFrame schema. The columns keep their Spanner types, such as `JSON` and `UUID`. The primary key comes from DataFrame columns with `spanner.primaryKey` metadata, if they define a different key, and otherwise from the table that it replaces, in that table's key order. The connector builds the new table definition first, so a DataFrame without the primary key columns fails before the table is dropped. The table is emptied or recreated when the write starts, not when Spark plans the query.
enablePartialRowUpdates| Boolean    |When `true`, the connector uses the DataFrame schema instead of the Spanner table schema, allowing writes with a subset of columns. Requires `mutationType` set to `update` or `insert_or_update`. A `replace` write must include every writable column even when this is `true`, because REPLACE clears the columns that the DataFrame omits. Default: `false`
operationColumn| String     |The name of a `STRING` DataFrame column that holds each row's operation, for change data capture (CDC) input such as a Delta Lake change data feed. `insert`, `i`, `c`, and Debezium snapshot reads (`r`, `read`, `snapshot`) use `cdcInsertMode`; `update`, `u`, and `update_postimage` use `cdcUpdateMode`; `upsert` and `insert_or_update` upsert; `strict_insert` inserts; `strict_update` updates; `replace` replaces; `delete` and `d` delete by primary key; and `update_preimage`, `noop`, and `skip` rows are skipped. Each write task coalesces rows that have the same primary key, and a strict update of a row that an earlier row deleted fails, as it does in Spanner. The column is not written to Spanner. When this is set, `mutationType` is ignored. With `enablePartialRowUpdates=true`, `cdcInsertMode` and `cdcUpdateMode` cannot be `replace`, and a `replace` row clears the columns that the DataFrame omits.
versionColumn| String     |The name of an orderable DataFrame column, such as `_commit_version`. When rows have the same primary key, only the row with the highest version is written. The column is not written to Spanner. On Spark 3.1, which cannot cluster the input, cluster it by primary key and sort it by version before the write, and set `inputClusteredByPrimaryKey=true`.
inputClusteredByPrimaryKey| Boolean    |Set to `true` when the DataFrame is already clustered by primary key and sorted by `versionColumn` within each partition, so the rows for each key are next to each other. Each write task then combines the rows for a key as they arrive and does not track keys across batches. Default: `false`
deduplicateByPrimaryKey| Boolean    |When `true`, each write task coalesces rows that have the same primary key and writes only the last one. `operationColumn` and `versionColumn` always coalesce. Default: `false`
cdcInsertMode| String     |The mutation for `insert` operations in `operationColumn`: `insert_or_update`, `insert`, `update`, or `replace`. Default: `insert_or_update`
cdcUpdateMode| String     |The mutation for `update` operations in `operationColumn`: `insert_or_update`, `insert`, `update`, or `replace`. Default: `insert_or_update`
commitTimestampColumns| String     |Comma-separated `TIMESTAMP` columns, created with `allow_commit_timestamp=true`, that every write except a delete sets to the commit timestamp, even when the DataFrame omits them. In PostgreSQL databases, these are `spanner.commit_timestamp` columns. A commit timestamp column can be part of the primary key only for inserts and upserts that do not coalesce rows by primary key. Not supported with `overwriteMode=recreate`.
clusterByPrimaryKey| Boolean    |On Spark 3.2 and later, when `operationColumn`, `versionColumn`, or `deduplicateByPrimaryKey` is set, the connector asks Spark to cluster rows by primary key and sort them by `versionColumn`, so that one task coalesces all the rows for a key. Set to `false` if the input is already clustered; with `versionColumn`, also set `inputClusteredByPrimaryKey=true`. Spark clusters `UUID` key values as case-sensitive strings, so on a table with a `UUID` primary key column, `versionColumn` needs the values in one case (for example, `lower(id)`) and `inputClusteredByPrimaryKey=true`. Default: `true`
deleteUsePartitionedDml| Boolean    |For Spark SQL `DELETE FROM` on a catalog table, runs the delete as Partitioned DML instead of one transaction. A delete without a `WHERE` clause, or one that exceeds Spanner's transaction limits, uses Partitioned DML anyway. Default: `false`
grpcCompression| String     |Compression for gRPC requests and responses. Use `gzip` to enable compression or `identity` to disable it. By default, the Spanner client uses its normal compression settings.
emulatorHost| String     |The host and port of the Spanner emulator (e.g. `localhost:9010`) or a Spanner Omni instance (e.g. `localhost:15000`). When set, the connector connects to the emulator or Spanner Omni instead of Cloud Spanner. Useful for local development and testing.

`mutationsPerTransaction` and `bytesPerTransaction` are both used when building a transaction to send to spanner.

Spanner column names are case-insensitive, so the connector rejects a DataFrame
with two columns whose names differ only by case.

#### Generated Columns

Reads return
[generated columns](https://cloud.google.com/spanner/docs/generated-column/how-to).
Writes can omit them, even without `enablePartialRowUpdates`, because Spanner
computes them. `insert`, `insert_or_update`, and `replace` writes reject a
DataFrame that includes a generated column. `update` writes accept generated
primary key columns, and `delete` writes accept any generated column. A delete
needs the generated primary key columns, because they are part of the key.

On tables whose primary key includes a generated column, `operationColumn` is
not supported, and `versionColumn` and `deduplicateByPrimaryKey` need
`mutationType` set to `update` or `delete`.


#### Structured Streaming

The connector is also a
[Structured Streaming](https://spark.apache.org/docs/latest/structured-streaming-programming-guide.html)
sink. Each micro-batch is written with the write options above, including
`mutationType=delete` and `operationColumn`. Delivery is at-least-once: a
retried micro-batch writes its rows again, so use writes that are safe to
repeat, such as `insert_or_update`, `delete`, or CDC rows with
`versionColumn`. Only the append output mode is supported. Spark 3.1 and 3.2 do
not cluster streaming writes by primary key, so there `versionColumn` needs
`inputClusteredByPrimaryKey=true`.

```python
(stream_df.writeStream.format("cloud-spanner")
    .option("projectId", "$YourProjectId")
    .option("instanceId", "$YourInstanceId")
    .option("databaseId", "$YourDatabaseId")
    .option("table", "$YourTable")
    .option("checkpointLocation", "$YourCheckpointDir")
    .start())
```

#### Data Types
The connector supports writing the following Spark data types to Spanner.

##### GoogleSQL
Spark Data Type|Spanner GoogleSql Type
---|---
`LongType`|`INT64`
`StringType`|`STRING`
`BooleanType`|`BOOL`
`DoubleType`|`FLOAT64`
`BinaryType`|`BYTES`
`TimestampType`|`TIMESTAMP`
`DateType`|`DATE`
`DecimalType`|`NUMERIC`
`ArrayType(ElementType)`|`ARRAY<ElementType>`

Spark Array Element Type|Spanner GoogleSql Array Type
---|---
`LongType`|`ARRAY<INT64>`
`StringType`|`ARRAY<STRING>`
`BooleanType`|`ARRAY<BOOL>`
`DoubleType`|`ARRAY<FLOAT64>`
`BinaryType`|`ARRAY<BYTES>`
`TimestampType`|`ARRAY<TIMESTAMP>`
`DateType`|`ARRAY<DATE>`
`DecimalType`|`ARRAY<NUMERIC>`

##### PostgreSQL
Spark Data Type|Spanner PostgreSql Type
---|---
`LongType`|`bigint`/`int8`
`StringType`|`varchar`/`text`/`character varying`
`BooleanType`|`bool`/`boolean`
`DoubleType`|`double precision`/`float8`
`BinaryType`|`bytea`
`TimestampType`|`timestamptz`/`timestamp with time zone`
`DateType`|`date`
`DecimalType`|`numeric`/`decimal`
`ArrayType(ElementType)`|`ElementType[]`

Spark Array Element Type|Spanner PostgreSql Array Type
---|---
`LongType`|`bigint[]`/`int8[]`
`StringType`|`varchar[]`/`text[]`/`character varying[]`
`BooleanType`|`bool[]`/`boolean[]`
`DoubleType`|`double precision[]`/`float8[]`
`BinaryType`|`bytea[]`
`TimestampType`|`timestamptz[]`/`timestamp with time zone[]`
`DateType`|`date[]`
`DecimalType`|`numeric[]`/`decimal[]`
`StructType`|`JSON`
> Pre-existing Google Spanner limitations apply. Specifically:
> - Column value size is limited to 10MB,
> - In GoogleSQL, `NUMERIC` type is limited to 9 digits of scale, Spark supports up to 38.

The connector also writes some Spark types to wider Spanner types without losing
data: `IntegerType`, `ShortType`, and `ByteType` to `INT64` (`bigint`), and
`FloatType` to `FLOAT64` (`double precision`), including array elements. It
writes a `StringType` value, or an array of strings, to a `JSON` (GoogleSQL) or
`jsonb` (PostgreSQL) column as JSON.

### Spark Catalog Support <a id="spark-catalog-support"></a>

The connector implements the Spark
[TableCatalog](https://spark.apache.org/docs/latest/api/java/org/apache/spark/sql/connector/catalog/TableCatalog.html)
interface, allowing you to manage Spanner tables using Spark SQL DDL statements
such as `CREATE TABLE`, `DROP TABLE`, `INSERT INTO`, and `SELECT`.

#### Configuring the Catalog

Register the Spanner catalog in your Spark session configuration:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder
         .appName("Spanner Catalog App")
         .config("spark.sql.catalog.spanner",
                 "com.google.cloud.spark.spanner.SpannerCatalog")
         .config("spark.sql.catalog.spanner.projectId", "<PROJECT_ID>")
         .config("spark.sql.catalog.spanner.instanceId", "<SPANNER_INSTANCE_ID>")
         .config("spark.sql.catalog.spanner.databaseId", "<SPANNER_DATABASE_ID>")
         .getOrCreate())
```

On Dataproc, you can pass these as cluster properties:

```shell
gcloud dataproc clusters create "$MY_CLUSTER" \
    --properties "spark:spark.sql.catalog.spanner=com.google.cloud.spark.spanner.SpannerCatalog,spark:spark.sql.catalog.spanner.projectId=<PROJECT_ID>,spark:spark.sql.catalog.spanner.instanceId=<SPANNER_INSTANCE_ID>,spark:spark.sql.catalog.spanner.databaseId=<SPANNER_DATABASE_ID>"
```

#### Creating Tables

Use `CREATE TABLE` with the `USING` clause and specify primary keys via
`TBLPROPERTIES`:

```sql
CREATE TABLE spanner.my_table (
    id BIGINT NOT NULL,
    name STRING,
    score DOUBLE
) USING `cloud-spanner`
TBLPROPERTIES('primaryKeys' = 'id')
```

For composite primary keys, provide a comma-separated list:

```sql
TBLPROPERTIES('primaryKeys' = 'id, name')
```

Use `CREATE TABLE IF NOT EXISTS` to skip creation when the table already exists
(Ignore save mode).

#### Inserting Data

```sql
INSERT INTO spanner.my_table VALUES (1, 'Alice', 95.5)
```

#### Querying Data

```sql
SELECT * FROM spanner.my_table WHERE score > 90
```

#### Dropping Tables

```sql
DROP TABLE spanner.my_table
```

#### Using the DataFrame API with the Catalog

You can also use the DataFrame `writeTo` API for `ErrorIfExists` semantics:

```python
df.writeTo("spanner.my_table").tableProperty("primaryKeys", "id").create()
```

#### Incremental Writes to Catalog Tables

Catalog tables accept the write options above. By default, Spark matches the
columns of `INSERT INTO` and `df.writeTo` to the table's writable columns, as
for any catalog table (`STORED` generated columns are omitted automatically on
Spark 3.4 and later; on Spark 3.1 to 3.3, set `acceptAnySchema=true` to omit
them). To write a subset of columns with `enablePartialRowUpdates`, delete rows
with `mutationType=delete`, or apply CDC rows with `operationColumn`, set the
catalog option `acceptAnySchema=true`. Under `acceptAnySchema=true`, Spark skips
positional output resolution and all writes (including SQL `INSERT INTO ...
SELECT`) match columns by name rather than `SELECT` position, so name or alias
the DataFrame or `SELECT` columns after the table's columns:

```python
spark.conf.set("spark.sql.catalog.spanner.acceptAnySchema", "true")
(changes_df.writeTo("spanner.my_table")
    .option("operationColumn", "_change_type")
    .append())
```

#### Deleting Rows

`DELETE FROM` deletes the rows that match its `WHERE` clause in one
transaction. The connector translates the filters to Spanner SQL and rejects
filters that it cannot translate. If the transaction exceeds Spanner's
mutation or resource limits, the connector runs the delete as Partitioned DML
instead. A `DELETE FROM` without a `WHERE` clause deletes every row with
Partitioned DML, and a condition that is always false deletes nothing.

```sql
DELETE FROM spanner.my_table WHERE score < 10
```

### Exporting Spanner Graphs

To export [Spanner Graphs](https://cloud.google.com/spanner/docs/graph/overview),
please use the Python class `SpannerGraphConnector` included in the jar.

The connector supports exporting the graph into separate node and edge
DataFrames, and exporting the graph into
[GraphFrames](https://graphframes.github.io/graphframes/docs/_site/user-guide.html)
directly.

This is an example of exporting a graph from Spanner as a GraphFrame:

```python
from pyspark.sql import SparkSession

spark = (SparkSession.builder.appName("spanner-graphframe-graphx-example")
         .config("spark.jars.packages", "graphframes:graphframes:0.8.4-spark3.5-s_2.12")
         .config("spark.jars", path_to_connector_jar)
         .getOrCreate())

spark.sparkContext.addPyFile(path_to_connector_jar)
from spannergraph import SpannerGraphConnector

connector = (SpannerGraphConnector()
             .spark(spark)
             .project("$YourProjectId")
             .instance("$YourInstanceId")
             .database("$YourDatabaseId")
             .graph("$YourGraphId"))

g = connector.load_graph()
g.vertices.show()
g.edges.show()
```

To export node and edge DataFrames instead of GraphFrames, please use
`load_dfs` instead:

```python
df_vertices, df_edges, df_id_map = connector.load_dfs()
```

#### Node ID Mapping

While Spanner Graph allows nodes to be identified with more than one element
key, many libraries for processing graphs, including GraphFrames, expect only
one ID field, ideally integers.

When node IDs are not integers, the connector assigns a unique integer ID to
each row in node tables and maps node keys in edge tables to integer IDs with
DataFrame joins by default. Please use `load_graph_and_mapping` or `load_dfs`
to retrieve the mapping when loading a graph:

```python
g, df_id_map = connector.load_graph_and_mapping()
```

or

```python
df_vertices, df_edges, df_id_map = connector.load_dfs()
```

If you do not want to let the connector perform this mapping, please specify
`.export_string_ids(True)` to let the connector output string concatenations of
table IDs (generated by the connector based on the graph schema) and element
keys directly. The format of the concatenated strings is
`{table_id}@{key_1}|{key_2}|{key_3}|...`, where element keys joined with `|` as
the separator, and `\ ` being used as the escape character. For example, the
string ID of a node with table ID `1` and keys `(a, b|b, c\c)` will be
`1@a|b\|b|c\\c`.

#### Graph Connector Options

Here is a summary of the options supported by the graph connector.
Please refer to the API documentation of
[`SpannerGraphConnector`](python/spannergraph/_connector.py) for details.

##### Required

| Option                  | Summary of Purpose                                                                              |
|-------------------------|-------------------------------------------------------------------------------------------------|
| spark                   | The spark session to read graph to                                                              |
| project                 | ID of the Google Cloud project containing the graph. For Spanner Omni this is always `default`. |
| instance                | ID of the Spanner instance containing the graph. For Spanner Omni this is always `default`.     |
| database                | ID of the Spanner database containing the graph                                                 |
| graph                   | Name of the graph as defined in the database schema                                             |

##### Optional

| Option                  | Summary of Purpose                                                                                                                         | Default                                                   |
|-------------------------|--------------------------------------------------------------------------------------------------------------------------------------------|-----------------------------------------------------------|
| data_boost              | Enable [Data Boost](https://cloud.google.com/spanner/docs/databoost/databoost-overview). This feature is not supported in Spanner Omni.                                                                   | Disabled                                                  |
| partition_size_bytes    | The [partitionSizeBytes](https://cloud.google.com/spanner/docs/reference/rest/v1/PartitionOptions) hint for Spanner                                                                                             | No hint provided                                          |
| repartition             | Enable repartitioning of node and edge DataFrames and set the target number of partitions                                                  | No repartitioning                                         |
| read_timestamp          | The timestamp of the snapshot to read from                                                                                                 | Read the snapshot at the time when load is called         |
| symmetrize_graph        | Symmetrizes the output graph by adding reverse edges                                                                                       | No symmetrization                                         |
| export_string_ids       | Output string concatenations of the element keys instead of assigning integer IDs and performing joins                                     | Output integer IDs                                        |
| node_label / edge_label | Specify label element filters, additional properties to fetch, and element-wise property filters (details below)                           | Export all nodes and edges and no element property        |
| node_query / edge_query | Overwrite the queries used to fetch nodes and edges (details below)                                                                        | Use queries generated by the connector                    |

#### Filters and Element Properties

You can choose to include only graph elements with specific labels by providing
`node_label` and/or `edge_label` options. `node_label` and `edge_label` can also
be used to specify element properties to include in the output and additional
element-wise filters (i.e., WHERE clauses). The columns for the returned
properties will be prefixed with "property_" to avoid naming conflicts (e.g.,
when fetching a property named "id").

To fetch additional properties or specify an element-wise filter without
performing any filtering by label, please use `"*"` to match any label. Other
label filters of the same type (node/edge) cannot be used if a `"*"` label
filter is specified for that type.

This example fetches all nodes with their "name" property, all "KNOWS" edges
with their "SingerId" and "FriendId" properties, and all "CREATES_MUSIC" edges
with a release date after 1900-01-01:

```python
connector = (connector
             .node_label("*", properties=["name"])
             .edge_label("KNOWS", properties=["SingerId", "FriendId"])
             .edge_label("CREATES_MUSIC", where="release_date > '1900-01-01'"))
```

#### Direct Queries

In addition to letting the connector generate queries to read nodes and edges
from Spanner, you can provide your own GQL queries with `node_query` and
`edge_query` to fetch the node and edge tables, with some restrictions:

- The queries must be
  [root-partitionable](https://cloud.google.com/spanner/docs/reads#read_data_in_parallel).
- The output columns must meet the following conditions:
    - A column in the node DataFrame is named "id".
      This column will be used to identify nodes.
    - A column in the edge DataFrame is named "src".
      This column will be used to identify source nodes.
    - A column in the edge DataFrame is named "dst".
      This column will be used to identify destination nodes.

This example provides custom GQL queries to fetch the node and edge tables of
the graph:

```python
node_query = "SELECT * FROM GRAPH_TABLE " \
             "(MusicGraph MATCH (n:SINGER) RETURN n.id AS id)"
edge_query = "SELECT * FROM GRAPH_TABLE " \
             "(MusicGraph MATCH -[e:KNOWS]-> " \
             "RETURN e.SingerId AS src, e.FriendId AS dst)"
connector = (connector
             .node_query(node_query)
             .edge_query(edge_query))
```

#### Source and Destination Key Limitation

Currently, the graph connector expects source_key and destination_key of an Edge
to match the node_element_key of the referenced source and destination Node
respectively
([Element Definition](https://cloud.google.com/spanner/docs/reference/standard-sql/graph-schema-statements#element_definition)).
For example, if an edge table *E* references a node table *N* as source nodes,
and *N* has a 2-part compound [node_c1, node_c2] as its node_element_key, the
source_key of *E* must also be a 2-part compound [edge_c1, edge_c2]. A partial
match, e.g. source_key = [edge_c1], can logically form a hypergraph and is not
supported.

### Data Types

Here are the mappings for supported Spanner data types.

Spanner GoogleSql Type| Spark Data Type |Notes
---------|---------------|---------------------------------------------------------
ARRAY    | ArrayType     | Nested ARRAY is not supported, e.g. ARRAY<ARRAY<BOOL>>.
BOOL     | BooleanType   |
BYTES    | BinaryType    |
DATE     | DateType      | The date range is [1700-01-01, 9999-12-31].
FLOAT64  | DoubleType    |
INT64    | LongType      | The supported integer range is [-9,223,372,036,854,775,808, 9,223,372,036,854,775,807]
JSON     | StringType    | Spark has no JSON type. The values are read as String.
NUMERIC  | DecimalType   | The NUMERIC will be converted to DecimalType with 38 precision and 9 scale, which is the same as the Spanner definition.
STRING   | StringType    |
TIMESTAMP| TimestampType | Only microseconds will be converted to Spark timestamp type. The range of timestamp is  [0001-01-01 00:00:00, 9999-12-31 23:59:59.999999]
UUID     | StringType    |

### Filter Pushdown

The connector automatically computes column and pushdown filters the DataFrame's `SELECT` statement e.g.

```
df.select("word")
  .where("word = 'Hamlet' or word = 'Claudius'")
  .collect()
```

filters to the column `word`  and pushed down the predicate filter `word = 'hamlet' or word = 'Claudius'`. Note filters containing ArrayType column is not pushed down.

Filter pushdown is not supported for user-provided SQL queries or when exporting
graphs. Column projection pushdown is also not supported for user-provided SQL
queries.

### Monitoring

When Data Boost is enabled, the usage can be monitored by using Cloud Monitoring. The [page]([url](https://cloud.google.com/spanner/docs/databoost/databoost-monitor#use_to_track_usage)) explains how to do that step by step. The usage cannot be grouped by the Spark job id though.

### Debugging

Dataproc [web interface]([url](https://cloud.google.com/dataproc/docs/concepts/accessing/cluster-web-interfaces)) can be used to debug especially to tune the performance. On the `YARN Application Timeline` page, it displays the execution timeline details for the executors and other functions. You can assign more workers if there are many tasks assigned to a same executor.

### Root-partitionable Query

When DataBoost is enabled, all queries that are fed into Cloud Spanner must be root-partionable. Please see [`Read data in parallel`](https://cloud.google.com/spanner/docs/reads#read_data_in_parallel) for more details. If you encounter an issue related to partitioning when using this connector, it is probably that the table being read from is not supported.

### PostgreSQL

The connector supports the Spanner [PostgreSQL interface-enabled databases](https://cloud.google.com/spanner/docs/postgresql-interface#postgresql-components).

The `table` option first matches a table name exactly, which finds tables
created with a quoted mixed-case name. Otherwise it uses the lower-case name
that PostgreSQL stores for an unquoted name, so `MyTable` finds a table created
with `CREATE TABLE MyTable`.

#### Data types

Spanner PostgreSql Type|Spark Data Type|Notes
---|---|---
array                                |ArrayType    | Nested array is not supported.
bool / boolean                       |BooleanType  |
bytea                                |BinaryType   |
date                                 |DateType     | The date range is [1700-01-01, 9999-12-31].
double precision / float8            |DoubleType   |
int8 / bigint                        |LongType     | The supported integer range is [-9,223,372,036,854,775,808, 9,223,372,036,854,775,807]
jsonb                                |StringType   | Spark has no JSON type. The values are read as String.
numeric / decimal                    |DecimalType  | The NUMERIC will be converted to DecimalType with 38 precision and 9 scale, which is the same as the Spanner definition.
varchar / text / character varying   |StringType   |
timestamptz/timestamp with time zone |TimestampType| Only microseconds will be converted to Spark timestamp type. The range of timestamp is  [0001-01-01 00:00:00, 9999-12-31 23:59:59.999999]
uuid                                 |StringType   |

#### Filter Pushdown

Since jsonb is converted to StringType in Spark, a filter containing jsonb column can only be pushed down as a string filter. For the jsonb column, `IN` filter is not pushdown to Cloud Spanner.

Filters containing array column will not be pushed down.

#### Join Pushdown

Join pushdown is supported in `spark-4.1-spanner` and `spark-4.2-spanner` (Spark 4.1+).
Spanner requires that pushdown joins are on interleaved tables. Attempts to pushdown joins on other tables will result in Spark executing the join.
Spark currently supports pushdown joins in the Managed Service for Apache Spark Dataproc image 3.0-debian13 or later. Debian12 does not support this.
Spark requires that the Spark session is configured with `spark.sql.optimizer.datasourceV2JoinPushdown` set to `true` to enable the pushdown join feature.

```
    spark = SparkSession.builder.appName('MyApp').getOrCreate()
    spark.conf.set(
        "spark.sql.optimizer.datasourceV2JoinPushdown",
        "true"
    )
```

Further this connector requires that `enablePredicateSql` is also set to generate the join SQL for pushdown.

```
    spark.read.format("cloud-spanner")
    .option("projectId", project_id)
    .option("instanceId", instance_id)
    .option("databaseId", database_id)
    .option("table", table)
    .option("enablePredicateSql", True)
    .load()
```

#### Index Hints and Partitioned Reads

The Spark Spanner connector uses Cloud Spanner's `PartitionQuery` API to execute reads in parallel across Spark partitions. As a result, queries pushed down to Spanner must satisfy the requirements for a **root-partitionable query**.

You can specify a Cloud Spanner index hint using the `FORCE_INDEX` query hint, by adding an indexHint table connector option.

Index hints are supported for both table scans and joins, but an index hint can affect the execution plan chosen by Spanner. Consequently, adding an index hint can cause a query that was previously root partitionable to become non-partitionable.

For example, a query without an index hint may be accepted by `PartitionQuery`, while the same query with `FORCE_INDEX` may be rejected by Spanner because its resulting execution plan does not have a `DistributedUnion` at the root.

Index hints can also be used successfully with partitionable joins. Whether a particular hinted join is root partitionable depends on the query, indexes, schema, and execution plan selected by Spanner.

##### Recommendations

When using index hints with the Spark Spanner connector:

- Ensure that the complete SQL query is **root partitionable** according to Cloud Spanner's `PartitionQuery` requirements.
- Test the query with the index hint enabled. Do not assume that a query remains partitionable after adding `FORCE_INDEX`.
- Pay particular attention to joins. An index hint on one side of a join can change the execution plan and may make the complete query non-partitionable.
- Prefer indexes that provide an appropriate access path for the query while still allowing Spanner to produce a distributed execution plan.
- Do not assume that an index hint merely changes performance characteristics. `FORCE_INDEX` can change whether the query is eligible for partitioned execution.
- If Spanner reports that a query is not root partitionable, changing the index hint or query shape may be necessary.

The connector does not independently determine whether an arbitrary SQL query will be root partitionable. Partitionability is ultimately determined by Cloud Spanner's query execution plan.

For more information, see the Cloud Spanner documentation on [reading data in parallel](https://cloud.google.com/spanner/docs/reads#read_data_in_parallel).

##### Important: Valid Spanner SQL Is Not Necessarily Partitionable

A query may be valid Cloud Spanner SQL and execute successfully through a normal Spanner query execution path while still being unsuitable for the Spark Spanner connector's partitioned-read execution.

The Spark Spanner connector requires queries to be executable through `PartitionQuery`. Therefore, an index hint or other query construct that is valid in Cloud Spanner may nevertheless prevent the query from being used by the connector if the resulting query is not root partitionable.

In particular, index hints should be considered part of the query's execution characteristics, not simply an instruction to prefer one index over another.
