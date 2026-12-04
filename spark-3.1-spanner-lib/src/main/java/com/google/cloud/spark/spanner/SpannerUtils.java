// Copyright 2023 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package com.google.cloud.spark.spanner;

import static java.nio.charset.StandardCharsets.UTF_8;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.api.gax.retrying.RetrySettings;
import com.google.api.gax.rpc.FixedHeaderProvider;
import com.google.api.gax.rpc.StatusCode.Code;
import com.google.cloud.ByteArray;
import com.google.cloud.spanner.DatabaseId;
import com.google.cloud.spanner.Dialect;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.SessionPoolOptions;
import com.google.cloud.spanner.Spanner;
import com.google.cloud.spanner.SpannerOptions;
import com.google.cloud.spanner.Struct;
import com.google.cloud.spanner.Type;
import com.google.cloud.spanner.Value;
import com.google.cloud.spanner.connection.Connection;
import com.google.cloud.spanner.connection.ConnectionOptions;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.base.Verify;
import com.google.common.collect.ImmutableList;
import com.google.common.io.CharStreams;
import com.google.common.io.Closeables;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.sql.Timestamp;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import javax.annotation.Nullable;
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.GenericInternalRow;
import org.apache.spark.sql.catalyst.util.GenericArrayData;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.Decimal;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.unsafe.types.UTF8String;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.threeten.bp.Duration;

public class SpannerUtils {
  private static final Logger logger = LoggerFactory.getLogger(SpannerUtils.class);

  // GCP project ID naming rules (also allows legacy domain-scoped projects like
  // "example.com:my-project" and numeric project IDs):
  //   https://cloud.google.com/resource-manager/docs/creating-managing-projects
  private static final Pattern VALID_PROJECT_ID_PATTERN =
      Pattern.compile("^[a-z][a-z0-9.:-]*[a-z0-9]$|^[0-9]+$");

  // Spanner resource ID naming rules (superset covering both instance and database IDs):
  // Instance IDs: [a-z][-a-z0-9]*[a-z0-9], 2-64 chars.
  //   https://cloud.google.com/spanner/docs/reference/rest/v1/projects.instances/create
  // Database IDs: [a-z][a-z0-9_\-]*[a-z0-9], 2-30 chars.
  //   https://cloud.google.com/spanner/docs/reference/rest/v1/projects.instances.databases/create
  private static final Pattern VALID_ID_PATTERN = Pattern.compile("^[a-z][a-z0-9_-]*[a-z0-9]$");

  private static final RetrySettings RETRY_SETTING =
      RetrySettings.newBuilder()
          .setInitialRpcTimeout(Duration.ofHours(2))
          .setMaxRpcTimeout(Duration.ofHours(2))
          .setTotalTimeout(Duration.ofHours(2))
          .setRpcTimeoutMultiplier(1.0)
          .setInitialRetryDelay(Duration.ofSeconds(2))
          .setMaxRetryDelay(Duration.ofSeconds(60))
          .setRetryDelayMultiplier(1.5)
          .setMaxAttempts(100)
          .build();
  private static final ObjectMapper jsonMapper = new ObjectMapper();

  @VisibleForTesting
  static String GCP_REGION_PART = getGcpRegion().map(region -> " region/" + region).orElse("");

  @VisibleForTesting
  static String DATAPROC_IMAGE_PART =
      Optional.ofNullable(System.getenv("DATAPROC_IMAGE_VERSION"))
          .map(image -> "dataproc-image/" + image)
          .orElse("");

  static final String CONNECTOR_VERSION = loadConnectorVersion();

  public static final String COLUMN_TYPE = "col_type";

  public static final String PRIMARY_KEY_TAG = "spanner.primaryKey";
  public static final String GENERATED_COLUMN_TAG = "spanner.generated";
  public static final String CATALOG_INSERT_OPTION = "spanner.catalogInsert";

  public static final String MUTATION_TYPE_OPTION = "mutationType";
  public static final String OPERATION_COLUMN_OPTION = "operationColumn";
  public static final String VERSION_COLUMN_OPTION = "versionColumn";
  public static final String COMMIT_TIMESTAMP_COLUMNS_OPTION = "commitTimestampColumns";
  public static final String CDC_INSERT_MODE_OPTION = "cdcInsertMode";
  public static final String CDC_UPDATE_MODE_OPTION = "cdcUpdateMode";
  public static final String DEDUPLICATE_BY_PK_OPTION = "deduplicateByPrimaryKey";
  public static final String INPUT_CLUSTERED_BY_PK_OPTION = "inputClusteredByPrimaryKey";

  public static Long SECOND_TO_DAYS = 60 * 60 * 24L;

  private static final String SPARK_VERSION = org.apache.spark.package$.MODULE$.SPARK_VERSION();
  private static final String JAVA_VERSION = System.getProperty("java.runtime.version");
  private static final String SCALA_VERSION = scala.util.Properties.versionNumberString();

  private static final String USER_AGENT =
      String.format(
          "spark-spanner/%s spark/%s java/%s scala/%s %s %s",
          CONNECTOR_VERSION,
          SPARK_VERSION,
          JAVA_VERSION,
          SCALA_VERSION,
          GCP_REGION_PART,
          DATAPROC_IMAGE_PART);
  private static final SessionPoolOptions defaultSessionPoolOptions =
      SessionPoolOptions.newBuilder().build();

  private static String loadConnectorVersion() {
    try {
      Properties buildProperties = new Properties();
      InputStream inputStream =
          SpannerUtils.class.getResourceAsStream("/spark-spanner-connector.properties");
      if (inputStream == null) {
        // Failed to fetch the Spark Spanner connector version.
        return "";
      }
      buildProperties.load(inputStream);
      return buildProperties.getProperty("connector.version");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }

  // Queries the GCE metadata server
  @VisibleForTesting
  static Optional<String> getGcpRegion() {
    RequestConfig config =
        RequestConfig.custom()
            .setConnectTimeout(100)
            .setConnectionRequestTimeout(100)
            .setSocketTimeout(100)
            .build();
    CloseableHttpClient httpClient = HttpClients.custom().setDefaultRequestConfig(config).build();
    HttpGet httpGet =
        new HttpGet("http://metadata.google.internal/computeMetadata/v1/instance/zone");
    httpGet.addHeader("Metadata-Flavor", "Google");
    try (CloseableHttpResponse response = httpClient.execute(httpGet)) {
      if (response.getStatusLine().getStatusCode() == 200) {
        String body =
            CharStreams.toString(new InputStreamReader(response.getEntity().getContent(), UTF_8));
        return Optional.of(body.substring(body.lastIndexOf('/') + 1));
      } else {
        return Optional.empty();
      }
    } catch (Exception e) {
      return Optional.empty();
    } finally {
      try {
        Closeables.close(httpClient, true);
      } catch (IOException e) {
        // nothing to do
      }
    }
  }

  public static Connection connectionFromProperties(Map<String, String> properties) {
    CaseInsensitiveStringMap caseInsensitiveOptions = new CaseInsensitiveStringMap(properties);

    return connectionFromProperties(
        caseInsensitiveOptions.get("projectId"),
        caseInsensitiveOptions.get("instanceId"),
        caseInsensitiveOptions.get("databaseId"),
        caseInsensitiveOptions.get("emulatorHost"));
  }

  public static Connection connectionFromProperties(
      String projectId, String instanceId, String databaseId, @Nullable String emulatorHost) {

    Verify.verifyNotNull(projectId, "projectId");
    Verify.verifyNotNull(instanceId, "instanceId");
    Verify.verifyNotNull(databaseId, "databaseId");
    validateProjectId(projectId);
    validateResourceId(instanceId, "instanceId");
    validateResourceId(databaseId, "databaseId");

    String connUriPrefix = "cloudspanner:";
    if (emulatorHost != null) {
      validateEmulatorHost(emulatorHost);
      connUriPrefix = "cloudspanner://" + emulatorHost;
    }

    String spannerUri =
        String.format(
            connUriPrefix
                + "/projects/%s/instances/%s/databases/%s?autoConfigEmulator=%s;usePlainText=%s",
            projectId,
            instanceId,
            databaseId,
            emulatorHost != null,
            emulatorHost != null);

    ConnectionOptions.Builder builder = ConnectionOptions.newBuilder().setUri(spannerUri);
    // TODO: Fix out how to add the gRPC UserAgent when creating this Connection.
    ConnectionOptions opts = builder.build();
    return opts.getConnection();
  }

  @VisibleForTesting
  static void validateProjectId(String value) {
    if (!VALID_PROJECT_ID_PATTERN.matcher(value).matches()) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Invalid projectId: '"
              + value
              + "'. Must contain only lowercase letters, digits, hyphens, dots, and colons.");
    }
  }

  @VisibleForTesting
  static void validateResourceId(String value, String name) {
    if (!VALID_ID_PATTERN.matcher(value).matches()) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Invalid "
              + name
              + ": '"
              + value
              + "'. Must contain only lowercase letters, digits, hyphens, and underscores.");
    }
  }

  @VisibleForTesting
  static void validateEmulatorHost(String host) {
    if (host.contains("?") || host.contains(";") || host.contains(" ") || host.contains("/")) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Invalid emulatorHost: '" + host + "'. Must not contain URI-sensitive characters.");
    }
  }

  public static BatchClientWithCloser batchClientFromProperties(
      CaseInsensitiveStringMap properties) {
    return batchClientFromProperties(properties, defaultSessionPoolOptions);
  }

  public static BatchClientWithCloser batchClientFromProperties(
      CaseInsensitiveStringMap properties, SessionPoolOptions sessionPoolOptions) {
    SpannerOptions options = buildSpannerOptions(properties, sessionPoolOptions);
    Spanner spanner = options.getService();
    DatabaseId databaseId =
        DatabaseId.of(
            options.getProjectId(), properties.get("instanceId"), properties.get("databaseId"));
    return new BatchClientWithCloser(
        spanner, spanner.getBatchClient(databaseId), spanner.getDatabaseClient(databaseId));
  }

  public static SpannerOptions buildSpannerOptions(CaseInsensitiveStringMap properties) {
    return buildSpannerOptions(properties, defaultSessionPoolOptions);
  }

  public static SpannerOptions buildSpannerOptions(
      CaseInsensitiveStringMap properties, SessionPoolOptions sessionPoolOptions) {
    SpannerOptions.Builder builder =
        SpannerOptions.newBuilder()
            .setSessionPoolOption(sessionPoolOptions)
            .setProjectId(properties.get("projectId"))
            .setHeaderProvider(FixedHeaderProvider.create("user-agent", USER_AGENT));
    String grpcCompression = properties.get("grpcCompression");
    if (grpcCompression != null) {
      builder.setCompressorName(grpcCompression);
    }
    builder
        .getSpannerStubSettingsBuilder()
        .executeStreamingSqlSettings()
        .setRetryableCodes(
            Code.UNAVAILABLE, Code.RESOURCE_EXHAUSTED, Code.INTERNAL, Code.DEADLINE_EXCEEDED)
        .setRetrySettings(RETRY_SETTING);

    builder
        .getSpannerStubSettingsBuilder()
        .partitionQuerySettings()
        .setRetryableCodes(
            Code.UNAVAILABLE, Code.RESOURCE_EXHAUSTED, Code.INTERNAL, Code.DEADLINE_EXCEEDED)
        .setRetrySettings(RETRY_SETTING);

    builder
        .getSpannerStubSettingsBuilder()
        .readSettings()
        .setRetryableCodes(
            Code.UNAVAILABLE, Code.RESOURCE_EXHAUSTED, Code.INTERNAL, Code.DEADLINE_EXCEEDED)
        .setRetrySettings(RETRY_SETTING);

    String emulatorHost = properties.get("emulatorHost");
    if (emulatorHost != null) {
      builder = builder.setEmulatorHost(emulatorHost);
    }
    System.setProperty("com.google.cloud.spanner.watchdogTimeoutSeconds", "7200");

    return builder.build();
  }

  public static void toSparkDecimal(GenericInternalRow dest, java.math.BigDecimal v, int at) {
    if (v == null) {
      dest.update(at, null);
      return;
    }
    Decimal dec = asSparkDecimal(v);
    dest.setDecimal(at, dec, dec.precision());
  }

  private static Decimal asSparkDecimal(java.math.BigDecimal v) {
    if (v == null) {
      return null;
    }
    // TODO: Deal with the precision truncation since Cloud Spanner's precision
    // has (precision=38, scale=9) while Apache Spark has (precision=N, scale=M)
    Decimal dec = new Decimal();
    try {
      dec.set(new scala.math.BigDecimal(v), 38, 9);
    } catch (ArithmeticException e) {
      if (e.getMessage().contains("exceeds max precision")) {
        throw new SpannerConnectorException(
            SpannerErrorCode.DECIMAL_OUT_OF_RANGE,
            "The spannner DB may contain Decimal type that is out of scope:" + e.getMessage());
      }
      throw e;
    }
    return dec;
  }

  private static void spannerNumericToSpark(
      Struct src, int srcIndex, GenericInternalRow dest, int destIndex) {
    toSparkDecimal(dest, src.getBigDecimal(srcIndex), destIndex);
  }

  private static void spannerNumericToSparkPg(
      Struct src, int srcIndex, GenericInternalRow dest, int destIndex) {
    toSparkDecimal(
        dest,
        Double.isNaN(src.getValue(srcIndex).getFloat64())
            ? null
            : src.getValue(srcIndex).getNumeric(),
        destIndex);
  }

  public static Long toSparkTimestamp(com.google.cloud.Timestamp ts) {
    if (ts == null) {
      return null;
    }
    // Convert the timestamp to microseconds, which is supported in the Spark.
    Timestamp sqlTs = ts.toSqlTimestamp();
    return toSparkTimestamp(sqlTs);
  }

  /*
   * toSparkTimestamp converts a java.sql.Timestamp to microseconds,
   * stored in a Long as Spark expects.
   */
  public static Long toSparkTimestamp(Timestamp ts) {
    if (ts == null) {
      return null;
    }
    // ts.getTime() returns time in milliseconds, so * 1000 -> microseconds
    // ts.getNanos() returns time in nanoseconds, (so / 1000) % 1000 -> microseconds
    return (ts.getTime() * 1000) + ((ts.getNanos() / 1000) % 1000);
  }

  public static Long zonedDateTimeToSparkTimestamp(ZonedDateTime zdt) {
    if (zdt == null) {
      return null;
    }
    // Convert the zonedDateTime to microseconds which Spark supports.
    return zdt.toEpochSecond() * 1_000_000;
  }

  /*
   * zonedDateTimeToSparkDate converts a ZonedDateTime to number of days
   * since the Epoch: January 1st 1970, which is what Spark understands.
   */
  public static Integer zonedDateTimeToSparkDate(ZonedDateTime zdt) {
    return ((Long) (zdt.toEpochSecond() / SECOND_TO_DAYS)).intValue();
  }

  private static final ZoneId zoneUTC = ZoneId.of("UTC+00:00");

  /*
   * toSparkDate converts a Google Date into the number of Days since
   * the Epoch: January 1st 1970, which is what Spark understands.
   */
  public static Integer toSparkDate(com.google.cloud.Date dc) {
    if (dc == null) {
      return null;
    }
    // Cloud Spanner doesn't attach a zone to the Date, returning the time in UTC
    // so we can't let it be interpreted in that of the system, hence using ZonedTimeDate with UTC.
    // and not converting it to JavaUtilDate which uses the local system's timezone.
    ZonedDateTime zdt =
        ZonedDateTime.of(dc.getYear(), dc.getMonth(), dc.getDayOfMonth(), 0, 0, 0, 0, zoneUTC);
    return zonedDateTimeToSparkDate(zdt);
  }

  public static void convertRowAt(
      Struct spannerRow, int spannerRowIndex, GenericInternalRow sparkRow, int sparkRowIndex) {
    if (spannerRow.isNull(spannerRowIndex)) {
      sparkRow.update(sparkRowIndex, null);
      return;
    }

    Type type = spannerRow.getColumnType(spannerRowIndex);

    switch (type.getCode()) {
      case BOOL:
        sparkRow.setBoolean(sparkRowIndex, spannerRow.getBoolean(spannerRowIndex));
        break;

      case DATE:
        sparkRow.update(sparkRowIndex, toSparkDate(spannerRow.getDate(spannerRowIndex)));
        break;

      case FLOAT64:
        sparkRow.setDouble(sparkRowIndex, spannerRow.getDouble(spannerRowIndex));
        break;

      case INT64:
        sparkRow.setLong(sparkRowIndex, spannerRow.getLong(spannerRowIndex));
        break;

      case JSON:
        sparkRow.update(sparkRowIndex, UTF8String.fromString(spannerRow.getJson(spannerRowIndex)));
        break;

      case PG_JSONB:
        sparkRow.update(
            sparkRowIndex, UTF8String.fromString(spannerRow.getPgJsonb(spannerRowIndex)));
        break;

      case NUMERIC:
        spannerNumericToSpark(spannerRow, spannerRowIndex, sparkRow, sparkRowIndex);
        break;

      case PG_NUMERIC:
        spannerNumericToSparkPg(spannerRow, spannerRowIndex, sparkRow, sparkRowIndex);
        break;

      case TIMESTAMP:
        // Convert the timestamp to microseconds, which is supported in the Spark.
        sparkRow.update(sparkRowIndex, toSparkTimestamp(spannerRow.getTimestamp(spannerRowIndex)));
        break;

      case STRING:
        sparkRow.update(
            sparkRowIndex, UTF8String.fromString(spannerRow.getString(spannerRowIndex)));
        break;

      case BYTES:
        sparkRow.update(sparkRowIndex, spannerRow.getBytes(spannerRowIndex).toByteArray());
        break;

      case UUID:
        sparkRow.update(
            sparkRowIndex, UTF8String.fromString(spannerRow.getUuid(spannerRowIndex).toString()));
        break;

      case STRUCT:
        sparkRow.update(
            sparkRowIndex, spannerStructToInternalRow(spannerRow.getStruct(spannerRowIndex)));
        break;

      case ARRAY:
        // TODO: Avoid to string here and use code enum instead
        String fieldTypeName = spannerRow.getColumnType(spannerRowIndex).toString();
        // Note: for ARRAY<T,...>, T MUST be the homogenous (same type) within the ARRAY, per:
        // https://cloud.google.com/spanner/docs/reference/standard-sql/data-types#array_type

        // It is imperative that we use .getValue(i) instead of directly invoking
        // spannerRow.get<T>Array(i) that we invoke spannerRow.getValue(i).get<T>Array()
        // otherwise if the array contains any NULL values such as in:
        //    [1, 2, NULL, 4, 5]
        // that Cloud Spanner's Java library will panic due to its checkNotNull checks.
        // Please see https://github.com/GoogleCloudDataproc/spark-spanner-connector/issues/95
        Value value = spannerRow.getValue(spannerRowIndex);

        if (fieldTypeName.indexOf("ARRAY<BOOL>") == 0) {
          sparkRow.update(
              sparkRowIndex, new GenericArrayData(value.getBoolArray().toArray(new Boolean[0])));
        } else if (fieldTypeName.indexOf("ARRAY<FLOAT64>") == 0) {
          sparkRow.update(
              sparkRowIndex, new GenericArrayData(value.getFloat64Array().toArray(new Double[0])));
        } else if (fieldTypeName.indexOf("ARRAY<INT64>") == 0) {
          if (value.isNull()) {
            sparkRow.update(sparkRowIndex, null);
          } else {
            List<Long> i64L = value.getInt64Array();
            sparkRow.update(sparkRowIndex, new GenericArrayData(i64L.toArray(new Long[0])));
          }
        } else if (fieldTypeName.indexOf("ARRAY<STRING") == 0) {
          List<String> src = value.getStringArray();
          List<UTF8String> dest = new ArrayList<>(src.size());
          src.forEach(s -> dest.add(UTF8String.fromString(s)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(dest.toArray(new UTF8String[0])));
        } else if (fieldTypeName.indexOf("ARRAY<TIMESTAMP>") == 0) {
          List<Long> endTsL = new ArrayList<>();
          value.getTimestampArray().forEach(ts -> endTsL.add(toSparkTimestamp(ts)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(endTsL.toArray(new Long[0])));
        } else if (fieldTypeName.indexOf("ARRAY<DATE>") == 0) {
          List<Integer> endDL = new ArrayList<>();
          value.getDateArray().forEach(ts -> endDL.add(toSparkDate(ts)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(endDL.toArray(new Integer[0])));
        } else if (fieldTypeName.indexOf("ARRAY<JSON<PG_JSONB") == 0) {
          List<String> src = value.getPgJsonbArray();
          List<UTF8String> dest = new ArrayList<>(src.size());
          src.forEach(s -> dest.add(UTF8String.fromString(s)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(dest.toArray(new UTF8String[0])));
        } else if (fieldTypeName.indexOf("ARRAY<JSON") == 0) {
          List<String> src = value.getJsonArray();
          List<UTF8String> dest = new ArrayList<>(src.size());
          src.forEach(s -> dest.add(UTF8String.fromString(s)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(dest.toArray(new UTF8String[0])));
        } else if (fieldTypeName.indexOf("ARRAY<BYTES") == 0) {
          List<ByteArray> src = value.getBytesArray();
          byte[][] byteArray = new byte[src.size()][];
          int it = 0;
          for (ByteArray bytes : src) {
            byteArray[it++] = bytes == null ? null : bytes.toByteArray();
          }
          sparkRow.update(sparkRowIndex, new GenericArrayData(byteArray));
        } else if (fieldTypeName.indexOf("ARRAY<STRUCT<") == 0) {
          List<InternalRow> dest = new ArrayList<>();
          value.getStructArray().forEach(st -> dest.add(spannerStructToInternalRow(st)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(dest.toArray(new InternalRow[0])));
        } else if (fieldTypeName.indexOf("ARRAY<NUMERIC>") == 0
            || fieldTypeName.indexOf("ARRAY<NUMERIC<PG_NUMERIC>>") == 0) {
          List<Decimal> dest = new ArrayList<>();
          value.getNumericArray().forEach(v -> dest.add(asSparkDecimal(v)));
          sparkRow.update(sparkRowIndex, new GenericArrayData(dest.toArray(new Decimal[0])));
        } else if (fieldTypeName.indexOf("ARRAY<UUID>") == 0) {
          List<java.util.UUID> src = value.getUuidArray();
          List<UTF8String> dest = new ArrayList<>(src.size());
          src.forEach(u -> dest.add(u == null ? null : UTF8String.fromString(u.toString())));
          sparkRow.update(sparkRowIndex, new GenericArrayData(dest.toArray(new UTF8String[0])));
        } else {
          sparkRow.update(sparkRowIndex, null);
        }
        break;

      default:
        throw new SpannerConnectorException(
            SpannerErrorCode.UNSUPPORTED,
            String.format(
                "Spanner column type %s is not supported. spannerRowIndex=%d",
                type, spannerRowIndex));
    }
  }

  public static InternalRow spannerStructToInternalRow(Struct spannerRow) {
    int columnCount = spannerRow.getColumnCount();
    GenericInternalRow sparkRow = new GenericInternalRow(columnCount);

    for (int i = 0; i < columnCount; i++) {
      convertRowAt(spannerRow, i, sparkRow, i);
    }

    return sparkRow;
  }

  public static String serializeMap(Map<String, String> m) throws JsonProcessingException {
    return jsonMapper.writer().writeValueAsString(m);
  }

  public static Map<String, String> deserializeMap(String json) throws JsonProcessingException {
    TypeReference<HashMap<String, String>> typeRef =
        new TypeReference<HashMap<String, String>>() {};
    return jsonMapper.readValue(json, typeRef);
  }

  public static StructType pruneSchema(
      StructType originalSchema, @Nullable List<String> includeColumns) {

    if (includeColumns == null || includeColumns.isEmpty()) {
      return originalSchema;
    }

    Map<String, StructField> fieldsByName = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    for (StructField field : originalSchema.fields()) {
      fieldsByName.put(field.name(), field);
    }

    StructType prunedSchema = new StructType();

    for (String columnName : includeColumns) {
      StructField field = fieldsByName.get(columnName);

      if (field != null) {
        prunedSchema = prunedSchema.add(field);
      }
    }

    return prunedSchema;
  }

  public static String getRequiredOption(CaseInsensitiveStringMap properties, String option) {
    String value = properties.get(option);
    if (value == null) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT, "Option '" + option + "' property must be set");
    }
    return value;
  }

  /**
   * Returns whether the write deletes rows: mutationType=delete, unless operationColumn, which
   * chooses each row's mutation, is set.
   */
  public static boolean isDeleteMutationType(CaseInsensitiveStringMap properties) {
    String mutationType = properties.get(MUTATION_TYPE_OPTION);
    return mutationType != null
        && "delete".equalsIgnoreCase(mutationType.trim())
        && !hasNonBlankOption(properties, OPERATION_COLUMN_OPTION);
  }

  /** Returns whether the write updates rows: mutationType=update, unless operationColumn is set. */
  public static boolean isUpdateMutationType(CaseInsensitiveStringMap properties) {
    String mutationType = properties.get(MUTATION_TYPE_OPTION);
    return mutationType != null
        && "update".equalsIgnoreCase(mutationType.trim())
        && !hasNonBlankOption(properties, OPERATION_COLUMN_OPTION);
  }

  /** Returns the mutation for the mutationType option, or INSERT_OR_UPDATE when it is not set. */
  public static Mutation.Op parseMutationType(CaseInsensitiveStringMap properties) {
    return parseMutationType(properties.get(MUTATION_TYPE_OPTION), MUTATION_TYPE_OPTION);
  }

  /**
   * Returns the mutation for a mutation type option value, or INSERT_OR_UPDATE when it is null.
   * Throws for unsupported values, so that the driver rejects a misspelled value before it writes
   * anything.
   */
  public static Mutation.Op parseMutationType(@Nullable String value, String optionName) {
    if (value == null) {
      return Mutation.Op.INSERT_OR_UPDATE;
    }
    switch (value.trim().toLowerCase(Locale.ROOT)) {
      case "insert":
        return Mutation.Op.INSERT;
      case "update":
        return Mutation.Op.UPDATE;
      case "replace":
        return Mutation.Op.REPLACE;
      case "insert_or_update":
      case "upsert":
        return Mutation.Op.INSERT_OR_UPDATE;
      case "delete":
        return Mutation.Op.DELETE;
      default:
        throw new SpannerConnectorException(
            SpannerErrorCode.INVALID_ARGUMENT,
            "Invalid value for "
                + optionName
                + ": "
                + value
                + ". Supported values are: insert, update, replace, insert_or_update, upsert,"
                + " delete.");
    }
  }

  /**
   * Returns the generated columns that a DataFrame may include for this write.
   *
   * <p>Spanner computes generated columns and rejects them in INSERT, INSERT_OR_UPDATE, and REPLACE
   * mutations. A DELETE key must include generated primary key columns, and the connector ignores
   * the other columns, so a delete may include any generated column. UPDATE accepts generated
   * primary key columns.
   */
  public static Set<String> allowedGeneratedColumns(
      CaseInsensitiveStringMap properties,
      @Nullable Set<String> generatedColumns,
      @Nullable List<String> primaryKeyColumns) {
    Set<String> allowed = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (generatedColumns == null || generatedColumns.isEmpty()) {
      return allowed;
    }
    if (isDeleteMutationType(properties)) {
      allowed.addAll(generatedColumns);
    } else if (isUpdateMutationType(properties) && primaryKeyColumns != null) {
      Set<String> generated = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
      generated.addAll(generatedColumns);
      for (String pkCol : primaryKeyColumns) {
        if (generated.contains(pkCol)) {
          allowed.add(pkCol);
        }
      }
    }
    return allowed;
  }

  /** Returns whether {@code overwriteMode} is {@code recreate} (ignoring case). */
  public static boolean isRecreateOverwriteMode(CaseInsensitiveStringMap properties) {
    return "recreate".equalsIgnoreCase(properties.get("overwriteMode"));
  }

  public static boolean usesCustomWriteSchema(CaseInsensitiveStringMap properties) {
    return properties.getOrDefault("enablePartialRowUpdates", "false").equalsIgnoreCase("true")
        || isDeleteMutationType(properties)
        || isRecreateOverwriteMode(properties)
        || hasNonBlankOption(properties, OPERATION_COLUMN_OPTION)
        || hasNonBlankOption(properties, VERSION_COLUMN_OPTION)
        || hasNonBlankOption(properties, COMMIT_TIMESTAMP_COLUMNS_OPTION);
  }

  public static Set<String> parseColumnSet(@Nullable String csvColumns) {
    Set<String> cols = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (csvColumns == null || csvColumns.trim().isEmpty()) {
      return cols;
    }
    for (String part : csvColumns.split(",")) {
      String trimmed = part.trim();
      if (!trimmed.isEmpty()) {
        cols.add(trimmed);
      }
    }
    return cols;
  }

  /**
   * Rejects versionColumn for a write whose input Spark does not cluster by primary key and sort by
   * version. Rows for one key could then reach Spanner from different tasks, or after a newer
   * version of the row, and overwrite it. Spark 3.2 and later batch writes cluster and sort the
   * input themselves; otherwise the caller must do it and set inputClusteredByPrimaryKey=true.
   */
  public static void requireClusteredVersionedInput(CaseInsensitiveStringMap properties) {
    if (hasNonBlankOption(properties, VERSION_COLUMN_OPTION)
        && !properties
            .getOrDefault(INPUT_CLUSTERED_BY_PK_OPTION, "false")
            .equalsIgnoreCase("true")) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "versionColumn needs input that is clustered by primary key and sorted by version"
              + " within each partition, and Spark does not do that for this write. Cluster and"
              + " sort the DataFrame, for example with repartition(<primary key columns>)"
              + ".sortWithinPartitions(<primary key columns>, <versionColumn>), and set "
              + INPUT_CLUSTERED_BY_PK_OPTION
              + "=true.");
    }
  }

  /** Returns whether {@code option} is set to a value other than blank, which means unset. */
  public static boolean hasNonBlankOption(CaseInsensitiveStringMap properties, String option) {
    String value = properties.get(option);
    return value != null && !value.trim().isEmpty();
  }

  public static Set<String> getControlColumns(CaseInsensitiveStringMap properties) {
    Set<String> controlCols = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    String opCol = properties.get(OPERATION_COLUMN_OPTION);
    if (opCol != null && !opCol.trim().isEmpty()) {
      controlCols.add(opCol.trim());
    }
    String verCol = properties.get(VERSION_COLUMN_OPTION);
    if (verCol != null && !verCol.trim().isEmpty()) {
      controlCols.add(verCol.trim());
    }
    return controlCols;
  }

  public static boolean isComparableVersionType(DataType type) {
    return type.equals(DataTypes.LongType)
        || type.equals(DataTypes.IntegerType)
        || type.equals(DataTypes.ShortType)
        || type.equals(DataTypes.ByteType)
        || type.equals(DataTypes.TimestampType)
        || type.equals(DataTypes.DateType)
        || type.equals(DataTypes.StringType)
        || type.equals(DataTypes.DoubleType)
        || type.equals(DataTypes.FloatType)
        || type instanceof DecimalType;
  }

  /**
   * Returns the write mutation for a CDC mode option ({@code cdcInsertMode} or {@code
   * cdcUpdateMode}), which defaults to INSERT_OR_UPDATE. A CDC mode cannot be delete.
   */
  public static Mutation.Op parseCdcWriteMode(
      CaseInsensitiveStringMap properties, String optionName) {
    Mutation.Op mode = parseMutationType(properties.get(optionName), optionName);
    if (mode == Mutation.Op.DELETE) {
      throw new SpannerConnectorException(
          SpannerErrorCode.INVALID_ARGUMENT,
          "Invalid value 'delete' for " + optionName + "; must be a write mode.");
    }
    return mode;
  }

  public static Set<String> extractGeneratedColumns(StructType spannerSchema) {
    Set<String> generated = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (spannerSchema == null) {
      return generated;
    }
    for (StructField field : spannerSchema.fields()) {
      if (field.metadata() != null
          && field.metadata().contains(GENERATED_COLUMN_TAG)
          && field.metadata().getBoolean(GENERATED_COLUMN_TAG)) {
        generated.add(field.name());
      }
    }
    return generated;
  }

  public static void validateSchema(
      StructType dfSchema, StructType spannerSchema, String tableName) {
    validateSchema(
        dfSchema,
        spannerSchema,
        tableName,
        Collections.emptySet(),
        extractGeneratedColumns(spannerSchema));
  }

  public static void validateSchema(
      StructType dfSchema,
      StructType spannerSchema,
      String tableName,
      Set<String> excludedColumns) {
    validateSchema(
        dfSchema,
        spannerSchema,
        tableName,
        excludedColumns,
        extractGeneratedColumns(spannerSchema));
  }

  public static void validateSchema(
      StructType dfSchema,
      StructType spannerSchema,
      String tableName,
      Set<String> excludedColumns,
      Set<String> generatedColumns) {
    validateSchema(
        dfSchema,
        spannerSchema,
        tableName,
        excludedColumns,
        generatedColumns,
        Collections.emptySet());
  }

  /**
   * Validates that every DataFrame column maps to a Spanner column with a compatible type.
   *
   * @param excludedColumns DataFrame columns that are not written to Spanner
   * @param generatedColumns generated columns of the Spanner table
   * @param allowedGeneratedColumns generated columns that this write may include, from {@link
   *     #allowedGeneratedColumns}
   */
  public static void validateSchema(
      StructType dfSchema,
      StructType spannerSchema,
      String tableName,
      Set<String> excludedColumns,
      Set<String> generatedColumns,
      Set<String> allowedGeneratedColumns) {
    rejectCaseInsensitiveDuplicateColumns(dfSchema, tableName);
    // Create a map of Spanner columns (lowercase name -> StructField) for efficient,
    // case-insensitive lookups.
    Map<String, StructField> spannerSchemaMap =
        Stream.of(spannerSchema.fields())
            .collect(
                Collectors.toMap(
                    field -> field.name().toLowerCase(Locale.ROOT), Function.identity()));

    Set<String> caseInsensitiveExcluded = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (excludedColumns != null) {
      caseInsensitiveExcluded.addAll(excludedColumns);
    }

    Set<String> caseInsensitiveGenerated = extractGeneratedColumns(spannerSchema);
    if (generatedColumns != null) {
      caseInsensitiveGenerated.addAll(generatedColumns);
    }

    Set<String> caseInsensitiveAllowed = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (allowedGeneratedColumns != null) {
      caseInsensitiveAllowed.addAll(allowedGeneratedColumns);
    }

    // Iterate over each column specified in the DataFrame.
    for (StructField dfField : dfSchema.fields()) {
      if (caseInsensitiveExcluded.contains(dfField.name())) {
        continue;
      }
      if (caseInsensitiveGenerated.contains(dfField.name())
          && !caseInsensitiveAllowed.contains(dfField.name())) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Cannot write to generated column '"
                + dfField.name()
                + "' in Spanner table '"
                + tableName
                + "'. Spanner computes generated columns; a DataFrame may include them only with"
                + " mutationType=delete, or generated primary key columns with"
                + " mutationType=update.");
      }
      // Find the corresponding column in the Spanner table, ignoring case.
      StructField spannerField = spannerSchemaMap.get(dfField.name().toLowerCase(Locale.ROOT));

      // 1. Check if the DataFrame column exists in the Spanner table.
      if (spannerField == null) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "DataFrame column '"
                + dfField.name()
                + "' not found in Spanner table '"
                + tableName
                + "'.");
      }

      // 2. Check for data type compatibility.
      if (!isWriteTypeCompatible(dfField.dataType(), spannerField.dataType())) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Data type mismatch for column '"
                + dfField.name()
                + "'. DataFrame has type "
                + dfField.dataType().simpleString()
                + " but Spanner table expects type "
                + spannerField.dataType().simpleString()
                + ".");
      }

      // 3. Nullability checks are deferred to Spanner at write time since Spark can't guarantee it.
    }
  }

  public static boolean isWriteTypeCompatible(DataType dfType, DataType spannerType) {
    if (dfType.equals(spannerType)) {
      return true;
    }
    if (spannerType.equals(DataTypes.LongType)
        && (dfType.equals(DataTypes.IntegerType)
            || dfType.equals(DataTypes.ShortType)
            || dfType.equals(DataTypes.ByteType))) {
      return true;
    }
    if (spannerType.equals(DataTypes.DoubleType) && dfType.equals(DataTypes.FloatType)) {
      return true;
    }
    if (dfType instanceof org.apache.spark.sql.types.ArrayType
        && spannerType instanceof org.apache.spark.sql.types.ArrayType) {
      DataType dfElem = ((org.apache.spark.sql.types.ArrayType) dfType).elementType();
      DataType spannerElem = ((org.apache.spark.sql.types.ArrayType) spannerType).elementType();
      return isWriteTypeCompatible(dfElem, spannerElem);
    }
    return false;
  }

  /**
   * Validates DataFrame-intrinsic invariants for {@code overwriteMode=recreate}, where the existing
   * Spanner table is about to be dropped and recreated from {@code dfSchema}.
   */
  public static void validateRecreateSchema(
      StructType dfSchema,
      String tableName,
      CaseInsensitiveStringMap properties,
      Set<String> excludedColumns,
      Dialect dialect) {
    rejectCaseInsensitiveDuplicateColumns(dfSchema, tableName);
    parseMutationType(properties);
    Set<String> caseInsensitiveExcluded = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (excludedColumns != null) {
      caseInsensitiveExcluded.addAll(excludedColumns);
    }
    SpannerInformationSchema schemaInfo = SpannerInformationSchema.create(dialect);
    for (StructField dfField : dfSchema.fields()) {
      if (caseInsensitiveExcluded.contains(dfField.name())) {
        continue;
      }
      schemaInfo.sparkTypeToSpannerType(dfField);
    }
  }

  /**
   * Checks that full-row writes supply every column of {@code spannerSchema} when {@code
   * enablePartialRowUpdates} is false.
   *
   * @deprecated Use {@link #validateIncrementalWriteOptions(StructType, StructType, List, String,
   *     CaseInsensitiveStringMap, Set, Set)} instead.
   */
  @Deprecated
  public static void validatePartialRowUpdates(
      @Nullable StructType dfSchema, StructType spannerSchema, boolean enablePartialRowUpdates) {
    // Where partial row updates are not allowed check that DataFrame schema matches the Spanner
    // Table schema.
    if (!enablePartialRowUpdates
        && dfSchema != null
        && dfSchema.fields().length != spannerSchema.fields().length) {
      throw new SpannerConnectorException(
          SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
          "Partial row updates require enablePartialRowUpdates=true.");
    }
  }

  public static void validateIncrementalWriteOptions(
      StructType dfSchema,
      StructType spannerSchema,
      List<String> primaryKeyColumns,
      String tableName,
      CaseInsensitiveStringMap properties) {
    validateIncrementalWriteOptions(
        dfSchema,
        spannerSchema,
        primaryKeyColumns,
        tableName,
        properties,
        extractGeneratedColumns(spannerSchema));
  }

  public static void validateIncrementalWriteOptions(
      StructType dfSchema,
      StructType spannerSchema,
      List<String> primaryKeyColumns,
      String tableName,
      CaseInsensitiveStringMap properties,
      Set<String> generatedColumns) {
    validateIncrementalWriteOptions(
        dfSchema,
        spannerSchema,
        primaryKeyColumns,
        tableName,
        properties,
        generatedColumns,
        Collections.emptySet());
  }

  public static void validateIncrementalWriteOptions(
      StructType dfSchema,
      StructType spannerSchema,
      List<String> primaryKeyColumns,
      String tableName,
      CaseInsensitiveStringMap properties,
      Set<String> generatedColumns,
      @Nullable Set<String> defaultColumns) {
    rejectCaseInsensitiveDuplicateColumns(dfSchema, tableName);
    // Rejects an unsupported value on the driver, before any rows are written and before
    // SaveMode.Overwrite empties or recreates the table.
    Mutation.Op mutationType = parseMutationType(properties);
    Map<String, StructField> dfFieldMap =
        Stream.of(dfSchema.fields())
            .collect(
                Collectors.toMap(
                    field -> field.name().toLowerCase(Locale.ROOT), Function.identity()));
    Map<String, StructField> spannerFieldMap =
        Stream.of(spannerSchema.fields())
            .collect(
                Collectors.toMap(
                    field -> field.name().toLowerCase(Locale.ROOT), Function.identity()));

    String opCol =
        hasNonBlankOption(properties, OPERATION_COLUMN_OPTION)
            ? properties.get(OPERATION_COLUMN_OPTION)
            : null;
    if (opCol != null) {
      String trimmedOpCol = opCol.trim();
      StructField opField = dfFieldMap.get(trimmedOpCol.toLowerCase(Locale.ROOT));
      if (opField == null) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured operationColumn '" + trimmedOpCol + "' not found in DataFrame schema.");
      }
      if (!opField.dataType().equals(DataTypes.StringType)) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured operationColumn '"
                + trimmedOpCol
                + "' must have StringType, but found "
                + opField.dataType().simpleString()
                + ".");
      }
    }
    Mutation.Op cdcInsertMode = parseCdcWriteMode(properties, CDC_INSERT_MODE_OPTION);
    Mutation.Op cdcUpdateMode = parseCdcWriteMode(properties, CDC_UPDATE_MODE_OPTION);

    String verCol =
        hasNonBlankOption(properties, VERSION_COLUMN_OPTION)
            ? properties.get(VERSION_COLUMN_OPTION)
            : null;
    if (verCol != null) {
      String trimmedVerCol = verCol.trim();
      StructField verField = dfFieldMap.get(trimmedVerCol.toLowerCase(Locale.ROOT));
      if (verField == null) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured versionColumn '" + trimmedVerCol + "' not found in DataFrame schema.");
      }
      if (!isComparableVersionType(verField.dataType())) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured versionColumn '"
                + trimmedVerCol
                + "' has unsupported non-orderable type "
                + verField.dataType().simpleString()
                + ".");
      }
    }

    Set<String> commitTsCols = parseColumnSet(properties.get(COMMIT_TIMESTAMP_COLUMNS_OPTION));
    for (String commitTsCol : commitTsCols) {
      StructField spannerField = spannerFieldMap.get(commitTsCol.toLowerCase(Locale.ROOT));
      if (spannerField == null) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured commitTimestampColumns entry '"
                + commitTsCol
                + "' not found in Spanner table '"
                + tableName
                + "'.");
      }
      if (!spannerField.dataType().equals(DataTypes.TimestampType)) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured commitTimestampColumns entry '"
                + commitTsCol
                + "' must be a TIMESTAMP column in Spanner table '"
                + tableName
                + "'.");
      }
    }

    Set<String> controlColumns = getControlColumns(properties);
    boolean isDelete = isDeleteMutationType(properties);
    boolean enablePartialRowUpdates =
        properties.getOrDefault("enablePartialRowUpdates", "false").equalsIgnoreCase("true");
    boolean deduplicateByPk =
        properties.getOrDefault(DEDUPLICATE_BY_PK_OPTION, "false").equalsIgnoreCase("true");
    boolean coalesceByPrimaryKey = opCol != null || verCol != null || deduplicateByPk;
    boolean insertsRows =
        mutationType == Mutation.Op.INSERT || mutationType == Mutation.Op.INSERT_OR_UPDATE;
    Set<String> caseInsensitiveGenerated = extractGeneratedColumns(spannerSchema);
    if (generatedColumns != null) {
      caseInsensitiveGenerated.addAll(generatedColumns);
    }
    for (String commitTsCol : commitTsCols) {
      if (caseInsensitiveGenerated.contains(commitTsCol)) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Configured commitTimestampColumns entry '"
                + commitTsCol
                + "' is a generated column of Spanner table '"
                + tableName
                + "', which Spanner computes.");
      }
    }

    if (isDelete || coalesceByPrimaryKey || enablePartialRowUpdates || !commitTsCols.isEmpty()) {
      List<String> knownPrimaryKeyColumns =
          primaryKeyColumns != null ? primaryKeyColumns : Collections.emptyList();
      for (String pkCol : knownPrimaryKeyColumns) {
        if (controlColumns.contains(pkCol)) {
          throw new SpannerConnectorException(
              SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
              "Primary key column '"
                  + pkCol
                  + "' cannot also be configured as operationColumn or versionColumn.");
        }
        if ((coalesceByPrimaryKey || !insertsRows) && commitTsCols.contains(pkCol)) {
          // Spanner assigns the commit timestamp when the transaction commits, so only a write
          // that inserts the row can put it in the key. Deletes, updates, replaces, and coalesced
          // writes need the stored key.
          throw new SpannerConnectorException(
              SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
              "Primary key column '"
                  + pkCol
                  + "' cannot be a commitTimestampColumns entry except for inserts and upserts"
                  + " that do not coalesce rows by primary key.");
        }
      }
      rejectUnwritableGeneratedPrimaryKeys(
          knownPrimaryKeyColumns,
          caseInsensitiveGenerated,
          opCol != null,
          coalesceByPrimaryKey && !isDelete && !isUpdateMutationType(properties),
          tableName);
      // The connector fills commit timestamp columns, so they count as present.
      StructType presentColumns = dfSchema;
      for (String commitTsCol : commitTsCols) {
        if (!dfFieldMap.containsKey(commitTsCol.toLowerCase(Locale.ROOT))) {
          presentColumns = presentColumns.add(commitTsCol, DataTypes.TimestampType);
        }
      }
      // DELETE keys and coalescing by primary key use every primary key column. Non-coalesced
      // INSERT and INSERT_OR_UPDATE writes let Spanner populate DEFAULT and IDENTITY primary key
      // columns, and allow GoogleSQL singleton PRIMARY KEY () tables.
      boolean canOmitDefaultPrimaryKeys = opCol == null && !coalesceByPrimaryKey && insertsRows;
      boolean requireNonEmptyPrimaryKey =
          isDelete || coalesceByPrimaryKey || isUpdateMutationType(properties);
      validatePrimaryKeysPresent(
          presentColumns,
          primaryKeyColumns,
          caseInsensitiveGenerated,
          defaultColumns,
          isDelete || coalesceByPrimaryKey,
          !canOmitDefaultPrimaryKeys,
          requireNonEmptyPrimaryKey,
          tableName);
    }

    // REPLACE clears the columns that a row omits, so it needs every writable column even when
    // enablePartialRowUpdates is set. operationColumn chooses each row's mutation instead of
    // mutationType, and cdcInsertMode and cdcUpdateMode can make its inserts and updates REPLACE.
    String replaceOption = null;
    if (opCol == null) {
      replaceOption = mutationType == Mutation.Op.REPLACE ? MUTATION_TYPE_OPTION : null;
    } else if (cdcInsertMode == Mutation.Op.REPLACE) {
      replaceOption = CDC_INSERT_MODE_OPTION;
    } else if (cdcUpdateMode == Mutation.Op.REPLACE) {
      replaceOption = CDC_UPDATE_MODE_OPTION;
    }
    boolean partialRowReplace = enablePartialRowUpdates && replaceOption != null;
    if ((!isDelete && !enablePartialRowUpdates) || partialRowReplace) {
      int writableColumnCount = 0;
      for (StructField spannerField : spannerSchema.fields()) {
        if (!caseInsensitiveGenerated.contains(spannerField.name())) {
          writableColumnCount++;
        }
      }

      Set<String> coveredDataColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
      for (StructField dfField : dfSchema.fields()) {
        if (!controlColumns.contains(dfField.name())
            && !caseInsensitiveGenerated.contains(dfField.name())) {
          coveredDataColumns.add(dfField.name());
        }
      }
      for (String commitCol : commitTsCols) {
        if (!caseInsensitiveGenerated.contains(commitCol)) {
          coveredDataColumns.add(commitCol);
        }
      }
      if (coveredDataColumns.size() != writableColumnCount) {
        if (partialRowReplace) {
          throw partialRowReplaceException(tableName, replaceOption);
        }
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Partial row updates require enablePartialRowUpdates=true.");
      }
    }
  }

  private static SpannerConnectorException partialRowReplaceException(
      String tableName, String option) {
    return new SpannerConnectorException(
        SpannerErrorCode.INVALID_ARGUMENT,
        option
            + "=replace needs every writable column of Spanner table '"
            + tableName
            + "', because REPLACE clears the columns that the DataFrame omits. Use "
            + option
            + "=update or insert_or_update to write some of the columns.");
  }

  /**
   * Rejects DataFrames with two columns whose names match ignoring case. Spanner column names are
   * case-insensitive, so both columns would map to the same Spanner column.
   */
  private static void rejectCaseInsensitiveDuplicateColumns(StructType dfSchema, String tableName) {
    Map<String, String> seen = new HashMap<>();
    for (StructField field : dfSchema.fields()) {
      String previous = seen.putIfAbsent(field.name().toLowerCase(Locale.ROOT), field.name());
      if (previous != null) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Duplicate column '"
                + field.name()
                + "' in DataFrame for Spanner table '"
                + tableName
                + "': it matches column '"
                + previous
                + "', and Spanner column names are case-insensitive.");
      }
    }
  }

  /**
   * Checks that the DataFrame has the primary key columns that the write needs. Fails closed when
   * the table's primary key columns are unknown.
   *
   * @param defaultColumns columns with a Spanner DEFAULT expression or IDENTITY sequence
   * @param requireGeneratedPrimaryKeys whether generated primary key columns must also be present.
   *     DELETE keys need them. Spanner computes them for INSERT, INSERT_OR_UPDATE, and REPLACE, and
   *     they are optional for UPDATE.
   * @param requireDefaultPrimaryKeys whether DEFAULT or IDENTITY primary key columns must be
   *     present. INSERT and INSERT_OR_UPDATE writes that do not need the key on the client can let
   *     Spanner populate them.
   * @param requireNonEmptyPrimaryKey whether an empty primary key list (such as a GoogleSQL
   *     singleton {@code PRIMARY KEY ()} table) should be rejected.
   */
  private static void validatePrimaryKeysPresent(
      StructType dfSchema,
      @Nullable List<String> primaryKeyColumns,
      @Nullable Set<String> generatedColumns,
      @Nullable Set<String> defaultColumns,
      boolean requireGeneratedPrimaryKeys,
      boolean requireDefaultPrimaryKeys,
      boolean requireNonEmptyPrimaryKey,
      String tableName) {
    if (primaryKeyColumns == null || (primaryKeyColumns.isEmpty() && requireNonEmptyPrimaryKey)) {
      throw new SpannerConnectorException(
          SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
          "Could not determine the primary key columns of Spanner table '"
              + tableName
              + "', which this write needs.");
    }
    if (primaryKeyColumns.isEmpty()) {
      return;
    }
    Set<String> dfColumns = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    for (StructField field : dfSchema.fields()) {
      dfColumns.add(field.name());
    }
    Set<String> generated = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (generatedColumns != null) {
      generated.addAll(generatedColumns);
    }
    Set<String> defaults = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
    if (defaultColumns != null) {
      defaults.addAll(defaultColumns);
    }
    for (String pkCol : primaryKeyColumns) {
      boolean isGenerated = generated.contains(pkCol);
      if (isGenerated && !requireGeneratedPrimaryKeys) {
        continue;
      }
      if (defaults.contains(pkCol) && !requireDefaultPrimaryKeys) {
        continue;
      }
      if (!dfColumns.contains(pkCol)) {
        throw new SpannerConnectorException(
            SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
            "Missing primary key column '"
                + pkCol
                + "' in DataFrame for Spanner table '"
                + tableName
                + "'."
                + (isGenerated
                    ? " Generated primary key columns are needed to identify rows for this write."
                    : ""));
      }
    }
  }

  /**
   * Rejects writes that need generated primary key columns in the DataFrame but cannot write them:
   * Spanner requires generated primary key columns in DELETE keys but rejects them in INSERT,
   * INSERT_OR_UPDATE, and REPLACE mutations.
   *
   * @param usesOperationColumn whether rows choose their own mutation (CDC)
   * @param coalescesWithoutUpdateOrDelete whether rows are coalesced by primary key in a write that
   *     is neither {@code mutationType=update} nor {@code mutationType=delete}
   */
  private static void rejectUnwritableGeneratedPrimaryKeys(
      List<String> primaryKeyColumns,
      Set<String> generatedColumns,
      boolean usesOperationColumn,
      boolean coalescesWithoutUpdateOrDelete,
      String tableName) {
    ImmutableList<String> generatedPkColumns =
        primaryKeyColumns.stream()
            .filter(generatedColumns::contains)
            .collect(ImmutableList.toImmutableList());
    if (generatedPkColumns.isEmpty()) {
      return;
    }
    if (usesOperationColumn) {
      throw new SpannerConnectorException(
          SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
          "operationColumn is not supported for Spanner table '"
              + tableName
              + "' because its primary key includes generated column(s) "
              + generatedPkColumns
              + ": Spanner requires them in DELETE keys but rejects them in INSERT,"
              + " INSERT_OR_UPDATE, and REPLACE mutations.");
    }
    if (coalescesWithoutUpdateOrDelete) {
      throw new SpannerConnectorException(
          SpannerErrorCode.SCHEMA_VALIDATION_ERROR,
          "versionColumn and deduplicateByPrimaryKey need every primary key column of Spanner"
              + " table '"
              + tableName
              + "', but its generated primary key column(s) "
              + generatedPkColumns
              + " can be written only with mutationType=update or mutationType=delete.");
    }
  }
}
