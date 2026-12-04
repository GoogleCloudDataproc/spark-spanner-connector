// Copyright 2025 Google LLC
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

import com.google.cloud.ByteArray;
import com.google.cloud.Date;
import com.google.cloud.Timestamp;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.Value;
import java.math.BigDecimal;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.UUID;
import java.util.function.Function;
import javax.annotation.Nullable;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.util.ArrayData;
import org.apache.spark.sql.types.ArrayType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.DecimalType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.unsafe.types.UTF8String;

public class SpannerWriterUtils {

  // Define a functional interface that handles a specific type
  @FunctionalInterface
  private interface FieldConverter {
    Value convert(InternalRow row, int index, DataType type);
  }

  // Create a Registry to map Spark DataTypes to Converters
  private static final Map<DataType, FieldConverter> TYPE_CONVERTERS = new HashMap<>();
  private static final Map<DataType, FieldConverter> ARRAY_TYPE_CONVERTERS = new HashMap<>();

  static {
    // Long / Integer / Short / Byte -> INT64
    TYPE_CONVERTERS.put(
        DataTypes.LongType,
        (row, i, type) -> row.isNullAt(i) ? Value.int64(null) : Value.int64(row.getLong(i)));
    TYPE_CONVERTERS.put(
        DataTypes.IntegerType,
        (row, i, type) -> row.isNullAt(i) ? Value.int64(null) : Value.int64((long) row.getInt(i)));
    TYPE_CONVERTERS.put(
        DataTypes.ShortType,
        (row, i, type) ->
            row.isNullAt(i) ? Value.int64(null) : Value.int64((long) row.getShort(i)));
    TYPE_CONVERTERS.put(
        DataTypes.ByteType,
        (row, i, type) -> row.isNullAt(i) ? Value.int64(null) : Value.int64((long) row.getByte(i)));

    // String
    TYPE_CONVERTERS.put(
        DataTypes.StringType,
        (row, i, type) -> row.isNullAt(i) ? Value.string(null) : Value.string(readString(row, i)));

    // Boolean
    TYPE_CONVERTERS.put(
        DataTypes.BooleanType,
        (row, i, type) -> row.isNullAt(i) ? Value.bool(null) : Value.bool(row.getBoolean(i)));

    // Double / Float -> FLOAT64
    TYPE_CONVERTERS.put(
        DataTypes.DoubleType,
        (row, i, type) -> row.isNullAt(i) ? Value.float64(null) : Value.float64(row.getDouble(i)));
    TYPE_CONVERTERS.put(
        DataTypes.FloatType,
        (row, i, type) ->
            row.isNullAt(i) ? Value.float64(null) : Value.float64((double) row.getFloat(i)));

    // Binary
    TYPE_CONVERTERS.put(
        DataTypes.BinaryType,
        (row, i, type) ->
            row.isNullAt(i)
                ? Value.bytes(null)
                : Value.bytes(ByteArray.copyFrom(row.getBinary(i))));

    // Timestamp
    TYPE_CONVERTERS.put(
        DataTypes.TimestampType,
        (row, i, type) -> {
          if (row.isNullAt(i)) {
            return Value.timestamp(null);
          }
          return Value.timestamp(Timestamp.ofTimeMicroseconds(row.getLong(i)));
        });

    // Date
    TYPE_CONVERTERS.put(
        DataTypes.DateType,
        (row, i, type) -> {
          if (row.isNullAt(i)) {
            return Value.date(null);
          }
          int days = row.getInt(i);
          LocalDate localDate = LocalDate.ofEpochDay(days);
          return Value.date(
              Date.fromYearMonthDay(
                  localDate.getYear(), localDate.getMonthValue(), localDate.getDayOfMonth()));
        });

    // Long / Integer / Short / Byte array -> ARRAY<INT64>
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.LongType,
        (row, i, type) -> arrayConverter(row, i, ArrayData::getLong, Value::int64Array));
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.IntegerType,
        (row, i, type) ->
            arrayConverter(row, i, (a, idx) -> (long) a.getInt(idx), Value::int64Array));
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.ShortType,
        (row, i, type) ->
            arrayConverter(row, i, (a, idx) -> (long) a.getShort(idx), Value::int64Array));
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.ByteType,
        (row, i, type) ->
            arrayConverter(row, i, (a, idx) -> (long) a.getByte(idx), Value::int64Array));

    // String array
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.StringType,
        (row, i, type) ->
            arrayConverter(
                row, i, (a, idx) -> a.getUTF8String(idx).toString(), Value::stringArray));

    // Boolean
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.BooleanType,
        (row, i, type) -> arrayConverter(row, i, ArrayData::getBoolean, Value::boolArray));

    // Double / Float array
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.DoubleType,
        (row, i, type) -> arrayConverter(row, i, ArrayData::getDouble, Value::float64Array));
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.FloatType,
        (row, i, type) ->
            arrayConverter(row, i, (a, idx) -> (double) a.getFloat(idx), Value::float64Array));

    // Binary
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.BinaryType,
        (row, i, type) ->
            arrayConverter(
                row, i, (a, idx) -> ByteArray.copyFrom(a.getBinary(idx)), Value::bytesArray));

    // Timestamp
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.TimestampType,
        (row, i, type) ->
            arrayConverter(
                row,
                i,
                (a, idx) -> Timestamp.ofTimeMicroseconds(a.getLong(idx)),
                Value::timestampArray));

    // Date
    ARRAY_TYPE_CONVERTERS.put(
        DataTypes.DateType,
        (row, i, type) ->
            arrayConverter(
                row,
                i,
                (a, idx) -> {
                  LocalDate localDate = LocalDate.ofEpochDay(a.getInt(idx));
                  return Date.fromYearMonthDay(
                      localDate.getYear(), localDate.getMonthValue(), localDate.getDayOfMonth());
                },
                Value::dateArray));

    // Note: DecimalType is handled dynamically in the method below
    // because it relies on instanceof checks rather than strict equality.
  }

  @Nullable
  static String readString(InternalRow row, int index) {
    if (row.isNullAt(index)) {
      return null;
    }
    // InternalRow.getString(i) is getUTF8String(i).toString(), so read the UTF8String directly.
    // Test doubles may stub only getString.
    UTF8String utf8 = row.getUTF8String(index);
    return utf8 != null ? utf8.toString() : row.getString(index);
  }

  @FunctionalInterface
  private interface ArrayElementGetter<T> {
    T get(ArrayData array, int index);
  }

  private static <T> Value arrayConverter(
      InternalRow row,
      int i,
      ArrayElementGetter<T> elementGetter,
      Function<List<T>, Value> constructor) {

    if (row.isNullAt(i)) {
      return constructor.apply(null);
    }

    final ArrayData arrayData = row.getArray(i);
    final int numElements = arrayData.numElements();
    List<T> convertedList = new ArrayList<>(numElements);

    for (int j = 0; j < numElements; j++) {
      if (arrayData.isNullAt(j)) {
        convertedList.add(null);
      } else {
        // Uses specialized Spark getters (getLong, getDouble, etc.)
        convertedList.add(elementGetter.get(arrayData, j));
      }
    }

    return constructor.apply(convertedList);
  }

  private static Mutation.WriteBuilder createBuilder(String tableName, Mutation.Op mode) {
    switch (Objects.requireNonNull(mode)) {
      case INSERT:
        return Mutation.newInsertBuilder(tableName);
      case UPDATE:
        return Mutation.newUpdateBuilder(tableName);
      case REPLACE:
        return Mutation.newReplaceBuilder(tableName);
      case DELETE:
        throw new UnsupportedOperationException(
            "Mutation.WriteBuilder is not used for DELETE; use Mutation.delete(table, key)");
      default:
        return Mutation.newInsertOrUpdateBuilder(tableName);
    }
  }

  public static int findColumnIndexCaseInsensitive(StructType schema, String columnName) {
    StructField[] fields = schema.fields();
    for (int i = 0; i < fields.length; i++) {
      if (fields[i].name().equalsIgnoreCase(columnName)) {
        return i;
      }
    }
    return -1;
  }

  public static int[] resolvePrimaryKeyIndices(
      StructType schema, @Nullable List<String> primaryKeyColumns) {
    if (primaryKeyColumns == null || primaryKeyColumns.isEmpty()) {
      // Fail closed: guessing the key (for example, from the DataFrame columns) could delete or
      // merge the wrong rows.
      throw new IllegalArgumentException(
          "Primary key columns are required to build Spanner keys, but none were provided.");
    }
    int[] indices = new int[primaryKeyColumns.size()];
    for (int i = 0; i < primaryKeyColumns.size(); i++) {
      String pkCol = primaryKeyColumns.get(i);
      int fieldIdx = findColumnIndexCaseInsensitive(schema, pkCol);
      if (fieldIdx < 0) {
        throw new IllegalArgumentException(
            "Missing primary key column '" + pkCol + "' in DataFrame schema.");
      }
      indices[i] = fieldIdx;
    }
    return indices;
  }

  public static Key extractPrimaryKey(
      InternalRow record,
      StructType schema,
      @Nullable Map<String, String> spannerTypes,
      int[] pkFieldIndices) {
    Key.Builder keyBuilder = Key.newBuilder();
    StructField[] fields = schema.fields();
    for (int idx : pkFieldIndices) {
      StructField field = fields[idx];
      String spannerType = lookupSpannerType(spannerTypes, field.name());
      appendKeyPart(keyBuilder, record, idx, field.dataType(), spannerType);
    }
    return keyBuilder.build();
  }

  private static void appendKeyPart(
      Key.Builder keyBuilder,
      InternalRow row,
      int index,
      DataType type,
      @Nullable String spannerType) {
    if (type.equals(DataTypes.StringType) && isUuidType(spannerType)) {
      if (row.isNullAt(index)) {
        keyBuilder.appendObject(null);
      } else {
        UTF8String utf8 = row.getUTF8String(index);
        String raw = utf8 != null ? utf8.toString() : row.getString(index);
        keyBuilder.appendObject(parseUuid(raw));
      }
      return;
    }

    if (type.equals(DataTypes.LongType)) {
      keyBuilder.append(row.isNullAt(index) ? (Long) null : row.getLong(index));
    } else if (type.equals(DataTypes.IntegerType)) {
      keyBuilder.append(row.isNullAt(index) ? (Long) null : (long) row.getInt(index));
    } else if (type.equals(DataTypes.ShortType)) {
      keyBuilder.append(row.isNullAt(index) ? (Long) null : (long) row.getShort(index));
    } else if (type.equals(DataTypes.ByteType)) {
      keyBuilder.append(row.isNullAt(index) ? (Long) null : (long) row.getByte(index));
    } else if (type.equals(DataTypes.StringType)) {
      keyBuilder.append(row.isNullAt(index) ? (String) null : readString(row, index));
    } else if (type.equals(DataTypes.BooleanType)) {
      keyBuilder.append(row.isNullAt(index) ? (Boolean) null : row.getBoolean(index));
    } else if (type.equals(DataTypes.DoubleType)) {
      keyBuilder.append(row.isNullAt(index) ? (Double) null : row.getDouble(index));
    } else if (type.equals(DataTypes.FloatType)) {
      keyBuilder.append(row.isNullAt(index) ? (Double) null : (double) row.getFloat(index));
    } else if (type.equals(DataTypes.BinaryType)) {
      keyBuilder.append(
          row.isNullAt(index) ? (ByteArray) null : ByteArray.copyFrom(row.getBinary(index)));
    } else if (type.equals(DataTypes.TimestampType)) {
      keyBuilder.append(
          row.isNullAt(index)
              ? (Timestamp) null
              : Timestamp.ofTimeMicroseconds(row.getLong(index)));
    } else if (type.equals(DataTypes.DateType)) {
      if (row.isNullAt(index)) {
        keyBuilder.append((Date) null);
      } else {
        LocalDate localDate = LocalDate.ofEpochDay(row.getInt(index));
        keyBuilder.append(
            Date.fromYearMonthDay(
                localDate.getYear(), localDate.getMonthValue(), localDate.getDayOfMonth()));
      }
    } else if (type instanceof DecimalType) {
      if (row.isNullAt(index)) {
        keyBuilder.append((BigDecimal) null);
      } else {
        DecimalType dt = (DecimalType) type;
        keyBuilder.append(row.getDecimal(index, dt.precision(), dt.scale()).toJavaBigDecimal());
      }
    } else {
      throw new UnsupportedOperationException(
          "Unsupported Spark DataType for Spanner primary key: " + type);
    }
  }

  @Nullable
  public static Mutation.Op resolveCdcOperation(
      @Nullable String rawOperation, Mutation.Op insertOp, Mutation.Op updateOp) {
    if (rawOperation == null) {
      throw new IllegalArgumentException("CDC operationColumn value must not be null.");
    }
    String normalized = rawOperation.trim().toLowerCase(Locale.ROOT);
    switch (normalized) {
      case "insert":
      case "i":
      case "c":
      case "r": // Debezium snapshot reads create rows, like inserts.
      case "read":
      case "snapshot":
        return insertOp;
      case "upsert":
      case "insert_or_update":
        return Mutation.Op.INSERT_OR_UPDATE;
      case "update":
      case "u":
      case "update_postimage":
        return updateOp;
      case "strict_insert":
        return Mutation.Op.INSERT;
      case "strict_update":
        return Mutation.Op.UPDATE;
      case "replace":
        return Mutation.Op.REPLACE;
      case "delete":
      case "d":
        return Mutation.Op.DELETE;
      case "update_preimage":
      case "noop":
      case "skip":
        return null;
      default:
        throw new IllegalArgumentException(
            "Unsupported CDC operation value: '"
                + rawOperation
                + "'. Supported values are: insert, i, c, r, read, snapshot, update, u,"
                + " update_postimage, upsert, insert_or_update, strict_insert, strict_update,"
                + " replace, delete, d, update_preimage, noop, skip.");
    }
  }

  /**
   * Returns one mutation that has the effect of applying {@code earlier} and then {@code later} to
   * the same row. Coalescing keeps one mutation per key, so without folding an insert followed by
   * an update would become an update of a row that does not exist, and a delete followed by an
   * insert would become an insert of a row that still exists. Throws for an update after a delete,
   * which Spanner rejects.
   */
  public static Mutation foldMutations(Mutation earlier, Mutation later) {
    Mutation.Op earlierOp = earlier.getOperation();
    Mutation.Op laterOp = later.getOperation();
    if (laterOp == Mutation.Op.DELETE || laterOp == Mutation.Op.REPLACE) {
      return later;
    }
    if (earlierOp == Mutation.Op.DELETE) {
      if (laterOp == Mutation.Op.UPDATE) {
        // Applying both mutations fails, so fail instead of updating the row that the delete
        // removes.
        throw new SpannerConnectorException(
            SpannerErrorCode.INVALID_ARGUMENT,
            "Cannot update a row of table '"
                + later.getTable()
                + "' after deleting it in the same write: Spanner rejects updates of rows that do"
                + " not exist.");
      }
      // Writing a deleted row leaves exactly the later values.
      return rebuildMutation(later.getTable(), Mutation.Op.REPLACE, later.asMap());
    }
    if (laterOp == Mutation.Op.INSERT) {
      return later;
    }
    // The later UPDATE or INSERT_OR_UPDATE changes some columns of the row that earlier wrote.
    // Column names are case-insensitive, so a later value replaces an earlier one whose name
    // differs only by case.
    Mutation.Op op = earlierOp == Mutation.Op.UPDATE ? laterOp : earlierOp;
    Map<String, String> columnNames = new HashMap<>();
    Map<String, Value> values = new LinkedHashMap<>();
    for (Mutation mutation : new Mutation[] {earlier, later}) {
      for (Map.Entry<String, Value> column : mutation.asMap().entrySet()) {
        String key = column.getKey().toLowerCase(Locale.ROOT);
        columnNames.putIfAbsent(key, column.getKey());
        values.put(columnNames.get(key), column.getValue());
      }
    }
    return rebuildMutation(later.getTable(), op, values);
  }

  private static Mutation rebuildMutation(String table, Mutation.Op op, Map<String, Value> values) {
    Mutation.WriteBuilder builder = createBuilder(table, op);
    for (Map.Entry<String, Value> column : values.entrySet()) {
      builder.set(column.getKey()).to(column.getValue());
    }
    return builder.build();
  }

  @Nullable
  public static Comparable<?> extractVersionValue(InternalRow row, int index, DataType type) {
    if (index < 0 || row.isNullAt(index)) {
      return null;
    }
    if (type.equals(DataTypes.LongType) || type.equals(DataTypes.TimestampType)) {
      return row.getLong(index);
    }
    if (type.equals(DataTypes.IntegerType) || type.equals(DataTypes.DateType)) {
      return (long) row.getInt(index);
    }
    if (type.equals(DataTypes.ShortType)) {
      return (long) row.getShort(index);
    }
    if (type.equals(DataTypes.ByteType)) {
      return (long) row.getByte(index);
    }
    if (type.equals(DataTypes.DoubleType)) {
      return row.getDouble(index);
    }
    if (type.equals(DataTypes.FloatType)) {
      return (double) row.getFloat(index);
    }
    if (type.equals(DataTypes.StringType)) {
      return readString(row, index);
    }
    if (type instanceof DecimalType) {
      DecimalType dt = (DecimalType) type;
      return row.getDecimal(index, dt.precision(), dt.scale()).toJavaBigDecimal();
    }
    throw new UnsupportedOperationException(
        "Unsupported versionColumn DataType: " + type.simpleString());
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  public static int compareVersions(@Nullable Comparable<?> left, @Nullable Comparable<?> right) {
    if (left == null && right == null) {
      return 0;
    }
    if (left == null) {
      return -1;
    }
    if (right == null) {
      return 1;
    }
    return ((Comparable) left).compareTo(right);
  }

  @Nullable
  private static String lookupSpannerType(
      @Nullable Map<String, String> spannerTypes, String fieldName) {
    if (spannerTypes == null) {
      return null;
    }
    String direct = spannerTypes.get(fieldName);
    if (direct != null) {
      return direct;
    }
    for (Map.Entry<String, String> entry : spannerTypes.entrySet()) {
      if (entry.getKey().equalsIgnoreCase(fieldName)) {
        return entry.getValue();
      }
    }
    return null;
  }

  public static String resolveCanonicalColumnName(
      @Nullable Map<String, String> spannerTypes, String fieldName) {
    if (spannerTypes == null) {
      return fieldName;
    }
    // spannerTypes may be a case-insensitive map, so look for an exact key match before falling
    // back to the canonical (Spanner) casing of a case-insensitive match.
    for (String key : spannerTypes.keySet()) {
      if (key.equals(fieldName)) {
        return fieldName;
      }
    }
    for (String key : spannerTypes.keySet()) {
      if (key.equalsIgnoreCase(fieldName)) {
        return key;
      }
    }
    return fieldName;
  }

  public static Mutation internalRowToMutation(
      String tableName, InternalRow record, StructType schema, Map<String, String> spannerTypes) {
    return internalRowToMutation(
        tableName, record, schema, spannerTypes, Mutation.Op.INSERT_OR_UPDATE);
  }

  public static Mutation internalRowToMutation(
      String tableName,
      InternalRow record,
      StructType schema,
      Map<String, String> spannerTypes,
      Mutation.Op mode) {
    return internalRowToMutation(
        tableName, record, schema, spannerTypes, mode, null, Collections.emptySet(), null);
  }

  public static Mutation internalRowToMutation(
      String tableName,
      InternalRow record,
      StructType schema,
      Map<String, String> spannerTypes,
      Mutation.Op mode,
      @Nullable List<String> primaryKeyColumns,
      @Nullable Set<String> excludedColumns,
      @Nullable Set<String> commitTimestampColumns) {
    if (mode == Mutation.Op.DELETE) {
      int[] pkIndices = resolvePrimaryKeyIndices(schema, primaryKeyColumns);
      return Mutation.delete(tableName, extractPrimaryKey(record, schema, spannerTypes, pkIndices));
    }

    boolean[] skipMask = null;
    if (excludedColumns != null && !excludedColumns.isEmpty()) {
      Set<String> ciExcluded = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
      ciExcluded.addAll(excludedColumns);
      skipMask = new boolean[schema.length()];
      for (int i = 0; i < schema.length(); i++) {
        skipMask[i] = ciExcluded.contains(schema.fields()[i].name());
      }
    }

    return internalRowToWriteMutation(
        tableName,
        record,
        schema,
        spannerTypes,
        mode,
        /* canonicalFieldNames= */ null,
        skipMask,
        commitTimestampColumns);
  }

  public static Mutation internalRowToWriteMutation(
      String tableName,
      InternalRow record,
      StructType schema,
      Map<String, String> spannerTypes,
      Mutation.Op mode,
      @Nullable String[] canonicalFieldNames,
      @Nullable boolean[] skipFieldMask,
      @Nullable Set<String> commitTimestampColumns) {

    Mutation.WriteBuilder builder = createBuilder(tableName, mode);
    Set<String> remainingCommitTs = null;
    if (commitTimestampColumns != null && !commitTimestampColumns.isEmpty()) {
      remainingCommitTs = new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
      remainingCommitTs.addAll(commitTimestampColumns);
    }

    StructField[] fields = schema.fields();
    for (int i = 0; i < fields.length; i++) {
      if (skipFieldMask != null && skipFieldMask[i]) {
        continue;
      }
      StructField field = fields[i];
      DataType fieldType = field.dataType();
      String fieldName =
          canonicalFieldNames != null
              ? canonicalFieldNames[i]
              : resolveCanonicalColumnName(spannerTypes, field.name());

      if (remainingCommitTs != null && remainingCommitTs.remove(fieldName)) {
        builder.set(fieldName).to(Value.COMMIT_TIMESTAMP);
        continue;
      }

      String spannerType = lookupSpannerType(spannerTypes, fieldName);
      Value spannerValue = convertField(record, i, fieldType, spannerType);
      builder.set(fieldName).to(spannerValue);
    }

    if (remainingCommitTs != null && !remainingCommitTs.isEmpty()) {
      for (String commitCol : remainingCommitTs) {
        String canonicalCol = resolveCanonicalColumnName(spannerTypes, commitCol);
        builder.set(canonicalCol).to(Value.COMMIT_TIMESTAMP);
      }
    }

    return builder.build();
  }

  // Helper method to resolve the strategy
  private static Value convertField(
      InternalRow row, int index, DataType type, @Nullable String spannerType) {
    // Destination-driven conversions first.
    if (type.equals(DataTypes.StringType) && isUuidType(spannerType)) {
      return convertUuid(row, index);
    }
    if (type.equals(DataTypes.StringType) && isJsonType(spannerType)) {
      return row.isNullAt(index) ? Value.json(null) : Value.json(readString(row, index));
    }
    if (type.equals(DataTypes.StringType) && isJsonbType(spannerType)) {
      return row.isNullAt(index) ? Value.pgJsonb(null) : Value.pgJsonb(readString(row, index));
    }

    if (type instanceof ArrayType && isUuidArrayType(spannerType)) {
      ArrayType arrayType = (ArrayType) type;

      if (arrayType.elementType().equals(DataTypes.StringType)) {
        return convertUuidArray(row, index);
      }
    }
    if (type instanceof ArrayType && isJsonArrayType(spannerType)) {
      ArrayType arrayType = (ArrayType) type;
      if (arrayType.elementType().equals(DataTypes.StringType)) {
        return arrayConverter(
            row, index, (a, idx) -> a.getUTF8String(idx).toString(), Value::jsonArray);
      }
    }
    if (type instanceof ArrayType && isJsonbArrayType(spannerType)) {
      ArrayType arrayType = (ArrayType) type;
      if (arrayType.elementType().equals(DataTypes.StringType)) {
        return arrayConverter(
            row, index, (a, idx) -> a.getUTF8String(idx).toString(), Value::pgJsonbArray);
      }
    }

    // Check exact matches
    FieldConverter converter = TYPE_CONVERTERS.get(type);
    if (converter != null) {
      return converter.convert(row, index, type);
    }

    // Handle dynamic types (Decimal, Array, Struct)
    if (type instanceof DecimalType) {
      if (row.isNullAt(index)) {
        return Value.numeric(null);
      }
      DecimalType dt = (DecimalType) type;
      BigDecimal bd = row.getDecimal(index, dt.precision(), dt.scale()).toJavaBigDecimal();
      return Value.numeric(bd);
    }

    if (type instanceof ArrayType) {
      ArrayType arrayType = (ArrayType) type;
      DataType elementType = arrayType.elementType();
      FieldConverter arrayConverter = ARRAY_TYPE_CONVERTERS.get(elementType);
      if (arrayConverter != null) {
        return arrayConverter.convert(row, index, type);
      }

      if (elementType instanceof DecimalType) {
        DecimalType dt = (DecimalType) elementType;
        return arrayConverter(
            row,
            index,
            (ad, i) -> ad.getDecimal(i, dt.precision(), dt.scale()).toJavaBigDecimal(),
            Value::numericArray);
      }
    }
    // TODO handle Struct here.
    // unsupported type
    throw new UnsupportedOperationException("Unsupported Spark DataType: " + type);
  }

  private static Value convertUuid(InternalRow row, int index) {
    if (row.isNullAt(index)) {
      return Value.uuid(null);
    }

    UTF8String utf8 = row.getUTF8String(index);
    String value = utf8 != null ? utf8.toString() : row.getString(index);

    try {
      return Value.uuid(parseUuid(value));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid UUID value for Spanner UUID column: " + value, e);
    }
  }

  private static UUID parseUuid(String value) {
    try {
      UUID uuid = UUID.fromString(value);

      if (!uuid.toString().equalsIgnoreCase(value)) {
        throw new IllegalArgumentException("Not a canonical UUID");
      }

      return uuid;
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException("Invalid UUID value: " + value, e);
    }
  }

  private static boolean isUuidType(@Nullable String spannerType) {
    return spannerType != null && "UUID".equalsIgnoreCase(spannerType.trim());
  }

  private static boolean isJsonType(@Nullable String spannerType) {
    return spannerType != null && "JSON".equalsIgnoreCase(spannerType.trim());
  }

  private static boolean isJsonbType(@Nullable String spannerType) {
    return spannerType != null && "JSONB".equalsIgnoreCase(spannerType.trim());
  }

  private static boolean isUuidArrayType(@Nullable String spannerType) {
    return spannerType != null
        && ("ARRAY<UUID>".equalsIgnoreCase(spannerType.trim())
            || "UUID[]".equalsIgnoreCase(spannerType.trim())
            || "UUID ARRAY".equalsIgnoreCase(spannerType.trim()));
  }

  private static boolean isJsonArrayType(@Nullable String spannerType) {
    return spannerType != null
        && ("ARRAY<JSON>".equalsIgnoreCase(spannerType.trim())
            || "JSON[]".equalsIgnoreCase(spannerType.trim())
            || "JSON ARRAY".equalsIgnoreCase(spannerType.trim()));
  }

  private static boolean isJsonbArrayType(@Nullable String spannerType) {
    return spannerType != null
        && ("ARRAY<JSONB>".equalsIgnoreCase(spannerType.trim())
            || "JSONB[]".equalsIgnoreCase(spannerType.trim())
            || "JSONB ARRAY".equalsIgnoreCase(spannerType.trim()));
  }

  private static Value convertUuidArray(InternalRow row, int index) {
    return arrayConverter(
        row,
        index,
        (array, idx) -> parseUuid(array.getUTF8String(idx).toString()),
        Value::uuidArray);
  }
}
