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

import com.google.api.gax.rpc.ServerStream;
import com.google.cloud.spanner.Key;
import com.google.cloud.spanner.Mutation;
import com.google.cloud.spanner.MutationGroup;
import com.google.common.annotations.VisibleForTesting;
import com.google.rpc.Code;
import com.google.spanner.v1.BatchWriteResponse;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.annotation.Nullable;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.connector.write.DataWriter;
import org.apache.spark.sql.connector.write.WriterCommitMessage;
import org.apache.spark.sql.types.BinaryType;
import org.apache.spark.sql.types.DataType;
import org.apache.spark.sql.types.StringType;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.apache.spark.unsafe.types.UTF8String;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SpannerDataWriter implements DataWriter<InternalRow> {

  private static final Logger log = LoggerFactory.getLogger(SpannerDataWriter.class);
  private static final int MAX_RETRIES = 4;
  public static final String MUTATIONS_PER_TRANSACTION_DEFAULT_STR = "1000";
  public static final String BYTES_PER_TRANSACTION_DEFAULT_STR = "1048576";
  public static final String ASSUME_IDEMPOTENT_ROWS_DEFAULT_STR = "false";
  public static final String MAX_PENDING_TRANSACTIONS_DEFAULT_STR = "20";

  private static final class CoalescedMutation {
    final Mutation mutation;
    final long sizeBytes;
    @Nullable final Comparable<?> version;

    CoalescedMutation(Mutation mutation, long sizeBytes, @Nullable Comparable<?> version) {
      this.mutation = mutation;
      this.sizeBytes = sizeBytes;
      this.version = version;
    }
  }

  private final int partitionId;
  private final long taskId;
  private final String tableName;
  private final StructType schema;
  private final Map<String, String> spannerTypes;

  // Limits
  private final int mutationsPerTransaction;
  private final long bytesPerTransaction;

  // Connector options
  private final boolean assumeIdempotentRows;
  private final int maxPendingTransactions;
  private final Mutation.Op mutationType;

  // Incremental / CDC options
  private final int operationColumnIndex;
  @Nullable private final String operationColumnName;
  private final Mutation.Op cdcInsertMode;
  private final Mutation.Op cdcUpdateMode;
  private final int versionColumnIndex;
  @Nullable private final DataType versionColumnType;
  private final boolean coalesceByPrimaryKey;
  private final boolean inputClusteredByPrimaryKey;
  @Nullable private final int[] pkFieldIndices;
  private final String[] canonicalFieldNames;
  @Nullable private final boolean[] skipFieldMask;
  private final Set<String> commitTimestampColumns;

  // Buffers
  private final List<Mutation> mutationBuffer = new ArrayList<>();
  private final LinkedHashMap<Key, CoalescedMutation> coalescedBuffer = new LinkedHashMap<>();
  private final Map<Key, CompletableFuture<Void>> inFlightKeyWrites = new HashMap<>();
  @Nullable private Key activeKey;
  @Nullable private CoalescedMutation activeEntry;
  private final BatchClientWithCloser batchClient;
  private long currentBatchBytes = 0;

  private final ScheduledExecutorService scheduler;
  // Async Execution
  private final ExecutorService executor;

  @VisibleForTesting
  protected final List<CompletableFuture<Void>> pendingWrites = new ArrayList<>();

  public SpannerDataWriter(
      int partitionId,
      long taskId,
      Map<String, String> properties,
      StructType schema,
      Map<String, String> spannerTypes,
      BatchClientWithCloser batchClient,
      ExecutorService executor,
      ScheduledExecutorService scheduler) {
    this(
        partitionId,
        taskId,
        properties,
        schema,
        spannerTypes,
        Collections.emptyList(),
        batchClient,
        executor,
        scheduler);
  }

  public SpannerDataWriter(
      int partitionId,
      long taskId,
      Map<String, String> properties,
      StructType schema,
      Map<String, String> spannerTypes,
      List<String> primaryKeyColumns,
      BatchClientWithCloser batchClient,
      ExecutorService executor,
      ScheduledExecutorService scheduler) {
    this.partitionId = partitionId;
    this.taskId = taskId;

    CaseInsensitiveStringMap caseInsensitiveStringMap = new CaseInsensitiveStringMap(properties);
    this.tableName = SpannerUtils.getRequiredOption(caseInsensitiveStringMap, "table");

    this.schema = schema;
    this.spannerTypes = spannerTypes;

    // Default to 1MB (Safety) and 1000 Mutations
    this.mutationsPerTransaction =
        Integer.parseInt(
            caseInsensitiveStringMap.getOrDefault(
                "mutationsPerTransaction", MUTATIONS_PER_TRANSACTION_DEFAULT_STR));
    this.bytesPerTransaction =
        Long.parseLong(
            caseInsensitiveStringMap.getOrDefault(
                "bytesPerTransaction", BYTES_PER_TRANSACTION_DEFAULT_STR)); // 1 MB default
    this.assumeIdempotentRows =
        Boolean.parseBoolean(
            caseInsensitiveStringMap.getOrDefault(
                "assumeIdempotentRows", ASSUME_IDEMPOTENT_ROWS_DEFAULT_STR));
    this.maxPendingTransactions =
        Integer.parseInt(
            caseInsensitiveStringMap.getOrDefault(
                "maxPendingTransactions", MAX_PENDING_TRANSACTIONS_DEFAULT_STR));
    this.mutationType = SpannerUtils.parseMutationType(caseInsensitiveStringMap);

    String rawOpCol = caseInsensitiveStringMap.get(SpannerUtils.OPERATION_COLUMN_OPTION);
    if (rawOpCol != null && !rawOpCol.trim().isEmpty()) {
      this.operationColumnName = rawOpCol.trim();
      this.operationColumnIndex =
          SpannerWriterUtils.findColumnIndexCaseInsensitive(schema, this.operationColumnName);
      if (this.operationColumnIndex < 0) {
        throw new IllegalArgumentException(
            "Configured operationColumn '"
                + this.operationColumnName
                + "' not found in DataFrame schema.");
      }
    } else {
      this.operationColumnName = null;
      this.operationColumnIndex = -1;
    }

    this.cdcInsertMode =
        SpannerUtils.parseCdcWriteMode(
            caseInsensitiveStringMap, SpannerUtils.CDC_INSERT_MODE_OPTION);
    this.cdcUpdateMode =
        SpannerUtils.parseCdcWriteMode(
            caseInsensitiveStringMap, SpannerUtils.CDC_UPDATE_MODE_OPTION);

    String rawVerCol = caseInsensitiveStringMap.get(SpannerUtils.VERSION_COLUMN_OPTION);
    if (rawVerCol != null && !rawVerCol.trim().isEmpty()) {
      String trimmedVerCol = rawVerCol.trim();
      this.versionColumnIndex =
          SpannerWriterUtils.findColumnIndexCaseInsensitive(schema, trimmedVerCol);
      if (this.versionColumnIndex < 0) {
        throw new IllegalArgumentException(
            "Configured versionColumn '" + trimmedVerCol + "' not found in DataFrame schema.");
      }
      this.versionColumnType = schema.fields()[this.versionColumnIndex].dataType();
    } else {
      this.versionColumnIndex = -1;
      this.versionColumnType = null;
    }

    boolean deduplicateByPk =
        Boolean.parseBoolean(
            caseInsensitiveStringMap.getOrDefault(SpannerUtils.DEDUPLICATE_BY_PK_OPTION, "false"));
    this.coalesceByPrimaryKey =
        this.operationColumnIndex >= 0 || this.versionColumnIndex >= 0 || deduplicateByPk;
    this.inputClusteredByPrimaryKey =
        Boolean.parseBoolean(
            caseInsensitiveStringMap.getOrDefault(
                SpannerUtils.INPUT_CLUSTERED_BY_PK_OPTION, "false"));

    if (this.mutationType == Mutation.Op.DELETE || this.coalesceByPrimaryKey) {
      this.pkFieldIndices = SpannerWriterUtils.resolvePrimaryKeyIndices(schema, primaryKeyColumns);
    } else {
      this.pkFieldIndices = null;
    }

    StructField[] fields = schema.fields();
    this.canonicalFieldNames = new String[fields.length];
    for (int i = 0; i < fields.length; i++) {
      this.canonicalFieldNames[i] =
          SpannerWriterUtils.resolveCanonicalColumnName(spannerTypes, fields[i].name());
    }

    if (this.operationColumnIndex >= 0 || this.versionColumnIndex >= 0) {
      this.skipFieldMask = new boolean[fields.length];
      if (this.operationColumnIndex >= 0) {
        this.skipFieldMask[this.operationColumnIndex] = true;
      }
      if (this.versionColumnIndex >= 0) {
        this.skipFieldMask[this.versionColumnIndex] = true;
      }
    } else {
      this.skipFieldMask = null;
    }

    this.commitTimestampColumns =
        SpannerUtils.parseColumnSet(
            caseInsensitiveStringMap.get(SpannerUtils.COMMIT_TIMESTAMP_COLUMNS_OPTION));

    this.batchClient = batchClient;
    this.executor = executor;
    this.scheduler = scheduler;
  }

  @Override
  public void write(InternalRow record) throws IOException {
    Mutation.Op effectiveOp;
    if (operationColumnIndex >= 0) {
      if (record.isNullAt(operationColumnIndex)) {
        throw new IllegalArgumentException(
            "CDC operationColumn '" + operationColumnName + "' value cannot be null.");
      }
      String rawOp = SpannerWriterUtils.readString(record, operationColumnIndex);
      effectiveOp = SpannerWriterUtils.resolveCdcOperation(rawOp, cdcInsertMode, cdcUpdateMode);
      if (effectiveOp == null) {
        // Skip no-op CDC events such as Delta Lake 'update_preimage'.
        return;
      }
    } else {
      effectiveOp = this.mutationType;
    }

    if (!coalesceByPrimaryKey) {
      // Standard fast path
      Mutation mutation;
      long mutationSize;
      if (effectiveOp == Mutation.Op.DELETE) {
        Key rowKey =
            SpannerWriterUtils.extractPrimaryKey(record, schema, spannerTypes, pkFieldIndices);
        mutation = Mutation.delete(tableName, rowKey);
        mutationSize = estimateKeySize(record, schema, pkFieldIndices);
      } else {
        mutation = buildWriteMutation(record, effectiveOp);
        mutationSize = estimateMutationSize(record, schema);
      }
      addToBatch(mutation, mutationSize);
      return;
    }

    // Coalescing path for CDC / versioned / deduplicated incremental loads. Check whether the row
    // supersedes the buffered row for its key before building its mutation.
    Key rowKey = SpannerWriterUtils.extractPrimaryKey(record, schema, spannerTypes, pkFieldIndices);
    Comparable<?> version =
        versionColumnIndex >= 0
            ? SpannerWriterUtils.extractVersionValue(record, versionColumnIndex, versionColumnType)
            : null;
    boolean sameKey = activeKey != null && activeKey.equals(rowKey);
    if (sameKey && !shouldReplace(activeEntry.version, version)) {
      return;
    }
    CoalescedMutation candidate = buildCoalescedMutation(record, effectiveOp, rowKey, version);
    if (sameKey) {
      activeEntry = fold(activeEntry, candidate);
      return;
    }
    if (activeKey != null) {
      emitCoalescedEntry(activeKey, activeEntry);
    }
    activeKey = rowKey;
    activeEntry = candidate;
  }

  /** Adds a mutation to the current batch, sending the batch first if it is full. */
  private void addToBatch(Mutation mutation, long sizeBytes) {
    if (!mutationBuffer.isEmpty()
        && (mutationBuffer.size() >= mutationsPerTransaction
            || currentBatchBytes + sizeBytes > bytesPerTransaction)) {
      flushBufferAsync();
    }
    mutationBuffer.add(mutation);
    currentBatchBytes += sizeBytes;
  }

  /**
   * Batches the collapsed mutation for a key once the input moves to another key. Input that is
   * clustered by primary key and sorted never returns to the key, so its mutation needs neither
   * coalescedBuffer nor the in-flight check in flushBufferAsync.
   */
  private void emitCoalescedEntry(Key key, CoalescedMutation entry) {
    if (inputClusteredByPrimaryKey) {
      addToBatch(entry.mutation, entry.sizeBytes);
    } else {
      enqueueCoalescedEntry(key, entry);
    }
  }

  private Mutation buildWriteMutation(InternalRow record, Mutation.Op op) {
    return SpannerWriterUtils.internalRowToWriteMutation(
        tableName,
        record,
        schema,
        spannerTypes,
        op,
        canonicalFieldNames,
        skipFieldMask,
        commitTimestampColumns);
  }

  private CoalescedMutation buildCoalescedMutation(
      InternalRow record, Mutation.Op op, Key rowKey, @Nullable Comparable<?> version) {
    if (op == Mutation.Op.DELETE) {
      return new CoalescedMutation(
          Mutation.delete(tableName, rowKey),
          estimateKeySize(record, schema, pkFieldIndices),
          version);
    }
    return new CoalescedMutation(
        buildWriteMutation(record, op), estimateMutationSize(record, schema), version);
  }

  /**
   * Combines a buffered mutation with a later one for the same key, so that the single mutation
   * that coalescing keeps has the effect of applying both in order.
   */
  private static CoalescedMutation fold(CoalescedMutation earlier, CoalescedMutation later) {
    Mutation folded = SpannerWriterUtils.foldMutations(earlier.mutation, later.mutation);
    if (folded == later.mutation) {
      return later;
    }
    // Rows have the same columns, so the folded mutation is about as large as the larger one.
    // Adding the sizes would grow with every write to a key.
    long sizeBytes = Math.max(earlier.sizeBytes, later.sizeBytes);
    return new CoalescedMutation(folded, sizeBytes, later.version);
  }

  private boolean shouldReplace(
      @Nullable Comparable<?> existingVersion, @Nullable Comparable<?> candidateVersion) {
    if (versionColumnIndex < 0) {
      return true;
    }
    return SpannerWriterUtils.compareVersions(candidateVersion, existingVersion) >= 0;
  }

  private void enqueueCoalescedEntry(Key key, CoalescedMutation entry) {
    CoalescedMutation existing = coalescedBuffer.get(key);
    if (existing != null) {
      if (!shouldReplace(existing.version, entry.version)) {
        return;
      }
      CoalescedMutation merged = fold(existing, entry);
      if (coalescedBuffer.size() > 1
          && currentBatchBytes - existing.sizeBytes + merged.sizeBytes > bytesPerTransaction) {
        // The larger mutation would take the batch past bytesPerTransaction, so send the other
        // keys first and start the next batch with this one.
        coalescedBuffer.remove(key);
        currentBatchBytes -= existing.sizeBytes;
        flushBufferAsync();
        coalescedBuffer.put(key, merged);
        currentBatchBytes += merged.sizeBytes;
        return;
      }
      currentBatchBytes += merged.sizeBytes - existing.sizeBytes;
      coalescedBuffer.put(key, merged);
      return;
    }

    if (!coalescedBuffer.isEmpty()
        && (coalescedBuffer.size() >= mutationsPerTransaction
            || currentBatchBytes + entry.sizeBytes > bytesPerTransaction)) {
      flushBufferAsync();
    }

    coalescedBuffer.put(key, entry);
    currentBatchBytes += entry.sizeBytes;
  }

  @Override
  public WriterCommitMessage commit() throws IOException {
    try {
      if (activeKey != null && activeEntry != null) {
        Key pendingKey = activeKey;
        CoalescedMutation pendingEntry = activeEntry;
        activeKey = null;
        activeEntry = null;
        emitCoalescedEntry(pendingKey, pendingEntry);
      }

      // 1. Flush the final partial buffer (if any rows remain)
      flushBufferAsync();

      // 2. Wait for ALL in-flight writes to finish
      for (CompletableFuture<Void> writeTask : pendingWrites) {
        // join() blocks until the task is done or throws an unchecked exception
        writeTask.join();
      }

    } catch (Exception e) {
      // If ANY batch failed (even after retries), we must crash the Spark task here.
      // This triggers Spark's retry mechanism for the whole partition.
      // join call above can wraps any exceptions from task in CompletionException -- unwrap it.
      Throwable rootCause = (e instanceof CompletionException) ? e.getCause() : e;
      throw new IOException(
          withCauseMessage("Failed to commit Spanner partition " + partitionId, rootCause),
          toSerializableCause(rootCause));
    }

    pendingWrites.clear();
    inFlightKeyWrites.clear();

    return new SpannerWriterCommitMessage(partitionId, taskId);
  }

  private void flushBufferAsync() {
    if (mutationBuffer.isEmpty() && coalescedBuffer.isEmpty()) {
      return;
    }

    final List<Mutation> rawMutations;
    final List<Key> batchKeys;
    if (!coalescedBuffer.isEmpty()) {
      rawMutations = new ArrayList<>(coalescedBuffer.size());
      batchKeys = new ArrayList<>(coalescedBuffer.keySet());
      for (CoalescedMutation entry : coalescedBuffer.values()) {
        rawMutations.add(entry.mutation);
      }
      coalescedBuffer.clear();
    } else {
      rawMutations = new ArrayList<>(mutationBuffer);
      batchKeys = Collections.emptyList();
      mutationBuffer.clear();
    }
    currentBatchBytes = 0;

    // Ensure causal per-key ordering across concurrent async batches: if an earlier in-flight
    // batch is still mutating any key in batchKeys, wait for that batch to complete before
    // dispatching this batch.
    if (!batchKeys.isEmpty() && !inFlightKeyWrites.isEmpty()) {
      // Wait once for each earlier batch that is still writing one of these keys or that failed:
      // awaitWriteFuture throws for a failed batch, so this batch is never sent after it.
      Set<CompletableFuture<Void>> priorBatches = new LinkedHashSet<>();
      for (Key key : batchKeys) {
        CompletableFuture<Void> prior = inFlightKeyWrites.get(key);
        if (prior != null && (!prior.isDone() || prior.isCompletedExceptionally())) {
          priorBatches.add(prior);
        }
      }
      for (CompletableFuture<Void> prior : priorBatches) {
        awaitWriteFuture(prior);
      }
    }

    // Create a "Shell" Future that represents the whole retry lifecycle
    CompletableFuture<Void> batchLifecycle = new CompletableFuture<>();

    // Track the lifecycle future, not the raw runnable
    pendingWrites.add(batchLifecycle);
    for (Key key : batchKeys) {
      inFlightKeyWrites.put(key, batchLifecycle);
    }

    if (assumeIdempotentRows) {
      // High throughput, manual retries, at-least-once writes
      List<MutationGroup> groups = new ArrayList<>(rawMutations.size());
      for (Mutation m : rawMutations) {
        groups.add(MutationGroup.of(m));
      }

      dispatchWriteAtLeastOnceRecursive(groups, 0, batchLifecycle);

    } else {
      // Strict Transaction, No Manual Retries, Exactly-Once
      dispatchStandardWrite(rawMutations, batchLifecycle);
    }
    // Manage Backpressure
    cleanUpFinishedWrites();
    while (pendingWrites.size() >= this.maxPendingTransactions) {
      waitForOneWrite();
    }
  }

  private void dispatchWriteAtLeastOnceRecursive(
      List<MutationGroup> currentBatch, int attempt, CompletableFuture<Void> lifecycle) {

    // Submit I/O to the worker thread
    executor.submit(
        () -> {
          try {
            List<MutationGroup> failedGroups = new ArrayList<>();

            ServerStream<BatchWriteResponse> stream =
                this.batchClient.databaseClient.batchWriteAtLeastOnce(currentBatch);

            for (BatchWriteResponse response : stream) {
              if (response.getStatus().getCode() != Code.OK.getNumber()) {
                if (response.getIndexesCount() > 0) {
                  // Specific items failed
                  for (int index : response.getIndexesList()) {
                    failedGroups.add(currentBatch.get(index));
                  }
                } else {
                  // Status is error but no failed indices -> assume batch failure.
                  throw new SpannerConnectorException(
                      "Spanner BatchWrite failed with status "
                          + response.getStatus()
                          + " but no specific row indexes were returned.");
                }
              }
            }

            if (failedGroups.isEmpty()) {
              // SUCCESS
              lifecycle.complete(null);
            } else {
              // PARTIAL FAILURE: Attempt to retry specific items
              scheduleRetryOrComplete(failedGroups, attempt, lifecycle, null);
            }

          } catch (Exception e) {
            // TRANSPORT/TOTAL FAILURE: Attempt to retry the whole batch
            scheduleRetryOrComplete(currentBatch, attempt, lifecycle, e);
          }
        });
  }

  /**
   * Handles the decision to retry or fail the lifecycle based on max retries. Encapsulates the
   * delay calculation and scheduler interaction.
   */
  private void scheduleRetryOrComplete(
      List<MutationGroup> batchToRetry,
      int currentAttempt,
      CompletableFuture<Void> lifecycle,
      Throwable cause) {

    if (currentAttempt >= MAX_RETRIES) {
      // Fail the future if limit exceeded
      Throwable finalException =
          (cause != null)
              ? cause
              : new IOException("Exhausted retries for " + batchToRetry.size() + " items.");

      lifecycle.completeExceptionally(finalException);
      return;
    }

    // Calculate Delay (Exponential Backoff + Jitter)
    long delayMs = calculateBackoffDelay(currentAttempt);

    log.info(
        "Failure detected. Scheduling retry {} in {}ms. Items: {}",
        currentAttempt + 1,
        delayMs,
        batchToRetry.size());

    // Schedule the recursive call
    scheduler.schedule(
        () -> dispatchWriteAtLeastOnceRecursive(batchToRetry, currentAttempt + 1, lifecycle),
        delayMs,
        TimeUnit.MILLISECONDS);
  }

  /** Function to calculate retry delay -- 2^attempt * 1000 + random_jitter(0-500) */
  private long calculateBackoffDelay(int attempt) {
    return (long) Math.pow(2, attempt) * 1000 + (long) (Math.random() * 500);
  }

  /**
   * PATH B: Non-Idempotent / Exactly-Once Uses standard 'write()'. NO RETRY LOOP for generic errors
   * (to prevent duplicates). The Spanner Client library handles 'Aborted' retries internally.
   */
  private void dispatchStandardWrite(List<Mutation> batch, CompletableFuture<Void> lifecycle) {
    executor.submit(
        () -> {
          try {
            // This blocks until Commit or Failure
            // The Spanner client library AUTOMATICALLY retries 'Aborted' (locking) errors.
            this.batchClient.databaseClient.write(batch);

            // If we get here, it is committed exactly once.
            lifecycle.complete(null);

          } catch (Exception e) {
            // CRITICAL: We DO NOT retry generic exceptions (like Timeout/Unavailable) manually
            // here.
            // Because we don't know if the data was written or not.
            // We must fail the Spark Task and let Spark handle the partition recovery.
            lifecycle.completeExceptionally(e);
          }
        });
  }

  // Helper to keep the queue clean
  private void cleanUpFinishedWrites() {
    // Only remove futures that completed successfully.
    // Errored futures should be left so that their exceptions can be thrown during commit().
    pendingWrites.removeIf(future -> future.isDone() && !future.isCompletedExceptionally());
    if (!inFlightKeyWrites.isEmpty()) {
      inFlightKeyWrites
          .values()
          .removeIf(future -> future.isDone() && !future.isCompletedExceptionally());
    }
  }

  private void awaitWriteFuture(CompletableFuture<Void> future) {
    try {
      future.get();
      cleanUpFinishedWrites();
    } catch (Exception e) {
      Throwable rootCause = e;
      if (e instanceof ExecutionException || e instanceof CompletionException) {
        if (e.getCause() != null) {
          rootCause = e.getCause();
        }
      }
      throw new SpannerConnectorException(
          withCauseMessage("Write failed while waiting for a pending batch to complete", rootCause),
          toSerializableCause(rootCause));
    }
  }

  private void waitForOneWrite() {
    if (pendingWrites.isEmpty()) {
      return;
    }
    awaitWriteFuture(pendingWrites.get(0));
  }

  /**
   * Appends the cause's message. Spark reports the task failure on the driver through the top-level
   * message, which must therefore say why the write failed.
   */
  private static String withCauseMessage(String message, @Nullable Throwable cause) {
    if (cause == null) {
      return message;
    }
    return message
        + ": "
        + (cause.getMessage() != null ? cause.getMessage() : cause.getClass().getName());
  }

  /**
   * Ensures exception causes thrown from Spark executor tasks can be Java-serialized back to the
   * driver ({@code SpannerException} wraps gRPC {@code Status}, which is not {@code Serializable}).
   */
  @Nullable
  static Throwable toSerializableCause(@Nullable Throwable cause) {
    return toSerializableCause(cause, Collections.newSetFromMap(new IdentityHashMap<>()));
  }

  @Nullable
  private static Throwable toSerializableCause(@Nullable Throwable cause, Set<Throwable> visited) {
    if (cause == null || !visited.add(cause)) {
      return null;
    }
    try (ObjectOutputStream oos = new ObjectOutputStream(new ByteArrayOutputStream())) {
      oos.writeObject(cause);
      return cause;
    } catch (Exception notSerializable) {
      IOException sanitized =
          new IOException(
              cause.getClass().getName() + ": " + cause.getMessage(),
              toSerializableCause(cause.getCause(), visited));
      sanitized.setStackTrace(cause.getStackTrace());
      for (Throwable suppressed : cause.getSuppressed()) {
        Throwable sanitizedSuppressed = toSerializableCause(suppressed, visited);
        if (sanitizedSuppressed != null) {
          sanitized.addSuppressed(sanitizedSuppressed);
        }
      }
      return sanitized;
    }
  }

  @Override
  public void abort() throws IOException {
    mutationBuffer.clear();
    coalescedBuffer.clear();
    inFlightKeyWrites.clear();
    activeKey = null;
    activeEntry = null;
    executor.shutdownNow();
    pendingWrites.forEach(f -> f.cancel(true));
    scheduler.shutdownNow();
    if (this.batchClient != null) {
      try {
        this.batchClient.close();
      } catch (Exception e) {
        log.warn("Failed to close batch client", e);
      }
    }
  }

  @Override
  public void close() throws IOException {
    mutationBuffer.clear();
    coalescedBuffer.clear();
    inFlightKeyWrites.clear();
    activeKey = null;
    activeEntry = null;
    if (!executor.isShutdown()) {
      executor.shutdown();
    }
    if (!scheduler.isShutdown()) {
      scheduler.shutdown();
    }
    if (this.batchClient != null) {
      try {
        this.batchClient.close();
      } catch (Exception e) {
        log.warn("Failed to close batch client", e);
      }
    }
  }

  private long estimateKeySize(InternalRow row, StructType schema, int[] pkIndices) {
    long size = 16; // Base Mutation.delete overhead
    StructField[] fields = schema.fields();
    for (int idx : pkIndices) {
      if (row.isNullAt(idx)) {
        continue;
      }
      size += estimateValueSize(row.get(idx, fields[idx].dataType()), fields[idx].dataType());
    }
    return size;
  }

  private long estimateMutationSize(InternalRow row, StructType schema) {
    long size = 0;
    StructField[] fields = schema.fields();

    for (int i = 0; i < row.numFields(); i++) {
      if (skipFieldMask != null && skipFieldMask[i]) {
        continue;
      }
      if (row.isNullAt(i)) {
        continue;
      }
      size += estimateValueSize(row.get(i, fields[i].dataType()), fields[i].dataType());
    }
    return size;
  }

  /** Helper to estimate size of ANY Spark value */
  private long estimateValueSize(Object val, DataType type) {
    if (val == null) {
      return 0;
    }

    if (type instanceof StringType) {
      // Strings
      if (val instanceof UTF8String) {
        return ((UTF8String) val).numBytes();
      }
      return val.toString().length();
    } else if (type instanceof BinaryType) {
      // Binary
      return ((byte[]) val).length;
    } else {
      // Primitives (Fixed Width) - Safe to use constant
      return type.defaultSize();
    }
  }
}
