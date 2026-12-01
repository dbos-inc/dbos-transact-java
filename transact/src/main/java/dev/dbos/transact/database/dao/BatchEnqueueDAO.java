package dev.dbos.transact.database.dao;

import dev.dbos.transact.database.DbContext;
import dev.dbos.transact.database.SystemDatabase;
import dev.dbos.transact.json.JsonUtility;
import dev.dbos.transact.workflow.WorkflowState;
import dev.dbos.transact.workflow.internal.WorkflowStatusInternal;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Types;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.StringJoiner;

import org.jspecify.annotations.Nullable;

/**
 * The batch insert of prepared ENQUEUED workflows, stamping each (queue, partition key)'s rows from
 * a created_at cursor the caller keeps and this locks.
 */
public class BatchEnqueueDAO {

  private BatchEnqueueDAO() {}

  // Rows per statement, well under the bind-parameter limit at 23 parameters a row.
  static final int CHUNK_SIZE = 500;

  // A row of the batch, with its reserved created_at, or null for the statement's clock.
  private record Row(WorkflowStatusInternal status, @Nullable Long createdAt) {}

  public static Set<String> enqueueWorkflows(
      DbContext ctx, Map<CursorKey, Long> cursors, List<WorkflowStatusInternal> statuses)
      throws SQLException {
    for (var status : statuses) {
      Objects.requireNonNull(status.workflowId(), "workflowId must not be null");
      var state = state(status);
      if (state != WorkflowState.ENQUEUED) {
        throw new IllegalArgumentException(
            "enqueueWorkflows only accepts ENQUEUED workflows, but %s is %s"
                .formatted(status.workflowId(), state));
      }
      if (status.deduplicationId() != null) {
        throw new IllegalArgumentException(
            "enqueueWorkflows does not support deduplication IDs, but %s has one"
                .formatted(status.workflowId()));
      }
    }
    if (statuses.isEmpty()) {
      return Set.of();
    }

    try (var conn = ctx.getConnection()) {
      boolean committed = false;
      try {
        conn.setAutoCommit(false);
        conn.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
        var inserted = insertBatch(ctx, conn, rows);
        conn.commit();
        committed = true;
        return Set.copyOf(inserted.keySet());
      } finally {
        if (!committed) {
          conn.rollback();
        }
      }
    }
  }

  private static WorkflowState state(WorkflowStatusInternal status) {
    if (status.queueName() == null) {
      return WorkflowState.PENDING;
    }
    return status.delay() != null ? WorkflowState.DELAYED : WorkflowState.ENQUEUED;
  }

  private static Map<String, Long> insertBatch(DbContext ctx, Connection conn, List<Row> rows)
      throws SQLException {
    // One global insert order, so batches overlapping across processes wait on each other instead
    // of deadlocking.
    var sorted = new ArrayList<>(rows);
    sorted.sort(Comparator.comparing(r -> r.status().workflowId()));
    var inserted = new HashMap<String, Long>();
    for (int start = 0; start < sorted.size(); start += CHUNK_SIZE) {
      insertStatusChunk(
          ctx, conn, sorted.subList(start, Math.min(start + CHUNK_SIZE, sorted.size())), inserted);
    }
    // Only a row this batch created gets its input, as the single-workflow insert writes it: a row
    // already there keeps the input it was written with.
    var created = new ArrayList<WorkflowStatusInternal>();
    var seen = new HashSet<String>();
    for (var row : sorted) {
      var id = row.status().workflowId();
      if (inserted.containsKey(id) && seen.add(id)) {
        created.add(row.status());
      }
    }
    for (int start = 0; start < created.size(); start += CHUNK_SIZE) {
      insertInputChunk(
          ctx,
          conn,
          created.subList(start, Math.min(start + CHUNK_SIZE, created.size())),
          inserted);
    }
    return inserted;
  }

  private static void insertStatusChunk(
      DbContext ctx, Connection conn, List<Row> chunk, Map<String, Long> inserted)
      throws SQLException {
    // A keyed row: its reserved value. An unkeyed row: the statement's clock, read once for the
    // statement.
    var unkeyed = "(SELECT statement_ms FROM statement_clock)";
    var row =
        "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, %1$s, %1$s, 0, ?, ?, ?, ?, ?::jsonb, ?, ?)";
    var values = new StringJoiner(", ");
    for (var r : chunk) {
      values.add(row.formatted(r.createdAt() != null ? keyed : unkeyed));
    }
    var sql =
        """
          WITH statement_clock AS (SELECT %2$s AS statement_ms)
          INSERT INTO "%1$s".workflow_status (
            workflow_uuid, status,
            name, class_name, config_name,
            queue_name, priority, queue_partition_key,
            authenticated_user, assumed_role, authenticated_roles,
            executor_id, application_version, application_id,
            created_at, updated_at, recovery_attempts,
            workflow_timeout_ms, workflow_deadline_epoch_ms,
            parent_workflow_id, serialization, attributes, schedule_name,
            application_name
          ) VALUES %3$s
          ON CONFLICT (workflow_uuid) DO NOTHING
          RETURNING workflow_uuid, created_at
        """
            .formatted(ctx.schema(), SystemDatabase.CLOCK_TIMESTAMP_EPOCH_MS, values);
    try (var stmt = conn.prepareStatement(sql)) {
      int idx = 1;
      for (var r : chunk) {
        var status = r.status();
        stmt.setString(idx++, status.workflowId());
        stmt.setString(idx++, WorkflowState.ENQUEUED.name());
        stmt.setString(idx++, status.workflowName());
        stmt.setString(idx++, status.className());
        stmt.setString(idx++, status.instanceName());
        stmt.setString(idx++, status.queueName());
        stmt.setString(idx++, status.queuePartitionKey());
        stmt.setString(idx++, status.authenticatedUser());
        stmt.setString(idx++, status.assumedRole());
        stmt.setString(
            idx++,
            status.authenticatedRoles() != null
                ? JsonUtility.toJson(status.authenticatedRoles())
                : null);
        stmt.setString(idx++, status.executorId());
        stmt.setString(idx++, status.appVersion());
        stmt.setString(idx++, status.appId());
        stmt.setObject(idx++, status.timeoutMs(), Types.BIGINT);
        stmt.setObject(idx++, status.deadlineEpochMs(), Types.BIGINT);
        stmt.setString(idx++, status.parentWorkflowId());
        stmt.setString(idx++, status.serialization());
        stmt.setString(idx++, attributesJson(status.attributes()));
        stmt.setString(idx++, status.scheduleName());
        stmt.setString(idx++, owner(ctx, status));
      }
      try (var rs = stmt.executeQuery()) {
        while (rs.next()) {
          inserted.put(rs.getString(1), rs.getLong(2));
        }
      }
    }
  }

  private static void insertInputChunk(
      DbContext ctx,
      Connection conn,
      List<WorkflowStatusInternal> chunk,
      Map<String, Long> createdAt)
      throws SQLException {
    var values = new StringJoiner(", ");
    for (int i = 0; i < chunk.size(); i++) {
      values.add("(?, ?, ?)");
    }
    // An upsert, as for a single workflow: an input already filed under a new row's ID is a deleted
    // workflow's, left for the payload sweep. Stamped with its row's created_at, never earlier.
    var sql =
        """
          INSERT INTO "%s".workflow_input (workflow_uuid, inputs, retention_timestamp)
          VALUES %s
          ON CONFLICT (workflow_uuid)
            DO UPDATE SET inputs = EXCLUDED.inputs, retention_timestamp = EXCLUDED.retention_timestamp
        """
            .formatted(ctx.schema(), values);
    try (var stmt = conn.prepareStatement(sql)) {
      int idx = 1;
      for (var status : chunk) {
        stmt.setString(idx++, status.workflowId());
        stmt.setString(idx++, status.inputs());
      }
      stmt.executeUpdate();
    }
  }

  private static @Nullable String owner(DbContext ctx, WorkflowStatusInternal status) {
    return status.applicationName() != null ? status.applicationName() : ctx.appName();
  }

  private static @Nullable String attributesJson(@Nullable Map<String, Object> attributes) {
    return attributes == null || attributes.isEmpty() ? null : JsonUtility.toJson(attributes);
  }
}
