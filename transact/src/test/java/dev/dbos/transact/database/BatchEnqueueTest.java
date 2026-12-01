package dev.dbos.transact.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.database.dao.BatchEnqueueDAO.CursorKey;
import dev.dbos.transact.exceptions.DBOSSystemDatabaseException;
import dev.dbos.transact.migrations.MigrationManager;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.utils.WorkflowStatusInternalBuilder;
import dev.dbos.transact.workflow.internal.WorkflowStatusInternal;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class BatchEnqueueTest {

  @AutoClose final PgContainer pgContainer = new PgContainer();

  DBOSConfig dbosConfig;
  @AutoClose SystemDatabase sysdb;
  @AutoClose HikariDataSource dataSource;

  @BeforeEach
  void beforeEach() {
    dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);
    sysdb = SystemDatabase.create(dbosConfig, null, dbosConfig.appName());
    dataSource = pgContainer.dataSource();
  }

  private static WorkflowStatusInternal status(String id, String queue, @Nullable String key) {
    return WorkflowStatusInternalBuilder.create(id)
        .workflowName("wf")
        .className("Cls")
        .queueName(queue)
        .queuePartitionKey(key)
        .appVersion("v1")
        .inputs("\"in-%s\"".formatted(id))
        .serialization("java_jackson")
        .build();
  }

  private static List<WorkflowStatusInternal> statuses(
      String prefix, String queue, @Nullable String key, int from, int to) {
    return IntStream.range(from, to)
        .mapToObj(i -> status("%s-%d".formatted(prefix, i), queue, key))
        .toList();
  }

  private static Set<String> ids(String prefix, int from, int to) {
    return IntStream.range(from, to)
        .mapToObj(i -> "%s-%d".formatted(prefix, i))
        .collect(Collectors.toSet());
  }

  private record Row(
      String id,
      String status,
      String queue,
      @Nullable String key,
      long createdAt,
      long updatedAt,
      @Nullable String inputs,
      @Nullable Long retention) {}

  // Every status row whose ID starts with prefix, by ID.
  private Map<String, Row> rows(String prefix) throws SQLException {
    var rows = new HashMap<String, Row>();
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT s.workflow_uuid, s.status, s.queue_name, s.queue_partition_key,"
                    + " s.created_at, s.updated_at, i.inputs, i.retention_timestamp"
                    + " FROM dbos.workflow_status s"
                    + " LEFT JOIN dbos.workflow_input i ON i.workflow_uuid = s.workflow_uuid"
                    + " WHERE s.workflow_uuid LIKE ?")) {
      stmt.setString(1, prefix + "-%");
      try (var rs = stmt.executeQuery()) {
        while (rs.next()) {
          rows.put(
              rs.getString(1),
              new Row(
                  rs.getString(1),
                  rs.getString(2),
                  rs.getString(3),
                  rs.getString(4),
                  rs.getLong(5),
                  rs.getLong(6),
                  rs.getString(7),
                  rs.getObject(8, Long.class)));
        }
      }
    }
    return rows;
  }

  private List<Long> createdAts(String prefix, int from, int to) throws SQLException {
    var rows = rows(prefix);
    return IntStream.range(from, to)
        .mapToObj(i -> rows.get("%s-%d".formatted(prefix, i)).createdAt())
        .toList();
  }

  private long databaseNowMs() throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs = stmt.executeQuery("SELECT " + SystemDatabase.CLOCK_TIMESTAMP_EPOCH_MS)) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private int execute(String sql, Object... args) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.prepareStatement(sql)) {
      for (int i = 0; i < args.length; i++) {
        stmt.setObject(i + 1, args[i]);
      }
      return stmt.executeUpdate();
    }
  }

  @Test
  void isIdempotentUnderRedelivery() throws Exception {
    var queue = "unpolled-idem";
    var prefix = "batch-idem";

    assertEquals(ids(prefix, 0, 5), sysdb.enqueueWorkflows(statuses(prefix, queue, null, 0, 5)));
    // Redelivering the same batch inserts nothing.
    assertEquals(Set.of(), sysdb.enqueueWorkflows(statuses(prefix, queue, null, 0, 5)));

    // A partially redelivered batch inserts only the new row; a row already there keeps its input.
    var partial = new ArrayList<>(statuses(prefix, queue, null, 1, 5));
    partial.add(status(prefix + "-new", queue, null));
    partial.add(
        WorkflowStatusInternalBuilder.create(prefix + "-0")
            .workflowName("wf")
            .className("Cls")
            .queueName(queue)
            .appVersion("v1")
            .inputs("\"other\"")
            .serialization("java_jackson")
            .build());
    assertEquals(Set.of(prefix + "-new"), sysdb.enqueueWorkflows(partial));
    var rows = rows(prefix);
    assertEquals(6, rows.size());
    assertEquals("\"in-%s-0\"".formatted(prefix), rows.get(prefix + "-0").inputs());
    assertEquals("\"in-%s-new\"".formatted(prefix), rows.get(prefix + "-new").inputs());
  }

  @Test
  void anEmptyBatchInsertsNothing() {
    assertEquals(Set.of(), sysdb.enqueueWorkflows(List.of()));
    assertTrue(sysdb.createdAtCursors().isEmpty());
  }

  @Test
  void refusesRowsItCannotEnqueue() throws Exception {
    var good = status("refuse-good", "q", "k");
    var pending =
        WorkflowStatusInternalBuilder.create("refuse-pending")
            .workflowName("wf")
            .appVersion("v1")
            .build();
    var delayed =
        WorkflowStatusInternalBuilder.create("refuse-delayed")
            .workflowName("wf")
            .queueName("q")
            .appVersion("v1")
            .delay(Duration.ofSeconds(5))
            .build();
    var deduplicated =
        WorkflowStatusInternalBuilder.create("refuse-dedup")
            .workflowName("wf")
            .queueName("q")
            .appVersion("v1")
            .deduplicationId("d")
            .build();

    var e =
        assertThrows(
            IllegalArgumentException.class, () -> sysdb.enqueueWorkflows(List.of(good, pending)));
    assertTrue(e.getMessage().contains("only accepts ENQUEUED"), e.getMessage());
    assertTrue(e.getMessage().contains("PENDING"), e.getMessage());
    e =
        assertThrows(
            IllegalArgumentException.class, () -> sysdb.enqueueWorkflows(List.of(good, delayed)));
    assertTrue(e.getMessage().contains("DELAYED"), e.getMessage());
    e =
        assertThrows(
            IllegalArgumentException.class,
            () -> sysdb.enqueueWorkflows(List.of(good, deduplicated)));
    assertTrue(e.getMessage().contains("does not support deduplication IDs"), e.getMessage());

    // A refused batch writes nothing.
    assertTrue(rows("refuse").isEmpty());
    assertTrue(sysdb.createdAtCursors().isEmpty());
  }

  @Test
  void unkeyedRowsTakeTheStatementClockAndTouchNoCursor() throws Exception {
    var prefix = "none";
    var before = databaseNowMs();
    assertEquals(ids(prefix, 0, 3), sysdb.enqueueWorkflows(statuses(prefix, "unp", null, 0, 3)));
    var after = databaseNowMs();

    var rows = rows(prefix);
    assertEquals(3, rows.size());
    for (var row : rows.values()) {
      assertNull(row.key());
      assertEquals("ENQUEUED", row.status());
      assertTrue(before <= row.createdAt() && row.createdAt() <= after, row.toString());
      assertEquals(row.createdAt(), row.updatedAt());
      assertEquals(row.createdAt(), row.retention());
    }
    assertTrue(sysdb.createdAtCursors().isEmpty());
  }

  @Test
  void aLeftoverInputRowIsReplacedAndStampedAfresh() throws Exception {
    // A deleted workflow's input, not yet swept.
    execute(
        "INSERT INTO dbos.workflow_input (workflow_uuid, inputs, retention_timestamp)"
            + " VALUES (?, ?, 1)",
        "leftover-0",
        "\"old\"");

    assertEquals(
        Set.of("leftover-0"),
        sysdb.enqueueWorkflows(List.of(status("leftover-0", "unpolled-leftover", "k"))));

    var row = rows("leftover").get("leftover-0");
    assertEquals("\"in-leftover-0\"", row.inputs());
    assertEquals(row.createdAt(), row.retention());
  }

  @Test
  void aBatchNamingAnIdTwiceInsertsItOnce() throws Exception {
    var batch =
        List.of(
            status("twice-0", "unpolled-twice", "k"),
            status("twice-1", "unpolled-twice", "k"),
            status("twice-0", "unpolled-twice", "k"));
    assertEquals(Set.of("twice-0", "twice-1"), sysdb.enqueueWorkflows(batch));
    assertEquals(2, rows("twice").size());
  }
}
