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

  // Dates the rows prefix-from..prefix-(to-1) an hour ahead, one millisecond apart, as a backlog
  // written by a process whose clock ran ahead.
  private long futureDate(String prefix, int from, int to) throws SQLException {
    long future = databaseNowMs() + 3_600_000;
    for (int i = from; i < to; i++) {
      execute(
          "UPDATE dbos.workflow_status SET created_at = ? WHERE workflow_uuid = ?",
          future + i,
          "%s-%d".formatted(prefix, i));
    }
    return future;
  }

  // A fresh owner of the same database, as after a restart or a rebalance: no cursor in memory.
  private SystemDatabase freshOwner() {
    return SystemDatabase.create(dbosConfig, null, dbosConfig.appName());
  }

  private static void assertStrictlyIncreasing(List<Long> values) {
    for (int i = 1; i < values.size(); i++) {
      assertTrue(values.get(i - 1) < values.get(i), values.toString());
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
  void aLargeBatchStaysMonotonicPerKeyAcrossChunks() throws Exception {
    var prefix = "bigbatch";
    var queue = "unpolled-big";
    int numKeys = 3;
    int perKey = 400; // 1200 rows, past the 500-row statement

    var batch = new ArrayList<WorkflowStatusInternal>();
    for (int i = 0; i < perKey; i++) {
      for (int k = 0; k < numKeys; k++) {
        // Keys interleaved, so each key's rows span the batch.
        batch.add(
            status("%s-%d-%d".formatted(prefix, k, i), queue, "%s-key-%d".formatted(prefix, k)));
      }
    }
    assertEquals(numKeys * perKey, sysdb.enqueueWorkflows(batch).size());

    var rows = rows(prefix);
    assertEquals(numKeys * perKey, rows.size());
    var all = new ArrayList<Long>();
    for (int k = 0; k < numKeys; k++) {
      var created = new ArrayList<Long>();
      for (int i = 0; i < perKey; i++) {
        var row = rows.get("%s-%d-%d".formatted(prefix, k, i));
        assertEquals("%s-key-%d".formatted(prefix, k), row.key());
        assertEquals(row.createdAt(), row.updatedAt());
        assertEquals(row.createdAt(), row.retention());
        created.add(row.createdAt());
      }
      // created_at in batch order, strictly increasing, no ties.
      assertStrictlyIncreasing(created);
      all.addAll(created);
      var key = new CursorKey(queue, "%s-key-%d".formatted(prefix, k));
      assertEquals(created.get(perKey - 1) + 1, sysdb.createdAtCursors().get(key));
    }
    // Per-key cursors keep keys apart: every key starts at the same clock read.
    var sorted = new TreeSet<>(all);
    assertEquals(perKey - 1, sorted.last() - sorted.first());
  }

  @Test
  void aFreshOwnerSeedsItsCursorFromTheDatabase() throws Exception {
    var prefix = "restart";
    var queue = "unpolled-restart";
    var key = prefix + "-key";
    assertEquals(5, sysdb.enqueueWorkflows(statuses(prefix, queue, key, 0, 5)).size());
    futureDate(prefix, 0, 5);

    try (var fresh = freshOwner()) {
      assertEquals(5, fresh.enqueueWorkflows(statuses(prefix, queue, key, 5, 10)).size());
    }

    var ordered = createdAts(prefix, 0, 10);
    // No inversion across the restart: the new rows sort after the whole backlog.
    assertStrictlyIncreasing(ordered);
    assertEquals(ordered.get(4) + 1, ordered.get(5));
  }

  @Test
  void theCursorIsScopedPerQueue() throws Exception {
    var queueA = "unpolled-a";
    var queueB = "unpolled-b";
    var key = "shared-key"; // one key on both queues
    assertEquals(5, sysdb.enqueueWorkflows(statuses("pq-a", queueA, key, 0, 5)).size());
    futureDate("pq-a", 0, 5);

    try (var fresh = freshOwner()) {
      var before = databaseNowMs();
      assertEquals(5, fresh.enqueueWorkflows(statuses("pq-b", queueB, key, 0, 5)).size());
      var after = databaseNowMs();

      var b = createdAts("pq-b", 0, 5);
      var a = createdAts("pq-a", 0, 5);
      // queue B starts at the database clock, not past queue A's backlog.
      assertTrue(before <= b.get(0) && b.get(0) <= after, b.toString());
      assertTrue(b.get(4) < a.get(0));
      // Only the pair enqueued is tracked.
      var cursors = fresh.createdAtCursors();
      assertEquals(b.get(4) + 1, cursors.get(new CursorKey(queueB, key)));
      assertFalse(cursors.containsKey(new CursorKey(queueA, key)));
    }
  }

  @Test
  void seedsFromPendingRows() throws Exception {
    var prefix = "pendseed";
    var queue = "unpolled-pending";
    var key = prefix + "-key";
    assertEquals(5, sysdb.enqueueWorkflows(statuses(prefix, queue, key, 0, 5)).size());
    futureDate(prefix, 0, 5);
    // The whole backlog in flight on another executor.
    execute(
        "UPDATE dbos.workflow_status SET status = 'PENDING', executor_id = 'other'"
            + " WHERE workflow_uuid LIKE ?",
        prefix + "-%");

    try (var fresh = freshOwner()) {
      assertEquals(5, fresh.enqueueWorkflows(statuses(prefix, queue, key, 5, 10)).size());
    }

    var ordered = createdAts(prefix, 0, 10);
    assertStrictlyIncreasing(ordered);
    assertEquals(ordered.get(4) + 1, ordered.get(5));
  }

  @Test
  void aMultiQueueBatchSeedsOnlyThePairsItAsks() throws Exception {
    var queueA = "unpolled-xa";
    var queueB = "unpolled-xb";
    var keyA = "key-a";
    var keyB = "key-b";
    // The pair (queue A, key B) gets a backlog the batch below never asks for, but which the
    // seed's two lists match.
    assertEquals(1, sysdb.enqueueWorkflows(List.of(status("crossp-0", queueA, keyB))).size());
    var future = futureDate("crossp", 0, 1);

    try (var fresh = freshOwner()) {
      var before = databaseNowMs();
      assertEquals(
          Set.of("crossp-diag-a", "crossp-diag-b"),
          fresh.enqueueWorkflows(
              List.of(
                  status("crossp-diag-a", queueA, keyA), status("crossp-diag-b", queueB, keyB))));
      var cursors = fresh.createdAtCursors();
      assertTrue(cursors.containsKey(new CursorKey(queueA, keyA)));
      assertTrue(cursors.containsKey(new CursorKey(queueB, keyB)));
      assertFalse(cursors.containsKey(new CursorKey(queueA, keyB)));
      var rows = rows("crossp-diag");
      assertEquals(2, rows.size());
      for (var row : rows.values()) {
        assertTrue(before <= row.createdAt() && row.createdAt() < future, row.toString());
      }
    }
  }

  // Faults injected into a pool's connections.
  private static final class Faults {
    // Fail every commit, committing nothing.
    final AtomicBoolean failCommit = new AtomicBoolean();
    // Commit, then fail as a connection lost before the acknowledgement.
    final AtomicBoolean loseAck = new AtomicBoolean();
    // Wait 300 ms before every commit.
    final AtomicBoolean slowCommit = new AtomicBoolean();
    // Start a transaction just before the next clock read and read its clock, then pause 50 ms;
    // pause 50 ms on every borrow while armed.
    final AtomicBoolean readClock = new AtomicBoolean();
    final AtomicLong readClockValue = new AtomicLong();
    // Count the statements on workflow_status, or reading the clock, other than inserts.
    final AtomicInteger reads = new AtomicInteger();
  }

  private static Object invoke(Method method, Object target, Object[] args) throws Throwable {
    try {
      return method.invoke(target, args);
    } catch (InvocationTargetException e) {
      throw e.getCause();
    }
  }

  private static Connection faulty(Connection conn, Faults faults) {
    return (Connection)
        Proxy.newProxyInstance(
            BatchEnqueueTest.class.getClassLoader(),
            new Class<?>[] {Connection.class},
            (proxy, method, args) -> {
              if (method.getName().equals("commit")) {
                if (faults.failCommit.get()) {
                  throw new SQLException("injected commit failure", "XX000");
                }
                if (faults.slowCommit.get()) {
                  Thread.sleep(300);
                }
                if (faults.loseAck.get()) {
                  conn.commit();
                  throw new SQLException("injected lost acknowledgement", "08006");
                }
              }
              if (method.getName().equals("prepareStatement")) {
                var sql = (String) args[0];
                boolean read =
                    !sql.contains("INSERT INTO")
                        && (sql.contains("workflow_status")
                            || sql.contains(SystemDatabase.NOW_EPOCH_MS));
                if (read) {
                  faults.reads.incrementAndGet();
                }
                if (read
                    && sql.contains(SystemDatabase.NOW_EPOCH_MS)
                    && faults.readClock.getAndSet(false)) {
                  // The read then runs in this transaction, on the clock read here.
                  conn.setAutoCommit(false);
                  try (var stmt = conn.createStatement();
                      var rs = stmt.executeQuery("SELECT " + SystemDatabase.NOW_EPOCH_MS)) {
                    rs.next();
                    faults.readClockValue.set(rs.getLong(1));
                  }
                  Thread.sleep(50);
                }
              }
              return invoke(method, conn, args);
            });
  }

  private DataSource faulty(Faults faults) {
    return (DataSource)
        Proxy.newProxyInstance(
            getClass().getClassLoader(),
            new Class<?>[] {DataSource.class},
            (proxy, method, args) -> {
              var result = invoke(method, dataSource, args);
              if (method.getName().equals("getConnection")) {
                if (faults.readClock.get()) {
                  Thread.sleep(50);
                }
                return faulty((Connection) result, faults);
              }
              return result;
            });
  }

  private SystemDatabase faultyOwner(Faults faults) {
    return SystemDatabase.create(
        dbosConfig.withDataSource(faulty(faults)), null, dbosConfig.appName());
  }

  @Test
  void aKeyedRowIsStampedFromTheDatabaseClockReadBeforeTheBatch() throws Exception {
    var prefix = "dbclock";
    var faults = new Faults();
    try (var owner = faultyOwner(faults)) {
      faults.readClock.set(true);
      assertEquals(3, owner.enqueueWorkflows(statuses(prefix, "unpolled-clock", "k", 0, 3)).size());
    }
    // The process's clock, read before the borrow or after the read, is 50 ms off it.
    var t = faults.readClockValue.get();
    assertTrue(t > 0);
    assertEquals(List.of(t, t + 1, t + 2), createdAts(prefix, 0, 3));
    for (var row : rows(prefix).values()) {
      assertEquals(row.createdAt(), row.updatedAt());
      assertEquals(row.createdAt(), row.retention());
    }
  }

  @Test
  void aBatchMakesOneReadBeforeItsInsert() throws Exception {
    var queue = "unpolled-reads";
    var faults = new Faults();
    try (var owner = faultyOwner(faults)) {
      // Unseen keys: their seeds come with the clock.
      faults.reads.set(0);
      owner.enqueueWorkflows(List.of(status("reads-0", queue, "a"), status("reads-1", queue, "b")));
      assertEquals(1, faults.reads.get());
      // Seen keys, and unkeyed rows: the clock alone.
      faults.reads.set(0);
      owner.enqueueWorkflows(
          List.of(status("reads-2", queue, "a"), status("reads-3", queue, null)));
      assertEquals(1, faults.reads.get());
      // Unkeyed rows only: no read.
      faults.reads.set(0);
      owner.enqueueWorkflows(List.of(status("reads-4", queue, null)));
      assertEquals(0, faults.reads.get());
    }
  }

  @Test
  void theCursorMovesPastTheReservedRange() throws Exception {
    var prefix = "range";
    var queue = "unpolled-range";
    var key = new CursorKey(queue, "k");
    assertEquals(3, sysdb.enqueueWorkflows(statuses(prefix, queue, "k", 0, 3)).size());
    var first = createdAts(prefix, 0, 3);
    assertEquals(first.get(2) + 1, sysdb.createdAtCursors().get(key));

    // The key's second row is already there, so only the first is inserted; the cursor still moves
    // past the value reserved for the second, leaving a gap.
    var batch = List.of(status(prefix + "-3", queue, "k"), status(prefix + "-2", queue, "k"));
    assertEquals(Set.of(prefix + "-3"), sysdb.enqueueWorkflows(batch));
    var third = createdAts(prefix, 3, 4).get(0);
    assertTrue(third >= first.get(2) + 1);
    assertEquals(third + 2, sysdb.createdAtCursors().get(key));
  }

  @Test
  void aRolledBackBatchLeavesAGap() throws Exception {
    var prefix = "rollback";
    var queue = "unpolled-rollback";
    var keyK = new CursorKey(queue, "k");
    var keyOther = new CursorKey(queue, "other");
    var faults = new Faults();
    try (var owner = faultyOwner(faults)) {
      assertEquals(2, owner.enqueueWorkflows(statuses(prefix, queue, "k", 0, 2)).size());
      long before = owner.createdAtCursors().get(keyK);

      // A batch on that key and on a new one, rolled back: their ranges stay reserved.
      var batch = new ArrayList<>(statuses(prefix, queue, "k", 2, 5));
      batch.add(status(prefix + "-other", queue, "other"));
      faults.failCommit.set(true);
      assertThrows(DBOSSystemDatabaseException.class, () -> owner.enqueueWorkflows(batch));
      assertEquals(2, rows(prefix).size());
      var failed = owner.createdAtCursors();
      assertTrue(failed.get(keyK) >= before + 3, failed.toString());
      assertTrue(failed.containsKey(keyOther), failed.toString());

      // Retried, it reserves a new range past the gap.
      faults.failCommit.set(false);
      assertEquals(4, owner.enqueueWorkflows(batch).size());
      var retried = createdAts(prefix, 2, 5);
      assertTrue(retried.get(0) >= failed.get(keyK), retried + " " + failed);
      var other = rows(prefix).get(prefix + "-other").createdAt();
      assertTrue(other >= failed.get(keyOther), other + " " + failed);
      assertStrictlyIncreasing(createdAts(prefix, 0, 5));
      var after = owner.createdAtCursors();
      assertEquals(retried.get(2) + 1, after.get(keyK));
      assertEquals(other + 1, after.get(keyOther));
    }
  }

  @Test
  void aBatchWhoseAcknowledgementIsLostReusesNoValue() throws Exception {
    var prefix = "lostack";
    var queue = "unpolled-lostack";
    // A backlog ahead of the clock, so the cursor, not the clock, gives the next values.
    assertEquals(1, sysdb.enqueueWorkflows(statuses(prefix, queue, "k", 0, 1)).size());
    futureDate(prefix, 0, 1);
    var faults = new Faults();
    try (var owner = faultyOwner(faults)) {
      assertEquals(1, owner.enqueueWorkflows(statuses(prefix, queue, "k", 1, 2)).size());

      // The batch commits, but its caller sees a failure, and its redelivery inserts nothing.
      var batch = statuses(prefix, queue, "k", 2, 4);
      faults.loseAck.set(true);
      assertThrows(DBOSSystemDatabaseException.class, () -> owner.enqueueWorkflows(batch));
      faults.loseAck.set(false);
      assertEquals(Set.of(), owner.enqueueWorkflows(batch));

      assertEquals(1, owner.enqueueWorkflows(statuses(prefix, queue, "k", 4, 5)).size());
    }
    // No value of the lost batch is given again.
    assertStrictlyIncreasing(createdAts(prefix, 0, 5));
  }

  // Two batches of 50 rows on one key at once, their commits slowed: disjoint ranges, each
  // consecutive.
  private void assertConcurrentBatchesGetDisjointRanges(
      SystemDatabase owner, String prefix, String queue) throws Exception {
    var start = new CountDownLatch(1);
    var pool = Executors.newFixedThreadPool(2);
    try {
      var futures = new ArrayList<Future<Set<String>>>();
      for (var side : List.of("a", "b")) {
        futures.add(
            pool.submit(
                () -> {
                  start.await();
                  return owner.enqueueWorkflows(
                      statuses("%s-%s".formatted(prefix, side), queue, "k", 0, 50));
                }));
      }
      start.countDown();
      for (var future : futures) {
        assertEquals(50, future.get(30, TimeUnit.SECONDS).size());
      }
    } finally {
      pool.shutdownNow();
    }
    var a = createdAts(prefix + "-a", 0, 50);
    var b = createdAts(prefix + "-b", 0, 50);
    for (var side : List.of(a, b)) {
      assertEquals(side.get(0) + 49, side.get(49), side.toString());
      assertStrictlyIncreasing(side);
    }
    assertTrue(a.get(49) < b.get(0) || b.get(49) < a.get(0), a + " " + b);
  }

  @Test
  void concurrentBatchesOnOneKeyGetDisjointRanges() throws Exception {
    var queue = "unpolled-conc";
    var faults = new Faults();
    try (var owner = faultyOwner(faults)) {
      faults.slowCommit.set(true);
      // A fresh key, at the clock.
      assertConcurrentBatchesGetDisjointRanges(owner, "conc1", queue);
    }
    // A key whose cursor is ahead of the clock.
    futureDate("conc1-a", 0, 50);
    futureDate("conc1-b", 0, 50);
    try (var owner = faultyOwner(faults)) {
      assertConcurrentBatchesGetDisjointRanges(owner, "conc2", queue);
      var c = createdAts("conc2-a", 0, 1).get(0);
      assertTrue(c > databaseNowMs() + 60_000, Long.toString(c));
    }
  }

  @Test
  void writesEveryColumnOfAPreparedRow() throws Exception {
    var deadline = Instant.ofEpochMilli(4_102_444_800_000L);
    var status =
        WorkflowStatusInternalBuilder.create("columns-0")
            .workflowName("wf")
            .className("Cls")
            .instanceName("inst")
            .queueName("unpolled-columns")
            .queuePartitionKey("pk")
            .priority(7)
            .authenticatedUser("alice")
            .assumedRole("admin")
            .authenticatedRoles("admin", "user")
            .inputs("\"payload\"")
            .executorId("exec-1")
            .appVersion("v9")
            .appId("app-1")
            .timeout(Duration.ofSeconds(30))
            .deadline(deadline)
            .parentWorkflowId("parent-1")
            .serialization("java_jackson")
            .attributes(Map.of("a", "b"))
            .scheduleName("sched")
            .build();
    assertEquals(Set.of("columns-0"), sysdb.enqueueWorkflows(List.of(status)));

    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT s.*, i.inputs AS input_payload, i.retention_timestamp"
                    + " FROM dbos.workflow_status s"
                    + " JOIN dbos.workflow_input i ON i.workflow_uuid = s.workflow_uuid"
                    + " WHERE s.workflow_uuid = ?")) {
      stmt.setString(1, "columns-0");
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        assertEquals("ENQUEUED", rs.getString("status"));
        assertEquals("wf", rs.getString("name"));
        assertEquals("Cls", rs.getString("class_name"));
        assertEquals("inst", rs.getString("config_name"));
        assertEquals("unpolled-columns", rs.getString("queue_name"));
        assertEquals("pk", rs.getString("queue_partition_key"));
        assertEquals(7, rs.getInt("priority"));
        assertEquals("alice", rs.getString("authenticated_user"));
        assertEquals("admin", rs.getString("assumed_role"));
        assertEquals("[\"admin\",\"user\"]", rs.getString("authenticated_roles"));
        assertEquals("exec-1", rs.getString("executor_id"));
        assertEquals("v9", rs.getString("application_version"));
        assertEquals("app-1", rs.getString("application_id"));
        assertEquals(30_000L, rs.getLong("workflow_timeout_ms"));
        assertEquals(deadline.toEpochMilli(), rs.getLong("workflow_deadline_epoch_ms"));
        assertEquals("parent-1", rs.getString("parent_workflow_id"));
        assertEquals("java_jackson", rs.getString("serialization"));
        assertTrue(rs.getString("attributes").contains("\"a\""));
        assertEquals("sched", rs.getString("schedule_name"));
        assertEquals(dbosConfig.appName(), rs.getString("application_name"));
        assertEquals(0, rs.getInt("recovery_attempts"));
        assertNull(rs.getString("deduplication_id"));
        assertNull(rs.getObject("delay_until_epoch_ms"));
        assertNull(rs.getString("owner_xid"));
        assertNull(rs.getString("creator_xid"));
        assertFalse(rs.getBoolean("is_debounced"));
        assertNull(rs.getString("inputs"));
        assertEquals("\"payload\"", rs.getString("input_payload"));
        long createdAt = rs.getLong("created_at");
        assertEquals(createdAt, rs.getLong("updated_at"));
        assertEquals(createdAt, rs.getLong("retention_timestamp"));
      }
    }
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
