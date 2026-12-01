package dev.dbos.transact.database.dao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.Constants;
import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.database.DBTestAccess;
import dev.dbos.transact.database.SystemDatabase;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.workflow.Workflow;
import dev.dbos.transact.workflow.WorkflowState;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import com.zaxxer.hikari.HikariDataSource;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

interface AwaitedService {
  String target(boolean fail);
}

class AwaitedServiceImpl implements AwaitedService {
  final CountDownLatch release = new CountDownLatch(1);

  @Workflow
  @Override
  public String target(boolean fail) {
    try {
      assertTrue(release.await(60, TimeUnit.SECONDS));
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new RuntimeException(e);
    }
    if (fail) {
      throw new IllegalStateException("failed");
    }
    return "done";
  }
}

/**
 * Every statement that completes a workflow wakes the workflows SUSPENDED awaiting its result,
 * whether or not suspend mode is on. The waiters are suspended by hand, as the enterprise suspend
 * or another SDK would suspend them.
 */
public class ResultWaiterWakeTest {

  @AutoClose final PgContainer pgContainer = new PgContainer();
  @AutoClose HikariDataSource dataSource;
  @AutoClose DBOS dbos;
  AwaitedServiceImpl impl;
  AwaitedService service;
  SystemDatabase sysdb;

  @BeforeEach
  void beforeEach() {
    Assumptions.assumeFalse(
        PgContainer.USE_COCKROACH_DB, "completions do not wake result waiters on CockroachDB");
    dbos = new DBOS(pgContainer.dbosConfig());
    impl = new AwaitedServiceImpl();
    service = dbos.registerProxy(AwaitedService.class, impl);
    dbos.launch();
    dataSource = pgContainer.dataSource();
    sysdb = DBOSTestAccess.getSystemDatabase(dbos);
  }

  @AfterEach
  void afterEach() {
    if (impl != null) {
      impl.release.countDown();
    }
  }

  /** A workflow suspended under {@code suspendKey}, with no wake time, on a queue nobody serves. */
  private String park(String suspendKey) throws SQLException {
    var id = "waiter-" + UUID.randomUUID();
    var sql =
        """
          INSERT INTO "dbos".workflow_status
              (workflow_uuid, status, name, class_name, queue_name, suspend_key,
               delay_until_epoch_ms, executor_id, recovery_attempts, priority)
          VALUES (?, 'SUSPENDED', 'waiter', 'com.example.Waiter', 'unserved-queue', ?, NULL,
                  'other-sdk', 0, 0)
        """;
    try (var conn = dataSource.getConnection();
        var stmt = conn.prepareStatement(sql)) {
      stmt.setString(1, id);
      stmt.setString(2, suspendKey);
      stmt.executeUpdate();
    }
    return id;
  }

  private void execute(String sql, Object... params) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.prepareStatement(sql)) {
      for (int i = 0; i < params.length; i++) {
        var param = params[i];
        if (param instanceof String[] array) {
          stmt.setArray(i + 1, conn.createArrayOf("text", array));
        } else {
          stmt.setObject(i + 1, param);
        }
      }
      stmt.executeUpdate();
    }
  }

  private @Nullable Long delayUntil(String id) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT delay_until_epoch_ms FROM \"dbos\".workflow_status WHERE workflow_uuid = ?")) {
      stmt.setString(1, id);
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        var value = rs.getLong(1);
        return rs.wasNull() ? null : value;
      }
    }
  }

  private @Nullable List<String> waiters(String id) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT result_waiter_ids FROM \"dbos\".workflow_status WHERE workflow_uuid = ?")) {
      stmt.setString(1, id);
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        var array = rs.getArray(1);
        return array == null
            ? null
            : Arrays.asList((Object[]) array.getArray()).stream()
                .map(e -> e == null ? null : e.toString())
                .toList();
      }
    }
  }

  private @Nullable String ownerXid(String id) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT owner_xid FROM \"dbos\".workflow_status WHERE workflow_uuid = ?")) {
      stmt.setString(1, id);
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        return rs.getString(1);
      }
    }
  }

  private WorkflowState state(String id) {
    return dbos.retrieveWorkflow(id).getStatus().status();
  }

  /**
   * A running target, three waiters suspended on it (one awaiting the first of several) and one
   * waiter suspended elsewhere, all listed on it.
   */
  private record Awaited(String targetId, List<String> waiters, String other) {}

  private Awaited start(boolean fail) throws Exception {
    var targetId = dbos.startWorkflow(() -> service.target(fail)).workflowId();
    var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (ownerXid(targetId) == null || state(targetId) != WorkflowState.PENDING) {
      assertTrue(System.nanoTime() < deadline, targetId + " never started");
      Thread.sleep(20);
    }
    var key = Constants.resultSuspendKey(targetId);
    var waiters = List.of(park(key), park(key), park(Constants.DBOS_WAIT_FIRST_SUSPEND_KEY));
    var other = park(Constants.resultSuspendKey("elsewhere-" + UUID.randomUUID()));
    var listed = new ArrayList<>(waiters);
    listed.add(other);
    execute(
        "UPDATE \"dbos\".workflow_status SET result_waiter_ids = ? WHERE workflow_uuid = ?",
        listed.toArray(String[]::new),
        targetId);
    return new Awaited(targetId, waiters, other);
  }

  private void assertWoken(Awaited awaited) throws SQLException {
    for (var waiter : awaited.waiters()) {
      assertEquals(0L, delayUntil(waiter), waiter);
    }
    assertNull(delayUntil(awaited.other()), "a waiter suspended elsewhere stays suspended");
    // The completed workflow keeps its list.
    var listed = new ArrayList<>(awaited.waiters());
    listed.add(awaited.other());
    assertEquals(listed, waiters(awaited.targetId()));
  }

  @Test
  void everyCompletionWakesItsResultWaitersWithoutSuspendMode() throws Exception {
    // Each completes while the target still runs, except success and error, released at the end.
    var succeeded = start(false);
    var failed = start(true);

    var cancelled = start(false);
    dbos.cancelWorkflow(cancelled.targetId());
    assertWoken(cancelled);

    var deadLettered = start(false);
    sysdb.deadLetterWorkflows(List.of(deadLettered.targetId()), 0);
    assertEquals(WorkflowState.MAX_RECOVERY_ATTEMPTS_EXCEEDED, state(deadLettered.targetId()));
    assertWoken(deadLettered);

    // A run cancelling its own workflow once its deadline has passed.
    var cancelledByItsRun = start(false);
    var ownerXid = ownerXid(cancelledByItsRun.targetId());
    assertTrue(sysdb.cancelOwnedWorkflow(cancelledByItsRun.targetId(), ownerXid));
    assertWoken(cancelledByItsRun);

    var timedOut = start(false);
    execute(
        "UPDATE \"dbos\".workflow_status SET workflow_deadline_epoch_ms = 1 WHERE workflow_uuid = ?",
        timedOut.targetId());
    // The background sweep may cancel it first; either sweep wakes its waiters.
    var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (state(timedOut.targetId()) != WorkflowState.CANCELLED) {
      assertTrue(System.nanoTime() < deadline, "the timeout sweep never cancelled the target");
      sysdb.cancelTimedOutWorkflows(100);
      Thread.sleep(50);
    }
    assertWoken(timedOut);

    impl.release.countDown();
    assertEquals(
        "done", dbos.<String, RuntimeException>retrieveWorkflow(succeeded.targetId()).getResult());
    assertWoken(succeeded);
    var thrown =
        assertThrows(
            IllegalStateException.class,
            () -> dbos.<String, RuntimeException>retrieveWorkflow(failed.targetId()).getResult());
    assertEquals("failed", thrown.getMessage());
    assertWoken(failed);
  }

  /** The debouncer's take-over cancel of a silent debouncer workflow wakes its waiters too. */
  @Test
  void aDebouncerTakeoverWakesItsResultWaiters() throws Exception {
    var awaited = start(false);
    assertNull(
        WorkflowDAO.takeOverDebouncerWorkflow(
            DBTestAccess.context(sysdb),
            awaited.targetId(),
            null,
            null,
            UUID.randomUUID().toString(),
            null));
    assertEquals(WorkflowState.CANCELLED, state(awaited.targetId()));
    assertWoken(awaited);
  }

  /**
   * A waiter list a client or a peer wrote badly never stops a completion: NULL elements are
   * skipped, and a list that is not one-dimensional wakes nothing.
   */
  @Test
  void aMalformedWaiterListDoesNotStopTheCompletion() throws Exception {
    // A NULL element, on the cancel and on the outcome.
    var cancelled = start(false);
    var succeeded = start(false);
    for (var awaited : List.of(cancelled, succeeded)) {
      execute(
          "UPDATE \"dbos\".workflow_status SET result_waiter_ids = ARRAY[?, NULL, ?]::text[]"
              + " WHERE workflow_uuid = ?",
          awaited.waiters().get(0),
          awaited.waiters().get(2),
          awaited.targetId());
    }
    // A two-dimensional list.
    var twoDimensional = start(false);
    execute(
        "UPDATE \"dbos\".workflow_status"
            + " SET result_waiter_ids = ARRAY[ARRAY[?, ?], ARRAY[?, ?]]::text[]"
            + " WHERE workflow_uuid = ?",
        twoDimensional.waiters().get(0),
        twoDimensional.waiters().get(1),
        twoDimensional.waiters().get(2),
        twoDimensional.other(),
        twoDimensional.targetId());

    dbos.cancelWorkflow(cancelled.targetId());
    assertEquals(WorkflowState.CANCELLED, state(cancelled.targetId()));
    dbos.cancelWorkflow(twoDimensional.targetId());
    assertEquals(WorkflowState.CANCELLED, state(twoDimensional.targetId()));
    impl.release.countDown();
    assertEquals(
        "done", dbos.<String, RuntimeException>retrieveWorkflow(succeeded.targetId()).getResult());

    for (var awaited : List.of(cancelled, succeeded)) {
      assertEquals(0L, delayUntil(awaited.waiters().get(0)));
      assertNull(delayUntil(awaited.waiters().get(1)), "a waiter not listed stays suspended");
      assertEquals(0L, delayUntil(awaited.waiters().get(2)));
    }
    for (var waiter : twoDimensional.waiters()) {
      assertNull(delayUntil(waiter), "a list that is not one-dimensional wakes nothing");
    }
  }

  /**
   * A bulk cancel that deadlocks with a completion waking the cancelled workflow's waiter is
   * replayed. The other transaction stands in for the completion: it holds the waiter's row and
   * then reaches for the awaited one, which the cancel holds while it waits to wake the waiter. Its
   * longer deadlock_timeout makes the cancel the one Postgres aborts.
   */
  @Test
  void aCancelThatDeadlocksWithACompletionIsReplayed() throws Exception {
    var awaited = start(false);
    var waiter = awaited.waiters().get(0);
    var pool = Executors.newFixedThreadPool(2);
    try (var holder = dataSource.getConnection();
        var observer = dataSource.getConnection()) {
      holder.setAutoCommit(false);
      try (var stmt = holder.createStatement()) {
        stmt.execute("SET LOCAL deadlock_timeout = '30s'");
      }
      touch(holder, waiter);

      var cancel =
          pool.submit(
              () -> {
                sysdb.cancelWorkflows(List.of(awaited.targetId()), false);
                return null;
              });
      waitForLockWaiters(observer, 1);

      var holderDone =
          pool.submit(
              () -> {
                touch(holder, awaited.targetId());
                holder.commit();
                return null;
              });
      holderDone.get(60, TimeUnit.SECONDS);
      cancel.get(60, TimeUnit.SECONDS);
    } finally {
      pool.shutdownNow();
    }
    assertEquals(WorkflowState.CANCELLED, state(awaited.targetId()));
    assertWoken(awaited);
  }

  private static void touch(Connection conn, String workflowId) throws SQLException {
    try (var stmt =
        conn.prepareStatement(
            "UPDATE \"dbos\".workflow_status SET updated_at = updated_at WHERE workflow_uuid = ?")) {
      stmt.setString(1, workflowId);
      stmt.executeUpdate();
    }
  }

  private static void waitForLockWaiters(Connection observer, int count) throws Exception {
    var deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
    while (true) {
      try (var stmt = observer.createStatement();
          var rs =
              stmt.executeQuery(
                  "SELECT count(*) FROM pg_stat_activity"
                      + " WHERE wait_event_type = 'Lock' AND datname = current_database()")) {
        rs.next();
        if (rs.getInt(1) >= count) {
          return;
        }
      }
      assertTrue(System.nanoTime() < deadline, "no transaction waited on a lock");
      Thread.sleep(20);
    }
  }

  /**
   * The wake runs on every completion, so it must probe the primary key: planned with custom or
   * generic parameters, with stale statistics and many suspended rows, it never scans the table or
   * idx_workflow_status_suspended.
   */
  @Test
  void theWakeProbesThePrimaryKey() throws Exception {
    var sql = WorkflowDAO.wakeResultWaitersSql("dbos");
    var plans = new ArrayList<JsonNode>();
    try (var conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      try (var stmt = conn.createStatement()) {
        // Analyzed before the rows arrive, the planner takes the table for near-empty.
        stmt.execute("ANALYZE \"dbos\".workflow_status");
        stmt.execute(
            """
            INSERT INTO "dbos".workflow_status
                (workflow_uuid, status, name, created_at, updated_at, suspend_key,
                 result_waiter_ids)
            SELECT 'wake-plan-' || i, 'SUSPENDED', 'wake_plan_probe', 1, 1,
                   CASE WHEN i %% 2 = 1 THEN '%s' ELSE '%s' END, ARRAY['other']
            FROM generate_series(1, 5000) AS i
            """
                .formatted(
                    Constants.resultSuspendKey("other"), Constants.DBOS_WAIT_FIRST_SUSPEND_KEY));
      }

      try (var stmt = conn.prepareStatement("EXPLAIN (FORMAT JSON) " + sql)) {
        stmt.setString(1, Constants.resultSuspendKey("other"));
        stmt.setString(2, Constants.DBOS_WAIT_FIRST_SUSPEND_KEY);
        stmt.setArray(3, conn.createArrayOf("text", new String[] {"wake-plan-1", "wake-plan-2"}));
        try (var rs = stmt.executeQuery()) {
          assertTrue(rs.next());
          plans.add(plan(rs.getString(1)));
        }
      }
      try (var stmt = conn.createStatement()) {
        stmt.execute("SET plan_cache_mode = force_generic_plan");
        var numbered = new StringBuilder();
        var n = 0;
        for (var c : sql.toCharArray()) {
          if (c == '?') {
            numbered.append('$').append(++n);
          } else {
            numbered.append(c);
          }
        }
        assertEquals(3, n);
        stmt.execute("PREPARE wake_plan AS " + numbered);
        try (var rs =
            stmt.executeQuery(
                "EXPLAIN (FORMAT JSON) EXECUTE wake_plan('%s', '%s', ARRAY['wake-plan-1']::text[])"
                    .formatted(
                        Constants.resultSuspendKey("other"),
                        Constants.DBOS_WAIT_FIRST_SUSPEND_KEY))) {
          assertTrue(rs.next());
          plans.add(plan(rs.getString(1)));
        }
        stmt.execute("DEALLOCATE wake_plan");
      }
      conn.rollback();
    }

    for (var plan : plans) {
      var scans = new ArrayList<JsonNode>();
      workflowStatusScans(plan, scans);
      assertFalse(scans.isEmpty(), plan.toString());
      for (var scan : scans) {
        assertNotEquals("Seq Scan", scan.get("Node Type").stringValue(), plan.toString());
        var index = scan.get("Index Name");
        assertTrue(
            index == null || index.stringValue().equals("workflow_status_pkey"), plan.toString());
      }
    }
  }

  private static JsonNode plan(String explained) {
    return JsonMapper.builder().build().readTree(explained).get(0).get("Plan");
  }

  // Any node naming an index, so a Bitmap Index Scan, which names no relation, is checked too.
  private static void workflowStatusScans(JsonNode plan, List<JsonNode> found) {
    var relation = plan.get("Relation Name");
    if (!plan.get("Node Type").stringValue().equals("ModifyTable")
        && ((relation != null && relation.stringValue().equals("workflow_status"))
            || plan.get("Index Name") != null)) {
      found.add(plan);
    }
    var children = plan.get("Plans");
    if (children != null) {
      for (var child : children) {
        workflowStatusScans(child, found);
      }
    }
  }
}
