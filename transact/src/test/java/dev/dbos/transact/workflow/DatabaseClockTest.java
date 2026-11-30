package dev.dbos.transact.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTimeoutPreemptively;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeFalse;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.context.DBOSContextHolder;
import dev.dbos.transact.exceptions.DBOSAwaitedWorkflowCancelledException;
import dev.dbos.transact.internal.DBOSEnterpriseEngine;
import dev.dbos.transact.internal.DebugTriggers;
import dev.dbos.transact.json.SerializationUtil;
import dev.dbos.transact.spi.EnterpriseEngine;
import dev.dbos.transact.utils.DBUtils;
import dev.dbos.transact.utils.PgContainer;

import java.sql.SQLException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

interface ClockService {
  String quick();

  String sleeper(long sleepMs);

  String receiver(long timeoutMs);

  String eventReader(String targetId, long timeoutMs);

  long[] suspendInstants(long durationMs);
}

class ClockServiceImpl implements ClockService {
  private final DBOS dbos;
  // The engine suspend mode is handed, set once DBOS has launched.
  volatile EnterpriseEngine engine;

  ClockServiceImpl(DBOS dbos) {
    this.dbos = dbos;
  }

  @Override
  @Workflow
  public String quick() {
    return "done";
  }

  @Override
  @Workflow
  public String sleeper(long sleepMs) {
    dbos.sleep(Duration.ofMillis(sleepMs));
    return "woke";
  }

  @Override
  @Workflow
  public String receiver(long timeoutMs) {
    return dbos.<String>recv("topic", Duration.ofMillis(timeoutMs)).orElse("timed out");
  }

  @Override
  @Workflow
  public String eventReader(String targetId, long timeoutMs) {
    return dbos.<String>getEvent(targetId, "key", Duration.ofMillis(timeoutMs)).orElse("timed out");
  }

  /**
   * The instants suspend mode compares with the database's clock: a sleep's end, then a recv's
   * deadline, each {@code durationMs} out, as epoch milliseconds.
   */
  @Override
  @Workflow
  public long[] suspendInstants(long durationMs) {
    var ctx = DBOSContextHolder.get();
    var duration = Duration.ofMillis(durationMs);
    var sleepEnd =
        engine.sleepEnd(
            ctx.getWorkflowId(), ctx.getAndIncrementFunctionId(), duration, ctx.getOwnerXid());
    var recvDeadline =
        engine.recvDeadline(
            ctx.getWorkflowId(), ctx.getAndIncrementFunctionId(), duration, ctx.getOwnerXid());
    return new long[] {sleepEnd.toEpochMilli(), recvDeadline.toEpochMilli()};
  }
}

/**
 * The SDK sets and checks workflow deadlines, durable sleeps' wake times and recv and getEvent
 * timeouts on the database's clock, so a JVM whose clock disagrees with the database's by far more
 * than any timeout here still times them right.
 *
 * <p>The skew is the database's: a schema ahead of pg_catalog on the connections' search path
 * shadows now() and clock_timestamp() with copies shifted by an hour, which every unqualified call
 * in the SDK's SQL resolves to. Postgres only: CockroachDB does not let a function shadow a
 * builtin.
 */
public class DatabaseClockTest {

  private static final String CLOCK_SCHEMA = "dbos_test_skewed_clock";
  private static final String QUEUE = "clock_queue";

  @AutoClose final PgContainer pgContainer = new PgContainer();
  @AutoClose HikariDataSource dataSource;
  @AutoClose DBOS dbos;
  ClockService proxy;

  @BeforeEach
  void beforeEach() {
    assumeFalse(PgContainer.USE_COCKROACH_DB, "CockroachDB cannot shadow now()");
    dataSource = pgContainer.dataSource();
  }

  @AfterEach
  void afterEach() throws SQLException {
    if (dataSource != null) {
      try (var conn = dataSource.getConnection();
          var stmt = conn.createStatement()) {
        stmt.execute("DROP SCHEMA IF EXISTS %s CASCADE".formatted(CLOCK_SCHEMA));
      }
    }
  }

  /** Shifts the database's clock {@code skewHours} from the JVM's and launches DBOS on it. */
  private void launchSkewed(int skewHours) throws SQLException {
    var interval = "interval '%d hours'".formatted(skewHours);
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA IF NOT EXISTS %s".formatted(CLOCK_SCHEMA));
      stmt.execute(
          """
          CREATE OR REPLACE FUNCTION %s.now() RETURNS timestamptz LANGUAGE sql STABLE
          AS $$ SELECT pg_catalog.now() + %s $$
          """
              .formatted(CLOCK_SCHEMA, interval));
      stmt.execute(
          """
          CREATE OR REPLACE FUNCTION %s.clock_timestamp() RETURNS timestamptz LANGUAGE sql VOLATILE
          AS $$ SELECT pg_catalog.clock_timestamp() + %s $$
          """
              .formatted(CLOCK_SCHEMA, interval));
    }
    var url = pgContainer.jdbcUrl() + "?currentSchema=%s,pg_catalog,public".formatted(CLOCK_SCHEMA);
    dbos = new DBOS(pgContainer.dbosConfig().withDatabaseUrl(url));
    var impl = new ClockServiceImpl(dbos);
    proxy = dbos.registerProxy(ClockService.class, impl);
    dbos.launch();
    impl.engine =
        new DBOSEnterpriseEngine(
            DBOSTestAccess.getDbosExecutor(dbos), DBOSTestAccess.getSystemDatabase(dbos));
    dbos.registerQueue(QUEUE, new QueueOptions());

    // The shadow clock really is shifted. The stored times each test checks show that the SDK's
    // unqualified now() resolves to it.
    long skewMs = databaseNowMs() - System.currentTimeMillis();
    assertTrue(
        Math.abs(skewMs - Duration.ofHours(skewHours).toMillis()) < 60_000,
        "database clock is %d ms off the JVM's".formatted(skewMs));
  }

  /** The skewed clock the SDK reads, in epoch milliseconds. */
  private long databaseNowMs() throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement();
        var rs =
            stmt.executeQuery(
                "SELECT (EXTRACT(epoch FROM %s.now()) * 1000.0)::bigint".formatted(CLOCK_SCHEMA))) {
      rs.next();
      return rs.getLong(1);
    }
  }

  private static void assertBetween(long low, long high, long actual, String what) {
    assertTrue(
        low <= actual && actual <= high,
        "%s %d not in [%d, %d]".formatted(what, actual, low, high));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aDirectStartsDeadlineIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    long before = databaseNowMs();
    var handle =
        dbos.startWorkflow(
            () -> proxy.quick(), new StartWorkflowOptions(id).withTimeout(Duration.ofSeconds(30)));
    long after = databaseNowMs();

    // Not cancelled on arrival, which a deadline an hour behind the database's clock would be.
    assertEquals("done", handle.getResult());
    var deadline = DBUtils.getWorkflowRow(dataSource, id).deadlineEpochMs();
    assertBetween(before + 30_000, after + 30_000, deadline, "deadline");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aTimeoutFiresOnTime(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    long start = System.nanoTime();
    var handle =
        dbos.startWorkflow(
            () -> proxy.sleeper(30_000),
            new StartWorkflowOptions(id).withTimeout(Duration.ofSeconds(1)));
    assertThrows(DBOSAwaitedWorkflowCancelledException.class, handle::getResult);
    long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

    // Neither at once nor an hour late.
    assertBetween(900, 10_000, elapsedMs, "timeout after ms");
    assertEquals(WorkflowState.CANCELLED, handle.getStatus().status());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aQueuedDeadlineIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    long before = databaseNowMs();
    var handle =
        dbos.startWorkflow(
            () -> proxy.quick(),
            new StartWorkflowOptions(id).withQueue(QUEUE).withTimeout(Duration.ofSeconds(30)));
    assertEquals("done", handle.getResult());
    long after = databaseNowMs();

    // The timeout runs from the claim, on the database's clock.
    var row = DBUtils.getWorkflowRow(dataSource, id);
    assertBetween(before + 30_000, after + 30_000, row.deadlineEpochMs(), "deadline");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aQueuedTimeoutFiresOnTime(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    long start = System.nanoTime();
    var handle =
        dbos.startWorkflow(
            () -> proxy.sleeper(30_000),
            new StartWorkflowOptions(id).withQueue(QUEUE).withTimeout(Duration.ofSeconds(1)));
    assertThrows(DBOSAwaitedWorkflowCancelledException.class, handle::getResult);
    long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

    assertBetween(900, 10_000, elapsedMs, "timeout after ms");
    assertEquals(WorkflowState.CANCELLED, handle.getStatus().status());
  }

  // A sleep, recv or getEvent records its wake time or deadline as a DBOS.sleep step: a sleep at
  // the step it takes, a recv or getEvent at the second of the two it takes, after its own.
  private static final int SLEEP_STEP = 0;
  private static final int READ_STEP = 0;
  private static final int READ_DEADLINE_STEP = 1;

  /** How long each wait under test is set to last. */
  private static final long WAIT_MS = 3_000;

  /**
   * Runs {@code wait}, which must take about {@link #WAIT_MS}, and returns what it returns. Bounded
   * on both sides, so a wait measured on the JVM's clock fails in seconds rather than sleeping out
   * the hour or returning at once.
   */
  private static <T> T waitsAbout(Supplier<T> wait) {
    long start = System.nanoTime();
    var result = assertTimeoutPreemptively(Duration.ofSeconds(20), wait::get);
    long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();
    // A replay's instant is re-recorded before the wait starts, so up to a second of setup comes
    // off the wait.
    assertBetween(WAIT_MS - 1_000, WAIT_MS + 7_000, elapsedMs, "waited ms");
    return result;
  }

  /** The instant recorded at {@code step}, a DBOS.sleep step, in epoch milliseconds. */
  private long recordedInstant(String workflowId, int step) throws SQLException {
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT output, serialization FROM dbos.operation_outputs"
                    + " WHERE workflow_uuid = ? AND function_id = ? AND function_name = 'DBOS.sleep'")) {
      stmt.setString(1, workflowId);
      stmt.setInt(2, step);
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next(), "no DBOS.sleep step %d".formatted(step));
        return (Long)
            SerializationUtil.deserializeValue(
                rs.getString("output"), rs.getString("serialization"), null);
      }
    }
  }

  /**
   * Re-records the instant at {@code step} as {@link #WAIT_MS} past the database's now, as an
   * executor on the database's clock would have recorded it.
   */
  private void rerecordInstant(String workflowId, int step) throws SQLException {
    try (var conn = dataSource.getConnection()) {
      String serialization;
      try (var stmt =
          conn.prepareStatement(
              "SELECT serialization FROM dbos.operation_outputs"
                  + " WHERE workflow_uuid = ? AND function_id = ?")) {
        stmt.setString(1, workflowId);
        stmt.setInt(2, step);
        try (var rs = stmt.executeQuery()) {
          assertTrue(rs.next(), "no step %d".formatted(step));
          serialization = rs.getString(1);
        }
      }
      var output = SerializationUtil.serializeValue(databaseNowMs() + WAIT_MS, serialization, null);
      try (var stmt =
          conn.prepareStatement(
              "UPDATE dbos.operation_outputs SET output = ?"
                  + " WHERE workflow_uuid = ? AND function_id = ? AND function_name = 'DBOS.sleep'")) {
        stmt.setString(1, output.serializedValue());
        stmt.setString(2, workflowId);
        stmt.setInt(3, step);
        assertEquals(1, stmt.executeUpdate());
      }
    }
  }

  /**
   * Forks {@code workflowId} from {@code step}, replaying the steps before it, and waits for it.
   */
  private String forkAndWait(String workflowId, int step) {
    return waitsAbout(
        () -> dbos.<String, RuntimeException>forkWorkflow(workflowId, step).getResult());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aSleepsWakeTimeIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    long before = databaseNowMs();
    var result =
        waitsAbout(
            () ->
                dbos.<String, RuntimeException>startWorkflow(
                        () -> proxy.sleeper(WAIT_MS), new StartWorkflowOptions(id))
                    .getResult());
    long after = databaseNowMs();

    assertEquals("woke", result);
    assertBetween(before + WAIT_MS, after, recordedInstant(id, SLEEP_STEP), "wake time");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aReplayedSleepWakesOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();
    dbos.startWorkflow(() -> proxy.sleeper(1), new StartWorkflowOptions(id)).getResult();
    rerecordInstant(id, SLEEP_STEP);

    assertEquals("woke", forkAndWait(id, SLEEP_STEP + 1));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aRecvsDeadlineIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    long before = databaseNowMs();
    var result =
        waitsAbout(
            () ->
                dbos.<String, RuntimeException>startWorkflow(
                        () -> proxy.receiver(WAIT_MS), new StartWorkflowOptions(id))
                    .getResult());
    long after = databaseNowMs();

    assertEquals("timed out", result);
    long deadline = recordedInstant(id, READ_DEADLINE_STEP);
    assertBetween(before + WAIT_MS, after, deadline, "deadline");
    // The recv's own step is stamped on the same clock.
    var recv =
        DBUtils.getStepRows(dataSource, id).stream()
            .filter(row -> row.functionId() == READ_STEP)
            .findFirst()
            .orElseThrow();
    assertBetween(before, deadline, recv.startedAt(), "recv started at");
    assertBetween(deadline, after, recv.completedAt(), "recv completed at");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aReplayedRecvDeadlineIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();
    dbos.startWorkflow(() -> proxy.receiver(1), new StartWorkflowOptions(id)).getResult();
    // The recv runs again against the deadline it recorded, as a recovery between the two would.
    DBUtils.deleteStepOutput(dataSource, id, READ_STEP);
    rerecordInstant(id, READ_DEADLINE_STEP);

    assertEquals("timed out", forkAndWait(id, READ_DEADLINE_STEP + 1));
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aGetEventsDeadlineIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();
    var target = UUID.randomUUID().toString();

    long before = databaseNowMs();
    var result =
        waitsAbout(
            () ->
                dbos.<String, RuntimeException>startWorkflow(
                        () -> proxy.eventReader(target, WAIT_MS), new StartWorkflowOptions(id))
                    .getResult());
    long after = databaseNowMs();

    assertEquals("timed out", result);
    assertBetween(before + WAIT_MS, after, recordedInstant(id, READ_DEADLINE_STEP), "deadline");
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aReplayedGetEventDeadlineIsOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();
    var target = UUID.randomUUID().toString();
    dbos.startWorkflow(() -> proxy.eventReader(target, 1), new StartWorkflowOptions(id))
        .getResult();
    DBUtils.deleteStepOutput(dataSource, id, READ_STEP);
    rerecordInstant(id, READ_DEADLINE_STEP);

    assertEquals("timed out", forkAndWait(id, READ_DEADLINE_STEP + 1));
  }

  /** How long the first attempt to record an instant stalls before it fails. */
  private static final long STALL_MS = 1_000;

  /**
   * Makes the first attempt to record {@code workflowId}'s wake time or deadline stall for {@link
   * #STALL_MS} at the trigger point {@code triggerPrefix} names, and then fail with a transient
   * error, before anything is recorded, so it is retried after a backoff.
   */
  private static void failFirstRecording(String triggerPrefix, String workflowId) {
    var stalled = new AtomicBoolean();
    DebugTriggers.setDebugTrigger(
        triggerPrefix + workflowId,
        new DebugTriggers.DebugAction()
            .setCallback(
                () -> {
                  if (stalled.compareAndSet(false, true)) {
                    try {
                      Thread.sleep(STALL_MS);
                    } catch (InterruptedException e) {
                      Thread.currentThread().interrupt();
                    }
                  }
                })
            .setSqlExceptionToThrow(new SQLTransientException("injected before recording")));
  }

  /**
   * Runs {@code wait} with its first recording failed at {@code triggerPrefix} as {@link
   * #failFirstRecording} fails it, and checks that the instant recorded at {@code step} was set
   * from the first attempt's reading: the stall and the retry's backoff do not push it out, and the
   * wait ends {@link #WAIT_MS} after it began.
   */
  private void retryKeepsTheFirstReading(
      String triggerPrefix, String workflowId, int step, Supplier<String> wait) throws Exception {
    failFirstRecording(triggerPrefix, workflowId);
    try {
      long before = databaseNowMs();
      long start = System.nanoTime();
      wait.get();
      long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

      // Set from a later reading, it would be the stall and at least half the first backoff later.
      // The slack, just under the stall, also absorbs the workflow's start on a loaded machine.
      assertBetween(
          before + WAIT_MS,
          before + WAIT_MS + STALL_MS - 50,
          recordedInstant(workflowId, step),
          "instant");
      assertBetween(WAIT_MS - 1_000, WAIT_MS + 1_000, elapsedMs, "waited ms");
    } finally {
      DebugTriggers.clearDebugTrigger(triggerPrefix + workflowId);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1})
  void aRetriedSleepKeepsTheFirstAttemptsWakeTime(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    retryKeepsTheFirstReading(
        DebugTriggers.DEBUG_TRIGGER_DURABLE_END_TIME_RECORD,
        id,
        SLEEP_STEP,
        () ->
            dbos.<String, RuntimeException>startWorkflow(
                    () -> proxy.sleeper(WAIT_MS), new StartWorkflowOptions(id))
                .getResult());
  }

  @ParameterizedTest
  @ValueSource(ints = {1})
  void aSleepRetriedAfterItsReadingKeepsTheFirstAttemptsWakeTime(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    // Fails between the reading and the lookup of the recorded step, so the reading must be kept
    // as soon as it is taken, not once the lookup returns.
    retryKeepsTheFirstReading(
        DebugTriggers.DEBUG_TRIGGER_DURABLE_END_TIME_LOOKUP,
        id,
        SLEEP_STEP,
        () ->
            dbos.<String, RuntimeException>startWorkflow(
                    () -> proxy.sleeper(WAIT_MS), new StartWorkflowOptions(id))
                .getResult());
  }

  @ParameterizedTest
  @ValueSource(ints = {1})
  void aRetriedRecvKeepsTheFirstAttemptsDeadline(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();

    retryKeepsTheFirstReading(
        DebugTriggers.DEBUG_TRIGGER_DURABLE_END_TIME_RECORD,
        id,
        READ_DEADLINE_STEP,
        () ->
            dbos.<String, RuntimeException>startWorkflow(
                    () -> proxy.receiver(WAIT_MS), new StartWorkflowOptions(id))
                .getResult());
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void suspendModesInstantsAreOnTheDatabaseClock(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();
    long durationMs = 60_000;

    long before = databaseNowMs();
    var instants =
        dbos.startWorkflow(() -> proxy.suspendInstants(durationMs), new StartWorkflowOptions(id))
            .getResult();
    long after = databaseNowMs();

    // Suspend mode compares these with the database's clock, so an hour off would wake a suspended
    // workflow at once or an hour late.
    assertBetween(before + durationMs, after + durationMs, instants[0], "sleep end");
    assertBetween(before + durationMs, after + durationMs, instants[1], "recv deadline");
    assertEquals(instants[0], recordedInstant(id, 0), "sleep end recorded");
    assertEquals(instants[1], recordedInstant(id, 1), "recv deadline recorded");
  }

  /** How long the workflow's row stays locked while its sleep's wake time is recorded. */
  private static final long LOCK_MS = 2_000;

  /**
   * Locks {@code workflowId}'s status row from another connection and releases it after {@link
   * #LOCK_MS}, so the recording that follows, which takes the row to check its owner, waits.
   */
  private void lockStatusRowFor(String workflowId) {
    try {
      var conn = dataSource.getConnection();
      conn.setAutoCommit(false);
      try (var stmt =
          conn.prepareStatement(
              "SELECT 1 FROM dbos.workflow_status WHERE workflow_uuid = ? FOR UPDATE")) {
        stmt.setString(1, workflowId);
        stmt.executeQuery().close();
      }
      var release =
          new Thread(
              () -> {
                try (conn) {
                  Thread.sleep(LOCK_MS);
                  conn.rollback();
                } catch (Exception e) {
                  throw new RuntimeException(e);
                }
              });
      release.setDaemon(true);
      release.start();
    } catch (SQLException e) {
      throw new RuntimeException(e);
    }
  }

  @ParameterizedTest
  @ValueSource(ints = {1, -1})
  void aSleepRecordedBehindALockWakesAtItsWakeTime(int skewHours) throws Exception {
    launchSkewed(skewHours);
    var id = UUID.randomUUID().toString();
    var trigger = DebugTriggers.DEBUG_TRIGGER_DURABLE_END_TIME_RECORD + id;
    var locked = new AtomicBoolean();
    DebugTriggers.setDebugTrigger(
        trigger,
        new DebugTriggers.DebugAction()
            .setCallback(
                () -> {
                  if (locked.compareAndSet(false, true)) {
                    lockStatusRowFor(id);
                  }
                }));
    try {
      long before = databaseNowMs();
      long start = System.nanoTime();
      var result =
          dbos.<String, RuntimeException>startWorkflow(
                  () -> proxy.sleeper(WAIT_MS), new StartWorkflowOptions(id))
              .getResult();
      long elapsedMs = Duration.ofNanos(System.nanoTime() - start).toMillis();

      assertEquals("woke", result);
      assertTrue(locked.get(), "the row was not locked");
      // The wake time is set from the reading taken before the wait on the lock, and the sleep is
      // measured from that reading, so the wait comes off the sleep rather than being added to it.
      // Set from a reading after the lock, it would be the lock's hold later. The slack, well under
      // the hold, also absorbs the workflow's start on a loaded machine.
      assertBetween(
          before + WAIT_MS,
          before + WAIT_MS + LOCK_MS - 500,
          recordedInstant(id, SLEEP_STEP),
          "wake time");
      assertBetween(WAIT_MS - 1_000, WAIT_MS + 1_000, elapsedMs, "waited ms");
    } finally {
      DebugTriggers.clearDebugTrigger(trigger);
    }
  }
}
