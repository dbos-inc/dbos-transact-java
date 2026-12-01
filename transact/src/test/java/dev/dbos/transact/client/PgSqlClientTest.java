package dev.dbos.transact.client;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.exceptions.DBOSAwaitedWorkflowCancelledException;
import dev.dbos.transact.utils.DBUtils;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.WorkflowState;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Objects;
import java.util.UUID;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.postgresql.util.PSQLException;
import tools.jackson.databind.json.JsonMapper;

public class PgSqlClientTest {

  private static final JsonMapper MAPPER = new JsonMapper();

  @AutoClose final PgContainer pgContainer = new PgContainer();

  DBOSConfig dbosConfig;
  @AutoClose DBOS dbos;
  @AutoClose HikariDataSource dataSource;
  ClientService service;

  @BeforeEach
  void beforeEach() {
    dbosConfig = pgContainer.dbosConfig();
    dbos = new DBOS(dbosConfig);
    dataSource = pgContainer.dataSource();

    service = dbos.registerProxy(ClientService.class, new ClientServiceImpl(dbos));

    dbos.launch();
    dbos.registerQueue("testQueue", new QueueOptions());
  }

  @Test
  public void clientEnqueue() throws Exception {
    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    String workflowId = enqueueWorkflow("enqueueTest", null, null, null, 42, "spam");
    assertNotNull(workflowId);

    var rows = DBUtils.getWorkflowRows(dataSource);
    assertEquals(1, rows.size());
    var row = rows.get(0);
    assertEquals(workflowId, row.workflowId());
    assertEquals(WorkflowState.ENQUEUED.name(), row.status());

    // Migration 113 splits the payload off the status row: the function writes workflow_input
    // and leaves workflow_status.inputs null, so running the workflow proves the read falls
    // back to the new table.
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT ws.inputs AS legacy, wi.inputs AS split"
                    + " FROM dbos.workflow_status ws"
                    + " LEFT JOIN dbos.workflow_input wi ON wi.workflow_uuid = ws.workflow_uuid"
                    + " WHERE ws.workflow_uuid = ?")) {
      stmt.setString(1, workflowId);
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        assertNull(rs.getString("legacy"), "migration 113 stops writing workflow_status.inputs");
        assertNotNull(rs.getString("split"), "the payload lands in workflow_input");
      }
    }

    var handle = dbos.retrieveWorkflow(workflowId);

    qs.unpause();

    var result = handle.getResult();
    assertTrue(result instanceof String);
    assertEquals("42-spam", result);

    var stat = handle.getStatus();
    assertEquals(WorkflowState.SUCCESS, stat.status());
  }

  @Test
  public void clientEnqueueDeDupe() throws Exception {
    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    String workflowId = enqueueWorkflow("enqueueTest", "dedupe", null, null, 42, "spam");

    assertNotNull(workflowId);
    var ex =
        assertThrows(
            PSQLException.class,
            () -> enqueueWorkflow("enqueueTest", "dedupe", null, null, 17, "eggs"));
    assertTrue(ex.getMessage().startsWith("ERROR: DBOS queue duplicated"));
    assertTrue(
        ex.getMessage()
            .contains(" with queue testQueue and deduplication ID dedupe already exists"));
  }

  @Test
  public void clientEnqueueTimeout() throws Exception {
    var wfid1 = enqueueWorkflow("sleep", null, Duration.ofSeconds(1), null, 10000);
    var handle1 = dbos.retrieveWorkflow(wfid1);
    assertThrows(
        DBOSAwaitedWorkflowCancelledException.class,
        () -> {
          handle1.getResult();
        });
    assertEquals(WorkflowState.CANCELLED, handle1.getStatus().status());
  }

  @Test
  public void clientEnqueueDeadline() throws Exception {
    var wfid1 = enqueueWorkflow("sleep", null, null, Instant.now().plusMillis(5000), 60000);
    var handle1 = dbos.retrieveWorkflow(wfid1);
    assertThrows(
        DBOSAwaitedWorkflowCancelledException.class,
        () -> {
          handle1.getResult();
        });
    assertEquals(WorkflowState.CANCELLED, handle1.getStatus().status());
  }

  @Test
  public void clientSendWithIdempotencyKey() throws Exception {
    var handle = dbos.startWorkflow(() -> service.sendTest(42));
    var idempotencyKey = UUID.randomUUID().toString();

    sendMessage(handle.workflowId(), "test.message", "test-topic", idempotencyKey);
    assertEquals("42-test.message", handle.getResult());

    var notifications = DBUtils.getNotifications(dataSource, handle.workflowId());
    assertEquals(1, notifications.size());
    var notification = notifications.get(0);
    assertEquals(idempotencyKey, notification.messageUuid());
    assertTrue(notification.consumed());
  }

  @Test
  public void clientSendNoIdempotencyKey() throws Exception {
    var handle = dbos.startWorkflow(() -> service.sendTest(42));

    sendMessage(handle.workflowId(), "test.message", "test-topic", null);
    assertEquals("42-test.message", handle.getResult());

    var notifications = DBUtils.getNotifications(dataSource, handle.workflowId());
    assertEquals(1, notifications.size());
    var notification = notifications.get(0);
    assertNotNull(notification.messageUuid());
    assertDoesNotThrow(() -> UUID.fromString(notification.messageUuid()));
    assertTrue(notification.consumed());
  }

  @Test
  public void clientSendWithIdempotencyKeyTwice() throws Exception {
    var handle = dbos.startWorkflow(() -> service.sendTest(42));
    var idempotencyKey = UUID.randomUUID().toString();

    sendMessage(handle.workflowId(), "test.message", "test-topic", idempotencyKey);
    sendMessage(handle.workflowId(), "test.message", "test-topic", idempotencyKey);

    assertEquals("42-test.message", handle.getResult());

    var notifications = DBUtils.getNotifications(dataSource, handle.workflowId());
    assertEquals(1, notifications.size());
    var notification = notifications.get(0);
    assertEquals(idempotencyKey, notification.messageUuid());
    assertTrue(notification.consumed());
  }

  @Test
  public void invalidSend() throws Exception {
    var invalidWorkflowId = UUID.randomUUID().toString();

    var ex =
        assertThrows(
            PSQLException.class, () -> sendMessage(invalidWorkflowId, "test.message", null, null));
    var expected = "Destination workflow %s does not exist".formatted(invalidWorkflowId);
    assertTrue(ex.getMessage().startsWith("ERROR: DBOS non-existent workflow"));
    assertTrue(ex.getMessage().contains(expected));
  }

  /** A transaction that starts first but enqueues after another commits sorts behind it. */
  @Test
  public void enqueueCreatedAtFollowsCommitOrder() throws Exception {
    var earlyId = UUID.randomUUID().toString();
    var lateId = UUID.randomUUID().toString();
    long lateCreatedAt;
    try (var early = dataSource.getConnection()) {
      early.setAutoCommit(false);
      var earlyStart = queryLong(early, "SELECT (EXTRACT(epoch FROM now()) * 1000)::bigint");
      waitPastDatabaseClock(earlyStart);
      try (var other = dataSource.getConnection()) {
        enqueueUnserved(other, lateId);
      }
      lateCreatedAt = workflowTimestamps(lateId)[0];
      waitPastDatabaseClock(lateCreatedAt);
      enqueueUnserved(early, earlyId);
      early.commit();
    }

    var early = workflowTimestamps(earlyId);
    assertTrue(
        early[0] > lateCreatedAt,
        "created_at %d should follow the earlier commit's %d".formatted(early[0], lateCreatedAt));
    // Each column reads clock_timestamp() separately, so they can round to adjacent ms.
    var gap = early[1] - early[0];
    assertTrue(0 <= gap && gap <= 1, "updated_at - created_at = " + gap);
  }

  /**
   * Inputs take statement time like their status row, so retention never sees inputs older than the
   * workflow that owns them.
   */
  @Test
  public void enqueueStampsInputsNoEarlierThanTheirWorkflow() throws Exception {
    var workflowId = UUID.randomUUID().toString();
    long start;
    try (var conn = dataSource.getConnection()) {
      conn.setAutoCommit(false);
      start = queryLong(conn, "SELECT (EXTRACT(epoch FROM now()) * 1000)::bigint");
      var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
      while (queryLong(conn, CLOCK_SQL) <= start) {
        assertTrue(System.nanoTime() < deadline, "the database clock did not advance");
        Thread.sleep(10);
      }
      enqueueUnserved(conn, workflowId);
      conn.commit();
    }

    var createdAt = workflowTimestamps(workflowId)[0];
    assertTrue(createdAt > start, "created_at %d should follow %d".formatted(createdAt, start));
    long inputsAt;
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT retention_timestamp FROM dbos.workflow_input WHERE workflow_uuid = ?")) {
      ps.setString(1, workflowId);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next());
        inputsAt = rs.getLong(1);
      }
    }
    assertTrue(
        inputsAt >= createdAt,
        "retention_timestamp %d should not precede created_at %d".formatted(inputsAt, createdAt));
  }

  private static final String CLOCK_SQL =
      "SELECT (EXTRACT(epoch FROM clock_timestamp()) * 1000)::bigint";

  private static long queryLong(Connection conn, String sql) throws SQLException {
    try (var stmt = conn.createStatement();
        var rs = stmt.executeQuery(sql)) {
      assertTrue(rs.next());
      return rs.getLong(1);
    }
  }

  private void waitPastDatabaseClock(long ms) throws Exception {
    var deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
    try (var conn = dataSource.getConnection()) {
      while (queryLong(conn, CLOCK_SQL) <= ms) {
        assertTrue(System.nanoTime() < deadline, "the database clock did not pass " + ms);
        Thread.sleep(10);
      }
    }
  }

  // Enqueued on a queue no executor serves, so the row stays as the function wrote it.
  private static void enqueueUnserved(Connection conn, String workflowId) throws SQLException {
    // Positional, as CockroachDB takes no named arguments: workflow_name, queue_name,
    // positional_args, named_args, class_name, config_name, workflow_id.
    var sql = "SELECT dbos.enqueue_workflow(?, ?, ARRAY[]::JSON[], '{}'::JSON, NULL, NULL, ?)";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, "enqueueTest");
      ps.setString(2, "unserved_queue");
      ps.setString(3, workflowId);
      ps.execute();
    }
  }

  // {created_at, updated_at}
  private long[] workflowTimestamps(String workflowId) throws SQLException {
    try (var conn = dataSource.getConnection();
        var ps =
            conn.prepareStatement(
                "SELECT created_at, updated_at FROM dbos.workflow_status WHERE workflow_uuid = ?")) {
      ps.setString(1, workflowId);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "workflow %s should exist".formatted(workflowId));
        return new long[] {rs.getLong(1), rs.getLong(2)};
      }
    }
  }

  String enqueueWorkflow(
      String workflowName, String dedupId, Duration timeout, Instant deadline, Object... args)
      throws SQLException {
    var jsonArgs = Arrays.stream(args).map(MAPPER::writeValueAsString).toArray(String[]::new);
    var sql =
        """
        SELECT dbos.enqueue_workflow(
          ?, -- workflow_name
          ?, -- queue_name
          ?, -- positional_args
          ?, -- named_args
          ?, -- class_name
          ?, -- config_name
          ?, -- workflow_id
          ?, -- app_version
          ?, -- timeout_ms
          ?, -- deadline_epoch_ms
          ?, -- deduplication_id
          ?, -- priority
          ? -- queue_partition_key
        )
        """;
    try (var conn = dataSource.getConnection();
        var stmt = conn.prepareCall(sql)) {
      Long timeoutMS = timeout == null ? null : timeout.toMillis();
      Long deadlineMS = deadline == null ? null : deadline.toEpochMilli();
      var argsArray = conn.createArrayOf("json", jsonArgs);
      stmt.setString(1, Objects.requireNonNull(workflowName)); // workflow_name
      stmt.setString(2, "testQueue"); // queue_name
      stmt.setObject(3, argsArray); // positional_args
      stmt.setObject(4, null); // named_args
      stmt.setString(5, "ClientServiceImpl"); // class_name
      stmt.setObject(6, null); // config_name
      stmt.setObject(7, null); // workflow_id
      stmt.setObject(8, null); // app_version
      stmt.setObject(9, timeoutMS, Types.BIGINT); // timeout_ms
      stmt.setObject(10, deadlineMS, Types.BIGINT); // deadline_epoch_ms
      stmt.setString(11, dedupId); // deduplication_id
      stmt.setObject(12, null); // priority
      stmt.setObject(13, null); // queue_partition_key
      try (ResultSet rs = stmt.executeQuery()) {
        return rs.next() ? rs.getString(1) : null;
      } finally {
        argsArray.free();
      }
    }
  }

  void sendMessage(String destinationId, Object message, String topic, String idempotencyKey)
      throws SQLException {
    String jsonMessage = MAPPER.writeValueAsString(Objects.requireNonNull(message));

    var sql = "SELECT dbos.send_message(?, ?::json, ?, ?)";
    try (var conn = dataSource.getConnection();
        var stmt = conn.prepareCall(sql)) {
      stmt.setString(1, Objects.requireNonNull(destinationId));
      stmt.setString(2, jsonMessage);
      stmt.setString(3, topic);
      stmt.setString(4, idempotencyKey);
      stmt.execute();
    }
  }
}
