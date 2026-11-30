package dev.dbos.transact.workflow;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.Constants;
import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.context.WorkflowOptions;
import dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException;
import dev.dbos.transact.utils.DBUtils;
import dev.dbos.transact.utils.DBUtils.StreamRow;
import dev.dbos.transact.utils.PgContainer;

import java.time.Duration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class ForkTest {

  private static final Logger logger = LoggerFactory.getLogger(ForkTest.class);

  @AutoClose final PgContainer pgContainer = new PgContainer();

  DBOSConfig dbosConfig;
  @AutoClose DBOS dbos;
  @AutoClose HikariDataSource dataSource;

  private ForkTestServiceImpl impl;
  private ForkTestService proxy;
  private String testQueue = "test-queue";
  private String testPartitionQueue = "test-partition-queue";

  @BeforeEach
  // Registers one partitioned queue through the deprecated flag; #507's later slices
  // replace it with a per-partition limit.
  @SuppressWarnings("removal")
  void beforeEach() {
    dbosConfig = pgContainer.dbosConfig();
    dbos = new DBOS(dbosConfig);
    dataSource = pgContainer.dataSource();

    impl = new ForkTestServiceImpl(dbos);
    proxy = dbos.registerProxy(ForkTestService.class, impl);
    impl.setProxy(proxy);

    dbos.launch();
    dbos.registerQueue(testPartitionQueue, new QueueOptions().andPartitionQueue(true));
    dbos.registerQueue(testQueue, new QueueOptions());
  }

  @Test
  public void forkNonExistent() {
    var wfid = UUID.randomUUID().toString();
    assertThrows(DBOSNonExistentWorkflowException.class, () -> dbos.forkWorkflow(wfid, 2));
  }

  @Test
  public void testFork() throws Exception {

    String workflowId = "testFork-%d".formatted(System.currentTimeMillis());
    String result;
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      result = proxy.simpleWorkflow("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());

    assertEquals(1, impl.step1Count);
    assertEquals(1, impl.step2Count);
    assertEquals(1, impl.step3Count);
    assertEquals(1, impl.step4Count);
    assertEquals(1, impl.step5Count);

    logger.info("First execution done starting fork");

    var handle1 = dbos.forkWorkflow(workflowId, 0);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertEquals("hellohello", handle1.getResult());
    assertEquals(WorkflowState.SUCCESS, handle1.getStatus().status());
    assertNotEquals(handle1.workflowId(), workflowId);
    assertEquals(workflowId, handle1.getStatus().forkedFrom());

    assertEquals(2, impl.step1Count);
    assertEquals(2, impl.step2Count);
    assertEquals(2, impl.step3Count);
    assertEquals(2, impl.step4Count);
    assertEquals(2, impl.step5Count);

    List<StepInfo> steps = dbos.listWorkflowSteps(handle1.workflowId());
    assertEquals(5, steps.size());

    logger.info("first fork done . starting 2nd fork ");

    var handle2 = dbos.forkWorkflow(workflowId, 2);
    assertEquals("hellohello", handle2.getResult());
    assertEquals(WorkflowState.SUCCESS, handle2.getStatus().status());
    assertNotEquals(handle2.workflowId(), workflowId);
    assertEquals(workflowId, handle2.getStatus().forkedFrom());

    assertEquals(2, impl.step1Count);
    assertEquals(2, impl.step2Count);
    assertEquals(3, impl.step3Count);
    assertEquals(3, impl.step4Count);
    assertEquals(3, impl.step5Count);

    logger.info("Second fork done . starting 3rd fork ");

    var handle3 = dbos.forkWorkflow(workflowId, 4);
    assertEquals("hellohello", handle3.getResult());
    assertEquals(WorkflowState.SUCCESS, handle3.getStatus().status());
    assertNotEquals(handle3.workflowId(), workflowId);
    assertEquals(workflowId, handle3.getStatus().forkedFrom());

    assertEquals(2, impl.step1Count);
    assertEquals(2, impl.step2Count);
    assertEquals(3, impl.step3Count);
    assertEquals(3, impl.step4Count);
    assertEquals(4, impl.step5Count);
  }

  @Test
  public void testForkWorkflowId() throws Exception {

    var workflowId = "testForkWorkflowId-%d".formatted(System.currentTimeMillis());
    String result;
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      result = proxy.simpleWorkflow("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());

    assertEquals(1, impl.step1Count);
    assertEquals(1, impl.step2Count);
    assertEquals(1, impl.step3Count);
    assertEquals(1, impl.step4Count);
    assertEquals(1, impl.step5Count);

    logger.info("First execution done starting fork");

    var forkedWorkflowId = "forked-testForkWorkflowId-%d".formatted(System.currentTimeMillis());
    var options = new ForkOptions().withForkedWorkflowId(forkedWorkflowId);

    var handle1 = dbos.forkWorkflow(workflowId, 0, options);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertEquals("hellohello", handle1.getResult());
    assertEquals(WorkflowState.SUCCESS, handle1.getStatus().status());
    assertEquals(forkedWorkflowId, handle1.workflowId());
    assertEquals(workflowId, handle1.getStatus().forkedFrom());

    assertEquals(2, impl.step1Count);
    assertEquals(2, impl.step2Count);
    assertEquals(2, impl.step3Count);
    assertEquals(2, impl.step4Count);
    assertEquals(2, impl.step5Count);

    List<StepInfo> steps = dbos.listWorkflowSteps(handle1.workflowId());
    assertEquals(5, steps.size());
  }

  @Test
  public void testForkAppVersion() throws Exception {

    var workflowId = "testForkWorkflowId-%d".formatted(System.currentTimeMillis());
    String result;
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      result = proxy.simpleWorkflow("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());
    assertNotNull(handle.getStatus().appVersion());

    DBOSTestAccess.getQueueService(dbos).pause();

    var handle1 = dbos.forkWorkflow(workflowId, 0);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertNotEquals(workflowId, handle1.workflowId());
    // No applicationVersion specified: falls back to the original workflow's version (matches TS).
    assertEquals(handle.getStatus().appVersion(), handle1.getStatus().appVersion());
    assertEquals(workflowId, handle1.getStatus().forkedFrom());

    var appVersion = UUID.randomUUID().toString();
    var options = new ForkOptions().withApplicationVersion(appVersion);
    var handle2 = dbos.forkWorkflow(workflowId, 0, options);
    assertNotEquals(workflowId, handle2.workflowId());
    assertEquals(appVersion, handle2.getStatus().appVersion());
    assertEquals(workflowId, handle2.getStatus().forkedFrom());
  }

  @Test
  public void testForkTimeout() throws Exception {

    var workflowId = "testForkTimeout-%d".formatted(System.currentTimeMillis());
    String result;
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      result = proxy.simpleWorkflow("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());
    assertNotNull(handle.getStatus().appVersion());

    DBOSTestAccess.getQueueService(dbos).pause();

    var handle1 = dbos.forkWorkflow(workflowId, 0);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertNotEquals(workflowId, handle1.workflowId());
    assertNull(handle1.getStatus().timeout());
    assertNull(handle1.getStatus().deadline());

    var options = new ForkOptions().withTimeout(Duration.ofSeconds(1));
    var handle2 = dbos.forkWorkflow(workflowId, 0, options);
    assertNotEquals(workflowId, handle2.workflowId());
    assertEquals(workflowId, handle2.getStatus().forkedFrom());
    assertEquals(Duration.ofMillis(1000), handle2.getStatus().timeout());
    assertNull(handle2.getStatus().deadline());
  }

  @Test
  public void testForkTimeoutOriginal() throws Exception {

    var workflowId = "testForkTimeoutOriginal-%d".formatted(System.currentTimeMillis());
    String result;
    var options = new WorkflowOptions(workflowId).withTimeout(1, TimeUnit.SECONDS);
    try (var o = options.setContext()) {
      result = proxy.simpleWorkflow("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());
    assertEquals(Duration.ofMillis(1000), handle.getStatus().timeout());

    DBOSTestAccess.getQueueService(dbos).pause();

    var handle1 = dbos.forkWorkflow(workflowId, 0);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertNotEquals(workflowId, handle1.workflowId());
    assertNull(
        handle1.getStatus().timeout()); // no explicit timeout: fork does not inherit original's
    assertNull(handle1.getStatus().deadline());

    var forkOptions = new ForkOptions().withTimeout(Duration.ofSeconds(2));
    var handle2 = dbos.forkWorkflow(workflowId, 0, forkOptions);
    assertNotEquals(workflowId, handle2.workflowId());
    assertEquals(workflowId, handle2.getStatus().forkedFrom());
    assertEquals(Duration.ofMillis(2000), handle2.getStatus().timeout());
    assertNull(handle2.getStatus().deadline());

    forkOptions = new ForkOptions();
    var handle3 = dbos.forkWorkflow(workflowId, 0, forkOptions);
    assertNotEquals(workflowId, handle3.workflowId());
    assertEquals(workflowId, handle3.getStatus().forkedFrom());
    assertNull(handle3.getStatus().timeout());
    assertNull(handle2.getStatus().deadline());
  }

  @Test
  public void testForkQueueName() throws Exception {

    var workflowId = "testForkQueueName-%d".formatted(System.currentTimeMillis());
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      var result = proxy.simpleWorkflow("hello");
      assertEquals("hellohello", result);
    }

    DBOSTestAccess.getQueueService(dbos).pause();

    // No queue options: should default to the internal queue with no partition key
    var handle1 = dbos.forkWorkflow(workflowId, 0);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertNotEquals(workflowId, handle1.workflowId());
    assertEquals(Constants.DBOS_INTERNAL_QUEUE, handle1.getStatus().queueName());
    assertNull(handle1.getStatus().queuePartitionKey());

    // Explicit queue name: should use the specified queue with no partition key
    var handle2 = dbos.forkWorkflow(workflowId, 0, new ForkOptions().withQueue(testQueue));
    assertNotEquals(workflowId, handle2.workflowId());
    assertEquals(testQueue, handle2.getStatus().queueName());
    assertNull(handle2.getStatus().queuePartitionKey());

    // Explicit QueueName: should use the specified queue with no partition key
    var handle3 =
        dbos.forkWorkflow(workflowId, 0, new ForkOptions().withQueue(QueueName.of(testQueue)));
    assertNotEquals(workflowId, handle3.workflowId());
    assertEquals(testQueue, handle3.getStatus().queueName());
    assertNull(handle3.getStatus().queuePartitionKey());

    DBOSTestAccess.getQueueService(dbos).unpause();

    assertEquals("hellohello", handle1.getResult());
    assertEquals("hellohello", handle2.getResult());
    assertEquals("hellohello", handle3.getResult());
  }

  @Test
  public void testForkInvalidQueue() throws Exception {

    var workflowId = "testForkInvalidQueue-%d".formatted(System.currentTimeMillis());
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      var result = proxy.simpleWorkflow("hello");
      assertEquals("hellohello", result);
    }

    // specify partition key for default or custom non partitioned queue should throw
    assertThrows(
        IllegalArgumentException.class,
        () -> dbos.forkWorkflow(workflowId, 0, new ForkOptions().withQueue("invalid-queue")));
  }

  @Test
  public void testForkQueuePartitionKey() throws Exception {

    var workflowId = "testForkQueuePartitionKey-%d".formatted(System.currentTimeMillis());
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      proxy.simpleWorkflow("hello");
    }

    DBOSTestAccess.getQueueService(dbos).pause();

    // queueName with queuePartitionKey: both should be set
    var options1 =
        new ForkOptions().withQueue(testPartitionQueue).withQueuePartitionKey("partition-key");
    var handle1 = dbos.forkWorkflow(workflowId, 0, options1);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertNotEquals(workflowId, handle1.workflowId());
    assertEquals(testPartitionQueue, handle1.getStatus().queueName());
    assertEquals("partition-key", handle1.getStatus().queuePartitionKey());

    DBOSTestAccess.getQueueService(dbos).unpause();
    assertEquals("hellohello", handle1.getResult());
  }

  @Test
  public void testForkInvalidPartitionKey() throws Exception {

    var workflowId = "testForkInvalidPartitionKey-%d".formatted(System.currentTimeMillis());
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      var result = proxy.simpleWorkflow("hello");
      assertEquals("hellohello", result);
    }

    // A partition key cannot go with a named queue that is not partitioned.
    assertThrows(
        IllegalArgumentException.class,
        () ->
            dbos.forkWorkflow(
                workflowId,
                0,
                new ForkOptions()
                    .withQueue(Constants.DBOS_INTERNAL_QUEUE)
                    .withQueuePartitionKey("test-part-key")));
    assertThrows(
        IllegalArgumentException.class,
        () ->
            dbos.forkWorkflow(
                workflowId,
                0,
                new ForkOptions().withQueue(testQueue).withQueuePartitionKey("test-part-key")));
  }

  @Test
  public void aForkThatNamesOnlyAQueueOrAKeyKeepsTheOther() throws Exception {
    var original =
        dbos.<String, RuntimeException>startWorkflow(
            () -> proxy.simpleWorkflow("hello"),
            new StartWorkflowOptions().withQueue(testPartitionQueue).withQueuePartitionKey("k"));
    assertEquals("hellohello", original.getResult());

    // A partitioned queue named without a key takes the original's key.
    var sameKey =
        dbos.forkWorkflow(
            original.workflowId(), 0, new ForkOptions().withQueue(testPartitionQueue));
    assertEquals(testPartitionQueue, sameKey.getStatus().queueName());
    assertEquals("k", sameKey.getStatus().queuePartitionKey());
    assertEquals("hellohello", sameKey.getResult());

    // A key alone moves the fork to that partition of the original's queue.
    var otherKey =
        dbos.forkWorkflow(original.workflowId(), 0, new ForkOptions().withQueuePartitionKey("k2"));
    assertEquals(testPartitionQueue, otherKey.getStatus().queueName());
    assertEquals("k2", otherKey.getStatus().queuePartitionKey());
    assertEquals("hellohello", otherKey.getResult());
  }

  @Test
  public void testParentChildFork() throws Exception {

    String workflowId = "testParentChildFork-%d".formatted(System.currentTimeMillis());
    WorkflowOptions options = new WorkflowOptions(workflowId);
    String result;
    try (var o = options.setContext()) {
      result = proxy.parentChild("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());

    assertEquals(1, impl.step1Count);
    assertEquals(1, impl.step2Count);
    assertEquals(1, impl.child1Count);
    assertEquals(1, impl.child2Count);
    assertEquals(1, impl.step5Count);

    logger.info("First execution done starting fork");

    var handle1 = dbos.forkWorkflow(workflowId, 3);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertEquals("hellohello", handle1.getResult());
    assertEquals(WorkflowState.SUCCESS, handle1.getStatus().status());
    assertNotEquals(handle1.workflowId(), workflowId);
    assertEquals(workflowId, handle1.getStatus().forkedFrom());

    assertEquals(1, impl.step1Count);
    assertEquals(1, impl.step2Count);
    assertEquals(1, impl.child1Count);
    // child2count is 1 because the wf already executed even if fork doesn't copy the step
    assertEquals(1, impl.child2Count);
    assertEquals(2, impl.step5Count);

    List<StepInfo> steps = dbos.listWorkflowSteps(handle1.workflowId());
    assertEquals(5, steps.size());
  }

  @Test
  public void testParentChildAsyncFork() throws Exception {

    String workflowId = "testParentChildAsyncFork-%d".formatted(System.currentTimeMillis());
    WorkflowOptions options = new WorkflowOptions(workflowId);
    String result;
    try (var o = options.setContext()) {
      result = proxy.parentChildAsync("hello");
    }

    assertEquals("hellohello", result);
    var handle = dbos.retrieveWorkflow(workflowId);
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    assertNull(handle.getStatus().forkedFrom());
    assertFalse(handle.getStatus().wasForkedFrom());

    // child1 and child2 are fire-and-forget; wait for them before asserting counts
    dbos.retrieveWorkflow("child1").getResult();
    dbos.retrieveWorkflow("child2").getResult();

    assertEquals(1, impl.step1Count);
    assertEquals(1, impl.step2Count);
    assertEquals(1, impl.child1Count);
    assertEquals(1, impl.child2Count);
    assertEquals(1, impl.step5Count);

    logger.info("First execution done starting fork");

    var handle1 = dbos.forkWorkflow(workflowId, 3);
    assertTrue(dbos.retrieveWorkflow(workflowId).getStatus().wasForkedFrom());
    assertEquals("hellohello", handle1.getResult());
    assertEquals(WorkflowState.SUCCESS, handle1.getStatus().status());
    assertNotEquals(handle1.workflowId(), workflowId);
    assertEquals(workflowId, handle1.getStatus().forkedFrom());

    assertEquals(1, impl.step1Count);
    assertEquals(1, impl.step2Count);
    assertEquals(1, impl.child1Count);
    // child2count is 1 because the wf already executed even if fork doesn't copy the step
    assertEquals(1, impl.child2Count);
    assertEquals(2, impl.step5Count);

    List<StepInfo> steps = dbos.listWorkflowSteps(handle1.workflowId());
    assertEquals(5, steps.size());
  }

  @Test
  public void forkEventHistory() throws Exception {
    DBOSTestAccess.getQueueService(dbos).pause();

    // Verify the workflow runs and the event's final value is correct
    var wfid = "forkEventHistory-%d".formatted(System.currentTimeMillis());
    var key = "event-key";
    var timeout = Duration.ofSeconds(1);
    var options = new StartWorkflowOptions(wfid);
    var handle = dbos.startWorkflow(() -> proxy.setEventWorkflow(key), options);
    assertDoesNotThrow(() -> handle.getResult());
    assertEquals("event-5", dbos.<String>getEvent(handle.workflowId(), key, timeout).orElseThrow());

    var events = DBUtils.getWorkflowEvents(dataSource, handle.workflowId());
    var eventHistory = DBUtils.getWorkflowEventHistory(dataSource, handle.workflowId());
    assertEquals(1, events.size());
    assertEquals(5, eventHistory.size());

    // Block the workflow so forked workflows cannot advance
    DBOSTestAccess.getQueueService(dbos).pause();

    // Fork the workflow from each step, verify the event is set to the appropriate value
    var forkZero = dbos.forkWorkflow(wfid, 0);
    assertTrue(dbos.retrieveWorkflow(wfid).getStatus().wasForkedFrom());
    assertNull(dbos.getEvent(forkZero.workflowId(), key, timeout).orElse(null));

    var forkOne = dbos.forkWorkflow(wfid, 1);
    assertEquals(
        "event-1", dbos.<String>getEvent(forkOne.workflowId(), key, timeout).orElseThrow());

    var forkTwo = dbos.forkWorkflow(wfid, 2);
    assertEquals(
        "event-2", dbos.<String>getEvent(forkTwo.workflowId(), key, timeout).orElseThrow());

    var forkThree = dbos.forkWorkflow(wfid, 3);
    assertEquals(
        "event-3", dbos.<String>getEvent(forkThree.workflowId(), key, timeout).orElseThrow());

    var forkFour = dbos.forkWorkflow(wfid, 4);
    assertEquals(
        "event-4", dbos.<String>getEvent(forkFour.workflowId(), key, timeout).orElseThrow());

    // Fork from a fork
    var forkFive = dbos.forkWorkflow(forkFour.workflowId(), 4);
    assertEquals(
        "event-4", dbos.<String>getEvent(forkFive.workflowId(), key, timeout).orElseThrow());

    events = DBUtils.getWorkflowEvents(dataSource, forkThree.workflowId());
    eventHistory = DBUtils.getWorkflowEventHistory(dataSource, forkThree.workflowId());
    assertEquals(1, events.size());
    assertEquals(3, eventHistory.size());

    assertEquals(events.get(0).value(), eventHistory.get(2).value());

    // Unblock the forked workflows, verify they successfully complete
    DBOSTestAccess.getQueueService(dbos).unpause();
    for (var h : List.of(forkOne, forkTwo, forkThree, forkFour, forkFive)) {
      assertDoesNotThrow(() -> h.getResult());
      assertEquals("event-5", dbos.<String>getEvent(h.workflowId(), key, timeout).orElseThrow());
    }
  }

  @Test
  public void forkStreamCopied() throws Exception {
    // streamWorkflow interleaves steps and stream writes:
    //   fid=0 step1, fid=1 writeStream(v1), fid=2 step2,
    //   fid=3 writeStream(v2), fid=4 closeStream, fid=5 step3
    var wfid = "forkStreamCopied-%d".formatted(System.currentTimeMillis());
    var handle =
        dbos.startWorkflow(
            () -> proxy.streamWorkflow("stream-key"), new StartWorkflowOptions(wfid));
    assertDoesNotThrow(() -> handle.getResult());

    // Original has 3 raw entries: v1, v2, sentinel
    assertEquals(3, DBUtils.getStreamEntries(dataSource, wfid).size());

    // Pause so forked workflows don't run and write more entries
    DBOSTestAccess.getQueueService(dbos).pause();

    // Fork at 0: nothing copied (function_id < 0)
    var fork0 = dbos.forkWorkflow(wfid, 0);
    assertTrue(dbos.retrieveWorkflow(wfid).getStatus().wasForkedFrom());
    assertEquals(0, DBUtils.getStreamEntries(dataSource, fork0.workflowId()).size());

    // Fork at 2: fid=1 (v1) copied
    var fork2 = dbos.forkWorkflow(wfid, 2);
    List<StreamRow> fork2Streams = DBUtils.getStreamEntries(dataSource, fork2.workflowId());
    assertEquals(1, fork2Streams.size());
    assertEquals("stream-key", fork2Streams.get(0).key());
    assertEquals(0, fork2Streams.get(0).offset());

    // Fork at 4: fid=1 (v1) and fid=3 (v2) copied
    var fork4 = dbos.forkWorkflow(wfid, 4);
    assertEquals(2, DBUtils.getStreamEntries(dataSource, fork4.workflowId()).size());

    // Fork at 6: all 3 entries (v1, v2, sentinel) copied
    var fork6 = dbos.forkWorkflow(wfid, 6);
    assertEquals(3, DBUtils.getStreamEntries(dataSource, fork6.workflowId()).size());
  }

  /**
   * Copied steps take statement time like the fork's status row, so retention never sees a fork's
   * checkpoints as older than the fork.
   */
  @Test
  public void forkStampsCopiedStepsNoEarlierThanTheFork() throws Exception {
    var workflowId = "forkStamps-" + UUID.randomUUID();
    try (var o = new WorkflowOptions(workflowId).setContext()) {
      assertEquals("hellohello", proxy.simpleWorkflow("hello"));
    }

    String forkId;
    if (PgContainer.USE_COCKROACH_DB) {
      forkId = dbos.forkWorkflow(workflowId, 3).workflowId();
    } else {
      // Let the fork transaction's start fall behind the statement clock: the status insert
      // sleeps before its row's created_at default is read.
      try (var conn = dataSource.getConnection();
          var stmt = conn.createStatement()) {
        stmt.execute(
            """
            CREATE OR REPLACE FUNCTION "dbos".fork_stamp_lag() RETURNS trigger AS $$
            BEGIN PERFORM pg_sleep(0.02); RETURN NULL; END $$ LANGUAGE plpgsql;
            CREATE TRIGGER fork_stamp_lag BEFORE INSERT ON "dbos".workflow_status
                FOR EACH STATEMENT EXECUTE FUNCTION "dbos".fork_stamp_lag();
            """);
      }
      try {
        forkId = dbos.forkWorkflow(workflowId, 3).workflowId();
      } finally {
        try (var conn = dataSource.getConnection();
            var stmt = conn.createStatement()) {
          stmt.execute(
              """
              DROP TRIGGER fork_stamp_lag ON "dbos".workflow_status;
              DROP FUNCTION "dbos".fork_stamp_lag();
              """);
        }
      }
    }
    assertEquals("hellohello", dbos.<String, RuntimeException>retrieveWorkflow(forkId).getResult());

    try (var conn = dataSource.getConnection()) {
      long createdAt;
      try (var ps =
          conn.prepareStatement(
              "SELECT created_at FROM \"dbos\".workflow_status WHERE workflow_uuid = ?")) {
        ps.setString(1, forkId);
        try (var rs = ps.executeQuery()) {
          assertTrue(rs.next());
          createdAt = rs.getLong(1);
        }
      }
      var original = 0;
      try (var ps =
          conn.prepareStatement(
              "SELECT count(*) FROM \"dbos\".operation_outputs"
                  + " WHERE workflow_uuid = ? AND function_id < 3")) {
        ps.setString(1, workflowId);
        try (var rs = ps.executeQuery()) {
          assertTrue(rs.next());
          original = rs.getInt(1);
        }
      }
      var copied = new java.util.ArrayList<Long>();
      try (var ps =
          conn.prepareStatement(
              "SELECT retention_timestamp FROM \"dbos\".operation_outputs"
                  + " WHERE workflow_uuid = ? AND function_id < 3")) {
        ps.setString(1, forkId);
        try (var rs = ps.executeQuery()) {
          while (rs.next()) {
            copied.add(rs.getLong(1));
          }
        }
      }
      assertTrue(original > 0);
      assertEquals(original, copied.size());
      var earliest = copied.stream().mapToLong(Long::longValue).min().orElseThrow();
      assertTrue(
          earliest >= createdAt,
          "copied step stamped %d, before the fork's created_at %d".formatted(earliest, createdAt));
    }
  }
}
