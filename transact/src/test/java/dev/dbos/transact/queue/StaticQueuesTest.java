package dev.dbos.transact.queue;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.Constants;
import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.json.SerializationUtil;
import dev.dbos.transact.utils.DBUtils;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.utils.WorkflowStatusInternalBuilder;
import dev.dbos.transact.workflow.ListWorkflowsInput;
import dev.dbos.transact.workflow.Queue;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.WorkflowHandle;
import dev.dbos.transact.workflow.WorkflowState;
import dev.dbos.transact.workflow.WorkflowStatus;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Tests for the static (in-memory) queue registration path. All queues here are registered via
 * {@code dbos.registerQueue(Queue)} before launch, which exercises the pre-launch static listener
 * code path. See {@link QueuesTest} for the equivalent tests using database-backed dynamic queues.
 */
@SuppressWarnings("removal") // registerQueue(Queue) is deprecated for removal; this exercises it
public class StaticQueuesTest {

  private static final Logger logger = LoggerFactory.getLogger(StaticQueuesTest.class);

  @AutoClose final PgContainer pgContainer = new PgContainer();

  DBOSConfig dbosConfig;
  @AutoClose DBOS dbos;
  @AutoClose HikariDataSource dataSource;

  @BeforeEach
  void beforeEach() {
    dbosConfig = pgContainer.dbosConfig();
    dbos = new DBOS(dbosConfig);
    dataSource = pgContainer.dataSource();
  }

  @Test
  public void aPerPartitionLimitIsRefusedByStaticRegistrationToo() throws Exception {
    // Per-partition limits are a database-backed feature. An in-memory queue is never written, so
    // the flag other executors read is never stored for it and its limits could not be shared
    // with them. The refusal is permanent, not a stand-in for enforcement that has yet to land.
    var queue =
        new Queue(
            "static-pp",
            null,
            null,
            false,
            false,
            null,
            2,
            null,
            null,
            Queue.DEFAULT_POLLING_INTERVAL,
            null);

    assertThrows(IllegalArgumentException.class, () -> dbos.registerQueue(queue));
  }

  @Test
  public void staticRegistrationAppliesTheWriteTimeRules() throws Exception {
    // The Queue constructor deliberately accepts these, because it is also the row-reading path,
    // so a queue built by hand reaches this registry unchecked. Registering after launch refuses
    // them; registering in memory has to refuse the same configurations, or which registration
    // path a queue took would decide whether its limits were checked at all.
    var zeroLimit =
        new Queue(
            "static-rl-max",
            null,
            null,
            false,
            false,
            new Queue.RateLimit(0, Duration.ofSeconds(1)),
            null,
            null,
            null,
            Queue.DEFAULT_POLLING_INTERVAL,
            null);
    assertThrows(IllegalArgumentException.class, () -> dbos.registerQueue(zeroLimit));

    var zeroPeriod =
        new Queue(
            "static-rl-period",
            null,
            null,
            false,
            false,
            new Queue.RateLimit(5, Duration.ZERO),
            null,
            null,
            null,
            Queue.DEFAULT_POLLING_INTERVAL,
            null);
    assertThrows(IllegalArgumentException.class, () -> dbos.registerQueue(zeroPeriod));

    var workerOverQueue =
        new Queue(
            "static-wc",
            2,
            5,
            false,
            false,
            null,
            null,
            null,
            null,
            Queue.DEFAULT_POLLING_INTERVAL,
            null);
    assertThrows(IllegalArgumentException.class, () -> dbos.registerQueue(workerOverQueue));

    var valid =
        new Queue(
            "static-ok",
            5,
            2,
            false,
            false,
            new Queue.RateLimit(5, Duration.ofSeconds(1)),
            null,
            null,
            null,
            Queue.DEFAULT_POLLING_INTERVAL,
            null);
    dbos.registerQueue(valid);
  }

  @Test
  public void aZeroConcurrencyPausesAnInMemoryQueue() throws Exception {
    assertThrows(
        IllegalArgumentException.class,
        () -> dbos.registerQueue(new Queue("static-negative").withConcurrency(-1)));
    assertThrows(
        IllegalArgumentException.class,
        () -> dbos.registerQueue(new Queue("static-negative").withWorkerConcurrency(-1)));

    var paused = new Queue("static-paused").withConcurrency(0);
    var running = new Queue("static-running");
    dbos.registerQueues(paused, running);

    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
    dbos.launch();
    DBOSTestAccess.getQueueService(dbos).setSpeedupForTest();

    var held =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("p"), new StartWorkflowOptions().withQueue(paused));
    // A queue polled alongside it runs, so the paused one is held for want of room.
    var sibling =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("r"), new StartWorkflowOptions().withQueue(running));
    assertEquals("rr", sibling.getResult());
    Thread.sleep(500);
    assertEquals(WorkflowState.ENQUEUED, held.getStatus().status());
  }

  @Test
  public void testQueuedWorkflow() throws Exception {

    Queue firstQ = new Queue("firstQueue").withConcurrency(1).withWorkerConcurrency(1);
    dbos.registerQueue(firstQ);

    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
    dbos.launch();

    String id = "q1234";
    dbos.startWorkflow(
        () -> serviceQ.simpleQWorkflow("inputq"), new StartWorkflowOptions(id).withQueue(firstQ));

    var handle = dbos.retrieveWorkflow(id);
    assertEquals(id, handle.workflowId());
    String result = (String) handle.getResult();
    assertEquals("inputqinputq", result);
  }

  @Test
  public void testDedupeId() throws Exception {

    Queue firstQ = new Queue("firstQueue");
    dbos.registerQueue(firstQ);

    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
    dbos.launch();

    // pause queue service for test validation
    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    var options = new StartWorkflowOptions().withQueue(firstQ);
    var dedupeId = "dedupeId";
    var h1 =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("abc"), options.withDeduplicationId(dedupeId));
    var s1 = h1.getStatus();
    assertEquals(s1.queueName(), firstQ.name());
    assertEquals(s1.deduplicationId(), dedupeId);

    // enqueue with different dedupe ID should be fine
    var dedupeId2 = "different-dedupeId";
    var h2 =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("def"), options.withDeduplicationId(dedupeId2));
    var s2 = h2.getStatus();
    assertEquals(s2.queueName(), firstQ.name());
    assertEquals(s2.deduplicationId(), dedupeId2);

    // enqueue with no dedupe ID should be fine
    var h3 = dbos.startWorkflow(() -> serviceQ.simpleQWorkflow("ghi"), options);
    var s3 = h3.getStatus();
    assertEquals(s3.queueName(), firstQ.name());
    assertNull(s3.deduplicationId());

    assertThrows(
        RuntimeException.class,
        () ->
            dbos.startWorkflow(
                () -> serviceQ.simpleQWorkflow("jkl"), options.withDeduplicationId(dedupeId)));

    // enable queue service to run
    qs.unpause();

    // wait for initial workflow with initial dedupe ID to finish
    h1.getResult();
    h2.getResult();
    h3.getResult();

    var h4 =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("jkl"), options.withDeduplicationId(dedupeId));
    h4.getResult();

    var rows = DBUtils.getWorkflowRows(dataSource);
    assertEquals(4, rows.size());

    for (var row : rows) {
      assertEquals(WorkflowState.SUCCESS.name(), row.status());
      assertEquals("firstQueue", row.queueName());
      assertNull(row.deduplicationId());
    }
  }

  @Test
  public void testDedupeIdWithDelay() throws Exception {

    Queue firstQ = new Queue("firstQueue");
    dbos.registerQueue(firstQ);

    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
    dbos.launch();

    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    var dedupeId = "dedupeId";
    var options = new StartWorkflowOptions().withQueue(firstQ).withDeduplicationId(dedupeId);
    var h1 =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("abc"), options.withDelay(Duration.ofHours(1)));
    var s1 = h1.getStatus();
    assertEquals(WorkflowState.DELAYED, s1.status());
    assertEquals(dedupeId, s1.deduplicationId());

    // Same dedupe ID should conflict even while DELAYED
    assertThrows(
        RuntimeException.class,
        () -> dbos.startWorkflow(() -> serviceQ.simpleQWorkflow("def"), options));

    // Clear the delay and run
    dbos.setWorkflowDelay(h1.workflowId(), Instant.now().minusSeconds(1));
    qs.unpause();
    h1.getResult();

    // After completion the dedupe ID is released — re-enqueue should succeed
    var h2 = dbos.startWorkflow(() -> serviceQ.simpleQWorkflow("ghi"), options);
    h2.getResult();
  }

  @Test
  public void testPriority() throws Exception {

    Queue firstQ = new Queue("firstQueue").withConcurrency(1).withWorkerConcurrency(1);
    dbos.registerQueue(firstQ);

    ServiceQImpl impl = new ServiceQImpl();
    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, impl);

    dbos.launch();

    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    var o1 = new StartWorkflowOptions().withQueue(firstQ).withPriority(100);
    var h1 = dbos.startWorkflow(() -> serviceQ.priorityWorkflow(100), o1);

    var o2 = new StartWorkflowOptions().withQueue(firstQ).withPriority(50);
    var h2 = dbos.startWorkflow(() -> serviceQ.priorityWorkflow(50), o2);

    var o3 = new StartWorkflowOptions().withQueue(firstQ).withPriority(10);
    var h3 = dbos.startWorkflow(() -> serviceQ.priorityWorkflow(10), o3);

    qs.unpause();

    h1.getResult();
    h2.getResult();
    h3.getResult();

    assertEquals(3, impl.queue.size());
    assertEquals(10, impl.queue.remove());
    assertEquals(50, impl.queue.remove());
    assertEquals(100, impl.queue.remove());
  }

  @Test
  public void testQueuedMultipleWorkflows() throws Exception {

    Queue firstQ = new Queue("firstQueue").withConcurrency(1).withWorkerConcurrency(1);
    dbos.registerQueue(firstQ);
    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());

    dbos.launch();

    var queueService = DBOSTestAccess.getQueueService(dbos);
    queueService.pause();
    Thread.sleep(2000);

    for (int i = 0; i < 5; i++) {
      String id = "wfid" + i;
      var input = "inputq" + i;
      dbos.startWorkflow(
          () -> serviceQ.simpleQWorkflow(input), new StartWorkflowOptions(id).withQueue(firstQ));
    }

    var input = new ListWorkflowsInput().withQueuesOnly(true).withLoadInput(true);
    List<WorkflowStatus> wfs = dbos.listWorkflows(input);
    // The enqueues above can share a created_at millisecond, and listWorkflows leaves the order of
    // such ties unspecified, so sort by workflow ID rather than relying on the list order.
    assertEquals(5, wfs.size());
    wfs.sort(
        (a, b) -> {
          return a.workflowId().compareTo(b.workflowId());
        });

    for (int i = 0; i < 5; i++) {
      String id = "wfid" + i;

      assertEquals(id, wfs.get(i).workflowId());
      assertEquals(WorkflowState.ENQUEUED, wfs.get(i).status());
    }

    queueService.unpause();

    for (int i = 0; i < 5; i++) {
      String id = "wfid" + i;

      var handle = dbos.retrieveWorkflow(id);
      assertEquals(id, handle.workflowId());
      String result = (String) handle.getResult();
      assertEquals("inputq" + i + "inputq" + i, result);
      assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
    }
  }

  @Test
  void testListQueuedWorkflow() throws Exception {

    Queue firstQ = new Queue("firstQueue").withConcurrency(1).withWorkerConcurrency(1);
    dbos.registerQueue(firstQ);
    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());

    dbos.launch();
    var queueService = DBOSTestAccess.getQueueService(dbos);

    queueService.pause();

    for (int i = 0; i < 5; i++) {
      String id = "wfid" + i;
      var input = "inputq" + i;
      dbos.startWorkflow(
          () -> serviceQ.simpleQWorkflow(input), new StartWorkflowOptions(id).withQueue(firstQ));
      Thread.sleep(100);
    }

    var input = new ListWorkflowsInput().withQueuesOnly(true).withLoadInput(true);
    List<WorkflowStatus> wfs = dbos.listWorkflows(input);
    wfs.sort(
        (a, b) -> {
          return a.workflowId().compareTo(b.workflowId());
        });

    for (int i = 0; i < 5; i++) {
      String id = "wfid" + i;

      assertEquals(id, wfs.get(i).workflowId());
      assertEquals(WorkflowState.ENQUEUED, wfs.get(i).status());
    }

    wfs = dbos.listWorkflows(input.withQueueName("abc"));
    assertEquals(0, wfs.size());

    wfs = dbos.listWorkflows(input.withQueueName("firstQueue"));
    assertEquals(5, wfs.size());

    wfs = dbos.listWorkflows(input.withEndTime(Instant.now().minus(10, ChronoUnit.SECONDS)));
    assertEquals(0, wfs.size());
  }

  @Test
  public void multipleQueues() throws Exception {

    Queue firstQ = new Queue("firstQueue").withConcurrency(1).withWorkerConcurrency(1);
    Queue secondQ = new Queue("secondQueue").withConcurrency(1).withWorkerConcurrency(1);
    dbos.registerQueues(firstQ, secondQ);
    ServiceQ serviceQ1 = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
    ServiceI serviceI = dbos.registerProxy(ServiceI.class, new ServiceIImpl());

    dbos.launch();

    String id1 = "firstQ1234";
    String id2 = "second1234";

    var options1 = new StartWorkflowOptions(id1).withQueue(firstQ);
    WorkflowHandle<String, ?> handle1 =
        dbos.startWorkflow(() -> serviceQ1.simpleQWorkflow("firstinput"), options1);

    var options2 = new StartWorkflowOptions(id2).withQueue(secondQ);
    WorkflowHandle<Integer, ?> handle2 = dbos.startWorkflow(() -> serviceI.workflowI(25), options2);

    assertEquals(id1, handle1.workflowId());
    String result = handle1.getResult();
    assertEquals("firstQueue", handle1.getStatus().queueName());
    assertEquals("firstinputfirstinput", result);
    assertEquals(WorkflowState.SUCCESS, handle1.getStatus().status());

    assertEquals(id2, handle2.workflowId());
    Integer result2 = (Integer) handle2.getResult();
    assertEquals("secondQueue", handle2.getStatus().queueName());
    assertEquals(50, result2);
    assertEquals(WorkflowState.SUCCESS, handle2.getStatus().status());
  }

  @Test
  public void testLimiter() throws Exception {

    int limit = 5;
    double periodSec = 1.8;
    Duration period = Duration.ofMillis((long) (periodSec * 1000));

    Queue limitQ =
        new Queue("limitQueue")
            .withRateLimit(limit, period)
            .withConcurrency(1)
            .withWorkerConcurrency(1);
    dbos.registerQueue(limitQ);

    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());

    dbos.launch();
    var queueService = DBOSTestAccess.getQueueService(dbos);
    queueService.setSpeedupForTest();
    Thread.sleep(1000);

    int numWaves = 3;
    int numTasks = numWaves * limit;
    List<WorkflowHandle<Double, ?>> handles = new ArrayList<>();
    List<Double> times = new ArrayList<>();

    for (int i = 0; i < numTasks; i++) {
      String id = "id" + i;
      var options = new StartWorkflowOptions(id).withQueue(limitQ);
      WorkflowHandle<Double, ?> handle =
          dbos.startWorkflow(() -> serviceQ.limitWorkflow("abc", "123"), options);
      handles.add(handle);
    }

    for (WorkflowHandle<Double, ?> h : handles) {
      h.getResult();
      Long startedAt = h.getStatus().startedAtEpochMs();
      assertNotNull(startedAt, "workflow " + h.workflowId() + " has no start time");
      times.add(startedAt / 1000.0);
    }
    // Compare starts in the order they happened, not the order the tasks were enqueued. Dequeue
    // orders by created_at, which has millisecond resolution, and the enqueue loop fits several
    // tasks into one millisecond, so tied tasks start in either order. Indexed by task, a tie
    // straddling a wave boundary can put task i and task i + limit in the same wave, which reads
    // as a limiter overshoot that never happened.
    Collections.sort(times);

    double periodTolerance = 0.5;

    // The limiter is a sliding window: it refuses to dequeue while `limit` workflows on the queue
    // have started within the last period. Start i and start i + limit are therefore at least a
    // period apart, because otherwise limit + 1 starts would fit in one window. This is a lower
    // bound, so a slow database pushes the gap away from the boundary rather than into it —
    // unlike an upper bound on how close consecutive tasks start, which measures the per-workflow
    // round trip rather than the limiter, and which CockroachDB was slow enough to miss.
    for (int i = 0; i + limit < numTasks; i++) {
      double diff = times.get(i + limit) - times.get(i);
      logger.info(String.format("Starts %d and %d: Time diff %.3f", i, i + limit, diff));
      assertTrue(
          diff > periodSec - periodTolerance,
          String.format(
              "Only %d tasks may start per %.3fs, so starts %d and %d should be at least %.3fs"
                  + " apart. Actual: %.3f",
              limit, periodSec, i, i + limit, periodSec - periodTolerance, diff));
    }
    logger.info("Verified rate limit spacing.");

    // ... and the limiter must not throttle harder than it is configured to. Each wave after the
    // first costs a period, so the starts span numWaves - 1 periods, plus however long it takes
    // to dispatch and run the tasks within a wave. Two further periods of allowance for that
    // still catches a limiter releasing half its configured rate.
    //
    // Keep this bound fixed rather than scaling it by a measured per-task cost. On CockroachDB it
    // caught #512, lost row locks backing the poll interval off, which a measured cost would have
    // absorbed.
    double maxSpan = (numWaves + 1) * periodSec;
    double span = times.get(numTasks - 1) - times.get(0);
    logger.info(String.format("Span of all %d starts: %.3f", numTasks, span));
    assertTrue(
        span < maxSpan,
        String.format(
            "%d tasks at %d per %.3fs should all start within %.3fs. Actual: %.3f",
            numTasks, limit, periodSec, maxSpan, span));
    for (WorkflowHandle<Double, ?> h : handles) {
      assertEquals(WorkflowState.SUCCESS, h.getStatus().status());
    }
  }

  @Test
  public void testWorkerConcurrency() throws Exception {

    Queue qwithWCLimit = new Queue("QwithWCLimit").withConcurrency(3).withWorkerConcurrency(2);
    dbos.registerQueue(qwithWCLimit);

    dbos.launch();
    var systemDatabase = DBOSTestAccess.getSystemDatabase(dbos);
    var dbosExecutor = DBOSTestAccess.getDbosExecutor(dbos);
    var queueService = DBOSTestAccess.getQueueService(dbos);

    String executorId = dbosExecutor.executorId();
    String appVersion = dbosExecutor.appVersion();

    queueService.close();
    while (!queueService.isStopped()) {
      Thread.sleep(2000);
      logger.info("Waiting for queueService to stop");
    }

    var serArgs = SerializationUtil.serializeValue(new Object[] {"ORD-12345"}, null, null);
    var builder =
        new WorkflowStatusInternalBuilder()
            .workflowName("OrderProcessingWorkflow")
            .className("com.example.workflows.OrderWorkflow")
            .instanceName("prod-config")
            .authenticatedUser("user123@example.com")
            .assumedRole("admin")
            .authenticatedRoles("admin", "operator")
            .queueName("QwithWCLimit")
            .executorId(executorId)
            .appVersion(appVersion)
            .appId("order-app-123")
            .timeout(Duration.ofMillis(300000))
            .deadline(Instant.ofEpochMilli(System.currentTimeMillis() + 2400000))
            .priority(1)
            .inputs(serArgs.serializedValue());

    for (int i = 0; i < 4; i++) {
      String wfid = "id" + i;
      var status = builder.workflowId(wfid).deduplicationId("dedup" + i).build();
      systemDatabase.initWorkflowStatus(status, null, null);
    }

    var readBack = systemDatabase.listWorkflows(new ListWorkflowsInput("id0")).get(0);
    assertEquals(List.of("admin", "operator"), readBack.authenticatedRoles());

    List<String> idsToRun =
        systemDatabase
            .startQueuedWorkflows(qwithWCLimit, executorId, appVersion, null, 0, 0, "test-claim")
            .workflowIds();

    assertEquals(2, idsToRun.size());

    // 2 are now in Pending; pass localRunningCount=2 to simulate in-memory tracking.
    // So no de queueing
    idsToRun =
        systemDatabase
            .startQueuedWorkflows(qwithWCLimit, executorId, appVersion, null, 2, 2, "test-claim")
            .workflowIds();
    assertEquals(0, idsToRun.size());

    // mark the first 2 as success
    DBUtils.updateAllWorkflowStates(
        dataSource, WorkflowState.PENDING.name(), WorkflowState.SUCCESS.name());

    // next 2 get dequeued
    idsToRun =
        systemDatabase
            .startQueuedWorkflows(qwithWCLimit, executorId, appVersion, null, 0, 0, "test-claim")
            .workflowIds();
    assertEquals(2, idsToRun.size());

    DBUtils.updateAllWorkflowStates(
        dataSource, WorkflowState.PENDING.name(), WorkflowState.SUCCESS.name());
    idsToRun =
        systemDatabase
            .startQueuedWorkflows(
                qwithWCLimit,
                Constants.DEFAULT_EXECUTORID,
                Constants.DEFAULT_APP_VERSION,
                null,
                0,
                0,
                "test-claim")
            .workflowIds();
    assertEquals(0, idsToRun.size());
  }

  @Test
  public void testGlobalConcurrency() throws Exception {

    Queue qwithWCLimit = new Queue("QwithWCLimit").withConcurrency(3).withWorkerConcurrency(2);
    dbos.registerQueue(qwithWCLimit);
    dbos.launch();
    var systemDatabase = DBOSTestAccess.getSystemDatabase(dbos);
    var dbosExecutor = DBOSTestAccess.getDbosExecutor(dbos);
    var queueService = DBOSTestAccess.getQueueService(dbos);

    String executorId = dbosExecutor.executorId();
    String appVersion = dbosExecutor.appVersion();

    queueService.close();
    while (!queueService.isStopped()) {
      Thread.sleep(2000);
      logger.info("Waiting for queueService to stop");
    }

    var builder =
        new WorkflowStatusInternalBuilder()
            .workflowName("OrderProcessingWorkflow")
            .className("com.example.workflows.OrderWorkflow")
            .instanceName("prod-config")
            .authenticatedUser("user123@example.com")
            .assumedRole("admin")
            .authenticatedRoles("admin", "operator")
            .queueName("QwithWCLimit")
            .executorId(executorId)
            .appVersion(appVersion)
            .appId("order-app-123")
            .timeout(Duration.ofMillis(300000))
            .deadline(Instant.ofEpochMilli(System.currentTimeMillis() + 2400000))
            .priority(1)
            .inputs("{\"orderId\":\"ORD-12345\"}");

    // executor1
    for (int i = 0; i < 2; i++) {
      String wfid = "id" + i;
      var status = builder.workflowId(wfid).deduplicationId("dedup" + i).build();
      systemDatabase.initWorkflowStatus(status, null, null);
    }

    // executor2
    String executor2 = "remote";
    for (int i = 2; i < 5; i++) {
      String wfid = "id" + i;
      var status =
          builder.workflowId(wfid).deduplicationId("dedup" + i).executorId(executor2).build();
      systemDatabase.initWorkflowStatus(status, null, null);

      DBUtils.setWorkflowState(dataSource, wfid, WorkflowState.PENDING.name());
    }

    List<String> idsToRun =
        systemDatabase
            .startQueuedWorkflows(qwithWCLimit, executorId, appVersion, null, 0, 0, "test-claim")
            .workflowIds();
    // 0 because global concurrency limit is reached
    assertEquals(0, idsToRun.size());

    DBUtils.updateAllWorkflowStates(
        dataSource, WorkflowState.PENDING.name(), WorkflowState.SUCCESS.name());
    idsToRun =
        systemDatabase
            .startQueuedWorkflows(
                qwithWCLimit,
                // executorId,
                executor2,
                appVersion,
                null,
                0,
                0,
                "test-claim")
            .workflowIds();
    assertEquals(2, idsToRun.size());
  }

  @Test
  public void testenQueueWF() throws Exception {

    Queue firstQ = new Queue("firstQueue");
    dbos.registerQueue(firstQ);

    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());

    dbos.launch();

    String id = "q1234";

    var option = new StartWorkflowOptions(id).withQueue(firstQ);
    WorkflowHandle<String, ?> handle =
        dbos.startWorkflow(() -> serviceQ.simpleQWorkflow("inputq"), option);

    assertEquals(id, handle.workflowId());
    String result = handle.getResult();
    assertEquals("inputqinputq", result);
  }

  @Test
  public void testQueueConcurrencyUnderRecovery() throws Exception {
    Queue queue = new Queue("test_queue").withConcurrency(2);
    dbos.registerQueue(queue);

    ConcurrencyTestServiceImpl impl = new ConcurrencyTestServiceImpl();
    ConcurrencyTestService service = dbos.registerProxy(ConcurrencyTestService.class, impl);

    dbos.launch();

    var opt1 = new StartWorkflowOptions("wf1").withQueue(queue);
    var handle1 = dbos.startWorkflow(() -> service.blockedWorkflow(0), opt1);

    var opt2 = new StartWorkflowOptions("wf2").withQueue(queue);
    var handle2 = dbos.startWorkflow(() -> service.blockedWorkflow(1), opt2);

    var opt3 = new StartWorkflowOptions("wf3").withQueue(queue);
    var handle3 = dbos.startWorkflow(() -> service.noopWorkflow(2), opt3);

    // each call to blockedWorkflow releases the semaphore once,
    // so block waiting on both calls to release
    impl.wfSemaphore.acquire(2);

    assertEquals(2, impl.counter.get());
    assertEquals(WorkflowState.PENDING, handle1.getStatus().status());
    assertEquals(WorkflowState.PENDING, handle2.getStatus().status());
    assertEquals(WorkflowState.ENQUEUED, handle3.getStatus().status());

    // update WF3 to appear as if it's from a different executor
    String sql =
        "UPDATE dbos.workflow_status SET status = ?, executor_id = ? where workflow_uuid = ?;";

    try (Connection connection = DBUtils.getConnection(dbosConfig);
        PreparedStatement pstmt = connection.prepareStatement(sql)) {

      pstmt.setString(1, WorkflowState.PENDING.name());
      pstmt.setString(2, "other");
      pstmt.setString(3, opt3.workflowId());

      // Execute the update and get the number of rows affected
      int rowsAffected = pstmt.executeUpdate();
      assertEquals(1, rowsAffected);
    }

    // Recovering the executor wf3 now claims to belong to returns it to the queue, and leaves the
    // two workflows this executor is still running alone -- they are PENDING under "local", which
    // this sweep does not name, so they keep the two concurrency slots they are actually using.
    var executor = DBOSTestAccess.getDbosExecutor(dbos);
    List<String> recovered = executor.recoverPendingWorkflows(List.of("other"), null);
    assertEquals(List.of(handle3.workflowId()), recovered);

    assertEquals(2, impl.counter.get());
    assertEquals(WorkflowState.PENDING, handle1.getStatus().status());
    assertEquals(WorkflowState.PENDING, handle2.getStatus().status());
    assertEquals(WorkflowState.ENQUEUED, handle3.getStatus().status());

    impl.latch.countDown();
    assertEquals(0, handle1.getResult());
    assertEquals(1, handle2.getResult());
    assertEquals(2, handle3.getResult());
    assertEquals("local", handle3.getStatus().executorId());
    // Only noopWorkflow leaves the counter alone, so this still being 2 means neither blocked
    // workflow was executed a second time by the recovery above.
    assertEquals(2, impl.counter.get());

    assertTrue(DBUtils.queueEntriesAreCleanedUp(dataSource));
  }

  @Test
  public void testCancellingQueuedWorkflows() throws Exception {
    // Cancelling a PENDING workflow should free the concurrency slot so the queued workflow runs.
    Queue queue = new Queue("test_queue").withConcurrency(1);
    dbos.registerQueue(queue);

    ConcurrencyTestServiceImpl impl = new ConcurrencyTestServiceImpl();
    ConcurrencyTestService service = dbos.registerProxy(ConcurrencyTestService.class, impl);
    dbos.launch();

    var blockedHandle =
        dbos.startWorkflow(
            () -> service.blockedWorkflow(0), new StartWorkflowOptions("blocked").withQueue(queue));
    var regularHandle =
        dbos.startWorkflow(
            () -> service.noopWorkflow(42), new StartWorkflowOptions().withQueue(queue));

    impl.wfSemaphore.acquire(1);
    assertEquals(WorkflowState.PENDING, blockedHandle.getStatus().status());
    assertEquals(WorkflowState.ENQUEUED, regularHandle.getStatus().status());

    dbos.cancelWorkflow("blocked");
    assertEquals(WorkflowState.CANCELLED, blockedHandle.getStatus().status());
    assertEquals(42, (int) regularHandle.getResult());

    impl.latch.countDown(); // let the blocked thread exit cleanly
    assertTrue(DBUtils.queueEntriesAreCleanedUp(dataSource));
  }

  @Test
  public void testResumingQueuedWorkflows() throws Exception {
    // Resuming an ENQUEUED workflow leaves it on its queue, behind the concurrency limit. Resuming
    // it onto the internal queue bypasses the limit and runs it immediately.
    Queue queue = new Queue("test_queue").withConcurrency(1);
    dbos.registerQueue(queue);

    ConcurrencyTestServiceImpl impl = new ConcurrencyTestServiceImpl();
    ConcurrencyTestService service = dbos.registerProxy(ConcurrencyTestService.class, impl);
    dbos.launch();

    var blockedHandle =
        dbos.startWorkflow(
            () -> service.blockedWorkflow(0), new StartWorkflowOptions().withQueue(queue));
    var regularHandle =
        dbos.startWorkflow(
            () -> service.noopWorkflow(99), new StartWorkflowOptions("resumable").withQueue(queue));

    impl.wfSemaphore.acquire(1);
    assertEquals(WorkflowState.ENQUEUED, regularHandle.getStatus().status());

    try {
      dbos.resumeWorkflow("resumable");
      var status = regularHandle.getStatus();
      assertEquals(WorkflowState.ENQUEUED, status.status());
      assertEquals("test_queue", status.queueName());

      var resumedHandle =
          dbos.<Integer, Exception>resumeWorkflow("resumable", Constants.DBOS_INTERNAL_QUEUE);
      assertEquals(99, (int) resumedHandle.getResult());
    } finally {
      impl.latch.countDown();
    }
    blockedHandle.getResult();
    assertTrue(DBUtils.queueEntriesAreCleanedUp(dataSource));
  }

  @Test
  public void testOneAtATimeWithWorkerConcurrency() throws Exception {
    // workerConcurrency=1: second workflow must stay ENQUEUED until first completes.
    Queue queue = new Queue("test_queue").withWorkerConcurrency(1);
    dbos.registerQueue(queue);

    ConcurrencyTestServiceImpl impl = new ConcurrencyTestServiceImpl();
    ConcurrencyTestService service = dbos.registerProxy(ConcurrencyTestService.class, impl);
    dbos.launch();

    var h1 =
        dbos.startWorkflow(
            () -> service.blockedWorkflow(0), new StartWorkflowOptions().withQueue(queue));
    var h2 =
        dbos.startWorkflow(
            () -> service.noopWorkflow(1), new StartWorkflowOptions().withQueue(queue));

    impl.wfSemaphore.acquire(1);
    Thread.sleep(2000); // let several poll cycles run
    assertEquals(WorkflowState.ENQUEUED, h2.getStatus().status());
    assertEquals(1, impl.counter.get());

    impl.latch.countDown();
    assertEquals(0, h1.getResult());
    assertEquals(1, h2.getResult());
    assertEquals(1, impl.counter.get());
    assertTrue(DBUtils.queueEntriesAreCleanedUp(dataSource));
  }

  @Test
  public void testTimeoutQueue() throws Exception {
    // Workflows with short timeouts should be cancelled; a normal workflow should succeed.
    Queue queue = new Queue("test_queue").withConcurrency(1);
    dbos.registerQueue(queue);

    ConcurrencyTestServiceImpl impl = new ConcurrencyTestServiceImpl();
    ConcurrencyTestService service = dbos.registerProxy(ConcurrencyTestService.class, impl);
    dbos.launch();

    var h1 =
        dbos.startWorkflow(
            () -> service.blockedWorkflow(0),
            new StartWorkflowOptions().withQueue(queue).withTimeout(500, TimeUnit.MILLISECONDS));
    var h2 =
        dbos.startWorkflow(
            () -> service.blockedWorkflow(1),
            new StartWorkflowOptions().withQueue(queue).withTimeout(500, TimeUnit.MILLISECONDS));
    var normalHandle =
        dbos.startWorkflow(
            () -> service.noopWorkflow(42),
            new StartWorkflowOptions().withQueue(queue).withTimeout(10, TimeUnit.SECONDS));

    assertThrows(Exception.class, h1::getResult);
    assertThrows(Exception.class, h2::getResult);
    assertEquals(42, (int) normalHandle.getResult());
    assertTrue(DBUtils.queueEntriesAreCleanedUp(dataSource));
  }

  @Test
  public void testMultipleExecutorWorkerConcurrency() throws Exception {
    // Two DBOS instances share a queue. Each respects workerConcurrency independently;
    // together they respect the global concurrency cap.
    int workerConcurrency = 2;
    int globalConcurrency = workerConcurrency * 2;

    Queue queue =
        new Queue("multi_exec_queue")
            .withWorkerConcurrency(workerConcurrency)
            .withConcurrency(globalConcurrency);
    dbos.registerQueue(queue);

    ConcurrencyTestServiceImpl impl1 = new ConcurrencyTestServiceImpl();
    ConcurrencyTestService service = dbos.registerProxy(ConcurrencyTestService.class, impl1);
    dbos.launch();

    // Fill exec1 to its local workerConcurrency limit.
    for (int i = 0; i < workerConcurrency; i++) {
      final int fi = i;
      dbos.startWorkflow(
          () -> service.blockedWorkflow(fi), new StartWorkflowOptions().withQueue(queue));
    }
    impl1.wfSemaphore.acquire(workerConcurrency);

    // Start exec2 against the same database; exec1 is full so exec2 picks up new work.
    ConcurrencyTestServiceImpl impl2 = new ConcurrencyTestServiceImpl();
    try (var dbos2 = new DBOS(dbosConfig.withExecutorId("executor2"))) {
      ConcurrencyTestService service2 = dbos2.registerProxy(ConcurrencyTestService.class, impl2);
      dbos2.registerQueue(queue);
      dbos2.launch();

      List<WorkflowHandle<Integer, ?>> handles2 = new ArrayList<>();
      for (int i = 0; i < workerConcurrency; i++) {
        final int fi = i;
        handles2.add(
            dbos2.startWorkflow(
                () -> service2.blockedWorkflow(fi), new StartWorkflowOptions().withQueue(queue)));
      }
      impl2.wfSemaphore.acquire(workerConcurrency);
      for (var h : handles2) {
        assertEquals("executor2", h.getStatus().executorId());
      }

      // Global limit reached: one more workflow must stay ENQUEUED.
      var extra =
          dbos2.startWorkflow(
              () -> service2.noopWorkflow(99), new StartWorkflowOptions().withQueue(queue));
      Thread.sleep(2000);
      assertEquals(WorkflowState.ENQUEUED, extra.getStatus().status());

      // Releasing exec2 frees global slots; the extra workflow should now run.
      impl2.latch.countDown();
      for (var h : handles2) {
        h.getResult();
      }
      assertEquals(99, (int) extra.getResult());
    }

    impl1.latch.countDown();
    assertTrue(DBUtils.queueEntriesAreCleanedUp(dataSource));
  }

  @Test
  public void testListenQueue() throws Exception {
    var config = dbosConfig.withListenQueue("queueOne");
    try (var dbos = new DBOS(config)) {

      Queue queueOne = new Queue("queueOne");
      Queue queueTwo = new Queue("queueTwo");
      dbos.registerQueues(queueOne, queueTwo);

      ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
      dbos.launch();

      var h2 =
          dbos.startWorkflow(
              () -> serviceQ.simpleQWorkflow("two"), new StartWorkflowOptions(queueTwo));
      var h1 =
          dbos.startWorkflow(
              () -> serviceQ.simpleQWorkflow("one"), new StartWorkflowOptions(queueOne));

      Thread.sleep(3000);
      assertEquals("oneone", h1.getResult());
      assertEquals(WorkflowState.ENQUEUED, h2.getStatus().status());
    }
  }

  @Test
  public void testStaticAndDynamicQueueSameName() throws Exception {
    // Static queue registered pre-launch.
    var staticQ = new Queue("q-shared").withConcurrency(3);
    dbos.registerQueue(staticQ);
    ServiceQ serviceQ = dbos.registerProxy(ServiceQ.class, new ServiceQImpl());
    dbos.launch();

    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.setSpeedupForTest();

    // Register same name as a dynamic queue — supervisor should ignore the DB entry.
    dbos.registerQueue("q-shared", new QueueOptions().withConcurrency(99));

    // Workflow still executes — static listener handles it.
    var handle =
        dbos.startWorkflow(
            () -> serviceQ.simpleQWorkflow("shared"),
            new StartWorkflowOptions().withQueue("q-shared"));
    assertEquals("sharedshared", handle.getResult());
    assertEquals(WorkflowState.SUCCESS, handle.getStatus().status());
  }
}
