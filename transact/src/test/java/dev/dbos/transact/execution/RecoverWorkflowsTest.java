package dev.dbos.transact.execution;

import static org.junit.jupiter.api.Assertions.*;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.context.WorkflowOptions;
import dev.dbos.transact.internal.DBOSEnterpriseEngine;
import dev.dbos.transact.utils.DBUtils;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.workflow.QueueConflictResolution;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.Step;
import dev.dbos.transact.workflow.Workflow;
import dev.dbos.transact.workflow.WorkflowHandle;
import dev.dbos.transact.workflow.WorkflowState;

import java.sql.SQLException;
import java.util.List;
import java.util.UUID;

import javax.sql.DataSource;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

interface RecoverWorkflowsService {

  String target(String x);

  List<String> recovering(List<String> executorIds);

  List<String> recoveringStep(List<String> executorIds);

  List<String> workflowWithRecoveringStep(List<String> executorIds);
}

class RecoverWorkflowsServiceImpl implements RecoverWorkflowsService {

  private final DBOS dbos;
  private RecoverWorkflowsService self;
  volatile int count = 0;

  RecoverWorkflowsServiceImpl(DBOS dbos) {
    this.dbos = dbos;
  }

  void setSelf(RecoverWorkflowsService self) {
    this.self = self;
  }

  @Override
  @Workflow(name = "target")
  public String target(String x) {
    ++count;
    return x;
  }

  @Override
  @Workflow(name = "recovering")
  public List<String> recovering(List<String> executorIds) {
    return dbos.recoverWorkflows(executorIds).stream().map(WorkflowHandle::workflowId).toList();
  }

  @Override
  @Step(name = "recoveringStep")
  public List<String> recoveringStep(List<String> executorIds) {
    return dbos.recoverWorkflows(executorIds).stream().map(WorkflowHandle::workflowId).toList();
  }

  @Override
  @Workflow(name = "workflowWithRecoveringStep")
  public List<String> workflowWithRecoveringStep(List<String> executorIds) {
    return self.recoveringStep(executorIds);
  }
}

class RecoverWorkflowsTest {

  @AutoClose final PgContainer pgContainer = new PgContainer();
  @AutoClose HikariDataSource dataSource;

  @BeforeEach
  void setUp() {
    dataSource = pgContainer.dataSource();
  }

  private record Launched(DBOS dbos, RecoverWorkflowsServiceImpl impl, RecoverWorkflowsService wf)
      implements AutoCloseable {
    @Override
    public void close() {
      dbos.close();
    }
  }

  private static Launched launch(DBOSConfig config) {
    var dbos = new DBOS(config);
    var impl = new RecoverWorkflowsServiceImpl(dbos);
    var proxy = dbos.registerProxy(RecoverWorkflowsService.class, impl);
    impl.setSelf(proxy);
    dbos.launch();
    return new Launched(dbos, impl, proxy);
  }

  private static void markPending(DataSource ds, String workflowId, String executorId)
      throws SQLException {
    try (var conn = ds.getConnection();
        var stmt =
            conn.prepareStatement(
                "UPDATE dbos.workflow_status SET status = ?, executor_id = ? WHERE workflow_uuid = ?")) {
      stmt.setString(1, WorkflowState.PENDING.name());
      stmt.setString(2, executorId);
      stmt.setString(3, workflowId);
      assertEquals(1, stmt.executeUpdate());
    }
  }

  @Test
  void recoverWorkflows() throws Exception {
    try (var app = launch(pgContainer.dbosConfig())) {
      var dbos = app.dbos();
      var liveExecutorId = DBOSTestAccess.getDbosExecutor(dbos).executorId();

      var wfid = UUID.randomUUID().toString();
      try (var id = new WorkflowOptions(wfid).setContext()) {
        assertEquals("5", app.wf().target("5"));
      }
      markPending(dataSource, wfid, "dead-executor");

      // Only the named executors' workflows are recovered
      assertEquals(List.of(), dbos.recoverWorkflows(List.of("other-executor")));
      var handles = dbos.recoverWorkflows(List.of("dead-executor"));
      assertEquals(List.of(wfid), handles.stream().map(WorkflowHandle::workflowId).toList());
      assertEquals("5", handles.get(0).getResult());
      assertEquals(2, app.impl().count);
      var stat = handles.get(0).getStatus();
      assertEquals(liveExecutorId, stat.executorId());
      assertEquals(2, stat.recoveryAttempts());

      // A workflow owned by a live executor is not recovered for the dead one
      markPending(dataSource, wfid, liveExecutorId);
      assertEquals(List.of(), dbos.recoverWorkflows(List.of("dead-executor")));

      // Recovery is rejected from within a workflow or step and re-enqueues nothing
      markPending(dataSource, wfid, "dead-executor");
      var fromWorkflow =
          assertThrows(
              IllegalStateException.class, () -> app.wf().recovering(List.of("dead-executor")));
      assertTrue(fromWorkflow.getMessage().contains("within a workflow or step"));
      var fromStep =
          assertThrows(
              IllegalStateException.class,
              () -> app.wf().workflowWithRecoveringStep(List.of("dead-executor")));
      assertTrue(fromStep.getMessage().contains("within a workflow or step"));
      var untouched = DBUtils.getWorkflowRow(dataSource, wfid);
      assertEquals(WorkflowState.PENDING.name(), untouched.status());
      assertEquals("dead-executor", untouched.executorId());
      assertEquals(2, app.impl().count);
    }
  }

  @Test
  void recoverWorkflowsAnyVersion() throws Exception {
    var queueName = "recover-any-version";
    var config = pgContainer.dbosConfig();
    var wfid = UUID.randomUUID().toString();

    try (var app = launch(config.withAppVersion("v1"))) {
      app.dbos()
          .registerQueue(
              queueName,
              new QueueOptions().withConcurrency(1),
              QueueConflictResolution.ALWAYS_UPDATE);
      var handle =
          app.dbos()
              .startWorkflow(
                  () -> app.wf().target("v1"), new StartWorkflowOptions(wfid).withQueue(queueName));
      assertEquals("v1", handle.getResult());
    }
    markPending(dataSource, wfid, "dead-executor");

    // A v2 process recovers the dead executor's v1 workflow, freeing the queue's only slot
    try (var app = launch(config.withAppVersion("v2"))) {
      var dbos = app.dbos();
      dbos.registerQueue(
          queueName, new QueueOptions().withConcurrency(1), QueueConflictResolution.ALWAYS_UPDATE);
      var sysdb = DBOSTestAccess.getSystemDatabase(dbos);
      assertEquals(1, sysdb.countPendingQueueWorkflows(queueName));
      var handles = dbos.recoverWorkflows(List.of("dead-executor"));
      assertEquals(List.of(wfid), handles.stream().map(WorkflowHandle::workflowId).toList());
      assertEquals(0, sysdb.countPendingQueueWorkflows(queueName));

      // v2 runs its own work but skips the older v1 workflow ahead of it
      var v2Handle =
          dbos.startWorkflow(
              () -> app.wf().target("v2"), new StartWorkflowOptions().withQueue(queueName));
      assertEquals("v2", v2Handle.getResult());
      var stat = dbos.getWorkflowStatus(wfid).orElseThrow();
      assertEquals(WorkflowState.ENQUEUED, stat.status());
      assertEquals("v1", stat.appVersion());
    }

    // A v1 process runs it
    try (var app = launch(config.withAppVersion("v1"))) {
      app.dbos()
          .registerQueue(
              queueName,
              new QueueOptions().withConcurrency(1),
              QueueConflictResolution.ALWAYS_UPDATE);
      assertEquals("v1", app.dbos().retrieveWorkflow(wfid).getResult());
    }
  }

  @Test
  void recoveryAppVersion() throws Exception {
    var executorId = "recovery-appversion-executor";
    var config = pgContainer.dbosConfig().withExecutorId(executorId);
    var wfid = UUID.randomUUID().toString();

    try (var app = launch(config.withAppVersion("v1"))) {
      try (var id = new WorkflowOptions(wfid).setContext()) {
        assertEquals("x", app.wf().target("x"));
      }
    }
    markPending(dataSource, wfid, executorId);

    try (var app = launch(config.withAppVersion("v2"))) {
      var dbos = app.dbos();

      // Recovery at launch covers only its own version, so the old workflow is still pending
      var pending = DBUtils.getWorkflowRow(dataSource, wfid);
      assertEquals(WorkflowState.PENDING.name(), pending.status());
      assertEquals(executorId, pending.executorId());

      // The recovery Conductor and the admin endpoint run re-enqueues it on its own version,
      // which this process does not run
      var recovered =
          DBOSTestAccess.getDbosExecutor(dbos).recoverPendingWorkflows(List.of(executorId), null);
      assertEquals(List.of(wfid), recovered);
      var requeued = dbos.getWorkflowStatus(wfid).orElseThrow();
      assertEquals(WorkflowState.ENQUEUED, requeued.status());
      assertEquals("v1", requeued.appVersion());

      // And so does Conductor's entry point
      markPending(dataSource, wfid, executorId);
      var engine =
          new DBOSEnterpriseEngine(
              DBOSTestAccess.getDbosExecutor(dbos), DBOSTestAccess.getSystemDatabase(dbos));
      engine.recoverPendingWorkflows(List.of(executorId));
      requeued = dbos.getWorkflowStatus(wfid).orElseThrow();
      assertEquals(WorkflowState.ENQUEUED, requeued.status());
      assertEquals("v1", requeued.appVersion());
    }
  }

  @Test
  void recoverWorkflowsReportsEveryNamedExecutor() throws Exception {
    try (var app = launch(pgContainer.dbosConfig())) {
      var dbos = app.dbos();
      var first = UUID.randomUUID().toString();
      var second = UUID.randomUUID().toString();
      try (var id = new WorkflowOptions(first).setContext()) {
        app.wf().target("1");
      }
      try (var id = new WorkflowOptions(second).setContext()) {
        app.wf().target("2");
      }

      // Every named executor's workflows are returned, not only the first one's
      markPending(dataSource, first, "dead-executor-1");
      markPending(dataSource, second, "dead-executor-2");
      var handles = dbos.recoverWorkflows(List.of("dead-executor-1", "dead-executor-2"));
      assertEquals(
          List.of(first, second).stream().sorted().toList(),
          handles.stream().map(WorkflowHandle::workflowId).sorted().toList());
      assertEquals("1", dbos.retrieveWorkflow(first).getResult());
      assertEquals("2", dbos.retrieveWorkflow(second).getResult());

      // A duplicated executor ID returns each workflow once
      markPending(dataSource, first, "dead-executor-1");
      handles = dbos.recoverWorkflows(List.of("dead-executor-1", "dead-executor-1"));
      assertEquals(List.of(first), handles.stream().map(WorkflowHandle::workflowId).toList());
      assertEquals("1", dbos.retrieveWorkflow(first).getResult());
    }
  }

  @Test
  void aFailedReenqueueFailsTheCallAndMovesNothing() throws Exception {
    try (var app = launch(pgContainer.dbosConfig())) {
      var dbos = app.dbos();
      var first = UUID.randomUUID().toString();
      var second = UUID.randomUUID().toString();
      try (var id = new WorkflowOptions(first).setContext()) {
        app.wf().target("1");
      }
      try (var id = new WorkflowOptions(second).setContext()) {
        app.wf().target("2");
      }
      markPending(dataSource, first, "refused-executor-1");
      markPending(dataSource, second, "refused-executor-2");

      // The re-enqueue of the second executor's workflow fails in the database
      try {
        try (var conn = dataSource.getConnection();
            var stmt = conn.createStatement()) {
          stmt.execute(
              """
              CREATE OR REPLACE FUNCTION dbos.refuse_recovery() RETURNS trigger AS $$
              BEGIN
                IF (NEW).status = 'ENQUEUED' AND (OLD).executor_id = 'refused-executor-2' THEN
                  RAISE EXCEPTION 'refused by test';
                END IF;
                RETURN NEW;
              END;
              $$ LANGUAGE plpgsql""");
          stmt.execute(
              "CREATE TRIGGER refuse_recovery BEFORE UPDATE ON dbos.workflow_status"
                  + " FOR EACH ROW EXECUTE FUNCTION dbos.refuse_recovery()");
        }
        var thrown =
            assertThrows(
                RuntimeException.class,
                () -> dbos.recoverWorkflows(List.of("refused-executor-1", "refused-executor-2")));
        var messages = new StringBuilder();
        for (Throwable t = thrown; t != null; t = t.getCause()) {
          messages.append(t.getMessage()).append('\n');
        }
        assertTrue(messages.toString().contains("refused by test"), messages.toString());
      } finally {
        try (var conn = dataSource.getConnection();
            var stmt = conn.createStatement()) {
          stmt.execute("DROP TRIGGER IF EXISTS refuse_recovery ON dbos.workflow_status");
          stmt.execute("DROP FUNCTION IF EXISTS dbos.refuse_recovery()");
        }
      }

      // Nothing moved: both rows are still PENDING on their dead executors
      var firstRow = DBUtils.getWorkflowRow(dataSource, first);
      assertEquals(WorkflowState.PENDING.name(), firstRow.status());
      assertEquals("refused-executor-1", firstRow.executorId());
      var secondRow = DBUtils.getWorkflowRow(dataSource, second);
      assertEquals(WorkflowState.PENDING.name(), secondRow.status());
      assertEquals("refused-executor-2", secondRow.executorId());
    }
  }
}
