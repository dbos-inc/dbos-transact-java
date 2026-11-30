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
}
