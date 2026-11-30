package dev.dbos.transact.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.context.WorkflowOptions;
import dev.dbos.transact.json.DBOSJavaSerializer;
import dev.dbos.transact.json.JsonUtility;
import dev.dbos.transact.utils.DBUtils;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.utils.WorkflowStatusBuilder;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * A status this version does not know, such as one a newer version wrote, reads as {@link
 * WorkflowState#UNKNOWN} instead of failing the read, and is left as stored.
 */
class UnknownWorkflowStatusTest {

  private static final String NEWER = "SOMETHING_NEWER";

  public interface SimpleService {
    String work();
  }

  public static class SimpleServiceImpl implements SimpleService {
    @Override
    @Workflow
    public String work() {
      return "done";
    }
  }

  @AutoClose final PgContainer pgContainer = new PgContainer();
  @AutoClose DBOS dbos;
  @AutoClose HikariDataSource dataSource;
  SimpleService proxy;

  @BeforeEach
  void beforeEach() {
    dataSource = pgContainer.dataSource();
    dbos = new DBOS(pgContainer.dbosConfig());
    proxy = dbos.registerProxy(SimpleService.class, new SimpleServiceImpl());
    dbos.launch();
  }

  /** Runs a workflow, then gives its row a status this version does not know. */
  private String workflowWithNewerStatus() throws Exception {
    var workflowId = "newer-status";
    try (var _o = new WorkflowOptions(workflowId).setContext()) {
      assertEquals("done", proxy.work());
    }
    DBUtils.setWorkflowState(dataSource, workflowId, NEWER);
    return workflowId;
  }

  @Test
  void decodesAnUnknownStatusValue() {
    assertEquals(WorkflowState.SUSPENDED, WorkflowState.fromStatusValue("SUSPENDED"));
    assertEquals(WorkflowState.UNKNOWN, WorkflowState.fromStatusValue(NEWER));
    // UNKNOWN is never written, so a stored "UNKNOWN" is just another status this version lacks.
    assertEquals(WorkflowState.UNKNOWN, WorkflowState.fromStatusValue("UNKNOWN"));
    // Statuses are stored in upper case, so another spelling is not one this version knows.
    assertEquals(WorkflowState.UNKNOWN, WorkflowState.fromStatusValue("success"));
    assertFalse(WorkflowState.UNKNOWN.isActive());
    assertFalse(WorkflowState.UNKNOWN.isTerminal());
    // Every other state is exactly one of the two.
    for (var state : WorkflowState.values()) {
      if (state != WorkflowState.UNKNOWN) {
        assertTrue(state.isActive() != state.isTerminal(), state.name());
      }
    }
    assertFalse(WorkflowState.activeStates().contains(WorkflowState.UNKNOWN));
    assertFalse(WorkflowState.knownNames().contains("UNKNOWN"));
  }

  @Test
  void listsAndReadsAWorkflowWithAnUnknownStatus() throws Exception {
    var workflowId = workflowWithNewerStatus();

    var status = dbos.getWorkflowStatus(workflowId).orElseThrow();
    assertEquals(WorkflowState.UNKNOWN, status.status());
    assertEquals(NEWER, status.unknownStatus());

    var listed = dbos.listWorkflows(new ListWorkflowsInput().withWorkflowIds(workflowId));
    assertEquals(1, listed.size());
    assertEquals(WorkflowState.UNKNOWN, listed.get(0).status());
    assertEquals(NEWER, listed.get(0).unknownStatus());

    // A status this version knows has no unknownStatus.
    try (var _o = new WorkflowOptions("known-status").setContext()) {
      proxy.work();
    }
    assertNull(dbos.getWorkflowStatus("known-status").orElseThrow().unknownStatus());
  }

  @Test
  void onlyAnUnknownStatusCarriesUnknownStatus() {
    var builder = new WorkflowStatusBuilder("wf");
    assertEquals(NEWER, builder.status(NEWER).build().unknownStatus());
    assertNull(builder.status(WorkflowState.SUCCESS).build().unknownStatus());
    // UNKNOWN without the status it stands for is allowed: whoever built it did not know either.
    assertNull(builder.status(WorkflowState.UNKNOWN).build().unknownStatus());
    assertThrows(
        IllegalArgumentException.class,
        () -> builder.status(WorkflowState.SUCCESS).unknownStatus(NEWER).build());
  }

  @Test
  void filtersByAnUnknownStatus() throws Exception {
    var workflowId = workflowWithNewerStatus();

    assertEquals(
        List.of(workflowId),
        ids(dbos.listWorkflows(new ListWorkflowsInput().withStatus(WorkflowState.UNKNOWN))));
    assertEquals(
        List.of(),
        ids(dbos.listWorkflows(new ListWorkflowsInput().withStatus(WorkflowState.SUCCESS))));
    // UNKNOWN combines with known states: a workflow matching any of them is listed.
    assertEquals(
        List.of(workflowId),
        ids(
            dbos.listWorkflows(
                new ListWorkflowsInput()
                    .withStatus(WorkflowState.ERROR, WorkflowState.UNKNOWN)
                    .withWorkflowIds(workflowId))));
  }

  @Test
  void waitsOnAWorkflowWithAnUnknownStatus() throws Exception {
    var workflowId = workflowWithNewerStatus();

    // The result wait doesn't throw on the status, and doesn't take it as finished: it keeps
    // polling, and returns once the row reads as finished.
    var result =
        CompletableFuture.supplyAsync(
            () -> {
              try {
                return dbos.<String, RuntimeException>retrieveWorkflow(workflowId).getResult();
              } catch (Exception e) {
                throw new RuntimeException(e);
              }
            });
    assertThrows(TimeoutException.class, () -> result.get(1, TimeUnit.SECONDS));
    // Another spelling of a known status is unknown here too, as it is to every other reader.
    DBUtils.setWorkflowState(dataSource, workflowId, "success");
    assertThrows(TimeoutException.class, () -> result.get(1, TimeUnit.SECONDS));
    DBUtils.setWorkflowState(dataSource, workflowId, WorkflowState.SUCCESS.name());
    assertEquals("done", result.get(10, TimeUnit.SECONDS));
  }

  @Test
  void aQueuesOnlyListingNamingAStatusSkipsTheActiveDefault() throws Exception {
    var workflowId = workflowWithNewerStatus();
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "UPDATE dbos.workflow_status SET queue_name = 'some-queue' WHERE workflow_uuid = ?")) {
      stmt.setString(1, workflowId);
      assertEquals(1, stmt.executeUpdate());
    }

    // Without a status filter, a queues-only listing lists only active workflows.
    assertEquals(List.of(), ids(dbos.listWorkflows(new ListWorkflowsInput().withQueuesOnly(true))));
    assertEquals(
        List.of(workflowId),
        ids(
            dbos.listWorkflows(
                new ListWorkflowsInput().withQueuesOnly(true).withStatus(WorkflowState.UNKNOWN))));
  }

  @Test
  void refusesToRewindAWorkflowWithAnUnknownStatus() throws Exception {
    var workflowId = workflowWithNewerStatus();

    var refused =
        assertThrows(IllegalStateException.class, () -> dbos.rewindWorkflow(workflowId, 0));
    assertTrue(refused.getMessage().contains(workflowId), refused.getMessage());
    assertEquals(NEWER, DBUtils.getWorkflowRow(dataSource, workflowId).status());
  }

  @Test
  void jsonWritesAnUnknownStatusAsUnknown() {
    var status = new WorkflowStatusBuilder("wf").status(NEWER).build();
    assertEquals(WorkflowState.UNKNOWN, status.status());

    var tree = JsonUtility.MAPPER.valueToTree(status);
    assertEquals("UNKNOWN", tree.get("status").asString());
    assertEquals(NEWER, tree.get("unknownStatus").asString());
    assertEquals(status, JsonUtility.fromJson(JsonUtility.toJson(status), WorkflowStatus.class));

    var serialized = DBOSJavaSerializer.INSTANCE.serialize(status);
    assertEquals(status, DBOSJavaSerializer.INSTANCE.deserialize(serialized));

    // JSON naming a status this version does not know reads as UNKNOWN, without the name, as
    // JSON from before unknownStatus carries none.
    var newer =
        JsonUtility.fromJson(
            "{\"workflowId\":\"wf\",\"status\":\"%s\"}".formatted(NEWER), WorkflowStatus.class);
    assertEquals(WorkflowState.UNKNOWN, newer.status());
    assertNull(newer.unknownStatus());
  }

  @Test
  void jsonFromEarlierVersionsReadsAsTheStatusItNames() {
    // 1.3 wrote a known status alone.
    var earlier =
        JsonUtility.fromJson("{\"workflowId\":\"wf\",\"status\":\"ERROR\"}", WorkflowStatus.class);
    assertEquals(WorkflowState.ERROR, earlier.status());
    assertNull(earlier.unknownStatus());

    // Builds before unknownStatus wrote the stored status beside it as statusValue, which reads
    // as an unknown property and is ignored.
    var withStatusValue =
        JsonUtility.fromJson(
            "{\"workflowId\":\"wf\",\"status\":\"ERROR\",\"statusValue\":\"ERROR\"}",
            WorkflowStatus.class);
    assertEquals(WorkflowState.ERROR, withStatusValue.status());
    assertNull(withStatusValue.unknownStatus());

    // The 1.3 constructor gives no unknownStatus.
    var fromTheEarlierConstructor =
        new WorkflowStatus(
            "wf",
            WorkflowState.ERROR,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null,
            null);
    assertNull(fromTheEarlierConstructor.unknownStatus());
  }

  @Test
  void jsonNamingAKnownStatusAsUnknownDoesNotRead() {
    assertThrows(
        RuntimeException.class,
        () ->
            JsonUtility.fromJson(
                "{\"workflowId\":\"wf\",\"status\":\"ERROR\",\"unknownStatus\":\"ERROR\"}",
                WorkflowStatus.class));
  }

  private static List<String> ids(List<WorkflowStatus> statuses) {
    return statuses.stream().map(WorkflowStatus::workflowId).toList();
  }
}
