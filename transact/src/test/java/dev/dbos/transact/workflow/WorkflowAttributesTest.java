package dev.dbos.transact.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSClient;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.EnqueueOptions;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.context.WorkflowOptions;
import dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException;
import dev.dbos.transact.exceptions.DBOSNonExistentWorkflowsException;
import dev.dbos.transact.utils.PgContainer;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests for custom workflow attributes (see py-transact PR #720). */
public class WorkflowAttributesTest {

  @AutoClose final PgContainer pgContainer = new PgContainer();

  DBOSConfig dbosConfig;
  @AutoClose DBOS dbos;
  @AutoClose HikariDataSource dataSource;

  static final String ATTR_QUEUE = "attr-queue";

  private AttributesService proxy;

  @BeforeEach
  void beforeEach() {
    dbosConfig = pgContainer.dbosConfig().withAppVersion("v1.0.0");
    dbos = new DBOS(dbosConfig);
    dataSource = pgContainer.dataSource();

    var impl = new AttributesServiceImpl();
    proxy = dbos.registerProxy(AttributesService.class, impl);
    impl.setProxy(proxy);
    impl.setDbos(dbos);

    dbos.launch();
    dbos.registerQueue(ATTR_QUEUE, new QueueOptions());
  }

  @Test
  public void directInvocation() {
    var wfid = UUID.randomUUID().toString();
    Map<String, Object> attributes = Map.of("customer", "acme", "tier", 3);

    String childId;
    try (var a = new WorkflowOptions().withAttributes(attributes).setContext()) {
      try (var w = new WorkflowOptions(wfid).setContext()) {
        childId = proxy.parentWorkflow();
      }
    }

    assertEquals(attributes, dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());

    // Child workflows do not inherit their parent's attributes
    assertNull(dbos.listWorkflows(new ListWorkflowsInput(childId)).get(0).attributes());

    // Workflows started outside the block have no attributes
    var wfidNoAttrs = UUID.randomUUID().toString();
    try (var w = new WorkflowOptions(wfidNoAttrs).setContext()) {
      proxy.parentWorkflow();
    }
    assertNull(dbos.listWorkflows(new ListWorkflowsInput(wfidNoAttrs)).get(0).attributes());
  }

  @Test
  public void startWorkflowNestedBlocks() throws Exception {
    // Nested blocks override and restore attributes
    WorkflowHandle<Void, RuntimeException> innerHandle;
    WorkflowHandle<Void, RuntimeException> outerHandle;

    try (var outer =
        new WorkflowOptions().withAttributes(Map.of("region", "us-east-1")).setContext()) {
      try (var inner =
          new WorkflowOptions().withAttributes(Map.of("region", "eu-west-1")).setContext()) {
        innerHandle = dbos.startWorkflow(() -> proxy.noopWorkflow());
      }
      outerHandle = dbos.startWorkflow(() -> proxy.noopWorkflow());
    }

    innerHandle.getResult();
    outerHandle.getResult();
    assertEquals(Map.of("region", "eu-west-1"), innerHandle.getStatus().attributes());
    assertEquals(Map.of("region", "us-east-1"), outerHandle.getStatus().attributes());
  }

  @Test
  public void enqueue() throws Exception {
    Map<String, Object> attributes = Map.of("source", "queue");
    WorkflowHandle<Integer, RuntimeException> handle;
    try (var a = new WorkflowOptions().withAttributes(attributes).setContext()) {
      handle =
          dbos.startWorkflow(
              () -> proxy.queuedWorkflow(5), new StartWorkflowOptions().withQueue(ATTR_QUEUE));
    }
    assertEquals(5, handle.getResult());
    assertEquals(attributes, handle.getStatus().attributes());
  }

  @Test
  public void startWorkflowOptions() throws Exception {
    // Attributes set on StartWorkflowOptions are recorded.
    var handle =
        dbos.startWorkflow(
            () -> proxy.noopWorkflow(),
            new StartWorkflowOptions().withAttributes(Map.of("source", "options")));
    handle.getResult();
    assertEquals(Map.of("source", "options"), handle.getStatus().attributes());
  }

  @Test
  public void emptyMapRecordedAsNull() throws Exception {
    // An empty attributes map is normalized to null on write (single representation of "none").
    var handle =
        dbos.startWorkflow(
            () -> proxy.noopWorkflow(), new StartWorkflowOptions().withAttributes(Map.of()));
    handle.getResult();
    assertNull(handle.getStatus().attributes());
  }

  @Test
  public void emptyMapOnOptionsClearsContext() throws Exception {
    // An empty map on StartWorkflowOptions overrides (clears) the context attributes, and is
    // recorded as null rather than {}.
    WorkflowHandle<Void, RuntimeException> handle;
    try (var a = new WorkflowOptions().withAttributes(Map.of("source", "context")).setContext()) {
      handle =
          dbos.startWorkflow(
              () -> proxy.noopWorkflow(), new StartWorkflowOptions().withAttributes(Map.of()));
    }
    handle.getResult();
    assertNull(handle.getStatus().attributes());
  }

  @Test
  public void updateToEmptyMapClears() throws Exception {
    var wfid = UUID.randomUUID().toString();
    try (var a = new WorkflowOptions().withAttributes(Map.of("customer", "acme")).setContext()) {
      try (var w = new WorkflowOptions(wfid).setContext()) {
        proxy.noopWorkflow();
      }
    }
    // Updating to an empty map clears the attributes (stored as null), like passing null.
    dbos.updateWorkflowAttributes(wfid, Map.of());
    assertNull(dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());
  }

  @Test
  public void startWorkflowOptionsOverridesContext() throws Exception {
    // Attributes on StartWorkflowOptions take precedence over the context attributes.
    WorkflowHandle<Void, RuntimeException> handle;
    try (var a = new WorkflowOptions().withAttributes(Map.of("source", "context")).setContext()) {
      handle =
          dbos.startWorkflow(
              () -> proxy.noopWorkflow(),
              new StartWorkflowOptions().withAttributes(Map.of("source", "options")));
    }
    handle.getResult();
    assertEquals(Map.of("source", "options"), handle.getStatus().attributes());
  }

  @Test
  public void fork() throws Exception {
    var wfid = UUID.randomUUID().toString();
    Map<String, Object> attributes = Map.of("customer", "acme");
    try (var a = new WorkflowOptions().withAttributes(attributes).setContext()) {
      try (var w = new WorkflowOptions(wfid).setContext()) {
        proxy.noopWorkflow();
      }
    }

    var forkedHandle = dbos.forkWorkflow(wfid, 1);
    forkedHandle.getResult();
    assertEquals(attributes, forkedHandle.getStatus().attributes());
  }

  @Test
  public void client() throws Exception {
    // Enqueue to a queue nothing consumes; the workflow stays ENQUEUED, which is enough to
    // check the attributes recorded at creation.
    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    try (DBOSClient cl = pgContainer.dbosClient()) {
      var options =
          new EnqueueOptions("client_workflow", QueueName.of(ATTR_QUEUE))
              .withAttributes(Map.of("source", "client"));
      var handle = cl.enqueueWorkflow(options, new Object[] {1});
      assertEquals(
          Map.of("source", "client"),
          cl.getWorkflowStatus(handle.workflowId()).orElseThrow().attributes());
    } finally {
      qs.unpause();
    }
  }

  @Test
  public void listFilter() throws Exception {
    Map<String, Object> a1 = new LinkedHashMap<>();
    a1.put("customer", "acme");
    a1.put("tier", 1);
    a1.put("beta", true);
    a1.put("note", null);

    Map<String, Object> a2 = new LinkedHashMap<>();
    a2.put("customer", "bigco");
    a2.put("tier", 2);
    a2.put("meta", Map.of("region", "us-east-1"));

    String id1;
    String id2;
    try (var a = new WorkflowOptions().withAttributes(a1).setContext()) {
      var h1 = dbos.startWorkflow(() -> proxy.attrWorkflow());
      id1 = h1.workflowId();
      h1.getResult();
    }
    try (var a = new WorkflowOptions().withAttributes(a2).setContext()) {
      var h2 = dbos.startWorkflow(() -> proxy.attrWorkflow());
      id2 = h2.workflowId();
      h2.getResult();
    }

    // Single key
    assertEquals(Set.of(id1), matchedIds(Map.of("customer", "acme")));
    // Multiple keys AND together
    assertEquals(Set.of(id2), matchedIds(Map.of("customer", "bigco", "tier", 2)));
    // Value mismatch on one key matches nothing
    assertEquals(Set.of(), matchedIds(Map.of("customer", "acme", "tier", 2)));
    // Non-string value types
    assertEquals(Set.of(id1), matchedIds(Map.of("tier", 1)));
    assertEquals(Set.of(id1), matchedIds(Map.of("beta", true)));
    assertEquals(Set.of(id1), matchedIds(singletonNullValue("note")));
    assertEquals(Set.of(id2), matchedIds(Map.of("meta", Map.of("region", "us-east-1"))));
    // Workflows without attributes never match
    assertEquals(Set.of(), matchedIds(Map.of("missing", "key")));
  }

  @Test
  public void updateWorkflowAttributes() throws Exception {
    // Update fully replaces the recorded attributes.
    var wfid = UUID.randomUUID().toString();
    try (var a =
        new WorkflowOptions().withAttributes(Map.of("customer", "acme", "tier", 1)).setContext()) {
      try (var w = new WorkflowOptions(wfid).setContext()) {
        proxy.noopWorkflow();
      }
    }
    assertEquals(
        Map.of("customer", "acme", "tier", 1),
        dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());

    dbos.updateWorkflowAttributes(wfid, Map.of("customer", "acme", "tier", 2));
    assertEquals(
        Map.of("customer", "acme", "tier", 2),
        dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());
    // The updated attributes are searchable.
    assertEquals(Set.of(wfid), matchedIds(Map.of("tier", 2)));

    // A workflow created with no attributes can have attributes added.
    var wfidNoAttrs = UUID.randomUUID().toString();
    try (var w = new WorkflowOptions(wfidNoAttrs).setContext()) {
      proxy.noopWorkflow();
    }
    assertNull(dbos.listWorkflows(new ListWorkflowsInput(wfidNoAttrs)).get(0).attributes());
    dbos.updateWorkflowAttributes(wfidNoAttrs, Map.of("added", "later"));
    assertEquals(
        Map.of("added", "later"),
        dbos.listWorkflows(new ListWorkflowsInput(wfidNoAttrs)).get(0).attributes());

    // Passing null clears all attributes.
    dbos.updateWorkflowAttributes(wfid, null);
    assertNull(dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());
  }

  @Test
  public void updateWorkflowAttributesInWorkflow() throws Exception {
    // Updating attributes from within a workflow is recorded as a single step.
    var handle = dbos.startWorkflow(() -> proxy.selfUpdateWorkflow(Map.of("phase", "running")));
    handle.getResult();
    var wfid = handle.workflowId();

    assertEquals(
        Map.of("phase", "running"),
        dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());

    var stepNames =
        dbos.listWorkflowSteps(wfid).stream()
            .map(StepInfo::functionName)
            .collect(Collectors.toList());
    assertEquals(java.util.List.of("DBOS.updateWorkflowAttributes"), stepNames);
  }

  @Test
  public void updateWorkflowAttributesClient() throws Exception {
    var qs = DBOSTestAccess.getQueueService(dbos);
    qs.pause();

    try (DBOSClient cl = pgContainer.dbosClient()) {
      var options =
          new EnqueueOptions("client_workflow", QueueName.of(ATTR_QUEUE))
              .withAttributes(Map.of("source", "client"));
      var handle = cl.enqueueWorkflow(options, new Object[] {1});
      assertEquals(
          Map.of("source", "client"),
          cl.getWorkflowStatus(handle.workflowId()).orElseThrow().attributes());

      cl.updateWorkflowAttributes(handle.workflowId(), Map.of("source", "updated"));
      assertEquals(
          Map.of("source", "updated"),
          cl.getWorkflowStatus(handle.workflowId()).orElseThrow().attributes());

      cl.updateWorkflowAttributes(handle.workflowId(), null);
      assertNull(cl.getWorkflowStatus(handle.workflowId()).orElseThrow().attributes());
    } finally {
      qs.unpause();
    }
  }

  @Test
  public void updateWorkflowAttributesOfMissingWorkflow() throws Exception {
    var missing = UUID.randomUUID().toString();
    var thrown =
        assertThrows(
            DBOSNonExistentWorkflowException.class,
            () -> dbos.updateWorkflowAttributes(missing, Map.of("a", 1)));
    assertEquals(missing, thrown.workflowId());

    try (DBOSClient cl = pgContainer.dbosClient()) {
      assertThrows(
          DBOSNonExistentWorkflowException.class,
          () -> cl.updateWorkflowAttributes(missing, Map.of("a", 1)));
    }
  }

  @Test
  public void updateWorkflowAttributesOfMissingWorkflowInWorkflow() throws Exception {
    // From a workflow the refusal is recorded as the step's error, and the workflow fails with it.
    var missing = UUID.randomUUID().toString();
    var handle = dbos.startWorkflow(() -> proxy.updateOtherWorkflow(missing, Map.of("a", 1)));
    var thrown = assertThrows(DBOSNonExistentWorkflowException.class, handle::getResult);
    assertEquals(missing, thrown.workflowId());
    var steps = dbos.listWorkflowSteps(handle.workflowId());
    assertEquals(
        List.of("DBOS.updateWorkflowAttributes"),
        steps.stream().map(StepInfo::functionName).toList());
    // The recorded error reads back as its own class, with the missing IDs as data.
    var recorded =
        assertInstanceOf(DBOSNonExistentWorkflowsException.class, steps.get(0).error().throwable());
    assertEquals(List.of(missing), recorded.missingWorkflowIds());
  }

  @Test
  public void updateInvalidAttributesRejected() {
    var wfid = UUID.randomUUID().toString();
    try (var w = new WorkflowOptions(wfid).setContext()) {
      proxy.noopWorkflow();
    }
    // A non-JSON-serializable value fails fast on update, leaving attributes unchanged.
    assertThrows(
        IllegalArgumentException.class,
        () -> dbos.updateWorkflowAttributes(wfid, Map.of("bad", new Unserializable())));
    assertNull(dbos.listWorkflows(new ListWorkflowsInput(wfid)).get(0).attributes());
  }

  @Test
  public void invalidFilterAttributesRejected() {
    // A non-JSON-serializable filter value fails fast when building the input, not later in the
    // DAO.
    assertThrows(
        IllegalArgumentException.class,
        () -> new ListWorkflowsInput().withAttributes(Map.of("bad", new Unserializable())));
  }

  @Test
  public void invalidAttributesRejected() {
    // A non-JSON-serializable value fails fast when building the options.
    assertThrows(
        IllegalArgumentException.class,
        () -> new WorkflowOptions().withAttributes(Map.of("bad", new Unserializable())));
  }

  /** A value whose serialization fails: Jackson invokes the getter, which throws. */
  static class Unserializable {
    public String getValue() {
      throw new IllegalStateException("not serializable");
    }
  }

  private Set<String> matchedIds(Map<String, Object> attributes) {
    return dbos.listWorkflows(new ListWorkflowsInput().withAttributes(attributes)).stream()
        .map(WorkflowStatus::workflowId)
        .collect(Collectors.toSet());
  }

  private static Map<String, Object> singletonNullValue(String key) {
    var m = new HashMap<String, Object>();
    m.put(key, null);
    return m;
  }
}
