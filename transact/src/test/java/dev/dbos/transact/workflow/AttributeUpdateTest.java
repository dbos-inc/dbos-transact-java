package dev.dbos.transact.workflow;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.StartWorkflowOptions;
import dev.dbos.transact.exceptions.DBOSNonExistentWorkflowsException;
import dev.dbos.transact.internal.DBOSEnterpriseEngine;
import dev.dbos.transact.spi.EnterpriseEngine;
import dev.dbos.transact.utils.PgContainer;

import java.math.BigInteger;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Attribute Updates of a batch of workflows through the enterprise contract: set keys are written,
 * remove keys deleted, and every other key kept. Results are read back through the public API.
 */
public class AttributeUpdateTest {

  @AutoClose final PgContainer pgContainer = new PgContainer();
  @AutoClose DBOS dbos;

  private AttributesService proxy;
  private EnterpriseEngine engine;

  @BeforeEach
  void beforeEach() {
    dbos = new DBOS(pgContainer.dbosConfig());
    var impl = new AttributesServiceImpl();
    proxy = dbos.registerProxy(AttributesService.class, impl);
    impl.setProxy(proxy);
    impl.setDbos(dbos);
    dbos.launch();
    engine =
        new DBOSEnterpriseEngine(
            DBOSTestAccess.getDbosExecutor(dbos), DBOSTestAccess.getSystemDatabase(dbos));
  }

  // Runs noopWorkflow to completion with the given attributes, or none, and returns its ID.
  private String start(@Nullable Map<String, Object> attributes) throws Exception {
    var options = new StartWorkflowOptions();
    if (attributes != null) {
      options = options.withAttributes(attributes);
    }
    var handle = dbos.startWorkflow(() -> proxy.noopWorkflow(), options);
    handle.getResult();
    return handle.workflowId();
  }

  private @Nullable Map<String, Object> attributesOf(String workflowId) {
    return dbos.retrieveWorkflow(workflowId).getStatus().attributes();
  }

  private void update(List<String> workflowIds, Map<String, Object> set, List<String> remove) {
    engine.updateWorkflowAttributes(workflowIds, set, true, remove);
  }

  /** A map that, unlike Map.of, keeps its order and takes null values. */
  private static Map<String, Object> map(Object... keysAndValues) {
    var m = new LinkedHashMap<String, Object>();
    for (int i = 0; i < keysAndValues.length; i += 2) {
      m.put((String) keysAndValues[i], keysAndValues[i + 1]);
    }
    return m;
  }

  @Test
  public void setsAndRemovesKeys() throws Exception {
    var first =
        start(
            map("customer", "acme", "stale", 1, "nested", map("old", 1), "dbos.reserved", "kept"));
    var second = start(map("stale", 2, "region", "eu"));
    var untouched = start(null);

    // A duplicate ID counts once, and removing a key a workflow lacks is no error.
    update(
        List.of(first, second, first),
        map("nested", map("new", 2), "nullable", null),
        List.of("stale", "absent"));
    assertEquals(
        map("customer", "acme", "nested", map("new", 2), "nullable", null, "dbos.reserved", "kept"),
        attributesOf(first));
    assertEquals(
        map("region", "eu", "nested", map("new", 2), "nullable", null), attributesOf(second));
    assertNull(attributesOf(untouched));

    // Removing the last key leaves an empty map, not null.
    update(List.of(second), map(), List.of("region", "nested", "nullable"));
    assertEquals(map(), attributesOf(second));
  }

  @Test
  public void refusesTheWholeBatchIfAWorkflowIsMissing() throws Exception {
    var existing = start(map("customer", "acme"));

    // An ID may hold the separator the message joins IDs with.
    var missing = List.of("missing, " + UUID.randomUUID(), UUID.randomUUID().toString());
    var thrown =
        assertThrows(
            DBOSNonExistentWorkflowsException.class,
            () ->
                update(
                    List.of(missing.get(0), existing, missing.get(1), missing.get(0)),
                    map("tier", 1),
                    List.of("customer")));
    assertEquals(missing, thrown.missingWorkflowIds());
    assertEquals(map("customer", "acme"), attributesOf(existing));
  }

  @Test
  public void refusesSettingAndRemovingAKey() throws Exception {
    var workflowId = start(map("customer", "acme"));

    var thrown =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                update(
                    List.of(workflowId), map("customer", "bigco", "tier", 1), List.of("customer")));
    assertTrue(thrown.getMessage().contains("customer"));
    assertEquals(map("customer", "acme"), attributesOf(workflowId));
  }

  @Test
  public void removingRequiresMerge() throws Exception {
    var workflowId = start(map("customer", "acme"));

    var thrown =
        assertThrows(
            IllegalArgumentException.class,
            () ->
                engine.updateWorkflowAttributes(
                    List.of(workflowId), map(), false, List.of("customer")));
    assertTrue(thrown.getMessage().contains("requires merge"));
    assertThrows(
        IllegalArgumentException.class,
        () -> engine.updateWorkflowAttributes(List.of(workflowId), null, true, List.of()));
    assertEquals(map("customer", "acme"), attributesOf(workflowId));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "a\"b", "é", "a\\b", "", "a.b", "a[0]", "$", "a'b", "{a}", "日本", "😀", "a\nb", "dbos.x"
      })
  public void setsAndRemovesAnyKey(String key) throws Exception {
    var workflowId = start(map("keep", true));

    update(List.of(workflowId), map(key, 1), List.of());
    assertEquals(map("keep", true, key, 1), attributesOf(workflowId));
    update(List.of(workflowId), map(key, 2), List.of());
    assertEquals(map("keep", true, key, 2), attributesOf(workflowId));
    update(List.of(workflowId), map("other", 3), List.of("absent"));
    assertEquals(map("keep", true, key, 2, "other", 3), attributesOf(workflowId));
    update(List.of(workflowId), map(), List.of(key));
    assertEquals(map("keep", true, "other", 3), attributesOf(workflowId));
  }

  @Test
  public void preservesValuesOfEveryJsonType() throws Exception {
    // Map.equals tells true from 1 and 1 from 1.0, which JSON would not.
    var values =
        map(
            "null",
            null,
            "true",
            true,
            "false",
            false,
            "integer",
            BigInteger.TWO.pow(70).add(BigInteger.ONE),
            "float",
            0.1 + 0.2,
            "whole float",
            1.0,
            "text",
            "it's \"quoted\" \\ é\n",
            "json text",
            "{\"a\": 1}",
            "list",
            java.util.Arrays.asList(1, "two", null, true, map("a", 0.1 + 0.2)),
            "object",
            map("a", map("b", null), "c\"d", List.of(false)),
            "empty list",
            List.of(),
            "empty object",
            map());
    var kept = start(values);
    var written = start(null);

    update(List.of(kept), map("new", 1), List.of("absent"));
    update(List.of(written), values, List.of());

    assertEquals(values, attributesOf(written));
    var expected = new LinkedHashMap<>(values);
    expected.put("new", 1);
    assertEquals(expected, attributesOf(kept));
  }

  // Stores attributes the API would refuse or write differently, such as SQL NULL or a JSON array.
  private void storeAttributes(String workflowId, @Nullable String json) throws SQLException {
    try (var ds = pgContainer.dataSource();
        var conn = ds.getConnection();
        var stmt =
            conn.prepareStatement(
                "UPDATE dbos.workflow_status SET attributes = ?::jsonb WHERE workflow_uuid = ?")) {
      stmt.setString(1, json);
      stmt.setString(2, workflowId);
      assertEquals(1, stmt.executeUpdate());
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"<SQL NULL>", "null", "[1, 2]", "\"text\"", "3", "true"})
  public void treatsAttributesThatAreNotAnObjectAsEmpty(String stored) throws Exception {
    var json = stored.equals("<SQL NULL>") ? null : stored;
    var workflowId = start(null);

    storeAttributes(workflowId, json);
    update(List.of(workflowId), map("a", 1), List.of("b"));
    assertEquals(map("a", 1), attributesOf(workflowId));

    storeAttributes(workflowId, json);
    update(List.of(workflowId), map(), List.of("b"));
    assertEquals(map(), attributesOf(workflowId));
  }

  private Set<String> matchedIds(Map<String, Object> attributes) {
    return dbos.listWorkflows(new ListWorkflowsInput().withAttributes(attributes)).stream()
        .map(WorkflowStatus::workflowId)
        .collect(Collectors.toSet());
  }

  @Test
  public void updatedAttributesAreFilterable() throws Exception {
    var ids =
        List.of(start(map("stale", true)), start(map("stale", true)), start(map("stale", true)));

    update(ids.subList(0, 2), map("ticket", "INC-412", "note", null), List.of("stale"));
    assertEquals(Set.copyOf(ids.subList(0, 2)), matchedIds(map("ticket", "INC-412")));
    assertEquals(Set.copyOf(ids.subList(0, 2)), matchedIds(map("note", null)));
    assertEquals(Set.of(ids.get(2)), matchedIds(map("stale", true)));
  }

  @Test
  public void concurrentUpdatesEachKeepTheOthersKeys() throws Exception {
    var old = new LinkedHashMap<String, Object>();
    IntStream.range(0, 8).forEach(i -> old.put("old" + i, i));
    var ids = List.of(start(old), start(old));

    // Each update names both workflows, so concurrent ones contend for the same rows.
    var pool = Executors.newFixedThreadPool(8);
    try {
      var futures =
          IntStream.range(0, 8)
              .mapToObj(i -> pool.submit(() -> update(ids, map("new" + i, i), List.of("old" + i))))
              .toList();
      for (Future<?> future : futures) {
        future.get();
      }
    } finally {
      pool.shutdownNow();
    }

    var expected = new LinkedHashMap<String, Object>();
    IntStream.range(0, 8).forEach(i -> expected.put("new" + i, i));
    for (var id : ids) {
      assertEquals(expected, attributesOf(id));
    }
  }
}
