package dev.dbos.transact.exceptions;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.util.List;

import org.junit.jupiter.api.Test;

class DBOSWorkflowSuspendedExceptionTest {

  @Test
  void theSuspendedErrorNamesTheAwaitedWorkflow() {
    var one = new DBOSWorkflowSuspendedException("w", null, List.of("a"));
    assertEquals("Workflow w suspended awaiting the result of workflow a", one.getMessage());
    assertEquals(List.of("a"), one.awaitedWorkflowIds());
    assertNull(one.topic());

    var several = new DBOSWorkflowSuspendedException("w", null, List.of("a", "b"));
    assertEquals("Workflow w suspended awaiting the first of 2 workflows", several.getMessage());
    assertEquals(List.of("a", "b"), several.awaitedWorkflowIds());

    // A recv or a sleep awaits no workflow.
    assertEquals(List.of(), new DBOSWorkflowSuspendedException("w", "t").awaitedWorkflowIds());
    assertEquals(
        "Workflow w suspended sleeping",
        new DBOSWorkflowSuspendedException("w", null).getMessage());
  }
}
