package dev.dbos.transact.execution;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.spi.SuspendBackend;

import java.time.Duration;
import java.util.List;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.Test;

/** getResult with suspend is refused without suspend mode, then on CockroachDB, in that order. */
class ResultSuspendRefusalTest {

  private static final SuspendBackend BACKEND =
      new SuspendBackend() {
        @Override
        public @Nullable Object recvSuspend(
            String workflowId,
            int stepId,
            int timeoutStepId,
            @Nullable String topic,
            Duration timeout,
            String ownerXid) {
          throw new UnsupportedOperationException();
        }

        @Override
        public Duration sleepSuspend(
            String workflowId, int functionId, Duration duration, String ownerXid) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void resultSuspend(
            String workflowId, List<String> awaitedWorkflowIds, String ownerXid) {
          throw new UnsupportedOperationException();
        }

        @Override
        public void transitionSuspendedWorkflows() {}
      };

  @Test
  void getResultWithSuspendIsRefusedOnCockroachDB() {
    var cockroach =
        assertThrows(
            IllegalStateException.class,
            () -> DBOSExecutor.requireResultSuspendBackend(BACKEND, true));
    assertTrue(
        cockroach.getMessage().contains("getResult with suspend is not supported on CockroachDB"),
        cockroach.getMessage());

    // Without suspend mode, that refusal comes first, wherever the database.
    for (var isCockroach : List.of(true, false)) {
      var off =
          assertThrows(
              IllegalStateException.class,
              () -> DBOSExecutor.requireResultSuspendBackend(null, isCockroach));
      assertTrue(off.getMessage().contains("requires suspend mode"), off.getMessage());
    }

    assertSame(BACKEND, DBOSExecutor.requireResultSuspendBackend(BACKEND, false));
  }
}
