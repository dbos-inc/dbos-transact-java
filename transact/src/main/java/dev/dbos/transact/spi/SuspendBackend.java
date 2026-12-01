package dev.dbos.transact.spi;

import java.time.Duration;
import java.util.List;

import org.jspecify.annotations.Nullable;

/**
 * Suspend mode for {@code recv}, {@code sleep} and {@code getResult}: a waiting recv, a sleep or a
 * wait for another workflow's result suspends its workflow in the database as SUSPENDED instead of
 * holding a thread and an executor slot. A send on the recv's topic, the recv's timeout, the end of
 * the sleep, or the completion of the awaited workflow makes the workflow due, a background pass
 * re-enqueues it, and the replayed call returns.
 *
 * <p>The send and completion sides belong to DBOS Transact, which wakes a suspended receiver on
 * every send, and the workflows awaiting a result on every completion, whether or not suspend mode
 * is on, so a sender or an executor without suspend mode still wakes a workflow another process
 * suspended.
 */
public interface SuspendBackend {
  /**
   * A {@code recv} that suspends its workflow if it would have to wait.
   *
   * <p>Returns the recorded message when the call is a replay, and the message that is already
   * waiting, or {@code null} once the timeout has passed, when there is no need to wait. Otherwise
   * suspends the workflow and throws {@link
   * dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException}.
   *
   * @param workflowId the calling workflow
   * @param stepId the step ID the recv is recorded under
   * @param timeoutStepId the step ID the recv's timeout is recorded under
   * @param topic the topic to receive on, or {@code null} for none
   * @param timeout how long to wait for a message
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @return the message, or {@code null} if none came in time
   * @throws dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException once the workflow is
   *     suspended
   */
  @Nullable Object recvSuspend(
      String workflowId,
      int stepId,
      int timeoutStepId,
      @Nullable String topic,
      Duration timeout,
      String ownerXid);

  /**
   * A {@code sleep} that suspends its workflow if the end of the sleep is far off.
   *
   * <p>Checkpoints the sleep's end time. Returns the time left to sleep in the calling thread when
   * it is short, or already past, which is what the replay of a suspended sleep finds. Otherwise
   * suspends the workflow and throws {@link
   * dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException}.
   *
   * @param workflowId the calling workflow
   * @param functionId the step ID the sleep is recorded under
   * @param duration how long to sleep
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @return how long the caller should still sleep in its thread; zero or negative for none
   * @throws dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException once the workflow is
   *     suspended
   */
  Duration sleepSuspend(String workflowId, int functionId, Duration duration, String ownerXid);

  /**
   * Suspends the workflow until any of {@code awaitedWorkflowIds} completes, adding it to each
   * one's {@code result_waiter_ids}, whose completion wakes it.
   *
   * <p>Returns without suspending when the caller must wait in its thread instead: one of them is
   * already complete or has no row, or the workflow awaits only itself. The default, for enterprise
   * builds that predate this method, always returns.
   *
   * @param workflowId the calling workflow
   * @param awaitedWorkflowIds the workflows whose results it awaits
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @throws dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException once the workflow is
   *     suspended
   */
  default void resultSuspend(String workflowId, List<String> awaitedWorkflowIds, String ownerXid) {}

  /**
   * One pass of the background job that re-enqueues this application's SUSPENDED workflows whose
   * wake time has come: the recv's timeout, the end of the sleep, or zero, which a send on the
   * awaited topic, or the completion of an awaited workflow, sets. Each goes back on the queue it
   * was on, or the internal queue if it had none. DBOS calls this on a fixed delay in every process
   * with suspend mode on; the implementation decides which of them does the work.
   */
  void transitionSuspendedWorkflows();
}
