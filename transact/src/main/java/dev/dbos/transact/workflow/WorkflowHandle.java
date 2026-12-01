package dev.dbos.transact.workflow;

public interface WorkflowHandle<T, E extends Exception> {

  /**
   * Return the handle's workflow ID
   *
   * @return The workflow ID.
   */
  String workflowId();

  /**
   * Return the result of the workflow function invocation, waiting if necessary. This method blocks
   * until the result is available.
   *
   * @return The result of the workflow invocation.
   */
  T getResult() throws E;

  /**
   * Return the result of the workflow function invocation, waiting if necessary, optionally
   * suspending the calling workflow while it waits.
   *
   * <p>With {@code suspend} true, a call from a workflow that has to wait suspends that workflow in
   * the database as SUSPENDED and exits its execution, instead of holding a thread and an executor
   * slot. The completion of this handle's workflow re-enqueues it, and the replayed call returns
   * the result. A workflow that is already complete returns at once. The call throws {@link
   * dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException} when it suspends the workflow,
   * which workflow code must not catch.
   *
   * <p>Suspend mode is a Transact Enterprise feature: turn it on with {@link
   * dev.dbos.transact.config.DBOSConfig#withSuspendMode}.
   *
   * @param suspend whether to suspend the calling workflow instead of waiting in its thread
   * @return The result of the workflow invocation.
   * @throws IllegalStateException if {@code suspend} is true and the call is not made from a
   *     workflow, is made from a step, suspend mode is not on, the system database is CockroachDB,
   *     or the handle cannot suspend
   */
  default T getResult(boolean suspend) throws E {
    if (suspend) {
      throw new IllegalStateException("This workflow handle cannot suspend");
    }
    return getResult();
  }

  /**
   * Return the current workflow function invocation status as `WorkflowStatus`.
   *
   * @return The current status of the workflow.
   */
  WorkflowStatus getStatus();
}
