package dev.dbos.transact.exceptions;

import dev.dbos.transact.Constants;

import java.util.List;

import org.jspecify.annotations.Nullable;

/**
 * Thrown by a {@code recv}, {@code sleep} or {@code getResult} called with {@code suspend} once its
 * workflow is suspended in the database. The execution must exit: a send on the topic, the recv's
 * timeout, the end of the sleep, or the completion of the awaited workflow re-enqueues the
 * workflow, and the replayed call returns.
 *
 * <p>An {@link Error}, not an {@link Exception}, so that workflow code which catches {@code
 * Exception} cannot swallow it and carry on after suspending. Workflow code should not catch it;
 * one that does must rethrow it. It is not a failure, and nothing is recorded as the workflow's
 * outcome.
 */
public class DBOSWorkflowSuspendedException extends Error {
  private static final long serialVersionUID = 1L;

  private final String workflowId;
  private final @Nullable String topic;
  private final List<String> awaitedWorkflowIds;

  /**
   * @param workflowId the workflow that was suspended
   * @param topic the topic it waits on, {@link Constants#DBOS_NULL_TOPIC} for a recv with none, or
   *     {@code null} for a sleep
   */
  public DBOSWorkflowSuspendedException(String workflowId, @Nullable String topic) {
    this(workflowId, topic, List.of());
  }

  /**
   * @param workflowId the workflow that was suspended
   * @param topic the topic it waits on, or {@code null} if it waits on none
   * @param awaitedWorkflowIds the workflows whose results it awaits, or empty if none
   */
  public DBOSWorkflowSuspendedException(
      String workflowId, @Nullable String topic, List<String> awaitedWorkflowIds) {
    super(message(workflowId, topic, awaitedWorkflowIds), null, false, false);
    this.workflowId = workflowId;
    this.topic = topic;
    this.awaitedWorkflowIds = List.copyOf(awaitedWorkflowIds);
  }

  private static String message(
      String workflowId, @Nullable String topic, List<String> awaitedWorkflowIds) {
    var waiting =
        awaitedWorkflowIds.size() == 1
            ? "awaiting the result of workflow " + awaitedWorkflowIds.get(0)
            : !awaitedWorkflowIds.isEmpty()
                ? "awaiting the first of %d workflows".formatted(awaitedWorkflowIds.size())
                : topic == null
                    ? "sleeping"
                    : topic.equals(Constants.DBOS_NULL_TOPIC)
                        ? "waiting on a message with no topic"
                        : "waiting on topic " + topic;
    return "Workflow %s suspended %s".formatted(workflowId, waiting);
  }

  /** The workflow that was suspended. */
  public String workflowId() {
    return workflowId;
  }

  /** The topic the workflow waits on, or {@code null} if it sleeps or awaits a workflow. */
  public @Nullable String topic() {
    return topic;
  }

  /** The workflows whose results the workflow awaits, or empty if it awaits none. */
  public List<String> awaitedWorkflowIds() {
    return awaitedWorkflowIds == null ? List.of() : awaitedWorkflowIds;
  }
}
