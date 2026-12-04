package dev.dbos.transact.exceptions;

import java.util.List;

/**
 * {@code DBOSNonExistentWorkflowsException} is thrown when an operation on several workflows is
 * refused, changing nothing, because some of them do not exist. It names every missing workflow.
 *
 * <p>Its {@link #workflowId()} joins the missing IDs with {@code ", "}, so read them from {@link
 * #missingWorkflowIds()}, since an ID may itself contain that separator.
 */
public class DBOSNonExistentWorkflowsException extends DBOSNonExistentWorkflowException {
  private static final long serialVersionUID = 1L;

  private final List<String> missingWorkflowIds;

  public DBOSNonExistentWorkflowsException(List<String> missingWorkflowIds) {
    super(String.join(", ", missingWorkflowIds));
    this.missingWorkflowIds = List.copyOf(missingWorkflowIds);
  }

  /** IDs of the workflows that did not exist, each once, in the order they were given */
  public List<String> missingWorkflowIds() {
    return missingWorkflowIds;
  }
}
