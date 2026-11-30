package dev.dbos.transact.spi;

import dev.dbos.transact.workflow.WorkflowState;
import dev.dbos.transact.workflow.WorkflowStatus;

/**
 * A listed workflow's status, with its status as stored. The stored status tells what {@link
 * WorkflowState#UNKNOWN} stands for, so a listing or export can carry a status this version does
 * not know, such as one a newer version wrote, as it was written.
 *
 * @param status the workflow's status
 * @param storedStatus the status as stored in {@code workflow_status.status}
 */
public record StoredWorkflowStatus(WorkflowStatus status, String storedStatus) {}
