package dev.dbos.transact.utils;

import dev.dbos.transact.workflow.ErrorResult;
import dev.dbos.transact.workflow.WorkflowState;
import dev.dbos.transact.workflow.WorkflowStatus;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;

public class WorkflowStatusBuilder {
  private String workflowId;
  private WorkflowState status;

  private String workflowName;
  private String className;
  private String instanceName;

  private Object[] input;
  private Object output;
  private ErrorResult error;

  private String queueName;
  private String deduplicationId;
  private Integer priority;
  private String partitionKey;

  private String executorId;
  private String appVersion;
  private String appId;

  private String authenticatedUser;
  private String assumedRole;
  private List<String> authenticatedRoles;

  private Instant createdAt;
  private Instant updatedAt;
  private Integer recoveryAttempts;
  private Instant startedAt;

  private Duration timeout;
  private Instant deadline;
  private String forkedFrom;
  private String parentWorkflowId;
  private Boolean wasForkedFrom;
  private Instant delayUntil;
  private Instant completedAt;
  private String serialization;
  private Map<String, Object> attributes;
  private String scheduleName;
  private String applicationName;
  private boolean isDebounced;
  private Instant debounceDeadline;
  private String unknownStatus;

  public WorkflowStatus build() {
    return new WorkflowStatus(
        workflowId,
        status,
        workflowName,
        className,
        instanceName,
        authenticatedUser,
        assumedRole,
        authenticatedRoles,
        input == null ? new Object[0] : input,
        output,
        error,
        executorId,
        createdAt,
        updatedAt,
        appVersion,
        appId,
        recoveryAttempts,
        queueName,
        timeout,
        deadline,
        startedAt,
        deduplicationId,
        priority,
        partitionKey,
        forkedFrom,
        parentWorkflowId,
        wasForkedFrom,
        delayUntil,
        completedAt,
        serialization,
        attributes,
        scheduleName,
        applicationName,
        isDebounced,
        debounceDeadline,
        unknownStatus);
  }

  public WorkflowStatusBuilder(String workflowId) {
    this.workflowId = Objects.requireNonNull(workflowId);
  }

  /** Sets the status as stored, which reads as UNKNOWN if this version does not know it. */
  public WorkflowStatusBuilder status(String status) {
    this.status = WorkflowState.fromStatusValue(status);
    this.unknownStatus = this.status == WorkflowState.UNKNOWN ? status : null;
    return this;
  }

  public WorkflowStatusBuilder status(WorkflowState state) {
    this.status = state;
    this.unknownStatus = null;
    return this;
  }

  public WorkflowStatusBuilder unknownStatus(String unknownStatus) {
    this.unknownStatus = unknownStatus;
    return this;
  }

  public WorkflowStatusBuilder workflowName(String workflowName) {
    this.workflowName = workflowName;
    return this;
  }

  public WorkflowStatusBuilder className(String className) {
    this.className = className;
    return this;
  }

  public WorkflowStatusBuilder instanceName(String instanceName) {
    this.instanceName = instanceName;
    return this;
  }

  public WorkflowStatusBuilder input(Object[] input) {
    this.input = input;
    return this;
  }

  public WorkflowStatusBuilder output(Object output) {
    this.output = output;
    return this;
  }

  public WorkflowStatusBuilder error(Throwable error) {
    this.error = ErrorResult.fromThrowable(error, this.serialization, null);
    return this;
  }

  public WorkflowStatusBuilder queueName(String queueName) {
    this.queueName = queueName;
    return this;
  }

  public WorkflowStatusBuilder deduplicationId(String deduplicationId) {
    this.deduplicationId = deduplicationId;
    return this;
  }

  public WorkflowStatusBuilder priority(Integer priority) {
    this.priority = priority;
    return this;
  }

  public WorkflowStatusBuilder partitionKey(String partitionKey) {
    this.partitionKey = partitionKey;
    return this;
  }

  public WorkflowStatusBuilder executorId(String executorId) {
    this.executorId = executorId;
    return this;
  }

  public WorkflowStatusBuilder appVersion(String appVersion) {
    this.appVersion = appVersion;
    return this;
  }

  public WorkflowStatusBuilder appId(String appId) {
    this.appId = appId;
    return this;
  }

  public WorkflowStatusBuilder authenticatedUser(String authenticatedUser) {
    this.authenticatedUser = authenticatedUser;
    return this;
  }

  public WorkflowStatusBuilder assumedRole(String assumedRole) {
    this.assumedRole = assumedRole;
    return this;
  }

  public WorkflowStatusBuilder authenticatedRoles(String... authenticatedRoles) {
    this.authenticatedRoles = authenticatedRoles != null ? List.of(authenticatedRoles) : null;
    return this;
  }

  public WorkflowStatusBuilder createdAt(Instant createdAt) {
    this.createdAt = createdAt;
    return this;
  }

  public WorkflowStatusBuilder updatedAt(Instant updatedAt) {
    this.updatedAt = updatedAt;
    return this;
  }

  public WorkflowStatusBuilder recoveryAttempts(Integer recoveryAttempts) {
    this.recoveryAttempts = recoveryAttempts;
    return this;
  }

  public WorkflowStatusBuilder startedAt(Instant startedAt) {
    this.startedAt = startedAt;
    return this;
  }

  public WorkflowStatusBuilder timeout(Duration timeout) {
    this.timeout = timeout;
    return this;
  }

  public WorkflowStatusBuilder deadline(Instant deadline) {
    this.deadline = deadline;
    return this;
  }

  public WorkflowStatusBuilder forkedFrom(String forkedFrom) {
    this.forkedFrom = forkedFrom;
    return this;
  }

  public WorkflowStatusBuilder parentWorkflowId(String parentWorkflowId) {
    this.parentWorkflowId = parentWorkflowId;
    return this;
  }

  public WorkflowStatusBuilder wasForkedFrom(Boolean wasForkedFrom) {
    this.wasForkedFrom = wasForkedFrom;
    return this;
  }

  public WorkflowStatusBuilder delayUntil(Instant delayUntil) {
    this.delayUntil = delayUntil;
    return this;
  }

  public WorkflowStatusBuilder completedAt(Instant completedAt) {
    this.completedAt = completedAt;
    return this;
  }

  public WorkflowStatusBuilder serialization(String serialization) {
    this.serialization = serialization;
    return this;
  }

  public WorkflowStatusBuilder applicationName(String applicationName) {
    this.applicationName = applicationName;
    return this;
  }

  public WorkflowStatusBuilder attributes(Map<String, Object> attributes) {
    this.attributes = attributes;
    return this;
  }

  public WorkflowStatusBuilder scheduleName(String scheduleName) {
    this.scheduleName = scheduleName;
    return this;
  }

  public WorkflowStatusBuilder isDebounced(boolean isDebounced) {
    this.isDebounced = isDebounced;
    return this;
  }

  public WorkflowStatusBuilder debounceDeadline(Instant debounceDeadline) {
    this.debounceDeadline = debounceDeadline;
    return this;
  }
}
