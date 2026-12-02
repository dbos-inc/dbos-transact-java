package dev.dbos.transact.internal;

import dev.dbos.transact.AlertHandler;
import dev.dbos.transact.database.SystemDatabase;
import dev.dbos.transact.execution.DBOSExecutor;
import dev.dbos.transact.spi.EncodedWorkflowInput;
import dev.dbos.transact.spi.EnterpriseEngine;
import dev.dbos.transact.spi.EnterpriseSystemDatabase;
import dev.dbos.transact.spi.RecordedRecv;
import dev.dbos.transact.spi.WorkflowFork;
import dev.dbos.transact.spi.WorkflowRewind;
import dev.dbos.transact.workflow.ForkOptions;
import dev.dbos.transact.workflow.ListWorkflowsInput;
import dev.dbos.transact.workflow.Queue;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.RewindOptions;
import dev.dbos.transact.workflow.ScheduleStatus;
import dev.dbos.transact.workflow.StepInfo;
import dev.dbos.transact.workflow.VersionInfo;
import dev.dbos.transact.workflow.WorkflowSchedule;
import dev.dbos.transact.workflow.WorkflowStatus;
import dev.dbos.transact.workflow.internal.WorkflowStatusInternal;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import org.jspecify.annotations.Nullable;

/**
 * Serves {@code dev.dbos:transact-enterprise} from a launched DBOS instance. When a method of
 * DBOSExecutor or SystemDatabase changes, the delegation here changes with it and {@link
 * EnterpriseEngine} keeps its signatures.
 */
public final class DBOSEnterpriseEngine implements EnterpriseEngine {
  private final DBOSExecutor executor;
  private final SystemDatabase systemDatabase;

  public DBOSEnterpriseEngine(DBOSExecutor executor, SystemDatabase systemDatabase) {
    this.executor = executor;
    this.systemDatabase = systemDatabase;
  }

  @Override
  public String appName() {
    return executor.appName();
  }

  @Override
  public String appVersion() {
    return executor.appVersion();
  }

  @Override
  public String executorId() {
    return executor.executorId();
  }

  @Override
  public String appId() {
    return executor.appId();
  }

  @Override
  public @Nullable Map<String, Object> executorMetadata() {
    return executor.executorMetadata();
  }

  @Override
  public void recoverPendingWorkflows(List<String> executorIds) {
    executor.recoverPendingWorkflows(executorIds, null);
  }

  @Override
  public void cancelWorkflows(List<String> workflowIds, boolean cancelChildren) {
    executor.cancelWorkflows(workflowIds, cancelChildren);
  }

  @Override
  public void resumeWorkflows(
      List<String> workflowIds, @Nullable String queueName, @Nullable String queuePartitionKey) {
    executor.resumeWorkflows(workflowIds, queueName, queuePartitionKey);
  }

  @Override
  public void deleteWorkflows(List<String> workflowIds, boolean deleteChildren) {
    systemDatabase.deleteWorkflows(workflowIds, deleteChildren);
  }

  @Override
  public String forkWorkflow(String workflowId, int startStep, ForkOptions options) {
    return executor.forkWorkflow(workflowId, startStep, options).workflowId();
  }

  @Override
  public void forkWorkflows(
      List<WorkflowFork> forks,
      @Nullable String applicationVersion,
      @Nullable String queueName,
      @Nullable String queuePartitionKey) {
    executor.forkWorkflows(forks, applicationVersion, queueName, queuePartitionKey);
  }

  @Override
  public void rewindWorkflows(List<WorkflowRewind> rewinds, RewindOptions options) {
    executor.rewindWorkflows(rewinds, options);
  }

  @Override
  public void checkRewindable(List<String> workflowIds) {
    systemDatabase.checkRewindable(workflowIds);
  }

  @Override
  public List<WorkflowStatus> listWorkflows(ListWorkflowsInput input) {
    return systemDatabase.listWorkflows(input);
  }

  @Override
  public List<StepInfo> listWorkflowSteps(
      String workflowId,
      @Nullable Boolean loadOutput,
      @Nullable Integer limit,
      @Nullable Integer offset) {
    return executor.listWorkflowSteps(workflowId, loadOutput, limit, offset);
  }

  @Override
  public Map<String, Object> getAllEvents(String workflowId) {
    return systemDatabase.getAllEvents(workflowId);
  }

  @Override
  public Optional<Queue> findQueue(String name) {
    return systemDatabase.findQueue(name);
  }

  @Override
  public Optional<Queue> findProcessQueue(String name) {
    return executor.findStaticQueue(name).or(() -> systemDatabase.findQueue(name));
  }

  @Override
  public List<Queue> listQueues(@Nullable List<String> applicationNames) {
    return systemDatabase.listQueues(applicationNames);
  }

  @Override
  public Optional<WorkflowSchedule> getSchedule(String name) {
    return systemDatabase.getSchedule(name);
  }

  @Override
  public List<WorkflowSchedule> listSchedules(
      @Nullable List<ScheduleStatus> statuses,
      @Nullable List<String> workflowNames,
      @Nullable List<String> scheduleNamePrefixes,
      @Nullable List<String> applicationNames) {
    return systemDatabase.listSchedules(
        statuses, workflowNames, scheduleNamePrefixes, applicationNames);
  }

  @Override
  public void pauseSchedule(String name) {
    systemDatabase.pauseSchedule(name);
  }

  @Override
  public void resumeSchedule(String name) {
    systemDatabase.resumeSchedule(name);
  }

  @Override
  public List<String> backfillSchedule(String scheduleName, Instant start, Instant end) {
    return DBOSExecutor.backfillSchedule(scheduleName, start, end, systemDatabase);
  }

  @Override
  public String triggerSchedule(String scheduleName) {
    return DBOSExecutor.triggerSchedule(scheduleName, systemDatabase);
  }

  @Override
  public List<VersionInfo> listApplicationVersions() {
    return systemDatabase.listApplicationVersions();
  }

  @Override
  public void setLatestApplicationVersion(String versionName) {
    executor.setLatestApplicationVersion(versionName);
  }

  @Override
  public @Nullable AlertHandler alertHandler() {
    return executor.alertHandler();
  }

  @Override
  public EnterpriseSystemDatabase systemDatabase() {
    return systemDatabase.forEnterprise();
  }

  @Override
  public Optional<RecordedRecv> recordedRecv(String workflowId, int stepId, String ownerXid) {
    return systemDatabase.recordedRecv(workflowId, stepId, ownerXid);
  }

  @Override
  public Instant recvDeadline(
      String workflowId, int timeoutStepId, Duration timeout, String ownerXid) {
    return systemDatabase.recvDeadline(workflowId, timeoutStepId, timeout, ownerXid).at();
  }

  @Override
  public Instant sleepEnd(String workflowId, int functionId, Duration duration, String ownerXid) {
    return systemDatabase.sleepEnd(workflowId, functionId, duration, ownerXid).at();
  }

  @Override
  public @Nullable Object recv(
      String workflowId,
      int stepId,
      int timeoutStepId,
      @Nullable String topic,
      Duration timeout,
      String ownerXid) {
    return systemDatabase.recv(workflowId, stepId, timeoutStepId, topic, timeout, ownerXid);
  }

  @Override
  public Queue registerInternalQueue(String name, QueueOptions options) {
    return executor.registerInternalQueue(name, options);
  }

  @Override
  public EncodedWorkflowInput encodeWorkflowInput(
      String workflowName, String className, @Nullable String instanceName, Object[] args) {
    return executor.encodeWorkflowInput(workflowName, className, instanceName, args);
  }

  @Override
  public Set<String> enqueueWorkflows(List<WorkflowStatusInternal> statuses) {
    return systemDatabase.enqueueWorkflows(statuses);
  }
}
