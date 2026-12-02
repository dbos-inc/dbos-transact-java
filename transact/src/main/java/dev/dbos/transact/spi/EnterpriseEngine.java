package dev.dbos.transact.spi;

import dev.dbos.transact.AlertHandler;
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
 * Everything {@code dev.dbos:transact-enterprise} may call on a launched DBOS instance: the
 * Conductor client and every other enterprise feature sit on it. It is not application API.
 *
 * <p>An enterprise release runs only against the DBOS Transact release of the same version; a
 * milestone or release candidate also runs against later DBOS Transact builds of the same minor
 * version. Within a minor this interface only gains methods: none is changed or removed, and
 * neither are the types its methods take and return. DBOS Transact implements it over its internal
 * classes, which absorb their own changes behind it.
 */
public interface EnterpriseEngine {
  /** The application name. */
  String appName();

  /** The application version this executor runs. */
  String appVersion();

  /** This executor's ID. */
  String executorId();

  /** The application ID, empty outside DBOS Cloud. */
  String appId();

  /** The metadata this executor reports to Conductor, or {@code null} if none is configured. */
  @Nullable Map<String, Object> executorMetadata();

  /**
   * Recovers the pending workflows of the given executors, of every application version.
   *
   * @param executorIds the executors whose workflows to recover
   */
  void recoverPendingWorkflows(List<String> executorIds);

  /**
   * Cancels workflows.
   *
   * @param workflowIds the workflows to cancel
   * @param cancelChildren whether to cancel their child workflows too
   */
  void cancelWorkflows(List<String> workflowIds, boolean cancelChildren);

  /**
   * Resumes workflows.
   *
   * @param workflowIds the workflows to resume
   * @param queueName the queue to resume them on; {@code null} keeps each workflow's own queue, or
   *     the internal queue for one that has none
   * @param queuePartitionKey the partition to resume them in; {@code null} keeps each workflow's
   *     own
   */
  void resumeWorkflows(
      List<String> workflowIds, @Nullable String queueName, @Nullable String queuePartitionKey);

  /**
   * Deletes workflows.
   *
   * @param workflowIds the workflows to delete
   * @param deleteChildren whether to delete their child workflows too
   */
  void deleteWorkflows(List<String> workflowIds, boolean deleteChildren);

  /**
   * Forks a workflow.
   *
   * @param workflowId the workflow to fork
   * @param startStep the step the fork starts from
   * @param options the fork's options
   * @return the forked workflow's ID
   */
  String forkWorkflow(String workflowId, int startStep, ForkOptions options);

  /**
   * Forks workflows in one transaction, each under its own ID and from its own step: all of them
   * are forked, or, if any does not exist, none is.
   *
   * <p>The caller chooses the forks' IDs, so a retried call writes the same forks: one that follows
   * a committed attempt fails on the rows that attempt wrote rather than forking a second time.
   *
   * @param forks the forks to write
   * @param applicationVersion the forks' application version, or {@code null} for the originals'
   * @param queueName the queue the forks are enqueued on, or {@code null} for each original's own,
   *     or DBOS's internal queue if it had none
   * @param queuePartitionKey the forks' partition key, or {@code null} for each original's own
   * @throws dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException if a workflow does not
   *     exist
   * @throws IllegalArgumentException if a queue is named but not registered, or a partition key is
   *     given with a named queue that is not partitioned
   */
  void forkWorkflows(
      List<WorkflowFork> forks,
      @Nullable String applicationVersion,
      @Nullable String queueName,
      @Nullable String queuePartitionKey);

  /**
   * Rewinds workflows in one transaction, each from its own step and under its own ID: all of them
   * are rewound, or none is. A workflow listed more than once is rewound once, from the step of its
   * first listing.
   *
   * @param rewinds the rewinds to make
   * @param options the version, queue and partition key to run the workflows with; each one left
   *     {@code null} keeps every workflow's own, and a workflow with no queue of its own goes on
   *     DBOS's internal queue
   * @throws dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException if a workflow does not
   *     exist
   * @throws IllegalStateException if a workflow is not in a terminal state, or changed status while
   *     being rewound
   * @throws IllegalArgumentException if a queue is named but not registered, or a partition key is
   *     given with a named queue that is not partitioned
   */
  void rewindWorkflows(List<WorkflowRewind> rewinds, RewindOptions options);

  /**
   * Checks, changing nothing, that every workflow can be rewound: it must exist and be in a
   * terminal state. Fails as {@link #rewindWorkflows} does, naming the first workflow in the given
   * order that cannot be rewound.
   *
   * @param workflowIds the workflows to check
   * @throws dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException if a workflow does not
   *     exist
   * @throws IllegalStateException if a workflow is not in a terminal state
   */
  void checkRewindable(List<String> workflowIds);

  /**
   * Lists workflows.
   *
   * @param input the filters
   * @return the matching workflows
   */
  List<WorkflowStatus> listWorkflows(ListWorkflowsInput input);

  /**
   * Lists a workflow's steps.
   *
   * @param workflowId the workflow
   * @param loadOutput whether to load each step's output; {@code null} means {@code true}
   * @param limit the most steps to return; {@code null} means all
   * @param offset the steps to skip; {@code null} means none
   * @return the steps
   */
  List<StepInfo> listWorkflowSteps(
      String workflowId,
      @Nullable Boolean loadOutput,
      @Nullable Integer limit,
      @Nullable Integer offset);

  /**
   * Returns a workflow's events.
   *
   * @param workflowId the workflow
   * @return its events, by key
   */
  Map<String, Object> getAllEvents(String workflowId);

  /**
   * Finds a queue.
   *
   * @param name the queue's name
   * @return the queue, if there is one by that name
   */
  Optional<Queue> findQueue(String name);

  /**
   * Finds a queue as this process dequeues it: its own queues first, DBOS's internal queues and the
   * application's in-memory queues, then the database's.
   *
   * @param name the queue's name
   * @return the queue, if there is one by that name
   */
  Optional<Queue> findProcessQueue(String name);

  /**
   * Lists queues.
   *
   * @param applicationNames the applications whose queues to list; {@code null} means all
   * @return the queues
   */
  List<Queue> listQueues(@Nullable List<String> applicationNames);

  /**
   * Returns a schedule.
   *
   * @param name the schedule's name
   * @return the schedule, if there is one by that name
   */
  Optional<WorkflowSchedule> getSchedule(String name);

  /**
   * Lists schedules. A {@code null} filter matches everything.
   *
   * @param statuses the statuses to match
   * @param workflowNames the workflow names to match
   * @param scheduleNamePrefixes the schedule-name prefixes to match
   * @param applicationNames the applications to match
   * @return the schedules
   */
  List<WorkflowSchedule> listSchedules(
      @Nullable List<ScheduleStatus> statuses,
      @Nullable List<String> workflowNames,
      @Nullable List<String> scheduleNamePrefixes,
      @Nullable List<String> applicationNames);

  /**
   * Pauses a schedule.
   *
   * @param name the schedule's name
   */
  void pauseSchedule(String name);

  /**
   * Resumes a schedule.
   *
   * @param name the schedule's name
   */
  void resumeSchedule(String name);

  /**
   * Enqueues a schedule's workflow for every time it would have fired after {@code start} and up to
   * and including {@code end}. Times already run are not run again, as the IDs match the live
   * scheduler's.
   *
   * @param scheduleName the schedule's name
   * @param start the start of the window, exclusive
   * @param end the end of the window, inclusive
   * @return the workflow IDs of every firing in the window, including any that already ran
   */
  List<String> backfillSchedule(String scheduleName, Instant start, Instant end);

  /**
   * Enqueues a schedule's workflow for the current time.
   *
   * @param scheduleName the schedule's name
   * @return the ID of the workflow enqueued
   */
  String triggerSchedule(String scheduleName);

  /**
   * Lists the application's versions.
   *
   * @return the versions
   */
  List<VersionInfo> listApplicationVersions();

  /**
   * Makes a version the latest.
   *
   * @param versionName the version
   */
  void setLatestApplicationVersion(String versionName);

  /** The alert handler the application registered, or {@code null} if it registered none. */
  @Nullable AlertHandler alertHandler();

  /** The system database, for the enterprise operations that run their own SQL. */
  EnterpriseSystemDatabase systemDatabase();

  /**
   * What a recv recorded under {@code stepId}, if it has run.
   *
   * @param workflowId the calling workflow
   * @param stepId the step ID the recv is recorded under
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @return what the recv recorded, or empty if it has not run
   * @throws dev.dbos.transact.exceptions.DBOSWorkflowExecutionConflictException if {@code ownerXid}
   *     no longer owns the workflow
   */
  Optional<RecordedRecv> recordedRecv(String workflowId, int stepId, String ownerXid);

  /**
   * The instant a recv's timeout runs out, recorded under {@code timeoutStepId} the first time and
   * read back by every replay.
   *
   * @param workflowId the calling workflow
   * @param timeoutStepId the step ID the recv's timeout is recorded under
   * @param timeout how long the recv waits
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @return the deadline, on the database's clock
   */
  Instant recvDeadline(String workflowId, int timeoutStepId, Duration timeout, String ownerXid);

  /**
   * The instant a sleep ends, recorded under {@code functionId} the first time and read back by
   * every replay. A sleep whose end cannot be stored is refused, and the refusal recorded and
   * thrown again on replay.
   *
   * @param workflowId the calling workflow
   * @param functionId the step ID the sleep is recorded under
   * @param duration how long the sleep lasts
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @return the end of the sleep, on the database's clock
   */
  Instant sleepEnd(String workflowId, int functionId, Duration duration, String ownerXid);

  /**
   * The ordinary recv, which waits in this thread. Suspend mode falls back to it when a message is
   * already waiting or the timeout has passed, so the step is recorded as any recv records it.
   *
   * @param workflowId the calling workflow
   * @param stepId the step ID the recv is recorded under
   * @param timeoutStepId the step ID the recv's timeout is recorded under
   * @param topic the topic to receive on, or {@code null} for none
   * @param timeout how long to wait for a message
   * @param ownerXid the token of the execution making the call, which must still own the workflow
   * @return the message, or {@code null} if none came in time
   */
  @Nullable Object recv(
      String workflowId,
      int stepId,
      int timeoutStepId,
      @Nullable String topic,
      Duration timeout,
      String ownerXid);

  /**
   * Registers a queue DBOS itself polls, in this process only: it is written to no table, and this
   * process dequeues it whatever its {@code listenQueues} says. A name already registered returns
   * that queue, whatever {@code options} says.
   *
   * @param name the queue's name
   * @param options the queue's limits and polling interval
   * @return the queue registered under {@code name}
   * @throws IllegalStateException once queues have started
   * @throws IllegalArgumentException if {@code options} are invalid, or an application queue has
   *     the name
   */
  Queue registerInternalQueue(String name, QueueOptions options);

  /**
   * Encodes a registered workflow's arguments with the serialization it was registered with.
   *
   * @param workflowName the workflow's name
   * @param className the workflow's class name
   * @param instanceName the workflow's instance name, or {@code null} for the default instance
   * @param args the arguments
   * @return the encoded arguments and their format
   * @throws dev.dbos.transact.exceptions.DBOSWorkflowFunctionNotFoundException if no such workflow
   *     is registered
   * @throws IllegalArgumentException if the arguments cannot be encoded
   */
  EncodedWorkflowInput encodeWorkflowInput(
      String workflowName, String className, @Nullable String instanceName, Object[] args);

  /**
   * Inserts ENQUEUED workflows in one transaction, skipping IDs that already exist. Rows with a
   * partition key are stamped in increasing order per queue and key. Not retried.
   *
   * @param statuses the workflows, each with a queue, and none with a delay or a deduplication ID
   * @return the IDs inserted
   */
  Set<String> enqueueWorkflows(List<WorkflowStatusInternal> statuses);
}
