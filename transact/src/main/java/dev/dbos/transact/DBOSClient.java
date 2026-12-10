package dev.dbos.transact;

import static dev.dbos.transact.internal.Validation.exceedsMillis;
import static dev.dbos.transact.internal.Validation.nullableExceedsMillis;
import static dev.dbos.transact.internal.Validation.nullableIsEmpty;
import static dev.dbos.transact.internal.Validation.nullableIsNotPositive;
import static dev.dbos.transact.internal.Validation.validateAttributes;

import dev.dbos.transact.database.Result;
import dev.dbos.transact.database.StreamIterator;
import dev.dbos.transact.database.SystemDatabase;
import dev.dbos.transact.database.dao.ApplicationRenameDAO;
import dev.dbos.transact.execution.DBOSExecutor;
import dev.dbos.transact.execution.ExecutionOptions;
import dev.dbos.transact.json.DBOSSerializer;
import dev.dbos.transact.json.PortableWorkflowException;
import dev.dbos.transact.json.SerializationUtil;
import dev.dbos.transact.migrations.MigrationManager;
import dev.dbos.transact.spi.WorkflowRewind;
import dev.dbos.transact.workflow.ApplicationRowCounts;
import dev.dbos.transact.workflow.Debouncer.DebounceIds;
import dev.dbos.transact.workflow.DeduplicationHolder;
import dev.dbos.transact.workflow.ForkOptions;
import dev.dbos.transact.workflow.ListWorkflowsInput;
import dev.dbos.transact.workflow.Queue;
import dev.dbos.transact.workflow.QueueConflictResolution;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.RewindOptions;
import dev.dbos.transact.workflow.ScheduleStatus;
import dev.dbos.transact.workflow.SendMessage;
import dev.dbos.transact.workflow.SerializationStrategy;
import dev.dbos.transact.workflow.StepInfo;
import dev.dbos.transact.workflow.Timeout;
import dev.dbos.transact.workflow.VersionInfo;
import dev.dbos.transact.workflow.WorkflowDelay;
import dev.dbos.transact.workflow.WorkflowHandle;
import dev.dbos.transact.workflow.WorkflowIdReusePolicy;
import dev.dbos.transact.workflow.WorkflowSchedule;
import dev.dbos.transact.workflow.WorkflowStatus;
import dev.dbos.transact.workflow.internal.InternalWorkflows;

import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import javax.sql.DataSource;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;

/**
 * DBOSClient allows external programs to interact with DBOS apps via direct system database access.
 * Example interactions: Start/enqueue a workflow, and get the result Get events and send messages
 * to the workflow Manage workflows - list, fork, cancel, etc.
 *
 * <p>A client never migrates the system database, so every constructor checks that the schema it is
 * pointed at is already at {@link MigrationManager#latestMigrationVersion()} or later, and throws
 * if it is missing, unversioned, too old, or sharded.
 */
public class DBOSClient implements AutoCloseable {
  private class WorkflowHandleClient<T, E extends Exception> implements WorkflowHandle<T, E> {
    private @NonNull String workflowId;

    public WorkflowHandleClient(@NonNull String workflowId) {
      this.workflowId = workflowId;
    }

    @Override
    public @NonNull String workflowId() {
      return workflowId;
    }

    @Override
    public T getResult() throws E {
      var result = systemDatabase.<T>awaitWorkflowResult(workflowId, false);
      return Result.<T, E>process(result);
    }

    @Override
    public @Nullable WorkflowStatus getStatus() {
      return systemDatabase.getWorkflowStatus(workflowId);
    }
  }

  private final @NonNull SystemDatabase systemDatabase;

  /**
   * Construct a DBOSClient, by providing system database access credentials
   *
   * @param url System database JDBC URL
   * @param user System database user
   * @param password System database credential / password
   */
  public DBOSClient(@NonNull String url, @NonNull String user, @NonNull String password) {
    this(url, user, password, null, null, false);
  }

  /**
   * Construct a DBOSClient, by providing system database access credentials
   *
   * @param url System database JDBC URL
   * @param user System database user
   * @param password System database credential / password
   * @param schema Database schema for DBOS tables
   */
  public DBOSClient(
      @NonNull String url,
      @NonNull String user,
      @NonNull String password,
      @Nullable String schema) {
    this(url, user, password, schema, null, false);
  }

  /**
   * Construct a DBOSClient, by providing system database access credentials
   *
   * @param url System database JDBC URL
   * @param user System database user
   * @param password System database credential / password
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   */
  public DBOSClient(
      @NonNull String url,
      @NonNull String user,
      @NonNull String password,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer) {
    this(url, user, password, schema, serializer, false);
  }

  /**
   * Construct a DBOSClient, by providing system database access credentials
   *
   * @param url System database JDBC URL
   * @param user System database user
   * @param password System database credential / password
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   * @param useListenNotify if true, run a listener thread so {@link #getEvent} and {@link
   *     #readStream} are woken by PostgreSQL notifications instead of polling the database
   */
  public DBOSClient(
      @NonNull String url,
      @NonNull String user,
      @NonNull String password,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer,
      boolean useListenNotify) {
    this(url, user, password, schema, serializer, useListenNotify, null);
  }

  /**
   * Construct a DBOSClient, by providing system database access credentials
   *
   * @param url System database JDBC URL
   * @param user System database user
   * @param password System database credential / password
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   * @param useListenNotify if true, run a listener thread so {@link #getEvent} and {@link
   *     #readStream} are woken by PostgreSQL notifications instead of polling the database
   * @param applicationName the application this client acts on behalf of. Set this when several
   *     applications share this system database, so the workflows, schedules, and queues this
   *     client creates are owned by that application, and its listings are scoped to it. Left
   *     unset, the client owns nothing and sees every application's rows.
   */
  public DBOSClient(
      @NonNull String url,
      @NonNull String user,
      @NonNull String password,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer,
      boolean useListenNotify,
      @Nullable String applicationName) {
    MigrationManager.validateSysDbVersion(url, user, password, schema);

    systemDatabase =
        new SystemDatabase(
            url, user, password, schema, serializer, useListenNotify, applicationName);
    systemDatabase.start();
  }

  /**
   * Construct a DBOSClient, by providing a configured data source
   *
   * @param dataSource System database data source
   */
  public DBOSClient(@NonNull DataSource dataSource) {
    this(dataSource, null, null, false, null);
  }

  /**
   * Construct a DBOSClient, by providing a configured data source
   *
   * @param dataSource System database data source
   * @param schema Database schema for DBOS tables
   */
  public DBOSClient(@NonNull DataSource dataSource, @Nullable String schema) {
    this(dataSource, schema, null, false, null);
  }

  /**
   * Construct a DBOSClient, by providing a configured data source
   *
   * @param dataSource System database data source
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   */
  public DBOSClient(
      @NonNull DataSource dataSource,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer) {
    this(dataSource, schema, serializer, false, null);
  }

  /**
   * Construct a DBOSClient, by providing a configured data source
   *
   * @param dataSource System database data source
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   * @param applicationName the application this client acts on behalf of. Set this when several
   *     applications share this system database, so the workflows, schedules, and queues this
   *     client creates are owned by that application, and its listings are scoped to it. Left
   *     unset, the client owns nothing and sees every application's rows.
   */
  public DBOSClient(
      @NonNull DataSource dataSource,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer,
      @Nullable String applicationName) {
    this(dataSource, schema, serializer, false, applicationName);
  }

  /**
   * Construct a DBOSClient, by providing a configured data source
   *
   * @param dataSource System database data source
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   * @param useListenNotify if true, run a listener thread so {@link #getEvent} and {@link
   *     #readStream} are woken by PostgreSQL notifications instead of polling the database.
   *     Defaults to false on the constructors that do not take it, because it costs a dedicated
   *     connection and thread that only those two calls benefit from. Leave it false when the
   *     system database was migrated with LISTEN/NOTIFY disabled: its notification triggers do not
   *     exist, so the listener would connect and never hear anything.
   */
  public DBOSClient(
      @NonNull DataSource dataSource,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer,
      boolean useListenNotify) {
    this(dataSource, schema, serializer, useListenNotify, null);
  }

  /**
   * Construct a DBOSClient, by providing a configured data source
   *
   * @param dataSource System database data source
   * @param schema Database schema for DBOS tables
   * @param serializer Custom serializer for serialization/deserialization
   * @param useListenNotify if true, run a listener thread so {@link #getEvent} and {@link
   *     #readStream} are woken by PostgreSQL notifications instead of polling the database.
   *     Defaults to false on the constructors that do not take it, because it costs a dedicated
   *     connection and thread that only those two calls benefit from. Leave it false when the
   *     system database was migrated with LISTEN/NOTIFY disabled: its notification triggers do not
   *     exist, so the listener would connect and never hear anything.
   * @param applicationName the application this client acts on behalf of. Set this when several
   *     applications share this system database, so the workflows, schedules, and queues this
   *     client creates are owned by that application, and its listings are scoped to it. Left
   *     unset, the client owns nothing and sees every application's rows.
   */
  public DBOSClient(
      @NonNull DataSource dataSource,
      @Nullable String schema,
      @Nullable DBOSSerializer serializer,
      boolean useListenNotify,
      @Nullable String applicationName) {
    MigrationManager.validateSysDbVersion(dataSource, schema);

    systemDatabase =
        new SystemDatabase(dataSource, schema, serializer, useListenNotify, applicationName);
    systemDatabase.start();
  }

  // package private method for test purposes
  @NonNull SystemDatabase getSystemDatabase() {
    return systemDatabase;
  }

  /**
   * The application this client acts on behalf of, or null if it writes unclaimed rows and reads
   * every application's.
   */
  public @Nullable String applicationName() {
    return systemDatabase.applicationName();
  }

  /**
   * Close this DBOSClient and release any underlying database resources. This method closes the
   * system database connection.
   */
  @Override
  public void close() {
    systemDatabase.close();
  }

  /**
   * Options for enqueuing a workflow instance for execution.
   *
   * @deprecated Use the top-level {@link dev.dbos.transact.EnqueueOptions}, which {@link
   *     DBOS#enqueueWorkflow} also takes. This nested record will be removed in a future release.
   * @param workflowName The name of the workflow function to enqueue. Required.
   * @param className The Java class containing the workflow function. Optional.
   * @param instanceName The instance name for object-based workflows. Optional.
   * @param queueName The name of the queue to enqueue the workflow to. Required.
   * @param workflowId The idempotency key for the workflow instance. Optional.
   * @param appVersion The application version to target for execution. Optional.
   * @param timeout The maximum duration the workflow may run before being canceled. Optional.
   * @param deadline The absolute time by which the workflow must start or complete. Optional.
   * @param deduplicationId An optional ID to prevent duplicate enqueued workflows, across every
   *     partition of the queue. Optional.
   * @param priority The priority to assign; lower values are dequeued first. Optional.
   * @param queuePartitionKey The partition key for distributing workflows across queue partitions.
   *     Optional.
   * @param delay The delay before the workflow starts executing. Optional.
   * @param serialization The serialization strategy for workflow arguments. Optional.
   * @param authenticatedUser The authenticated user to associate with the workflow. Optional.
   * @param assumedRole The assumed role to associate with the workflow. Optional.
   * @param authenticatedRoles The authenticated roles to associate with the workflow. Optional.
   * @param attributes Custom JSON-serializable attributes to attach to the workflow. Optional.
   * @param applicationName The application that owns the enqueued workflow. Optional.
   * @param workflowIdReusePolicy What to do when a workflow with this ID already exists. Optional.
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public record EnqueueOptions(
      @NonNull String workflowName,
      @Nullable String className,
      @Nullable String instanceName,
      @NonNull String queueName,
      @Nullable String workflowId,
      @Nullable String appVersion,
      @Nullable Duration timeout,
      @Nullable Instant deadline,
      @Nullable String deduplicationId,
      @Nullable Integer priority,
      @Nullable String queuePartitionKey,
      @Nullable Duration delay,
      @Nullable SerializationStrategy serialization,
      @Nullable String authenticatedUser,
      @Nullable String assumedRole,
      @Nullable List<String> authenticatedRoles,
      @Nullable Map<String, Object> attributes,
      @Nullable String applicationName,
      @Nullable WorkflowIdReusePolicy workflowIdReusePolicy) {

    public EnqueueOptions {
      if (nullableIsEmpty(workflowName)) {
        throw new IllegalArgumentException("workflowName must not be empty");
      }

      if (nullableIsEmpty(className)) {
        throw new IllegalArgumentException("className must not be empty");
      }

      if (nullableIsEmpty(instanceName)) {
        throw new IllegalArgumentException("instanceName must not be empty");
      }

      if (nullableIsEmpty(queueName)) {
        throw new IllegalArgumentException("queueName must not be empty");
      }

      if (nullableIsEmpty(workflowId)) {
        throw new IllegalArgumentException("workflowId must not be empty");
      }

      if (nullableIsEmpty(appVersion)) {
        throw new IllegalArgumentException("appVersion must not be empty");
      }

      if (nullableIsNotPositive(timeout)) {
        throw new IllegalArgumentException("timeout must be positive, non-zero duration");
      }

      if (nullableExceedsMillis(timeout)) {
        throw new IllegalArgumentException(exceedsMillis("timeout"));
      }

      if (nullableIsEmpty(deduplicationId)) {
        throw new IllegalArgumentException("deduplicationId must not be empty");
      }

      if (nullableIsEmpty(queuePartitionKey)) {
        throw new IllegalArgumentException("queuePartitionKey must not be empty");
      }

      if (nullableIsNotPositive(delay)) {
        throw new IllegalArgumentException("delay must be positive, non-zero duration");
      }

      if (nullableExceedsMillis(delay)) {
        throw new IllegalArgumentException(exceedsMillis("delay"));
      }

      if (nullableIsEmpty(applicationName)) {
        throw new IllegalArgumentException("applicationName must not be empty");
      }

      // 0 is the default, so a negative priority would dequeue ahead of every workflow that set
      // none.
      if (priority != null && priority < 0) {
        throw new IllegalArgumentException("priority must not be negative");
      }

      authenticatedRoles = authenticatedRoles != null ? List.copyOf(authenticatedRoles) : null;

      attributes = validateAttributes(attributes);
    }

    /** Construct `EnqueueOptions` with a minimum set of required options */
    public EnqueueOptions(@NonNull String workflowName, @NonNull String queueName) {
      this(
          workflowName,
          null,
          null,
          queueName,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null);
    }

    /**
     * Constructs options with no explicit owning application, which enqueues the workflow for the
     * enqueueing application.
     */
    public EnqueueOptions(
        @NonNull String workflowName,
        @Nullable String className,
        @Nullable String instanceName,
        @NonNull String queueName,
        @Nullable String workflowId,
        @Nullable String appVersion,
        @Nullable Duration timeout,
        @Nullable Instant deadline,
        @Nullable String deduplicationId,
        @Nullable Integer priority,
        @Nullable String queuePartitionKey,
        @Nullable Duration delay,
        @Nullable SerializationStrategy serialization,
        @Nullable String authenticatedUser,
        @Nullable String assumedRole,
        @Nullable List<String> authenticatedRoles,
        @Nullable Map<String, Object> attributes) {
      this(
          workflowName,
          className,
          instanceName,
          queueName,
          workflowId,
          appVersion,
          timeout,
          deadline,
          deduplicationId,
          priority,
          queuePartitionKey,
          delay,
          serialization,
          authenticatedUser,
          assumedRole,
          authenticatedRoles,
          attributes,
          null,
          null);
    }

    /**
     * Constructs options with no workflow ID reuse policy, which attaches to a workflow that
     * already has this ID.
     */
    public EnqueueOptions(
        @NonNull String workflowName,
        @Nullable String className,
        @Nullable String instanceName,
        @NonNull String queueName,
        @Nullable String workflowId,
        @Nullable String appVersion,
        @Nullable Duration timeout,
        @Nullable Instant deadline,
        @Nullable String deduplicationId,
        @Nullable Integer priority,
        @Nullable String queuePartitionKey,
        @Nullable Duration delay,
        @Nullable SerializationStrategy serialization,
        @Nullable String authenticatedUser,
        @Nullable String assumedRole,
        @Nullable List<String> authenticatedRoles,
        @Nullable Map<String, Object> attributes,
        @Nullable String applicationName) {
      this(
          workflowName,
          className,
          instanceName,
          queueName,
          workflowId,
          appVersion,
          timeout,
          deadline,
          deduplicationId,
          priority,
          queuePartitionKey,
          delay,
          serialization,
          authenticatedUser,
          assumedRole,
          authenticatedRoles,
          attributes,
          applicationName,
          null);
    }

    public EnqueueOptions(
        @NonNull String workflowName, @Nullable String className, @NonNull String queueName) {
      this(
          workflowName,
          className,
          null,
          queueName,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null,
          null);
    }

    /**
     * Specify the Java classname for the class containing the workflow to enqueue
     *
     * @param className Class containing the workflow to enqueue
     * @return New `EnqueueOptions` with the class name set
     */
    public @NonNull EnqueueOptions withClassName(@Nullable String className) {
      return new EnqueueOptions(
          this.workflowName,
          className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the workflow ID for the workflow to be enqueued. This is an idempotency key for
     * running the workflow.
     *
     * @param workflowId Workflow idempotency ID to use
     * @return New `EnqueueOptions` with the workflow ID set
     */
    public @NonNull EnqueueOptions withWorkflowId(@Nullable String workflowId) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the app version for the workflow to be enqueued. The workflow will be executed by an
     * executor with this app version. If not specified, the workflow is left without one and is
     * dequeued only by an executor running the owning application's latest registered version --
     * not the enqueuer's version, which means nothing to a peer application.
     *
     * @param appVersion Application version to use for executing the workflow
     * @return New `EnqueueOptions` with the app version set
     */
    public @NonNull EnqueueOptions withAppVersion(@Nullable String appVersion) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify a timeout for the workflow to be enqueued. Timeout begins once the workflow is
     * running; if it exceeds this it will be canceled.
     *
     * @param timeout Duration of time, from start, before the workflow is canceled.
     * @return New `EnqueueOptions` with the timeout set
     */
    public @NonNull EnqueueOptions withTimeout(@Nullable Duration timeout) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify a deadline for the workflow. This is an absolute time, regardless of when the
     * workflow starts.
     *
     * @param deadline Instant after which the workflow will be canceled.
     * @return New `EnqueueOptions` with the deadline set
     */
    public @NonNull EnqueueOptions withDeadline(@Nullable Instant deadline) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify a queue deduplication ID for the workflow to be enqueued. Queue requests with the
     * same deduplication ID will be rejected.
     *
     * <p>Deduplication spans the whole queue, across its partitions: while a workflow enqueued with
     * this ID is delayed, enqueued or running, another enqueue with the same ID is refused with
     * {@link dev.dbos.transact.exceptions.DBOSQueueDuplicatedException}, whatever its partition
     * key. The ID is released when that workflow completes, fails or is cancelled, or is resumed or
     * rewound. To deduplicate within one partition, include the partition key in the ID, such as
     * {@code "<partition>:<key>"}.
     *
     * @param deduplicationId Queue deduplication ID
     * @return New `EnqueueOptions` with the deduplication ID set
     */
    public @NonNull EnqueueOptions withDeduplicationId(@Nullable String deduplicationId) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify an object instance name to execute the workflow. If workflow objects are named, this
     * must be specified to direct processing to the correct instance.
     *
     * @param instName Instance name registered within `DBOS.registerWorkflows`
     * @return New `EnqueueOptions` with the target instance name set
     */
    public @NonNull EnqueueOptions withInstanceName(@Nullable String instName) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          instName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify priority. Lower values are dequeued first; every queue dispatches in priority order.
     *
     * @param priority Queue priority; must not be negative. If `null`, priority '0' will be used.
     * @return New `EnqueueOptions` with the priority set
     */
    public @NonNull EnqueueOptions withPriority(@Nullable Integer priority) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Creates a new EnqueueOptions instance with the specified queue partition key. The partition
     * key is used to determine which partition of the queue the workflow should be enqueued to,
     * allowing for better load distribution and ordering guarantees. A deduplication ID still
     * applies across every partition of the queue; see {@link #withDeduplicationId(String)}.
     *
     * @param partitionKey the partition key to use for queue partitioning, can be null
     * @return a new EnqueueOptions instance with the specified partition key
     */
    public @NonNull EnqueueOptions withQueuePartitionKey(@Nullable String partitionKey) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          partitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify a delay before the workflow starts executing. The workflow will remain in the queue
     * until the delay has elapsed.
     *
     * @param delay Duration to wait before the workflow begins execution.
     * @return New `EnqueueOptions` with the delay set
     */
    public @NonNull EnqueueOptions withDelay(@Nullable Duration delay) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the serialization strategy for the workflow arguments.
     *
     * @param serialization The serialization strategy ({@link SerializationStrategy#PORTABLE} for
     *     cross-language compatibility, {@link SerializationStrategy#NATIVE} for Java-specific, or
     *     {@link SerializationStrategy#DEFAULT} for the default behavior)
     * @return New `EnqueueOptions` with the serialization strategy set
     */
    public @NonNull EnqueueOptions withSerialization(
        @Nullable SerializationStrategy serialization) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the authenticated user to associate with the workflow.
     *
     * @param authenticatedUser the authenticated user
     * @return New `EnqueueOptions` with the authenticated user set
     */
    public @NonNull EnqueueOptions withAuthenticatedUser(@Nullable String authenticatedUser) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the assumed role to associate with the workflow.
     *
     * @param assumedRole the assumed role
     * @return New `EnqueueOptions` with the assumed role set
     */
    public @NonNull EnqueueOptions withAssumedRole(@Nullable String assumedRole) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the authenticated roles to associate with the workflow.
     *
     * @param authenticatedRoles the authenticated roles
     * @return New `EnqueueOptions` with the authenticated roles set
     */
    public @NonNull EnqueueOptions withAuthenticatedRoles(@Nullable String... authenticatedRoles) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          authenticatedRoles != null ? List.of(authenticatedRoles) : null,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the authenticated user and roles to associate with the workflow.
     *
     * @param authenticatedUser the authenticated user
     * @param authenticatedRoles the authenticated roles
     * @return New `EnqueueOptions` with the authenticated user and roles set
     */
    public @NonNull EnqueueOptions withAuthentication(
        @Nullable String authenticatedUser, @Nullable String... authenticatedRoles) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          authenticatedUser,
          this.assumedRole,
          authenticatedRoles != null ? List.of(authenticatedRoles) : null,
          this.attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify custom JSON-serializable attributes to attach to the workflow at creation. Attributes
     * are recorded in the workflow status and can be used to filter workflows in {@code
     * listWorkflows}.
     *
     * @param attributes the custom attributes, or an empty map to clear
     * @return New `EnqueueOptions` with the attributes set
     */
    public @NonNull EnqueueOptions withAttributes(@Nullable Map<String, Object> attributes) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          attributes,
          this.applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify the application that owns the enqueued workflow. Only executors running that
     * application dequeue it, so this is how one application enqueues work for a peer sharing its
     * system database. Left unset, the workflow belongs to the enqueueing application — or to no
     * application at all, when the enqueuer has no name of its own.
     *
     * @param applicationName the owning application, or null to leave the workflow with the
     *     enqueueing application
     * @return New `EnqueueOptions` with the application name set
     */
    public @NonNull EnqueueOptions withApplicationName(@Nullable String applicationName) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          applicationName,
          this.workflowIdReusePolicy);
    }

    /**
     * Specify what enqueueing does when a workflow with this ID already exists.
     *
     * @param workflowIdReusePolicy {@link WorkflowIdReusePolicy#RETURN_EXISTING} (the default)
     *     attaches to it, {@link WorkflowIdReusePolicy#REJECT} refuses with {@link
     *     dev.dbos.transact.exceptions.DBOSWorkflowIdInUseException}
     * @return New `EnqueueOptions` with the policy set
     */
    public @NonNull EnqueueOptions withWorkflowIdReusePolicy(
        @Nullable WorkflowIdReusePolicy workflowIdReusePolicy) {
      return new EnqueueOptions(
          this.workflowName,
          this.className,
          this.instanceName,
          this.queueName,
          this.workflowId,
          this.appVersion,
          this.timeout,
          this.deadline,
          this.deduplicationId,
          this.priority,
          this.queuePartitionKey,
          this.delay,
          this.serialization,
          this.authenticatedUser,
          this.assumedRole,
          this.authenticatedRoles,
          this.attributes,
          this.applicationName,
          workflowIdReusePolicy);
    }

    dev.dbos.transact.EnqueueOptions toEnqueueOptions() {
      return new dev.dbos.transact.EnqueueOptions(
          workflowName,
          className,
          instanceName,
          queueName,
          workflowId,
          appVersion,
          timeout != null ? Timeout.of(timeout) : null,
          deadline,
          deduplicationId,
          priority,
          queuePartitionKey,
          delay,
          serialization,
          authenticatedUser,
          assumedRole,
          authenticatedRoles,
          attributes,
          applicationName,
          workflowIdReusePolicy);
    }
  }

  /**
   * Enqueue a workflow. Arguments are serialized as {@link
   * dev.dbos.transact.EnqueueOptions#serialization} says.
   *
   * @param <T> Return type of workflow function
   * @param <E> Exception thrown by workflow function
   * @param options {@link dev.dbos.transact.EnqueueOptions} for enqueuing the workflow
   * @param args Arguments to pass to the workflow function
   * @return WorkflowHandle for retrieving workflow ID, status, and results
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> enqueueWorkflow(
      dev.dbos.transact.@NonNull EnqueueOptions options, @Nullable Object[] args) {
    return enqueueWorkflowInternal(options, args, null, null);
  }

  /**
   * Enqueue a workflow with named as well as positional arguments, for targets that take them — a
   * Python workflow with keyword arguments, say.
   *
   * <p>Only portable serialization carries named arguments, so passing any requires {@link
   * dev.dbos.transact.EnqueueOptions#withSerialization} set to {@link
   * SerializationStrategy#PORTABLE}; otherwise this throws {@link IllegalArgumentException}.
   *
   * @param <T> Return type of workflow function
   * @param <E> Exception thrown by workflow function
   * @param options {@link dev.dbos.transact.EnqueueOptions} for enqueuing the workflow
   * @param positionalArgs Positional arguments to pass to the workflow function
   * @param namedArgs Named arguments to pass to the workflow function (e.g., for Python kwargs)
   * @return WorkflowHandle for retrieving workflow ID, status, and results
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> enqueueWorkflow(
      dev.dbos.transact.@NonNull EnqueueOptions options,
      @Nullable Object[] positionalArgs,
      @Nullable Map<String, Object> namedArgs) {
    return enqueueWorkflowInternal(options, positionalArgs, namedArgs, null);
  }

  /**
   * Every public enqueue lands here. {@code serializationFormat} is for the deprecated overloads,
   * which name a format directly; when it is null the format comes from {@code
   * options.serialization()}. Naming a format that contradicts the options' is refused rather than
   * letting one silently win; {@link SerializationStrategy#DEFAULT} names no format, so it
   * contradicts nothing.
   */
  private <T, E extends Exception> WorkflowHandle<T, E> enqueueWorkflowInternal(
      dev.dbos.transact.EnqueueOptions options,
      @Nullable Object[] positionalArgs,
      @Nullable Map<String, Object> namedArgs,
      @Nullable String serializationFormat) {

    Objects.requireNonNull(options, "options must not be null");

    var optionsFormat =
        options.serialization() != null ? options.serialization().formatName() : null;
    if (serializationFormat != null
        && optionsFormat != null
        && !serializationFormat.equals(optionsFormat)) {
      throw new IllegalArgumentException(
          "EnqueueOptions serialization '%s' conflicts with serialization format '%s'"
              .formatted(optionsFormat, serializationFormat));
    }

    var workflowId =
        Objects.requireNonNullElseGet(options.workflowId(), () -> UUID.randomUUID().toString());

    var execOptions = new ExecutionOptions(workflowId).withOptions(options);
    if (serializationFormat != null) {
      execOptions = execOptions.withSerialization(serializationFormat);
    }
    DBOSExecutor.enqueueWorkflow(
        options.workflowName(),
        options.className(),
        options.instanceName(),
        null,
        positionalArgs,
        namedArgs,
        execOptions,
        null,
        null,
        null,
        options.applicationName(),
        systemDatabase);

    return new WorkflowHandleClient<>(workflowId);
  }

  /**
   * Enqueue a workflow with explicit serialization format and support for both positional and named
   * arguments.
   *
   * @deprecated Set the format with {@link dev.dbos.transact.EnqueueOptions#withSerialization} and
   *     use {@link #enqueueWorkflow(dev.dbos.transact.EnqueueOptions, Object[], Map)}. This
   *     overload will be removed in a future release.
   * @param <T> Return type of workflow function
   * @param <E> Exception thrown by workflow function
   * @param options {@link EnqueueOptions} for configuring the workflow enqueue
   * @param positionalArgs Positional arguments to pass to the workflow function
   * @param namedArgs Named arguments to pass to the workflow function (e.g., for Python kwargs)
   * @param serializationFormat Serialization format string to use; null uses the options'
   *     serialization
   * @return WorkflowHandle for retrieving workflow ID, status, and results
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> enqueueWorkflow(
      @NonNull EnqueueOptions options,
      @Nullable Object[] positionalArgs,
      @Nullable Map<String, Object> namedArgs,
      @Nullable String serializationFormat) {
    Objects.requireNonNull(options, "options must not be null");
    return enqueueWorkflowInternal(
        options.toEnqueueOptions(), positionalArgs, namedArgs, serializationFormat);
  }

  /**
   * Enqueue a workflow.
   *
   * @deprecated Use {@link #enqueueWorkflow(dev.dbos.transact.EnqueueOptions, Object[])}. This
   *     overload will be removed in a future release.
   * @param <T> Return type of workflow function
   * @param <E> Exception thrown by workflow function
   * @param options `DBOSClient.EnqueueOptions` for enqueuing the workflow
   * @param args Arguments to pass to the workflow function
   * @return WorkflowHandle for retrieving workflow ID, status, and results
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> enqueueWorkflow(
      @NonNull EnqueueOptions options, @Nullable Object[] args) {
    Objects.requireNonNull(options, "options must not be null");
    return enqueueWorkflowInternal(options.toEnqueueOptions(), args, null, null);
  }

  /**
   * Enqueue a workflow using portable JSON serialization.
   *
   * @deprecated Set {@link SerializationStrategy#PORTABLE} with {@link
   *     dev.dbos.transact.EnqueueOptions#withSerialization} and use {@link
   *     #enqueueWorkflow(dev.dbos.transact.EnqueueOptions, Object[], Map)}. This method will be
   *     removed in a future release.
   * @param <T> Return type of workflow function
   * @param options `DBOSClient.EnqueueOptions` for enqueuing the workflow
   * @param positionalArgs Positional arguments to pass to the workflow function
   * @param namedArgs Optional named arguments (for workflows that support them, e.g., Python
   *     kwargs)
   * @return WorkflowHandle for retrieving workflow ID, status, and results
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public <T> @NonNull WorkflowHandle<T, PortableWorkflowException> enqueuePortableWorkflow(
      @NonNull EnqueueOptions options,
      @Nullable Object[] positionalArgs,
      @Nullable Map<String, Object> namedArgs) {
    Objects.requireNonNull(options, "options must not be null");
    return enqueueWorkflowInternal(
        options.toEnqueueOptions(), positionalArgs, namedArgs, SerializationUtil.PORTABLE);
  }

  /** Options for sending a message. */
  public record SendOptions(@Nullable SerializationStrategy serialization, boolean sendToForks) {
    /**
     * Create SendOptions with default serialization strategy. Uses the system's default
     * serialization format for message encoding.
     *
     * @return SendOptions configured with default serialization
     */
    public static SendOptions defaults() {
      return new SendOptions(SerializationStrategy.DEFAULT, false);
    }

    /**
     * Create SendOptions with portable JSON serialization strategy. Uses portable JSON format
     * suitable for cross-language workflow communication.
     *
     * @return SendOptions configured with portable JSON serialization
     */
    public static SendOptions portable() {
      return new SendOptions(SerializationStrategy.PORTABLE, false);
    }

    /**
     * Create a new SendOptions with the sendToForks flag set.
     *
     * @param v if true, deliver the message to any forked copies of the destination workflow
     * @return new SendOptions with the sendToForks flag updated
     */
    public SendOptions withSendToForks(boolean v) {
      return new SendOptions(serialization, v);
    }
  }

  /**
   * Send a message to a workflow
   *
   * @param destinationId workflowId of the workflow to receive the message
   * @param message Message contents
   * @param topic Topic for the message
   * @param idempotencyKey If specified, use the value to ensure exactly-once send semantics
   */
  public void send(
      @NonNull String destinationId,
      @NonNull Object message,
      @NonNull String topic,
      @Nullable String idempotencyKey) {
    send(destinationId, message, topic, idempotencyKey, null);
  }

  /**
   * Send a message to a workflow with serialization options
   *
   * @param destinationId workflowId of the workflow to receive the message
   * @param message Message contents
   * @param topic Topic for the message
   * @param idempotencyKey If specified, use the value to ensure exactly-once send semantics
   * @param options Optional send options including serialization type
   */
  public void send(
      @NonNull String destinationId,
      @NonNull Object message,
      @NonNull String topic,
      @Nullable String idempotencyKey,
      @Nullable SendOptions options) {

    String serializationFormat =
        (options != null && options.serialization() != null)
            ? options.serialization().formatName()
            : null;
    boolean sendToForks = options != null && options.sendToForks();

    systemDatabase.sendBulk(
        List.of(new SendMessage(destinationId, message, topic, idempotencyKey)),
        null,
        "DBOS.send",
        sendToForks,
        serializationFormat);
  }

  /**
   * Send multiple messages to workflows using default options
   *
   * @param messages list of messages to send
   */
  public void sendBulk(@NonNull List<SendMessage> messages) {
    sendBulk(messages, null);
  }

  /**
   * Send multiple messages to workflows with serialization options
   *
   * @param messages list of messages to send
   * @param options optional send options including serialization type and fork delivery; null for
   *     defaults
   */
  public void sendBulk(@NonNull List<SendMessage> messages, @Nullable SendOptions options) {
    String serializationFormat =
        (options != null && options.serialization() != null)
            ? options.serialization().formatName()
            : null;
    boolean sendToForks = options != null && options.sendToForks();
    systemDatabase.sendBulk(messages, null, "DBOS.sendBulk", sendToForks, serializationFormat);
  }

  /**
   * Get event from a workflow
   *
   * @param targetId ID of the workflow setting the event
   * @param key Key for the event
   * @param timeout Maximum time duration to wait before timing out
   * @return Optional containing the workflow event value if available, or empty if timeout occurs
   *     or no event found
   */
  public @NonNull Optional<Object> getEvent(
      @NonNull String targetId, @NonNull String key, @NonNull Duration timeout) {
    return Optional.ofNullable(systemDatabase.getEvent(targetId, key, timeout, null));
  }

  /**
   * Read values from a stream as an iterator. This function reads values from a stream identified
   * by the workflow_id and key, returning an iterator that yields each value in order until the
   * stream is closed or the workflow terminates.
   *
   * @param workflowId The workflow instance ID that owns the stream
   * @param key The stream key / name within the workflow
   * @return Iterator that yields each value in the stream
   * @throws dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException if no workflow with that
   *     ID exists
   */
  public @NonNull Iterator<Object> readStream(@NonNull String workflowId, @NonNull String key) {
    return new StreamIterator(workflowId, key, systemDatabase);
  }

  /**
   * Create a handle for a workflow. This call does not ensure that the workflow exists; use the
   * returned handle's `getStatus()`.
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param workflowId ID of the workflow to retrieve
   * @return A `WorkflowHandle` for the specified worflow ID
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> retrieveWorkflow(
      @NonNull String workflowId) {
    return new WorkflowHandleClient<>(workflowId);
  }

  /**
   * Find the workflow ID of the active workflow with the given queue and deduplication ID.
   *
   * @param queueName name of the queue to search
   * @param deduplicationId deduplication ID to look up
   * @return the workflow ID, or {@code null} if not found
   */
  public @Nullable String findWorkflowIdByDeduplicationId(
      @NonNull String queueName, @NonNull String deduplicationId) {
    return systemDatabase.findWorkflowIdByDeduplicationId(queueName, deduplicationId);
  }

  /**
   * As above, with the application owning the holding workflow. The deduplication index is global
   * across the applications sharing a system database, so the holder may be a peer's.
   *
   * @param queueName name of the queue to search
   * @param deduplicationId deduplication ID to look up
   * @return the holder, or {@code null} if no active workflow holds that deduplication ID
   */
  public @Nullable DeduplicationHolder findDeduplicationHolder(
      @NonNull String queueName, @NonNull String deduplicationId) {
    return systemDatabase.findDeduplicationHolder(queueName, deduplicationId);
  }

  /**
   * Extends a debounced DELAYED workflow's delay and replaces its inputs, or reports who holds the
   * pair instead; with {@code ids}, returns them completed with the outcome, as the debouncer's
   * first step does. Used by {@link DebouncerClient}.
   */
  Object debounceDelayedWorkflow(
      String workflowName,
      String className,
      @Nullable String instanceName,
      String queueName,
      String qualifiedDeduplicationId,
      String deduplicationId,
      long delayUntilEpochMs,
      Object[] args,
      @Nullable SerializationStrategy serialization,
      @Nullable DebounceIds ids) {
    return systemDatabase.debounceDelayedWorkflow(
        workflowName,
        className,
        instanceName,
        queueName,
        qualifiedDeduplicationId,
        deduplicationId,
        delayUntilEpochMs,
        args,
        serialization != null ? serialization.formatName() : null,
        ids,
        null);
  }

  /**
   * Enqueues a debounced workflow: DELAYED for the options' delay, capped at {@code
   * debounceDeadline} if not null, and flagged as debounced, which no public option can ask for.
   * Python's {@code _enqueue_debounced}. Used by {@link DebouncerClient}.
   */
  <T, E extends Exception> WorkflowHandle<T, E> enqueueDebounced(
      dev.dbos.transact.EnqueueOptions options, Object[] args, @Nullable Instant debounceDeadline) {
    var workflowId = Objects.requireNonNull(options.workflowId(), "workflowId must not be null");
    DBOSExecutor.enqueueWorkflow(
        options.workflowName(),
        options.className(),
        options.instanceName(),
        null,
        args,
        null,
        new ExecutionOptions(workflowId).withOptions(options).withDebounce(debounceDeadline),
        null,
        null,
        null,
        options.applicationName(),
        systemDatabase);
    return new WorkflowHandleClient<>(workflowId);
  }

  /**
   * See {@link InternalWorkflows#takeOverStrandedDebouncer}. The promised workflow is created as
   * {@link #enqueueDebounced} would enqueue {@code options} under that id. Used by {@link
   * DebouncerClient}.
   */
  @Nullable String takeOverStrandedDebouncer(
      String debouncerWorkflowId,
      dev.dbos.transact.EnqueueOptions options,
      Object[] args,
      @Nullable Instant debounceDeadline) {
    return InternalWorkflows.takeOverStrandedDebouncer(
        systemDatabase,
        debouncerWorkflowId,
        promisedId ->
            DBOSExecutor.workflowStatus(
                systemDatabase,
                options.workflowName(),
                options.className(),
                options.instanceName(),
                args,
                null,
                null,
                null,
                null,
                new ExecutionOptions(promisedId)
                    .withOptions(options)
                    .withDebounce(debounceDeadline),
                options.applicationName()),
        null);
  }

  /**
   * Create a {@link DebouncerClient} that coalesces repeated calls on the same key into a single
   * execution of the named workflow.
   *
   * @param workflowName name of the workflow function to debounce
   * @return a new DebouncerClient bound to this client
   */
  public <R> @NonNull DebouncerClient<R> debouncer(@NonNull String workflowName) {
    return new DebouncerClient<>(this, workflowName);
  }

  /**
   * Cancel a worflow
   *
   * @param workflowId ID of the workflow to cancel
   */
  public void cancelWorkflow(@NonNull String workflowId) {
    cancelWorkflows(List.of(workflowId), false);
  }

  /**
   * Cancel a workflow, optionally also cancelling all descendant workflows.
   *
   * @param workflowId ID of the workflow to cancel
   * @param cancelChildren if true, recursively cancel all descendant workflows
   */
  public void cancelWorkflow(@NonNull String workflowId, boolean cancelChildren) {
    cancelWorkflows(List.of(workflowId), cancelChildren);
  }

  /**
   * Cancel multiple workflows. After this function is called, the next step (not the current one)
   * of each specified workflow will not execute.
   *
   * @param workflowIds a list of workflow IDs to cancel; must not be null
   */
  public void cancelWorkflows(@NonNull List<String> workflowIds) {
    cancelWorkflows(workflowIds, false);
  }

  /**
   * Cancel multiple workflows, optionally also cancelling all descendant workflows.
   *
   * @param workflowIds a list of workflow IDs to cancel; must not be null
   * @param cancelChildren if true, recursively cancel all descendant workflows
   */
  public void cancelWorkflows(@NonNull List<String> workflowIds, boolean cancelChildren) {
    systemDatabase.cancelWorkflows(workflowIds, cancelChildren);
  }

  /**
   * Replace the custom attributes attached to a workflow by ID. Pass null or an empty map to clear
   * all attributes.
   *
   * @param workflowId ID of the workflow whose attributes to update; must not be null
   * @param attributes the new JSON-serializable attributes, or null/empty map to clear all
   *     attributes
   */
  public void updateWorkflowAttributes(
      @NonNull String workflowId, @Nullable Map<String, Object> attributes) {
    systemDatabase.updateWorkflowAttributes(workflowId, attributes);
  }

  /**
   * Resume a workflow starting from the step after the last complete step. This method allows
   * resuming workflows that were previously interrupted, failed, or canceled. The workflow will
   * continue execution from where it left off, replaying any completed steps deterministically.
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param workflowId ID of the workflow to resume; must not be null
   * @param queueName optional queue name to enqueue the resumed workflow to; if null, the workflow
   *     goes back on its own queue, or the internal queue if it has none
   * @return WorkflowHandle for the resumed workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> resumeWorkflow(
      @NonNull String workflowId, @Nullable String queueName) {
    return resumeWorkflow(workflowId, queueName, null);
  }

  /**
   * Resume a workflow starting from the step after the last complete step, on a given queue and in
   * a given partition. The workflow will continue execution from where it left off, replaying any
   * completed steps deterministically.
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param workflowId ID of the workflow to resume; must not be null
   * @param queueName optional queue name to enqueue the resumed workflow to; if null, the workflow
   *     goes back on its own queue, or the internal queue if it has none
   * @param queuePartitionKey optional partition to enqueue the resumed workflow in; if null, the
   *     workflow keeps its own partition
   * @return WorkflowHandle for the resumed workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> resumeWorkflow(
      @NonNull String workflowId, @Nullable String queueName, @Nullable String queuePartitionKey) {
    systemDatabase.resumeWorkflows(List.of(workflowId), queueName, queuePartitionKey);
    return retrieveWorkflow(workflowId);
  }

  /**
   * Resume a workflow starting from the step after the last complete step, back on its own queue.
   * This method is equivalent to calling {@code resumeWorkflow(workflowId, null)}. The workflow
   * will continue execution from where it left off, replaying any completed steps
   * deterministically.
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param workflowId ID of the workflow to resume; must not be null
   * @return WorkflowHandle for the resumed workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> resumeWorkflow(
      @NonNull String workflowId) {
    return resumeWorkflow(workflowId, null);
  }

  /**
   * Resume multiple workflows starting from the step after the last complete step for each
   * workflow, each back on its own queue. This method is equivalent to calling {@code
   * resumeWorkflows(workflowIds, null)}. Each workflow will continue execution from where it left
   * off, replaying any completed steps deterministically.
   *
   * @param workflowIds a list of workflow IDs to resume; must not be null
   * @return A list of handles to the resumed workflows
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> resumeWorkflows(
      @NonNull List<String> workflowIds) {
    return resumeWorkflows(workflowIds, null);
  }

  /**
   * Resume multiple workflows starting from the step after the last complete step for each
   * workflow. This method allows bulk resumption of workflows that were previously interrupted,
   * failed, or canceled. Each workflow will continue execution from where it left off, replaying
   * any completed steps deterministically.
   *
   * @param workflowIds a list of workflow IDs to resume; must not be null
   * @param queueName optional queue name to enqueue the resumed workflows to; if null, each
   *     workflow goes back on its own queue, or the internal queue if it has none
   * @return A list of handles to the resumed workflows
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> resumeWorkflows(
      @NonNull List<String> workflowIds, @Nullable String queueName) {
    return resumeWorkflows(workflowIds, queueName, null);
  }

  /**
   * Resume multiple workflows starting from the step after the last complete step for each
   * workflow, on a given queue and in a given partition. Each workflow will continue execution from
   * where it left off, replaying any completed steps deterministically.
   *
   * @param workflowIds a list of workflow IDs to resume; must not be null
   * @param queueName optional queue name to enqueue the resumed workflows to; if null, each
   *     workflow goes back on its own queue, or the internal queue if it has none
   * @param queuePartitionKey optional partition to enqueue the resumed workflows in; if null, each
   *     workflow keeps its own partition
   * @return A list of handles to the resumed workflows
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> resumeWorkflows(
      @NonNull List<String> workflowIds,
      @Nullable String queueName,
      @Nullable String queuePartitionKey) {
    systemDatabase.resumeWorkflows(workflowIds, queueName, queuePartitionKey);
    return workflowIds.stream().map(this::retrieveWorkflow).toList();
  }

  /**
   * Delete a workflow from the system. This permanently removes the workflow and its associated
   * data from the database. Child workflows are preserved by default.
   *
   * <p>Transactional step checkpoints are not deleted; see {@link #deleteWorkflows(List, boolean)}.
   *
   * @param workflowId ID of the workflow to delete; must not be null
   */
  public void deleteWorkflow(@NonNull String workflowId) {
    deleteWorkflows(List.of(workflowId), false);
  }

  /**
   * Delete a workflow from the system. This permanently removes the workflow and its associated
   * data from the database.
   *
   * <p>Transactional step checkpoints are not deleted; see {@link #deleteWorkflows(List, boolean)}.
   *
   * @param workflowId ID of the workflow to delete; must not be null
   * @param deleteChildren if true, also delete any child workflows; if false, preserve child
   *     workflows
   */
  public void deleteWorkflow(@NonNull String workflowId, boolean deleteChildren) {
    deleteWorkflows(List.of(workflowId), deleteChildren);
  }

  /**
   * Delete multiple workflows from the system. This permanently removes the workflows and their
   * associated data from the database. Child workflows are preserved by default.
   *
   * <p>Transactional step checkpoints are not deleted; see {@link #deleteWorkflows(List, boolean)}.
   *
   * @param workflowIds a list of workflow IDs to delete; must not be null
   */
  public void deleteWorkflows(@NonNull List<String> workflowIds) {
    deleteWorkflows(workflowIds, false);
  }

  /**
   * Delete multiple workflows from the system. This permanently removes the workflows and their
   * associated data from the database.
   *
   * <p>A client cannot reach the application's databases, so unlike {@link
   * DBOS#deleteWorkflows(List, boolean)}, it does not delete the checkpoints transactional step
   * factories keep there. A new workflow started under a deleted ID replays the recorded result of
   * any transactional step that still has one instead of running it. To delete those checkpoints
   * too, delete from within the application; that also works for an ID a client already deleted.
   * Children are found through their own status rows, so if a client deleted those too, pass the
   * children's IDs.
   *
   * @param workflowIds a list of workflow IDs to delete; must not be null
   * @param deleteChildren if true, also delete any child workflows; if false, preserve child
   *     workflows
   */
  public void deleteWorkflows(@NonNull List<String> workflowIds, boolean deleteChildren) {
    systemDatabase.deleteWorkflows(workflowIds, deleteChildren);
  }

  /**
   * Fork a workflow, providing a handle to the new workflow
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param originalWorkflowId ID of the workflow to fork
   * @param startStep Step number for starting the new fork of the workflow; if zero start from the
   *     beginning
   * @param options Options for forking;
   * @return `WorkflowHandle` for the new workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> forkWorkflow(
      @NonNull String originalWorkflowId, int startStep, @NonNull ForkOptions options) {
    var forkedWorkflowId = systemDatabase.forkWorkflow(originalWorkflowId, startStep, options);
    return retrieveWorkflow(forkedWorkflowId);
  }

  /**
   * Rewind a workflow: re-run it in place, under the same ID, from the step provided. Only a
   * workflow in a terminal state can be rewound. See {@link DBOS#rewindWorkflow(String, int,
   * RewindOptions)} for what a rewind discards.
   *
   * <p>A client cannot reach the application's databases, so unlike {@link DBOS#rewindWorkflow}, it
   * does not delete the checkpoints transactional step factories keep there. A transactional step
   * past the cut that still has one replays its recorded result instead of running again. To re-run
   * those transactions, rewind from within the application.
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param workflowId ID of the workflow to rewind
   * @param startStep the first step to discard and run again; 0 re-runs the whole workflow
   * @param options Options for the rewind
   * @return `WorkflowHandle` for the rewound workflow
   * @throws dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException if the workflow does not
   *     exist
   * @throws IllegalArgumentException if {@code startStep} is negative
   * @throws IllegalStateException if the workflow is not in a terminal state, or its status changed
   *     while it was being rewound; in the second case, retry the rewind
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> rewindWorkflow(
      @NonNull String workflowId, int startStep, @NonNull RewindOptions options) {
    systemDatabase.rewindWorkflows(List.of(new WorkflowRewind(workflowId, startStep)), options);
    return retrieveWorkflow(workflowId);
  }

  /**
   * Rewind a workflow: re-run it in place, under the same ID, from the step provided. See {@link
   * #rewindWorkflow(String, int, RewindOptions)}.
   *
   * @param <T> Type of the workflow's return value
   * @param <E> Type of any checked exception thrown by the workflow
   * @param workflowId ID of the workflow to rewind
   * @param startStep the first step to discard and run again; 0 re-runs the whole workflow
   * @return `WorkflowHandle` for the rewound workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> rewindWorkflow(
      @NonNull String workflowId, int startStep) {
    return rewindWorkflow(workflowId, startStep, new RewindOptions());
  }

  /**
   * Get the status of a workflow
   *
   * @param workflowId ID of the workflow to query for status
   * @return WorkflowStatus of the workflow, or empty if the workflow does not exist
   */
  public @NonNull Optional<WorkflowStatus> getWorkflowStatus(@NonNull String workflowId) {
    return Optional.ofNullable(systemDatabase.getWorkflowStatus(workflowId));
  }

  /**
   * List workflows matching the supplied input filter criteria
   *
   * @param input Filter criteria to use for listing workflows. Pass null to list all workflows.
   * @return list of workflows matching the `ListWorkflowsInput` criteria
   */
  public @NonNull List<WorkflowStatus> listWorkflows(@Nullable ListWorkflowsInput input) {
    return systemDatabase.listWorkflows(input);
  }

  /**
   * List the steps executed by a workflow
   *
   * @param workflowId ID of the workflow to list
   * @return List of steps executed by the workflow
   */
  public @NonNull List<StepInfo> listWorkflowSteps(@NonNull String workflowId) {
    return listWorkflowSteps(workflowId, null, null);
  }

  /**
   * List the steps executed by a workflow with optional pagination
   *
   * @param workflowId ID of the workflow to list
   * @param limit Maximum number of steps to return
   * @param offset Number of steps to skip before returning
   * @return List of steps executed by the workflow
   */
  public @NonNull List<StepInfo> listWorkflowSteps(
      @NonNull String workflowId, Integer limit, Integer offset) {
    return systemDatabase.listWorkflowSteps(workflowId, true, limit, offset);
  }

  /**
   * List all registered application versions, ordered by timestamp descending.
   *
   * @return list of {@link VersionInfo} records
   */
  public @NonNull List<VersionInfo> listApplicationVersions() {
    return systemDatabase.listApplicationVersions();
  }

  /**
   * Get the most recently promoted application version.
   *
   * @return the latest {@link VersionInfo}
   */
  public @NonNull VersionInfo getLatestApplicationVersion() {
    return systemDatabase.getLatestApplicationVersion();
  }

  /**
   * Re-own a system database's rows after an application is renamed, or adopt the rows no
   * application owns.
   *
   * <p>Stop the application being renamed first: its dequeues claim rows, and would race this.
   *
   * @param oldName the application being renamed; null adopts only unclaimed rows
   * @param newName the application that ends up owning the rows
   * @param batchSize workflows and steps re-owned per transaction; null moves them all in one
   *     transaction. A re-run resumes where an interrupted one stopped.
   * @param adoptUnclaimedRows whether to also take rows no application owns
   * @return how many rows moved, by table
   */
  public @NonNull ApplicationRowCounts renameApplication(
      @Nullable String oldName,
      @NonNull String newName,
      @Nullable Integer batchSize,
      boolean adoptUnclaimedRows) {
    return systemDatabase.renameApplication(oldName, newName, batchSize, adoptUnclaimedRows);
  }

  /**
   * Re-own a system database's rows after an application is renamed, moving workflows and steps in
   * batches of {@link ApplicationRenameDAO#DEFAULT_RENAME_BATCH_SIZE}.
   *
   * @param oldName the application being renamed; null adopts only unclaimed rows
   * @param newName the application that ends up owning the rows
   * @return how many rows moved, by table
   */
  public @NonNull ApplicationRowCounts renameApplication(
      @Nullable String oldName, @NonNull String newName) {
    return renameApplication(
        oldName, newName, ApplicationRenameDAO.DEFAULT_RENAME_BATCH_SIZE, false);
  }

  /**
   * Promote an existing version to be the latest application version by updating its timestamp.
   *
   * @param versionName the version to promote; it must already exist
   */
  public void setLatestApplicationVersion(@NonNull String versionName) {
    setLatestApplicationVersion(versionName, null);
  }

  /**
   * Promote an existing version to be the latest application version, on behalf of an application.
   *
   * @param versionName the version to promote; it must already exist
   * @param applicationName the application to act as; null takes this client's own. Promoting a
   *     version a different application registered throws {@link
   *     dev.dbos.transact.exceptions.DBOSApplicationNameConflictException}. Promotion also claims
   *     an unclaimed version, which would otherwise read as every peer's latest.
   */
  public void setLatestApplicationVersion(
      @NonNull String versionName, @Nullable String applicationName) {
    systemDatabase.updateApplicationVersionTimestamp(versionName, Instant.now(), applicationName);
  }

  /**
   * Create a cron schedule. The scheduleId is generated if null.
   *
   * <p>{@link WorkflowSchedule#applicationName} names the application that owns the schedule and
   * runs its workflows, defaulting to this client's own. Leaving both unset creates an unclaimed
   * schedule, which every application sharing the system database will run.
   *
   * @param schedule the schedule configuration
   */
  public void createSchedule(@NonNull WorkflowSchedule schedule) {
    systemDatabase.createSchedule(schedule);
  }

  /**
   * Get a schedule by name.
   *
   * @param name schedule name
   * @return the schedule, or empty if not found
   */
  public @NonNull Optional<WorkflowSchedule> getSchedule(@NonNull String name) {
    return systemDatabase.getSchedule(name);
  }

  /**
   * List schedules with optional filters.
   *
   * @param status filter by status; null means no filter
   * @param workflowName filter by workflow name; null means no filter
   * @param namePrefix filter by schedule name prefix; null means no filter
   * @return matching schedules
   */
  public @NonNull List<WorkflowSchedule> listSchedules(
      @Nullable List<ScheduleStatus> status,
      @Nullable List<String> workflowName,
      @Nullable List<String> namePrefix) {
    return systemDatabase.listSchedules(status, workflowName, namePrefix);
  }

  /**
   * List schedules owned by the given applications, plus unclaimed ones.
   *
   * @param applicationName the applications whose schedules to list. Null lists this client's own
   *     application's; an empty list covers every application's.
   */
  public @NonNull List<WorkflowSchedule> listSchedules(
      @Nullable List<ScheduleStatus> status,
      @Nullable List<String> workflowName,
      @Nullable List<String> namePrefix,
      @Nullable List<String> applicationName) {
    return systemDatabase.listSchedules(status, workflowName, namePrefix, applicationName);
  }

  /**
   * Delete a schedule by name. No-op if the schedule does not exist.
   *
   * @param name schedule name
   */
  public void deleteSchedule(@NonNull String name) {
    systemDatabase.deleteSchedule(name);
  }

  /**
   * Pause a schedule. A paused schedule does not fire.
   *
   * @param name schedule name
   */
  public void pauseSchedule(@NonNull String name) {
    systemDatabase.pauseSchedule(name);
  }

  /**
   * Resume a paused schedule so it begins firing again.
   *
   * @param name schedule name
   */
  public void resumeSchedule(@NonNull String name) {
    systemDatabase.resumeSchedule(name);
  }

  /**
   * Atomically create or replace a set of schedules.
   *
   * @param schedules the schedules to apply
   */
  public void applySchedules(@NonNull List<@NonNull WorkflowSchedule> schedules) {
    systemDatabase.applySchedules(schedules);
  }

  /**
   * Atomically create or replace a set of schedules.
   *
   * @param schedules the schedules to apply
   */
  public void applySchedules(@NonNull WorkflowSchedule... schedules) {
    systemDatabase.applySchedules(Arrays.asList(schedules));
  }

  /**
   * Enqueue all executions of a schedule that would have run between {@code start} (exclusive) and
   * {@code end} (inclusive).
   *
   * <p>Uses the same deterministic workflow IDs as the live scheduler, so already-executed times
   * are not run again.
   *
   * @param scheduleName name of an existing schedule
   * @param start start of the backfill window (exclusive)
   * @param end end of the backfill window (inclusive)
   * @return handles to the executions for every time in the window, including any already run
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> backfillSchedule(
      @NonNull String scheduleName, @NonNull Instant start, @NonNull Instant end) {
    var ids = DBOSExecutor.backfillSchedule(scheduleName, start, end, systemDatabase);
    return ids.stream().<WorkflowHandle<Object, Exception>>map(this::retrieveWorkflow).toList();
  }

  /**
   * Immediately enqueue the scheduled workflow at the current time.
   *
   * @param scheduleName name of an existing schedule
   * @return handle to the enqueued execution
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> triggerSchedule(
      @NonNull String scheduleName) {
    var id = DBOSExecutor.triggerSchedule(scheduleName, systemDatabase);
    return retrieveWorkflow(id);
  }

  /**
   * Sets a delay for a workflow, causing it to be paused for a specified duration or until a
   * specific time. This is useful for implementing delays, timeouts, or scheduling workflows to
   * resume at a later time.
   *
   * @param workflowId the unique identifier of the workflow to delay
   * @param delay the duration to delay the workflow from now
   * @throws IllegalArgumentException if the workflow ID is invalid
   */
  public void setWorkflowDelay(@NonNull String workflowId, @NonNull Duration delay) {
    var wfDelay = new WorkflowDelay.Delay(Objects.requireNonNull(delay, "delay must not be null"));
    systemDatabase.setWorkflowDelay(workflowId, wfDelay);
  }

  /**
   * Sets a delay for a workflow, causing it to be paused for a specified duration or until a
   * specific time. This is useful for implementing delays, timeouts, or scheduling workflows to
   * resume at a later time.
   *
   * @param workflowId the unique identifier of the workflow to delay
   * @param delayUntil the absolute time until which to delay the workflow
   * @throws IllegalArgumentException if the workflow ID is invalid
   */
  public void setWorkflowDelay(@NonNull String workflowId, @NonNull Instant delayUntil) {
    var wfDelay =
        new WorkflowDelay.DelayUntil(
            Objects.requireNonNull(delayUntil, "delayUntil must not be null"));
    systemDatabase.setWorkflowDelay(workflowId, wfDelay);
  }

  /**
   * Register a database-backed dynamic queue. Uses {@link QueueConflictResolution#ALWAYS_UPDATE} by
   * default.
   *
   * @param name Queue name
   * @param options Configuration options
   */
  public void registerQueue(@NonNull String name, @NonNull QueueOptions options) {
    registerQueue(name, options, QueueConflictResolution.ALWAYS_UPDATE);
  }

  /**
   * Register a database-backed dynamic queue.
   *
   * <p>{@link QueueConflictResolution#UPDATE_IF_LATEST_VERSION} is not supported by {@code
   * DBOSClient} because clients are not associated with an application version. Use {@link
   * QueueConflictResolution#ALWAYS_UPDATE} or {@link QueueConflictResolution#NEVER_UPDATE}.
   *
   * @param name Queue name
   * @param options Configuration options
   * @param onConflict How to handle an existing queue with the same name
   */
  public void registerQueue(
      @NonNull String name,
      @NonNull QueueOptions options,
      @NonNull QueueConflictResolution onConflict) {
    registerQueue(name, options, onConflict, null);
  }

  /**
   * Register a database-backed dynamic queue on behalf of an application.
   *
   * @param name Queue name
   * @param options Configuration options
   * @param onConflict How to handle an existing queue with the same name
   * @param applicationName the application that owns this queue and polls it. Null takes this
   *     client's own application, leaving the queue unclaimed if the client has none. Registering a
   *     queue a different application already owns throws {@link
   *     dev.dbos.transact.exceptions.DBOSApplicationNameConflictException}, since a queue name is
   *     an address shared across the applications on this system database.
   */
  public void registerQueue(
      @NonNull String name,
      @NonNull QueueOptions options,
      @NonNull QueueConflictResolution onConflict,
      @Nullable String applicationName) {
    if (onConflict == QueueConflictResolution.UPDATE_IF_LATEST_VERSION) {
      throw new IllegalArgumentException(
          "DBOSClient.registerQueue does not support UPDATE_IF_LATEST_VERSION because clients are"
              + " not associated with an application version. Use ALWAYS_UPDATE or NEVER_UPDATE.");
    }
    systemDatabase.upsertQueue(
        name, options, onConflict == QueueConflictResolution.ALWAYS_UPDATE, applicationName);
  }

  /**
   * Update the configuration of a database-backed dynamic queue. Only fields that are present in
   * {@code options} are written; absent fields are left unchanged.
   *
   * <p>Setting {@code concurrency} or {@code workerConcurrency} to 0 pauses the queue: nothing more
   * is dequeued from it until the limit is raised again. A narrower limit may not exceed a wider
   * one, and the per-partition concurrency limits must be at least 1, so {@code workerConcurrency}
   * can be 0 unless {@code partitionWorkerConcurrency} is set, and {@code concurrency} can be 0
   * only if {@code workerConcurrency} is 0 or unset and neither per-partition concurrency limit is
   * set.
   *
   * @param name Queue name
   * @param options Fields to update
   */
  public void updateQueue(@NonNull String name, @NonNull QueueOptions options) {
    systemDatabase.updateQueue(name, options);
  }

  /**
   * Retrieve a database-backed dynamic queue by name.
   *
   * @param name Queue name
   * @return the queue if it exists in the database, or empty
   */
  public @NonNull Optional<Queue> findQueue(@NonNull String name) {
    return systemDatabase.findQueue(name);
  }

  /**
   * List all database-backed dynamic queues.
   *
   * @return list of all queues currently registered in the database
   */
  public @NonNull List<Queue> listQueues() {
    return systemDatabase.listQueues();
  }

  /**
   * List database-backed queues owned by the given applications, plus unclaimed ones.
   *
   * @param applicationName the applications whose queues to list. Null lists this client's own
   *     application's; an empty list covers every application's.
   */
  public @NonNull List<Queue> listQueues(@Nullable List<String> applicationName) {
    return systemDatabase.listQueues(applicationName);
  }

  /**
   * Delete a database-backed dynamic queue.
   *
   * @param name Queue name
   * @return true if the queue was deleted, false if it did not exist
   */
  public boolean deleteQueue(@NonNull String name) {
    return systemDatabase.deleteQueue(name);
  }
}
