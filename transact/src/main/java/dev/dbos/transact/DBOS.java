package dev.dbos.transact;

import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.context.DBOSContext;
import dev.dbos.transact.execution.DBOSExecutor;
import dev.dbos.transact.execution.DBOSLifecycleListener;
import dev.dbos.transact.execution.ThrowingRunnable;
import dev.dbos.transact.execution.ThrowingSupplier;
import dev.dbos.transact.internal.DBOSIntegration;
import dev.dbos.transact.internal.DBOSInvocationHandler;
import dev.dbos.transact.internal.QueueRegistry;
import dev.dbos.transact.internal.StepCheckpointStore;
import dev.dbos.transact.internal.Validation;
import dev.dbos.transact.internal.WorkflowRegistry;
import dev.dbos.transact.migrations.MigrationManager;
import dev.dbos.transact.spi.WorkflowRewind;
import dev.dbos.transact.workflow.Debouncer;
import dev.dbos.transact.workflow.ForkOptions;
import dev.dbos.transact.workflow.ListWorkflowsInput;
import dev.dbos.transact.workflow.Queue;
import dev.dbos.transact.workflow.QueueConflictResolution;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.RewindOptions;
import dev.dbos.transact.workflow.ScheduleStatus;
import dev.dbos.transact.workflow.SendMessage;
import dev.dbos.transact.workflow.SerializationStrategy;
import dev.dbos.transact.workflow.Step;
import dev.dbos.transact.workflow.StepInfo;
import dev.dbos.transact.workflow.StepOptions;
import dev.dbos.transact.workflow.VersionInfo;
import dev.dbos.transact.workflow.Workflow;
import dev.dbos.transact.workflow.WorkflowDelay;
import dev.dbos.transact.workflow.WorkflowHandle;
import dev.dbos.transact.workflow.WorkflowSchedule;
import dev.dbos.transact.workflow.WorkflowStatus;
import dev.dbos.transact.workflow.internal.InternalWorkflows;

import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.time.Instant;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Properties;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;

import org.jspecify.annotations.NonNull;
import org.jspecify.annotations.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Facade for context-based access to DBOS. `DBOS` is responsible for: Lifecycle - configuring,
 * launching, and shutting down DBOS Starting, enqueuing, and managing workflows Interacting with
 * workflows - getting status, results, events, and messages Accessing the workflow context Etc.
 */
public class DBOS implements AutoCloseable {
  private static final Logger logger = LoggerFactory.getLogger(DBOS.class);
  private static final String DBOS_VERSION = loadVersionFromResources();

  private final WorkflowRegistry workflowRegistry = new WorkflowRegistry();
  private final QueueRegistry queueRegistry = new QueueRegistry();
  private final Set<DBOSLifecycleListener> lifecycleRegistry = ConcurrentHashMap.newKeySet();
  private final Set<StepCheckpointStore> stepCheckpointStores = ConcurrentHashMap.newKeySet();
  // Tests that inspect a finished workflow's transactional step checkpoints turn the deletion at
  // completion off. Kept here rather than on the executor so it survives a relaunch.
  private boolean keepCompletedStepCheckpoints = false;
  private final DBOSConfig config;
  private final AtomicReference<DBOSExecutor> dbosExecutor = new AtomicReference<>();
  private final DBOSIntegration integration;

  private AlertHandler alertHandler;

  /**
   * Construct a new DBOS instance with the provided configuration.
   *
   * @param config the DBOS configuration; must not be null
   * @throws NullPointerException if config or required config fields are null
   */
  public DBOS(@NonNull DBOSConfig config) {
    Objects.requireNonNull(config, "DBOSConfig must not be null");
    Objects.requireNonNull(config.appName(), "DBOSConfig.appName must not be null");
    if (config.dataSource() == null) {
      Objects.requireNonNull(config.databaseUrl(), "DBOSConfig.databaseUrl must not be null");
      Objects.requireNonNull(config.dbUser(), "DBOSConfig.dbUser must not be null");
      Objects.requireNonNull(config.dbPassword(), "DBOSConfig.dbPassword must not be null");
    }

    this.config = new DBOSConfig(config);
    this.integration =
        new DBOSIntegration(
            this.config,
            this.workflowRegistry,
            dbosExecutor::get,
            this::registerLifecycleListener,
            this::registerStepCheckpointStore);
    // Register the built-in debouncer workflow directly (without a proxy). Debouncer no
    // longer starts it, but one an older SDK version enqueued can still be recovered here when the
    // application version is pinned across the upgrade.
    var internalWorkflows = new InternalWorkflows(this, dbosExecutor::get);
    workflowRegistry.registerInternalInstance(internalWorkflows);
    workflowRegistry.registerInternalWorkflow(
        Constants.DEBOUNCER_WORKFLOW_NAME,
        Constants.DEBOUNCER_CLASS_NAME,
        internalWorkflows,
        InternalWorkflows.debouncerWorkflowMethod());
  }

  /**
   * Close this DBOS instance and shut down all associated resources. This method delegates to
   * {@link #shutdown()}.
   */
  @Override
  public void close() {
    shutdown();
  }

  private static @Nullable String loadVersionFromResources() {
    final String PROPERTIES_FILE = "/dev/dbos/transact/app.properties";
    final String VERSION_KEY = "app.version";
    Properties props = new Properties();
    try (InputStream input = DBOS.class.getResourceAsStream(PROPERTIES_FILE)) {
      if (input == null) {
        logger.warn("Could not find {} resource file", PROPERTIES_FILE);
        return "<unknown (resource missing)>";
      }

      // Load the properties from the file
      props.load(input);

      // Retrieve the version property, defaulting to "unknown"
      return props.getProperty(VERSION_KEY, "<unknown>");
    } catch (IOException ex) {
      logger.error("Error loading version properties", ex);
      return "<unknown (IO Error)>";
    }
  }

  /**
   * Get the current DBOS version.
   *
   * @return the DBOS version string
   */
  public static String version() {
    return DBOS_VERSION;
  }

  /**
   * Register a lifecycle listener that receives callbacks when DBOS is launched or shut down
   *
   * @param listener the lifecycle listener to register
   */
  private void registerLifecycleListener(@NonNull DBOSLifecycleListener listener) {
    if (dbosExecutor.get() != null) {
      throw new IllegalStateException("Cannot register lifecycle listener after DBOS is launched");
    }

    lifecycleRegistry.add(listener);
  }

  /**
   * Register a DBOS queue. This must be called on each queue prior to launch, so that recovery has
   * the queue options available.
   *
   * @param queue `Queue` to register
   * @deprecated In-memory queues have been replaced by database-backed queues. Use {@link
   *     #registerQueue(String, QueueOptions)} after launch.
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public void registerQueue(@NonNull Queue queue) {
    if (dbosExecutor.get() != null) {
      throw new IllegalStateException("Cannot build a queue after DBOS is launched");
    }

    queueRegistry.register(queue);
  }

  /**
   * Register a set of DBOS queues. Each queue must be registered prior to launch, so that recovery
   * has the queue options available.
   *
   * @param queues collection of `Queue` instances to register
   * @deprecated Use {@link #registerQueue(String, QueueOptions)} after launch, once per queue.
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public void registerQueues(@NonNull Queue... queues) {
    for (Queue queue : queues) {
      registerQueue(queue);
    }
  }

  /**
   * Register a database-backed dynamic queue. Must be called after launch. Queue configuration can
   * be updated at runtime via {@link #updateQueue(String, QueueOptions)}.
   *
   * <p>Uses {@link QueueConflictResolution#UPDATE_IF_LATEST_VERSION} by default: the existing
   * configuration is overwritten only if this executor is running the latest application version.
   *
   * @param name Queue name
   * @param options Initial configuration options
   */
  public void registerQueue(@NonNull String name, @NonNull QueueOptions options) {
    ensureLaunched("registerQueue")
        .registerDynamicQueue(name, options, QueueConflictResolution.UPDATE_IF_LATEST_VERSION);
  }

  /**
   * Register a database-backed dynamic queue. Must be called after launch. Queue configuration can
   * be updated at runtime via {@link #updateQueue(String, QueueOptions)}.
   *
   * @param name Queue name
   * @param options Initial configuration options
   * @param onConflict How to handle an existing queue with the same name
   */
  public void registerQueue(
      @NonNull String name,
      @NonNull QueueOptions options,
      @NonNull QueueConflictResolution onConflict) {
    ensureLaunched("registerQueue").registerDynamicQueue(name, options, onConflict);
  }

  /**
   * Update the configuration of a database-backed dynamic queue. Must be called after launch. Only
   * fields that are present in {@code options} are written; absent fields are left unchanged.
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
    ensureLaunched("updateQueue").updateDynamicQueue(name, options);
  }

  /**
   * Retrieve a database-backed dynamic queue by name. Must be called after launch.
   *
   * @param name Queue name
   * @return the queue if it exists in the database, or empty
   */
  public @NonNull Optional<Queue> findQueue(@NonNull String name) {
    return ensureLaunched("findQueue").findDynamicQueue(name);
  }

  /**
   * Delete a database-backed dynamic queue. Must be called after launch.
   *
   * @param name Queue name
   * @return true if the queue was deleted, false if it did not exist
   */
  public boolean deleteQueue(@NonNull String name) {
    return ensureLaunched("deleteQueue").deleteDynamicQueue(name);
  }

  /**
   * List all database-backed dynamic queues. Must be called after launch.
   *
   * @return list of all queues currently registered in the database
   */
  public @NonNull List<Queue> listQueues() {
    return ensureLaunched("listQueues").listDynamicQueues();
  }

  /**
   * List database-backed dynamic queues owned by these applications, plus unclaimed ones. Must be
   * called after launch.
   *
   * @param applicationName the applications whose queues to list; null lists this application's
   * @return matching queues
   */
  public @NonNull List<Queue> listQueues(@Nullable List<String> applicationName) {
    return ensureLaunched("listQueues").listDynamicQueues(applicationName);
  }

  /**
   * Register all workflows and steps in the provided class instance
   *
   * @param <T> The interface type for the instance
   * @param interfaceClass The interface class for the workflows
   * @param target An implementation instance providing the workflow and step function code
   * @return A proxy, with interface {@literal <T>}, that provides durability for the workflow
   *     functions
   */
  public <T> @NonNull T registerProxy(@NonNull Class<T> interfaceClass, @NonNull T target) {
    return registerProxy(interfaceClass, target, null);
  }

  /**
   * Register all workflows and steps in the provided class instance
   *
   * @param <T> The interface type for the instance
   * @param interfaceClass The interface class for the workflows
   * @param target An implementation instance providing the workflow and step function code
   * @param instanceName Name of the instance, allowing multiple instances of the same class to be
   *     registered
   * @return A proxy, with interface {@literal <T>}, that provides durability for the workflow
   *     functions
   */
  public <T> @NonNull T registerProxy(
      @NonNull Class<T> interfaceClass, @NonNull T target, @Nullable String instanceName) {
    if (dbosExecutor.get() != null) {
      throw new IllegalStateException("Cannot register workflow after DBOS is launched");
    }
    Objects.requireNonNull(interfaceClass, "interfaceClass must not be null");
    Objects.requireNonNull(target, "target must not be null");

    if (!hasWorkflowsOrSteps(target)) {
      throw new IllegalArgumentException("Target does not contain any @Workflow or @Step methods");
    }

    workflowRegistry.registerInstance(instanceName, target);

    for (var method : target.getClass().getDeclaredMethods()) {
      var wfTag = method.getAnnotation(Workflow.class);
      if (wfTag != null) {
        method.setAccessible(true); // In case it's not public
        integration.registerWorkflow(wfTag, target, method, instanceName);
      }
    }

    return DBOSInvocationHandler.createProxy(
        interfaceClass, target, instanceName, dbosExecutor::get);
  }

  /**
   * Check if the provided target object contains any methods annotated with @Workflow.
   *
   * @param target the object to check for workflow methods
   * @return true if the target contains at least one @Workflow annotated method, false otherwise
   * @throws NullPointerException if target is null
   */
  static boolean hasWorkflowsOrSteps(@NonNull Object target) {
    var methods =
        Objects.requireNonNull(target, "target can not be null").getClass().getDeclaredMethods();
    for (var method : methods) {
      if (method.isAnnotationPresent(Workflow.class) || method.isAnnotationPresent(Step.class)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Registers an {@link AlertHandler} to handle alerts generated by DBOS. This method must be
   * called before DBOS is launched; attempting to register an alert handler after launch will
   * result in an {@link IllegalStateException}.
   *
   * @param handler the {@link AlertHandler} instance to register; must not be null
   * @throws IllegalStateException if called after DBOS has been launched
   */
  public void registerAlertHandler(AlertHandler handler) {
    if (dbosExecutor.get() != null) {
      throw new IllegalStateException("Cannot set alert handler after DBOS is launched");
    }

    this.alertHandler = handler;
  }

  // package private method for test purposes
  @Nullable DBOSExecutor getDbosExecutor() {
    return dbosExecutor.get();
  }

  // The executor takes a snapshot of the stores at launch, so a factory created afterwards would
  // never have its checkpoints deleted.
  private void registerStepCheckpointStore(StepCheckpointStore store) {
    if (dbosExecutor.get() != null) {
      throw new IllegalStateException(
          "Transactional step factories must be created before DBOS is launched");
    }
    stepCheckpointStores.add(store);
  }

  /**
   * Launch DBOS, and start recovery.
   *
   * <p>If launch throws, for example because migrations are off and the system database is missing
   * a migration, whatever it started is shut down and this instance is left as if launch had never
   * been called, so a later {@code launch()} tries again from the start.
   *
   * <p>Does nothing while DBOS is launched, nor while a {@link #shutdown(Duration)} is still under
   * way, which leaves it shut down; call it once the shutdown has returned.
   */
  public void launch() {
    logger.info("Launching DBOS v{}", DBOS.version());

    var existing = dbosExecutor.get();
    if (existing != null && existing.isClosing()) {
      logger.warn("DBOS is shutting down, so launch() did nothing; call it after the shutdown");
      return;
    }
    if (existing == null) {
      var executor = new DBOSExecutor(config);

      if (dbosExecutor.compareAndSet(null, executor)) {
        try {
          if (config.migrate()) {
            MigrationManager.runMigrations(config);
          } else {
            // The deployment owns the schema, but it must have every migration this SDK defines.
            MigrationManager.validateSysDbVersion(config);
          }

          executor.start(
              this,
              new HashSet<>(this.lifecycleRegistry),
              workflowRegistry.getWorkflowSnapshot(),
              workflowRegistry.getInstanceSnapshot(),
              workflowRegistry.getInternalWorkflowSnapshot(),
              workflowRegistry.getInternalInstanceSnapshot(),
              queueRegistry.getSnapshot(),
              Set.copyOf(stepCheckpointStores),
              keepCompletedStepCheckpoints,
              alertHandler);
        } catch (Throwable e) {
          // Left in place, the executor would make every later launch() return at once with
          // nothing running, and every other call fail on what it never started. Throwable, not
          // Exception: a listener or enterprise provider written in another JVM language can throw
          // a checked exception undeclared, and the reset must happen whatever close() throws.
          try {
            executor.close();
          } catch (Throwable closeFailure) {
            if (closeFailure != e) {
              e.addSuppressed(closeFailure);
            }
          } finally {
            dbosExecutor.compareAndSet(executor, null);
          }
          throw e;
        }
      }
    }
  }

  /**
   * For tests: keep a workflow's transactional step checkpoints when it finishes. The executor
   * reads this at launch.
   */
  void keepCompletedStepCheckpoints() {
    if (dbosExecutor.get() != null) {
      throw new IllegalStateException(
          "Cannot keep completed step checkpoints after DBOS is launched");
    }
    keepCompletedStepCheckpoints = true;
  }

  /**
   * Shut down DBOS at once, interrupting the workflows running in this process; they are recovered
   * later from their last checkpoint. Equivalent to {@link #shutdown(Duration)} with a zero
   * timeout.
   */
  public void shutdown() {
    shutdown(Duration.ZERO);
  }

  /**
   * Shut down DBOS, first waiting up to {@code workflowCompletionTimeout} for the workflows running
   * in this process to finish on their own. No workflow is dequeued once the shutdown begins. Those
   * still running at the deadline are interrupted, and recovered later from their last checkpoint.
   * A call made while another shuts DBOS down does nothing, and does not wait for it, as does one
   * made while {@link #launch()} has yet to start DBOS.
   *
   * <p>With a non-zero timeout, the call can take the timeout plus up to 10 seconds for the
   * background jobs, which stop after the wait.
   *
   * @param workflowCompletionTimeout how long to wait for running workflows; zero does not wait
   */
  public void shutdown(@NonNull Duration workflowCompletionTimeout) {
    Objects.requireNonNull(workflowCompletionTimeout, "workflowCompletionTimeout must not be null");
    if (workflowCompletionTimeout.isNegative()) {
      throw new IllegalArgumentException("workflowCompletionTimeout must not be negative");
    }
    var current = dbosExecutor.get();
    if (current != null) {
      // Only the call that closes the executor clears it, once it is done: until then running
      // workflows still use it, and a launch() must not start another beside it.
      var closedHere = true;
      try {
        closedHere = current.close(workflowCompletionTimeout);
      } finally {
        // Cleared even when closing threw: close() has stopped all it could, and a closed
        // executor left in place would make launch() return at once with nothing running.
        if (closedHere && !dbosExecutor.compareAndSet(current, null)) {
          logger.error("failed to set DBOS executor to null on shut down");
        }
      }
      if (!closedHere) {
        logger.info(
            current.isClosing()
                ? "DBOS is already shutting down"
                : "DBOS is still launching, so shutdown did nothing");
        return;
      }
    }
    logger.info("DBOS shut down");
  }

  // helper for methods that can only be called after launch
  private DBOSExecutor ensureLaunched(String caller) {
    var exec = dbosExecutor.get();
    if (exec == null) {
      throw new IllegalStateException(
          String.format("Cannot call %s before DBOS is launched", caller));
    }
    return exec;
  }

  /**
   * Retrieve a queue definition
   *
   * @param queueName Name of the queue
   * @return Optional containing the queue definition for given `queueName`, or empty if not found
   * @deprecated Reads the pre-launch registry only. Use {@link #findQueue(String)}.
   */
  @Deprecated(since = "1.1", forRemoval = true)
  public @NonNull Optional<Queue> getQueue(@NonNull String queueName) {
    return ensureLaunched("getQueue").findStaticQueue(queueName);
  }

  /**
   * Durable sleep. Use this instead of Thread.sleep, especially in workflows. On restart or during
   * recovery the original expected wakeup time is honoured as opposed to sleeping all over again.
   *
   * @param duration amount of time to sleep
   */
  public void sleep(@NonNull Duration duration) {
    sleep(duration, false);
  }

  /**
   * Durable sleep, optionally suspending the workflow while it waits. Use this instead of
   * Thread.sleep, especially in workflows. On restart or during recovery the original expected
   * wakeup time is honoured as opposed to sleeping all over again.
   *
   * <p>With {@code suspend} true, a sleep that has long to run suspends the workflow in the
   * database as SUSPENDED and exits its execution, instead of holding a thread and an executor
   * slot. Once the duration has passed, the workflow is re-enqueued and the replayed sleep returns
   * at once. A sleep that has a second or less to run stays in the thread. The call throws {@link
   * dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException} when it suspends the workflow,
   * which workflow code must not catch.
   *
   * <p>Suspend mode is a Transact Enterprise feature: turn it on with {@link
   * dev.dbos.transact.config.DBOSConfig#withSuspendMode}.
   *
   * @param duration amount of time to sleep
   * @param suspend whether to suspend the workflow instead of waiting in its thread
   * @throws IllegalStateException if {@code suspend} is true and the call is not made from a
   *     workflow, is made from a step, or suspend mode is not on
   */
  public void sleep(@NonNull Duration duration, boolean suspend) {
    // Refused wherever it is called, so the same call does not fail differently inside a workflow.
    if (Validation.nullableExceedsMillis(Objects.requireNonNull(duration))) {
      throw new IllegalArgumentException(Validation.exceedsMillis("sleep duration"));
    }
    // A suspending sleep goes to the executor even outside a workflow or in a step, so it is
    // refused there instead of sleeping in this thread.
    if (suspend || (DBOSContext.inWorkflow() && !DBOSContext.inStep())) {
      ensureLaunched("sleep").sleep(duration, suspend);
    } else {
      try {
        Thread.sleep(duration.toMillis());
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
  }

  /**
   * Start or enqueue a workflow with a return value
   *
   * @param <T> Return type of the workflow
   * @param <E> Type of checked exception thrown by the workflow, if any
   * @param supplier A lambda that calls exactly one workflow function
   * @param options Start workflow options
   * @return A handle to the enqueued or running workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> startWorkflow(
      @NonNull ThrowingSupplier<T, E> supplier, @Nullable StartWorkflowOptions options) {
    return ensureLaunched("startWorkflow").startWorkflow(supplier, options);
  }

  /**
   * Start or enqueue a workflow with default options
   *
   * @param <T> Return type of the workflow
   * @param <E> Type of checked exception thrown by the workflow, if any
   * @param supplier A lambda that calls exactly one workflow function
   * @return A handle to the enqueued or running workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> startWorkflow(
      @NonNull ThrowingSupplier<T, E> supplier) {
    return startWorkflow(supplier, null);
  }

  /**
   * Start or enqueue a workflow with no return value
   *
   * @param <E> Type of checked exception thrown by the workflow, if any
   * @param runnable A lambda that calls exactly one workflow function
   * @param options Start workflow options
   * @return A handle to the enqueued or running workflow
   */
  public <E extends Exception> @NonNull WorkflowHandle<Void, E> startWorkflow(
      @NonNull ThrowingRunnable<E> runnable, @Nullable StartWorkflowOptions options) {
    return startWorkflow(
        () -> {
          runnable.execute();
          return null;
        },
        options);
  }

  /**
   * Start or enqueue a workflow with no return value, using default options
   *
   * @param <E> Type of checked exception thrown by the workflow, if any
   * @param runnable A lambda that calls exactly one workflow function
   * @return A handle to the enqueued or running workflow
   */
  public <E extends Exception> @NonNull WorkflowHandle<Void, E> startWorkflow(
      @NonNull ThrowingRunnable<E> runnable) {
    return startWorkflow(runnable, null);
  }

  /**
   * Enqueue a workflow by name, without a reference to its function.
   *
   * <p>Takes the same {@link EnqueueOptions} as {@link DBOSClient#enqueueWorkflow} and writes the
   * same row, so the workflow may be implemented by another application — or in another language —
   * as long as it shares this system database. Safe to call from inside a workflow: the enqueued
   * workflow is recorded as a child, so a replay after a crash returns a handle to the original
   * rather than enqueueing a second one.
   *
   * <p>Unlike {@link #startWorkflow}, the options are deliberately not validated against the local
   * workflow and queue registries, and the application version is left unset unless given. An unset
   * version is only dequeued by an executor running the owning application's latest registered
   * version.
   *
   * <p>The enqueued workflow is owned by this application unless {@link
   * EnqueueOptions#applicationName} names another one. Arguments are serialized as {@link
   * EnqueueOptions#serialization} says.
   *
   * @param <T> Return type of the workflow
   * @param <E> Type of checked exception thrown by the workflow, if any
   * @param options Options describing the workflow to enqueue
   * @param args Positional arguments to pass to the workflow function
   * @return A handle to the enqueued workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> enqueueWorkflow(
      @NonNull EnqueueOptions options, @Nullable Object[] args) {
    return enqueueWorkflow(options, args, null);
  }

  /**
   * Enqueue a workflow by name with named as well as positional arguments, for targets that take
   * them — a Python workflow with keyword arguments, say.
   *
   * <p>Only portable serialization carries named arguments, so passing any requires {@link
   * EnqueueOptions#withSerialization} set to {@link SerializationStrategy#PORTABLE}; otherwise this
   * throws {@link IllegalArgumentException}. See {@link #enqueueWorkflow(EnqueueOptions, Object[])}
   * for the rest of the semantics.
   *
   * @param <T> Return type of the workflow
   * @param <E> Type of checked exception thrown by the workflow, if any
   * @param options Options describing the workflow to enqueue
   * @param positionalArgs Positional arguments to pass to the workflow function
   * @param namedArgs Named arguments to pass to the workflow function (e.g. Python kwargs)
   * @return A handle to the enqueued workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> enqueueWorkflow(
      @NonNull EnqueueOptions options,
      @Nullable Object[] positionalArgs,
      @Nullable Map<String, Object> namedArgs) {
    return ensureLaunched("enqueueWorkflow")
        .enqueueWorkflowByName(options, positionalArgs, namedArgs);
  }

  /**
   * Build a {@link Debouncer} that consolidates a series of calls on the same key into one
   * execution of the targeted workflow using the most recent arguments.
   *
   * <p>The returned debouncer is immutable; configuration helpers like {@link
   * Debouncer#withQueue(String)} and {@link Debouncer#withDebounceTimeout(java.time.Duration)}
   * return new instances.
   *
   * @param <R> the return type of the debounced workflow (used only for type inference)
   * @return a fresh debouncer bound to this DBOS instance
   */
  public <R> @NonNull Debouncer<R> debouncer() {
    return new Debouncer<>(this, ensureLaunched("debouncer"));
  }

  /**
   * Returns the DBOS integration APIs for use by specialized integrations such as AOP aspects and
   * event listeners.
   *
   * <p>The returned {@link DBOSIntegration} instance is <strong>not part of the primary public
   * API</strong> and may change without notice. Application code should use the methods on this
   * class directly instead.
   *
   * @return the {@link DBOSIntegration} accessor for this DBOS instance
   */
  public @NonNull DBOSIntegration integration() {
    return integration;
  }

  /**
   * Get the result of a workflow, or rethrow the exception thrown by the workflow
   *
   * @param <T> Return type of the workflow
   * @param <E> Checked exception type, if any, thrown by the workflow
   * @param workflowId ID of the workflow to retrieve
   * @return Return value of the workflow
   * @throws E if the workflow threw an exception
   */
  public <T, E extends Exception> T getResult(@NonNull String workflowId) throws E {
    return ensureLaunched("getResult").<T, E>getResult(workflowId, false);
  }

  /**
   * Get the status of a workflow
   *
   * @param workflowId ID of the workflow to query
   * @return Current workflow status for the provided workflowId, or empty if no such workflow
   *     exists.
   */
  public @NonNull Optional<WorkflowStatus> getWorkflowStatus(@NonNull String workflowId) {
    return Optional.ofNullable(ensureLaunched("getWorkflowStatus").getWorkflowStatus(workflowId));
  }

  /**
   * Send a message to a workflow
   *
   * @param destinationId recipient of the message
   * @param message message to be sent
   * @param topic topic to which the message is send
   * @param idempotencyKey optional idempotency key for exactly-once send
   */
  public void send(
      @NonNull String destinationId,
      @NonNull Object message,
      @Nullable String topic,
      @Nullable String idempotencyKey) {
    send(destinationId, message, topic, idempotencyKey, null, false);
  }

  /**
   * Send a message to a workflow
   *
   * @param destinationId recipient of the message
   * @param message message to be sent
   * @param topic topic to which the message is send
   */
  public void send(@NonNull String destinationId, @NonNull Object message, @Nullable String topic) {
    send(destinationId, message, topic, null, null, false);
  }

  /**
   * Send a message to a workflow with serialization strategy
   *
   * @param destinationId recipient of the message
   * @param message message to be sent
   * @param topic topic to which the message is send
   * @param idempotencyKey optional idempotency key for exactly-once send
   * @param serialization serialization strategy to use (null for default)
   */
  public void send(
      @NonNull String destinationId,
      @NonNull Object message,
      @Nullable String topic,
      @Nullable String idempotencyKey,
      @Nullable SerializationStrategy serialization) {
    send(destinationId, message, topic, idempotencyKey, serialization, false);
  }

  /**
   * Send a message to a workflow with all options
   *
   * @param destinationId recipient of the message
   * @param message message to be sent
   * @param topic topic to which the message is sent
   * @param idempotencyKey optional idempotency key for exactly-once send
   * @param serialization serialization strategy to use (null for default)
   * @param sendToForks if true, also deliver the message to any forked copies of the destination
   *     workflow
   */
  public void send(
      @NonNull String destinationId,
      @NonNull Object message,
      @Nullable String topic,
      @Nullable String idempotencyKey,
      @Nullable SerializationStrategy serialization,
      boolean sendToForks) {
    if (serialization == null) serialization = SerializationStrategy.DEFAULT;
    ensureLaunched("send")
        .send(destinationId, message, topic, idempotencyKey, serialization, sendToForks);
  }

  /**
   * Send multiple messages to workflows using default options
   *
   * @param messages list of messages to send
   */
  public void sendBulk(@NonNull List<SendMessage> messages) {
    sendBulk(messages, false, null);
  }

  /**
   * Send multiple messages to workflows
   *
   * @param messages list of messages to send
   * @param sendToForks if true, also deliver each message to any forked copies of the destination
   *     workflow
   */
  public void sendBulk(@NonNull List<SendMessage> messages, boolean sendToForks) {
    sendBulk(messages, sendToForks, null);
  }

  /**
   * Send multiple messages to workflows with full options
   *
   * @param messages list of messages to send
   * @param sendToForks if true, also deliver each message to any forked copies of the destination
   *     workflow
   * @param serialization serialization strategy to use (null for default)
   */
  public void sendBulk(
      @NonNull List<SendMessage> messages,
      boolean sendToForks,
      @Nullable SerializationStrategy serialization) {
    if (serialization == null) serialization = SerializationStrategy.DEFAULT;
    ensureLaunched("sendBulk").sendBulk(messages, sendToForks, serialization);
  }

  /**
   * Get a message sent to a particular topic
   *
   * @param topic the topic whose message to get
   * @param timeout duration after which the call times out
   * @return the message if there is one or else null
   */
  public @NonNull <T> Optional<T> recv(@Nullable String topic, @NonNull Duration timeout) {
    return recv(topic, timeout, false);
  }

  /**
   * Get a message sent to a particular topic, optionally suspending the workflow while it waits.
   *
   * <p>With {@code suspend} true, a recv that has to wait suspends the workflow in the database as
   * SUSPENDED and exits its execution, instead of holding a thread and an executor slot. A send on
   * the topic, or the timeout, re-enqueues it, and the replayed recv returns the message. A message
   * that is already waiting is returned without suspending. The call throws {@link
   * dev.dbos.transact.exceptions.DBOSWorkflowSuspendedException} when it suspends the workflow,
   * which workflow code must not catch.
   *
   * <p>Suspend mode is a Transact Enterprise feature: turn it on with {@link
   * dev.dbos.transact.config.DBOSConfig#withSuspendMode}.
   *
   * @param topic the topic whose message to get
   * @param timeout duration after which the call times out
   * @param suspend whether to suspend the workflow instead of waiting in its thread
   * @return the message if there is one or else null
   * @throws IllegalStateException if {@code suspend} is true and suspend mode is not on
   */
  @SuppressWarnings("unchecked")
  public @NonNull <T> Optional<T> recv(
      @Nullable String topic, @NonNull Duration timeout, boolean suspend) {
    return Optional.ofNullable((T) ensureLaunched("recv").recv(topic, timeout, suspend));
  }

  /**
   * Call within a workflow to publish a key value pair. Uses the workflow's serialization format.
   *
   * @param key identifier for published data
   * @param value data that is published
   */
  public void setEvent(@NonNull String key, @NonNull Object value) {
    setEvent(key, value, null);
  }

  /**
   * Call within a workflow to publish a key value pair with a specific serialization strategy.
   *
   * @param key identifier for published data
   * @param value data that is published
   * @param serialization serialization strategy to use (null to use workflow's default)
   */
  public void setEvent(
      @NonNull String key, @NonNull Object value, @Nullable SerializationStrategy serialization) {
    // If no explicit serialization specified, use the workflow context's serialization
    if (serialization == null) {
      serialization = serializationStrategy();
    }
    ensureLaunched("setEvent").setEvent(key, value, serialization);
  }

  /**
   * Get the data published by a workflow
   *
   * @param workflowId id of the workflow who data is to be retrieved
   * @param key identifies the data
   * @param timeout time to wait for data before timing out
   * @return Optional containing the published value if available, or empty if timeout occurs or no
   *     value found
   */
  public @NonNull @SuppressWarnings("unchecked") <T> Optional<T> getEvent(
      @NonNull String workflowId, @NonNull String key, @NonNull Duration timeout) {
    logger.debug("Received getEvent for {} {}", workflowId, key);

    return Optional.ofNullable((T) ensureLaunched("getEvent").getEvent(workflowId, key, timeout));
  }

  /**
   * Run the provided function as a step; this variant is for functions with a return value
   *
   * @param <E> Checked exception thrown by the step, if any
   * @param stepfunc function or lambda to run
   * @param opts step name, and retry options for running the step
   * @throws E
   */
  public <T, E extends Exception> T runStep(
      @NonNull ThrowingSupplier<T, E> stepfunc, @NonNull StepOptions opts) throws E {

    return ensureLaunched("runStep").runStep(stepfunc, opts, null);
  }

  /**
   * Run the provided function as a step; this variant is for functions with a return value
   *
   * @param <E> Checked exception thrown by the step, if any
   * @param stepfunc function or lambda to run
   * @param name name of the step, for tracing and to record in the system database
   * @throws E
   */
  public <T, E extends Exception> T runStep(
      @NonNull ThrowingSupplier<T, E> stepfunc, @NonNull String name) throws E {
    return runStep(stepfunc, new StepOptions(name));
  }

  /**
   * Run the provided function as a step; this variant is for functions with no return value
   *
   * @param <E> Checked exception thrown by the step, if any
   * @param stepfunc function or lambda to run
   * @param opts step name, and retry options for running the step
   * @throws E
   */
  public <E extends Exception> void runStep(
      @NonNull ThrowingRunnable<E> stepfunc, @NonNull StepOptions opts) throws E {
    runStep(
        () -> {
          stepfunc.execute();
          return null;
        },
        opts);
  }

  /**
   * Run the provided function as a step; this variant is for functions with no return value
   *
   * @param <E> Checked exception thrown by the step, if any
   * @param stepfunc function or lambda to run
   * @param name Name of the step, for tracing and recording in the system database
   * @throws E
   */
  public <E extends Exception> void runStep(
      @NonNull ThrowingRunnable<E> stepfunc, @NonNull String name) throws E {
    runStep(stepfunc, new StepOptions(name));
  }

  /**
   * Resume a workflow starting from the step after the last complete step. This method allows
   * resuming workflows that were previously interrupted, failed, or canceled. The workflow will
   * continue execution from where it left off, replaying any completed steps deterministically.
   *
   * @param <T> Return type of the workflow function
   * @param <E> Type of checked exception thrown by the workflow function, if any
   * @param workflowId ID of the workflow to resume; must not be null
   * @param queueName optional queue name to enqueue the resumed workflow to; if null, the workflow
   *     goes back on its own queue, or the internal queue if it has none
   * @return A handle to the resumed workflow
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being resumed, or one of
   *     its steps: a workflow can't resume itself. Also if {@code queueName} names a queue that
   *     does not exist. Nothing is resumed.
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
   * @param <T> Return type of the workflow function
   * @param <E> Type of checked exception thrown by the workflow function, if any
   * @param workflowId ID of the workflow to resume; must not be null
   * @param queueName optional queue name to enqueue the resumed workflow to; if null, the workflow
   *     goes back on its own queue, or the internal queue if it has none
   * @param queuePartitionKey optional partition to enqueue the resumed workflow in; if null, the
   *     workflow keeps its own partition
   * @return A handle to the resumed workflow
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being resumed, or one of
   *     its steps: a workflow can't resume itself. Also if {@code queueName} names a queue that
   *     does not exist, or a partition key is given with a queue that is not partitioned. Nothing
   *     is resumed.
   */
  @SuppressWarnings("unchecked")
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> resumeWorkflow(
      @NonNull String workflowId, @Nullable String queueName, @Nullable String queuePartitionKey) {
    var handles = resumeWorkflows(List.of(workflowId), queueName, queuePartitionKey);
    assert (handles.size() == 1);
    return (WorkflowHandle<T, E>) handles.get(0);
  }

  /**
   * Resume a workflow starting from the step after the last complete step, back on its own queue.
   * This method is equivalent to calling {@code resumeWorkflow(workflowId, null)}. The workflow
   * will continue execution from where it left off, replaying any completed steps
   * deterministically.
   *
   * @param <T> Return type of the workflow function
   * @param <E> Type of checked exception thrown by the workflow function, if any
   * @param workflowId ID of the workflow to resume; must not be null
   * @return A handle to the resumed workflow
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being resumed, or one of
   *     its steps: a workflow can't resume itself. Nothing is resumed.
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> resumeWorkflow(
      @NonNull String workflowId) {
    return resumeWorkflow(workflowId, null);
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
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being resumed, or
   *     one of its steps: a workflow can't resume itself. Also if {@code queueName} names a queue
   *     that does not exist. Nothing is resumed.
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
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being resumed, or
   *     one of its steps: a workflow can't resume itself. Also if {@code queueName} names a queue
   *     that does not exist, or a partition key is given with a queue that is not partitioned.
   *     Nothing is resumed.
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> resumeWorkflows(
      @NonNull List<String> workflowIds,
      @Nullable String queueName,
      @Nullable String queuePartitionKey) {
    return ensureLaunched("resumeWorkflow")
        .resumeWorkflows(workflowIds, queueName, queuePartitionKey);
  }

  /**
   * Resume multiple workflows starting from the step after the last complete step for each
   * workflow, each back on its own queue. This method is equivalent to calling {@code
   * resumeWorkflows(workflowIds, null)}. Each workflow will continue execution from where it left
   * off, replaying any completed steps deterministically.
   *
   * @param workflowIds a list of workflow IDs to resume; must not be null
   * @return A list of handles to the resumed workflows
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being resumed, or
   *     one of its steps: a workflow can't resume itself. Nothing is resumed.
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> resumeWorkflows(
      @NonNull List<String> workflowIds) {
    return resumeWorkflows(workflowIds, null);
  }

  /**
   * Recover the PENDING workflows of the given executors, of every application version, by
   * re-enqueueing them.
   *
   * <p>Pass only executors known to be dead. A workflow still running on a named executor, this
   * process's own included, is re-enqueued all the same: another executor can claim it and start a
   * second run, and the first one runs on until its next checkpoint, so code between checkpoints
   * can run twice.
   *
   * @param executorIds IDs of the executors whose workflows to recover; must not be null
   * @return Handles to the recovered workflows. Only an executor on a workflow's own application
   *     version dequeues it, so a handle's {@code getResult()} waits for one, forever if none runs
   * @throws IllegalStateException if called before DBOS is launched, or from within a workflow or
   *     step
   */
  public @NonNull List<WorkflowHandle<Object, Exception>> recoverWorkflows(
      @NonNull List<String> executorIds) {
    return ensureLaunched("recoverWorkflows").recoverWorkflows(executorIds);
  }

  /***
   *
   * Cancel the workflow. After this function is called, the next step (not the
   * current one) will not execute
   *
   * @param workflowId ID of the workflow to cancel
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being cancelled, or one of
   *     its steps: a workflow can't cancel itself. Nothing is cancelled.
   */
  public void cancelWorkflow(@NonNull String workflowId) {
    cancelWorkflows(List.of(workflowId), false);
  }

  /**
   * Cancel a workflow, optionally also cancelling all descendant workflows.
   *
   * @param workflowId ID of the workflow to cancel
   * @param cancelChildren if true, recursively cancel all descendant workflows
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being cancelled, or one of
   *     its steps: a workflow can't cancel itself. Nothing is cancelled.
   */
  public void cancelWorkflow(@NonNull String workflowId, boolean cancelChildren) {
    cancelWorkflows(List.of(workflowId), cancelChildren);
  }

  /**
   * Cancels multiple workflows. After this function is called, the next step (not the current one)
   * of each specified workflow will not execute.
   *
   * @param workflowIds a list of workflow IDs to cancel; must not be null
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being cancelled, or
   *     one of its steps: a workflow can't cancel itself. Nothing is cancelled.
   */
  public void cancelWorkflows(@NonNull List<String> workflowIds) {
    cancelWorkflows(workflowIds, false);
  }

  /**
   * Cancels multiple workflows, optionally also cancelling all descendant workflows.
   *
   * @param workflowIds a list of workflow IDs to cancel; must not be null
   * @param cancelChildren if true, recursively cancel all descendant workflows
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being cancelled, or
   *     one of its steps: a workflow can't cancel itself. Nothing is cancelled.
   */
  public void cancelWorkflows(@NonNull List<String> workflowIds, boolean cancelChildren) {
    ensureLaunched("cancelWorkflows").cancelWorkflows(workflowIds, cancelChildren);
  }

  /**
   * Delete a workflow from the system. This permanently removes the workflow and its associated
   * data from the database. Child workflows are preserved by default.
   *
   * @param workflowId ID of the workflow to delete; must not be null
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being deleted, or one of
   *     its steps: a workflow can't delete itself. Nothing is deleted.
   */
  public void deleteWorkflow(@NonNull String workflowId) {
    deleteWorkflows(List.of(workflowId), false);
  }

  /**
   * Delete a workflow from the system. This permanently removes the workflow and its associated
   * data from the database.
   *
   * @param workflowId ID of the workflow to delete; must not be null
   * @param deleteChildren if true, also delete any child workflows; if false, preserve child
   *     workflows
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside the workflow being deleted, or one of
   *     its steps: a workflow can't delete itself. Nothing is deleted.
   */
  public void deleteWorkflow(@NonNull String workflowId, boolean deleteChildren) {
    deleteWorkflows(List.of(workflowId), deleteChildren);
  }

  /**
   * Delete multiple workflows from the system. This permanently removes the workflows and their
   * associated data from the database. Child workflows are preserved by default.
   *
   * @param workflowIds a list of workflow IDs to delete; must not be null
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being deleted, or
   *     one of its steps: a workflow can't delete itself. Nothing is deleted.
   */
  public void deleteWorkflows(@NonNull List<String> workflowIds) {
    deleteWorkflows(workflowIds, false);
  }

  /**
   * Delete multiple workflows from the system. This permanently removes the workflows and their
   * associated data from the database.
   *
   * @param workflowIds a list of workflow IDs to delete; must not be null
   * @param deleteChildren if true, also delete any child workflows; if false, preserve child
   *     workflows
   * @throws IllegalStateException if called before DBOS is launched
   * @throws IllegalArgumentException if called from inside one of the workflows being deleted, or
   *     one of its steps: a workflow can't delete itself. Nothing is deleted.
   */
  public void deleteWorkflows(@NonNull List<String> workflowIds, boolean deleteChildren) {
    ensureLaunched("deleteWorkflows").deleteWorkflows(workflowIds, deleteChildren);
  }

  /**
   * Replace the custom attributes attached to a workflow by ID. Pass null or an empty map to clear
   * all attributes.
   *
   * <p>Safe to call from within a workflow: the update is recorded as a step so it runs exactly
   * once even if the workflow is recovered.
   *
   * @param workflowId ID of the workflow whose attributes to update; must not be null
   * @param attributes the new JSON-serializable attributes, or null/empty map to clear all
   *     attributes
   * @throws IllegalStateException if called before DBOS is launched
   */
  public void updateWorkflowAttributes(
      @NonNull String workflowId, @Nullable Map<String, Object> attributes) {
    ensureLaunched("updateWorkflowAttributes").updateWorkflowAttributes(workflowId, attributes);
  }

  /**
   * Fork the workflow. Re-execute with another Id from the step provided. Steps prior to the
   * provided step are copied over
   *
   * @param <T> Return type of the workflow function
   * @param <E> Checked exception thrown by the workflow function, if any
   * @param workflowId Original workflow Id
   * @param startStep Start execution from this step. Prior steps copied over
   * @param options {@link ForkOptions} containing forkedWorkflowId, applicationVersion, timeout,
   *     and the queue and partition key, which default to the original's
   * @return handle to the workflow
   * @throws IllegalArgumentException if the options name a queue that does not exist, or a
   *     partition key with a named queue that is not partitioned
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> forkWorkflow(
      @NonNull String workflowId, int startStep, @NonNull ForkOptions options) {
    return ensureLaunched("forkWorkflow").forkWorkflow(workflowId, startStep, options);
  }

  /**
   * Fork the workflow. Re-execute with another Id from the step provided. Steps prior to the
   * provided step are copied over
   *
   * @param <T> Return type of the workflow function
   * @param <E> Checked exception thrown by the workflow function, if any
   * @param workflowId Original workflow Id
   * @param startStep Start execution from this step. Prior steps copied over
   * @return handle to the workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> forkWorkflow(
      @NonNull String workflowId, int startStep) {
    return forkWorkflow(workflowId, startStep, new ForkOptions());
  }

  /**
   * Rewind a workflow: re-run it in place, under the same ID, from the step provided. Steps before
   * {@code startStep} are replayed from their checkpoints; everything from {@code startStep} on is
   * discarded and runs again. Only a workflow in a terminal state can be rewound, so cancel a
   * running one first.
   *
   * <p>From {@code startStep} on, the rewind deletes the workflow's step checkpoints, including
   * those of registered transactional step factories; rolls back the events it published to their
   * last value from before the cut; deletes the messages it consumed, and any it has not consumed
   * yet; and removes its streams' close markers so the replay can write to them again. Stream
   * entries are kept. The workflow is then re-enqueued.
   *
   * <p>A message consumed before the system database reached migration 121, or by a DBOS version
   * that does not record which step consumed it, cannot be matched to a step. The rewind leaves it
   * consumed, so a replayed {@code recv} past the cut waits for a new message instead.
   *
   * <p>Called from a workflow, the rewind is a step, so a recovered caller does not rewind its
   * target again.
   *
   * @param <T> Return type of the workflow function
   * @param <E> Checked exception thrown by the workflow function, if any
   * @param workflowId ID of the workflow to rewind
   * @param startStep the first step to discard and run again; 0 re-runs the whole workflow
   * @param options {@link RewindOptions} containing the queue, partition key and application
   *     version to re-enqueue the workflow with
   * @return handle to the rewound workflow
   * @throws dev.dbos.transact.exceptions.DBOSNonExistentWorkflowException if the workflow does not
   *     exist
   * @throws IllegalArgumentException if {@code startStep} is negative, or the options name a queue
   *     that does not exist, or a partition key with a named queue that is not partitioned
   * @throws IllegalStateException if the workflow is not in a terminal state, or its status changed
   *     while it was being rewound; in the second case, retry the rewind
   * @throws RuntimeException if a transactional step factory's checkpoints could not be deleted;
   *     the workflow is not rewound, and the rewind can be retried
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> rewindWorkflow(
      @NonNull String workflowId, int startStep, @NonNull RewindOptions options) {
    var executor = ensureLaunched("rewindWorkflow");
    executor.rewindWorkflows(List.of(new WorkflowRewind(workflowId, startStep)), options);
    return executor.retrieveWorkflow(workflowId);
  }

  /**
   * Rewind a workflow: re-run it in place, under the same ID, from the step provided. See {@link
   * #rewindWorkflow(String, int, RewindOptions)}.
   *
   * @param <T> Return type of the workflow function
   * @param <E> Checked exception thrown by the workflow function, if any
   * @param workflowId ID of the workflow to rewind
   * @param startStep the first step to discard and run again; 0 re-runs the whole workflow
   * @return handle to the rewound workflow
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> rewindWorkflow(
      @NonNull String workflowId, int startStep) {
    return rewindWorkflow(workflowId, startStep, new RewindOptions());
  }

  /**
   * List all registered application versions, ordered by timestamp descending.
   *
   * @return list of {@link VersionInfo} records
   */
  public @NonNull List<VersionInfo> listApplicationVersions() {
    return ensureLaunched("listApplicationVersions").listApplicationVersions();
  }

  /**
   * Get the most recently promoted application version.
   *
   * @return the latest {@link VersionInfo}
   */
  public @NonNull VersionInfo getLatestApplicationVersion() {
    return ensureLaunched("getLatestApplicationVersion").getLatestApplicationVersion();
  }

  /**
   * Promote a version to be the latest application version.
   *
   * @param versionName the version to promote
   */
  public void setLatestApplicationVersion(@NonNull String versionName) {
    ensureLaunched("setLatestApplicationVersion").setLatestApplicationVersion(versionName);
  }

  /**
   * Create a cron schedule that periodically invokes a workflow. The scheduleId is generated if
   * null.
   *
   * @param schedule the schedule configuration
   */
  public void createSchedule(@NonNull WorkflowSchedule schedule) {
    ensureLaunched("createSchedule").createSchedule(schedule);
  }

  /**
   * Get a schedule by name.
   *
   * @param name schedule name
   * @return the schedule, or empty if not found
   */
  public @NonNull Optional<WorkflowSchedule> getSchedule(@NonNull String name) {
    return ensureLaunched("getSchedule").getSchedule(name);
  }

  /**
   * List schedules with optional filters.
   *
   * @param status filter by status (e.g. "ACTIVE", "PAUSED"); null means no filter
   * @param workflowName filter by workflow name; null means no filter
   * @param namePrefix filter by schedule name prefix; null means no filter
   * @return matching schedules
   */
  public @NonNull List<WorkflowSchedule> listSchedules(
      @Nullable List<ScheduleStatus> status,
      @Nullable List<String> workflowName,
      @Nullable List<String> namePrefix) {
    return ensureLaunched("listSchedules").listSchedules(status, workflowName, namePrefix);
  }

  /**
   * List schedules with optional filters, scoped to the given applications.
   *
   * @param status filter by status (e.g. "ACTIVE", "PAUSED"); null means no filter
   * @param workflowName filter by workflow name; null means no filter
   * @param namePrefix filter by schedule name prefix; null means no filter
   * @param applicationName list only schedules owned by these applications, plus unclaimed ones;
   *     null lists this application's
   * @return matching schedules
   */
  public @NonNull List<WorkflowSchedule> listSchedules(
      @Nullable List<ScheduleStatus> status,
      @Nullable List<String> workflowName,
      @Nullable List<String> namePrefix,
      @Nullable List<String> applicationName) {
    return ensureLaunched("listSchedules")
        .listSchedules(status, workflowName, namePrefix, applicationName);
  }

  /**
   * Delete a schedule by name. No-op if the schedule does not exist.
   *
   * @param name schedule name
   */
  public void deleteSchedule(@NonNull String name) {
    ensureLaunched("deleteSchedule").deleteSchedule(name);
  }

  /**
   * Pause a schedule. A paused schedule does not fire.
   *
   * @param name schedule name
   */
  public void pauseSchedule(@NonNull String name) {
    ensureLaunched("pauseSchedule").pauseSchedule(name);
  }

  /**
   * Resume a paused schedule so it begins firing again.
   *
   * @param name schedule name
   */
  public void resumeSchedule(@NonNull String name) {
    ensureLaunched("resumeSchedule").resumeSchedule(name);
  }

  /**
   * Atomically create or replace a set of schedules. Each schedule is deleted (if it exists) and
   * re-created in a single transaction.
   *
   * @param schedules the schedules to apply
   */
  public void applySchedules(@NonNull List<@NonNull WorkflowSchedule> schedules) {
    ensureLaunched("applySchedules").applySchedules(schedules);
  }

  /**
   * Atomically create or replace a set of schedules. Each schedule is deleted (if it exists) and
   * re-created in a single transaction.
   *
   * @param schedules the schedules to apply
   */
  public void applySchedules(@NonNull WorkflowSchedule... schedules) {
    ensureLaunched("applySchedules").applySchedules(Arrays.asList(schedules));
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
    return ensureLaunched("backfillSchedule").backfillSchedule(scheduleName, start, end);
  }

  /**
   * Immediately enqueue the scheduled workflow at the current time.
   *
   * @param scheduleName name of an existing schedule
   * @return handle to the enqueued execution
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> triggerSchedule(
      @NonNull String scheduleName) {
    return ensureLaunched("triggerSchedule").triggerSchedule(scheduleName);
  }

  /**
   * Retrieve a handle to a workflow, given its ID. Note that a handle is always returned, whether
   * the workflow exists or not; getStatus() can be used to tell the difference
   *
   * @param <T> Return type of the workflow function
   * @param <E> Checked exception thrown by the workflow function, if any
   * @param workflowId ID of the workflow to retrieve
   * @return Workflow handle for the provided workflow ID
   */
  public <T, E extends Exception> @NonNull WorkflowHandle<T, E> retrieveWorkflow(
      @NonNull String workflowId) {
    return ensureLaunched("retrieveWorkflow").retrieveWorkflow(workflowId);
  }

  /**
   * Sets a delay for a workflow, causing it to be paused for a specified duration or until a
   * specific time. This is useful for implementing delays, timeouts, or scheduling workflows to
   * resume at a later time.
   *
   * @param workflowId the unique identifier of the workflow to delay
   * @param delay the duration to delay the workflow from now
   * @throws IllegalArgumentException if the workflow ID is invalid
   * @throws IllegalStateException if DBOS has not been launched
   */
  public void setWorkflowDelay(@NonNull String workflowId, @NonNull Duration delay) {
    var wfDelay = new WorkflowDelay.Delay(Objects.requireNonNull(delay, "delay must not be null"));
    ensureLaunched("setWorkflowDelay").setWorkflowDelay(workflowId, wfDelay);
  }

  /**
   * Sets a delay for a workflow, causing it to be paused for a specified duration or until a
   * specific time. This is useful for implementing delays, timeouts, or scheduling workflows to
   * resume at a later time.
   *
   * @param workflowId the unique identifier of the workflow to delay
   * @param delayUntil the absolute time until which to delay the workflow
   * @throws IllegalArgumentException if the workflow ID is invalid
   * @throws IllegalStateException if DBOS has not been launched
   */
  public void setWorkflowDelay(@NonNull String workflowId, @NonNull Instant delayUntil) {
    var wfDelay =
        new WorkflowDelay.DelayUntil(
            Objects.requireNonNull(delayUntil, "delayUntil must not be null"));
    ensureLaunched("setWorkflowDelay").setWorkflowDelay(workflowId, wfDelay);
  }

  /**
   * Retrieves all events stored during the execution of a workflow. Events are key-value pairs that
   * workflows can set during execution to persist intermediate state or communicate between steps.
   * This method returns all events for the specified workflow with their deserialized values.
   *
   * @param workflowId the unique identifier of the workflow whose events to retrieve
   * @return a map containing all events for the workflow, where keys are event names and values are
   *     the deserialized event data
   */
  public @NonNull Map<String, Object> getAllEvents(@NonNull String workflowId) {
    return ensureLaunched("getAllEvents").getAllEvents(workflowId);
  }

  /**
   * List workflows matching the supplied input filter criteria
   *
   * @param input {@link ListWorkflowsInput} parameters to query workflows. Pass null to list all
   *     workflows.
   * @return a list of workflow status {@link WorkflowStatus}
   */
  public @NonNull List<WorkflowStatus> listWorkflows(@Nullable ListWorkflowsInput input) {
    return ensureLaunched("listWorkflows").listWorkflows(input);
  }

  /**
   * List the steps in the workflow
   *
   * @param workflowId Id of the workflow whose steps to return
   * @return list of step information {@link StepInfo}
   */
  public @NonNull List<StepInfo> listWorkflowSteps(@NonNull String workflowId) {
    return listWorkflowSteps(workflowId, null, null);
  }

  /**
   * List the steps in the workflow with optional pagination
   *
   * @param workflowId Id of the workflow whose steps to return
   * @param limit Maximum number of steps to return
   * @param offset Number of steps to skip before returning
   * @return list of step information {@link StepInfo}
   */
  public @NonNull List<StepInfo> listWorkflowSteps(
      @NonNull String workflowId, Integer limit, Integer offset) {
    return ensureLaunched("listWorkflowSteps").listWorkflowSteps(workflowId, true, limit, offset);
  }

  /**
   * Marks a breaking change within a workflow. Returns true for new workflows (i.e. workflow sthat
   * reach this point in the workflow after the breaking change was created) and false for old
   * worklows (i.e. workflows that reached this point in the workflow before the breaking change was
   * created). The workflow should execute the new code if this method returns true, otherwise
   * execute the old code. Note, patching must be enabled in DBOS configuration and this method must
   * be called from within a workflow context.
   *
   * @param patchName the name of the patch to apply
   * @return true for workflows started after the breaking change, false for workflows started
   *     before the breaking change
   * @throws RuntimeException if patching is not enabled in DBOS config or if called outside a
   *     workflow
   */
  public boolean patch(@NonNull String patchName) {
    return ensureLaunched("patch").patch(patchName);
  }

  /**
   * Deprecates a previously applied breaking change patch within a workflow. Safely executes
   * workflows containing the patch marker, but does not insert the patch marker into new workflows.
   * Always returns true (boolean return gives deprecatePatch the same signature as {@link #patch}).
   * Like {@link #patch}, patching must be enabled in DBOS configuration and this method must be
   * called from within a workflow context.
   *
   * @param patchName the name of the patch to deprecate
   * @return true (always returns true or throws)
   * @throws RuntimeException if patching is not enabled in DBOS config or if called outside a
   *     workflow
   */
  public boolean deprecatePatch(@NonNull String patchName) {
    return ensureLaunched("deprecatePatch").deprecatePatch(patchName);
  }

  /**
   * Get the ID of the current running workflow, or `null` if a workflow is not in progress
   *
   * @return Current workflow ID
   */
  public static @Nullable String workflowId() {
    return DBOSContext.workflowId();
  }

  /**
   * Get the ID of the current running step, or `null` if a workflow step is not in progress
   *
   * @return Current step ID number
   */
  public static @Nullable Integer stepId() {
    return DBOSContext.stepId();
  }

  /**
   * @return `true` if the current calling context is executing a workflow, or false otherwise
   */
  public static boolean inWorkflow() {
    return DBOSContext.inWorkflow();
  }

  /**
   * @return `true` if the current calling context is executing a workflow step, or false otherwise
   */
  public static boolean inStep() {
    return DBOSContext.inStep();
  }

  /**
   * Get the serialization format of the current workflow context.
   *
   * @return the SerializationStrategy (e.g., "portable_json", "java_jackson"), or null if not in a
   *     workflow context or using default serialization
   */
  public static @Nullable SerializationStrategy serializationStrategy() {
    return DBOSContext.serializationStrategy();
  }

  /**
   * Get the authenticated user of the current workflow context.
   *
   * @return the authenticated user name, or {@code null} if not set or not in a workflow context
   */
  public static @Nullable String authenticatedUser() {
    return DBOSContext.authenticatedUser();
  }

  /**
   * Get the assumed role of the current workflow context.
   *
   * @return the assumed role name, or {@code null} if not set or not in a workflow context
   */
  public static @Nullable String assumedRole() {
    return DBOSContext.assumedRole();
  }

  /**
   * Get the authenticated roles of the current workflow context.
   *
   * @return the authenticated roles array, or {@code null} if not set or not in a workflow context
   */
  public static @Nullable List<String> authenticatedRoles() {
    return DBOSContext.authenticatedRoles();
  }

  /**
   * Write a value to a stream. Must be called from within a workflow or step.
   *
   * @param key The stream key / name within the workflow
   * @param value A serializable value to write to the stream
   */
  public void writeStream(@NonNull String key, @NonNull Object value) {
    writeStream(key, value, null);
  }

  /**
   * Write a value to a stream with a specific serialization strategy. Must be called from within a
   * workflow or step.
   *
   * @param key The stream key / name within the workflow
   * @param value A serializable value to write to the stream
   * @param serialization The serialization strategy to use (null for workflow default)
   */
  public void writeStream(
      @NonNull String key, @NonNull Object value, @Nullable SerializationStrategy serialization) {
    ensureLaunched("writeStream").writeStream(key, value, serialization);
  }

  /**
   * Close a stream. Must be called from within a workflow, not a step.
   *
   * @param key The stream key / name within the workflow
   */
  public void closeStream(@NonNull String key) {
    ensureLaunched("closeStream").closeStream(key);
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
    return ensureLaunched("readStream").readStream(workflowId, key);
  }
}
