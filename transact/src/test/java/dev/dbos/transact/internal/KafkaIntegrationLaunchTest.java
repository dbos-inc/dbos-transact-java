package dev.dbos.transact.internal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.Constants;
import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.exceptions.DBOSWorkflowFunctionNotFoundException;
import dev.dbos.transact.execution.DBOSExecutorTestAccess;
import dev.dbos.transact.execution.DBOSLifecycleListener;
import dev.dbos.transact.execution.RegisteredWorkflow;
import dev.dbos.transact.json.DBOSJavaSerializer;
import dev.dbos.transact.json.DBOSPortableSerializer;
import dev.dbos.transact.json.SerializationUtil;
import dev.dbos.transact.spi.EnterpriseEngine;
import dev.dbos.transact.spi.KafkaIntegration;
import dev.dbos.transact.spi.TestEnterpriseProvider;
import dev.dbos.transact.utils.LogCapture;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.utils.WorkflowStatusInternalBuilder;
import dev.dbos.transact.workflow.Queue;
import dev.dbos.transact.workflow.QueueOptions;
import dev.dbos.transact.workflow.SerializationStrategy;
import dev.dbos.transact.workflow.Workflow;
import dev.dbos.transact.workflow.internal.WorkflowStatusInternal;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

import ch.qos.logback.classic.Level;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceLock;

interface KafkaTarget {
  String consume(String topic, int partition, String value);
}

class KafkaTargetImpl implements KafkaTarget {
  final List<String> seen = Collections.synchronizedList(new ArrayList<>());
  final AtomicInteger running = new AtomicInteger();
  final AtomicInteger maxRunning = new AtomicInteger();

  @Workflow
  @Override
  public String consume(String topic, int partition, String value) {
    maxRunning.accumulateAndGet(running.incrementAndGet(), Math::max);
    try {
      Thread.sleep(20);
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
    seen.add(value);
    running.decrementAndGet();
    return topic + "/" + partition + "/" + value;
  }
}

interface PortableTarget {
  String consume(String value);
}

class PortableTargetImpl implements PortableTarget {
  @Workflow(serializationStrategy = SerializationStrategy.PORTABLE)
  @Override
  public String consume(String value) {
    return value;
  }
}

/** What {@link KafkaIntegrationLaunchTest} runs in a loader that hides every provider. */
final class WithoutProviderApplication {
  private WithoutProviderApplication() {}

  static void launch(String url, String user, String password) throws Exception {
    // DriverManager hands a driver only to code of the loader that loaded it.
    Class.forName("org.postgresql.Driver");
    assertNull(EnterpriseProviders.find(Entitlements.MESSAGE_QUEUE_INTEGRATION.description()));
    var config =
        DBOSConfig.defaults("transact-java-test")
            .withDatabaseUrl(url)
            .withDbUser(user)
            .withDbPassword(password);
    try (var dbos = new DBOS(config)) {
      var target = dbos.registerProxy(KafkaTarget.class, new KafkaTargetImpl());
      dbos.launch();
      assertEquals("t/0/v", target.consume("t", 0, "v"));
    }
  }
}

/**
 * The core side of Kafka consumers: the integration registered on an instance is asked at every
 * launch whether it has consumers; an active one is checked for {@code messageQueueIntegration},
 * started before queues, and stopped first at shutdown; the internal queues it registers are
 * dequeued whatever {@code listenQueues} says; and the engine finds queues, and encodes and
 * batch-inserts a registered workflow's rows.
 */
public class KafkaIntegrationLaunchTest {
  private static final String ENTITLED = "{\"messageQueueIntegration\": true}";

  @AutoClose final PgContainer pgContainer = new PgContainer();

  /** Records what DBOS calls on it, and what DBOS had running at each call. */
  static final class Recording implements KafkaIntegration {
    final DBOS dbos;
    final boolean active;
    final List<String> events = Collections.synchronizedList(new ArrayList<>());
    volatile Consumer<EnterpriseEngine> onStart = engine -> {};
    volatile @Nullable EnterpriseEngine engine;
    volatile boolean queuesRunningAtStart;
    volatile boolean queuesRunningAtStop;
    // What else was still up when stop ran.
    volatile List<String> runningAtStop = List.of();
    final AtomicBoolean listenersShutDown = new AtomicBoolean();

    Recording(DBOS dbos, boolean active) {
      this.dbos = dbos;
      this.active = active;
    }

    @Override
    public boolean active() {
      return active;
    }

    @Override
    public void start(EnterpriseEngine engine) {
      events.add("start");
      this.engine = engine;
      queuesRunningAtStart = DBOSTestAccess.getQueueService(dbos) != null;
      onStart.accept(engine);
    }

    @Override
    public void stop() {
      events.add("stop");
      var queues = DBOSTestAccess.getQueueService(dbos);
      queuesRunningAtStop = queues != null && !queues.isStopped();
      var executor = DBOSTestAccess.getDbosExecutor(dbos);
      var running = new ArrayList<String>();
      if (queuesRunningAtStop) {
        running.add("queues");
      }
      if (executor != null && DBOSExecutorTestAccess.adminServer(executor) != null) {
        running.add("admin server");
      }
      if (executor != null && DBOSExecutorTestAccess.conductor(executor) != null) {
        running.add("conductor");
      }
      if (!listenersShutDown.get()) {
        running.add("listeners");
      }
      if (executor != null && DBOSExecutorTestAccess.getSchedulerService(executor) != null) {
        running.add("scheduler");
      }
      runningAtStop = List.copyOf(running);
    }
  }

  private static Recording use(DBOS dbos, boolean active) {
    var recording = new Recording(dbos, active);
    dbos.integration().registerKafkaIntegration(recording);
    return recording;
  }

  private static RegisteredWorkflow registered(DBOS dbos, Class<?> impl) {
    return dbos.integration().getRegisteredWorkflows().stream()
        .filter(wf -> wf.className().equals(impl.getName()))
        .findFirst()
        .orElseThrow();
  }

  private static WorkflowStatusInternal row(
      EnterpriseEngine engine,
      RegisteredWorkflow wf,
      String workflowId,
      String queueName,
      @Nullable String partitionKey,
      Object... args) {
    var input = engine.encodeWorkflowInput(wf.workflowName(), wf.className(), null, args);
    return WorkflowStatusInternalBuilder.create(workflowId)
        .workflowName(wf.workflowName())
        .className(wf.className())
        .queueName(queueName)
        .queuePartitionKey(partitionKey)
        .inputs(input.input())
        .serialization(input.serialization())
        .executorId(engine.executorId())
        .appVersion(engine.appVersion())
        .appId(engine.appId())
        .build();
  }

  @Test
  @ResourceLock("Entitlements log")
  void messageQueueIntegrationIsCheckedOnlyWhenAConsumerIsRegistered() throws Exception {
    assertEquals("messageQueueIntegration", Entitlements.MESSAGE_QUEUE_INTEGRATION.entitlement());
    // No config turns it on: the launch asks for it lazily.
    assertFalse(
        Entitlements.enabledFeatures(DBOSConfig.defaults("app").withSuspendMode(true))
            .contains(Entitlements.MESSAGE_QUEUE_INTEGRATION));
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        use(dbos, false);
        dbos.launch();
      }
      assertEquals(List.of(), conductor.requests);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        use(dbos, true);
        dbos.launch();
      }
      assertEquals(1, conductor.requests.size());
      assertEquals("/v2/entitlements", conductor.requests.get(0).getKey());
    }
  }

  @Test
  void theIntegrationIsRegisteredOnceAndBeforeLaunch() {
    try (var dbos = new DBOS(pgContainer.dbosConfig())) {
      use(dbos, false);
      var twice = assertThrows(IllegalStateException.class, () -> use(dbos, false));
      assertTrue(twice.getMessage().contains("already registered"), twice.getMessage());
    }
    try (var dbos = new DBOS(pgContainer.dbosConfig())) {
      dbos.launch();
      var late = assertThrows(IllegalStateException.class, () -> use(dbos, false));
      assertTrue(late.getMessage().contains("after DBOS is launched"), late.getMessage());
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void everyLaunchStartsTheRegisteredIntegrationWithoutLoadingTheProvider() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        var kafka = use(dbos, true);
        dbos.launch();
        // No Conductor key and no suspend mode: the integration needs no provider.
        assertNull(
            DBOSExecutorTestAccess.getEnterpriseProvider(DBOSTestAccess.getDbosExecutor(dbos)));
        dbos.shutdown();
        dbos.launch();
        assertEquals(List.of("start", "stop", "start"), kafka.events);
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void withoutARegisteredIntegrationEachLaunchUsesTheProviders() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        var kafka = new Recording(dbos, true);
        TestEnterpriseProvider.provideKafkaIntegration(dbos, kafka);
        dbos.launch();
        assertEquals(List.of("start"), kafka.events);
        assertFalse(kafka.queuesRunningAtStart);
        assertEquals(1, conductor.requests.size());
        // Found for Kafka alone: no Conductor connection or suspend mode is built from it.
        assertNull(
            DBOSExecutorTestAccess.getEnterpriseProvider(DBOSTestAccess.getDbosExecutor(dbos)));
        dbos.shutdown();
        dbos.launch();
        assertEquals(List.of("start", "stop", "start"), kafka.events);
        assertEquals(2, TestEnterpriseProvider.askedForKafka(dbos).size());
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void theProviderLoadedForConductorBuildsTheIntegration() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      var config =
          pgContainer.dbosConfig().withConductorDomain(conductor.url).withConductorKey("test-key");
      try (var dbos = new DBOS(config)) {
        var kafka = new Recording(dbos, true);
        TestEnterpriseProvider.provideKafkaIntegration(dbos, kafka);
        dbos.launch();
        assertEquals(List.of("start"), kafka.events);
        var provider =
            DBOSExecutorTestAccess.getEnterpriseProvider(DBOSTestAccess.getDbosExecutor(dbos));
        assertNotNull(provider);
        var asked = TestEnterpriseProvider.askedForKafka(dbos);
        assertEquals(1, asked.size());
        assertSame(provider, asked.get(0));
      }
    }
  }

  @Test
  void aRegisteredIntegrationWinsOverTheProviders() {
    // No Conductor: the provider's integration, active, would fail the launch.
    try (var dbos = new DBOS(pgContainer.dbosConfig())) {
      var registered = use(dbos, false);
      var provided = new Recording(dbos, true);
      TestEnterpriseProvider.provideKafkaIntegration(dbos, provided);
      dbos.launch();
      dbos.shutdown();
      assertEquals(List.of(), registered.events);
      assertEquals(List.of(), provided.events);
      assertEquals(List.of(), TestEnterpriseProvider.askedForKafka(dbos));
    }
  }

  @Test
  void aProviderThatRefusesThisDbosIsAWarningAndTheLaunchGoesOn(@TempDir Path dir)
      throws Exception {
    var thread = Thread.currentThread();
    var context = thread.getContextClassLoader();
    try (var loader =
            EnterpriseProvidersTest.registering(dir, EnterpriseProvidersTest.Refusing.class);
        var logs = new LogCapture(EnterpriseProviders.class)) {
      thread.setContextClassLoader(loader);
      // No Conductor: the provider's integration, active, would fail the launch.
      try (var dbos = new DBOS(pgContainer.dbosConfig())) {
        var provided = new Recording(dbos, true);
        TestEnterpriseProvider.provideKafkaIntegration(dbos, provided);
        dbos.launch();
        assertEquals(List.of(), provided.events);
        assertEquals(List.of(), TestEnterpriseProvider.askedForKafka(dbos));
      }
      var warnings =
          logs.messages(Level.WARN, EnterpriseProvidersTest.Refusing.class.getName()).stream()
              .filter(m -> m.startsWith("Consuming Kafka topics is off: "))
              .toList();
      assertEquals(1, warnings.size(), warnings::toString);
      assertTrue(
          warnings.get(0).endsWith(": " + EnterpriseProvidersTest.Refusing.REASON),
          warnings.get(0));
    } finally {
      thread.setContextClassLoader(context);
    }
  }

  /**
   * The test class path, every class of it its own, but no {@code EnterpriseProvider} registered.
   */
  static final class WithoutProvider extends URLClassLoader {
    private static final String REGISTRATION =
        "META-INF/services/dev.dbos.transact.spi.EnterpriseProvider";

    WithoutProvider() {
      super(classPath(), ClassLoader.getPlatformClassLoader());
    }

    private static URL[] classPath() {
      return Arrays.stream(System.getProperty("java.class.path").split(File.pathSeparator))
          .map(
              entry -> {
                try {
                  return Path.of(entry).toUri().toURL();
                } catch (MalformedURLException e) {
                  throw new IllegalStateException(e);
                }
              })
          .toArray(URL[]::new);
    }

    @Override
    public URL findResource(String name) {
      return name.equals(REGISTRATION) ? null : super.findResource(name);
    }

    @Override
    public Enumeration<URL> findResources(String name) throws IOException {
      return name.equals(REGISTRATION) ? Collections.emptyEnumeration() : super.findResources(name);
    }
  }

  @Test
  void anApplicationWithNoProviderLaunchesAsBefore() throws Throwable {
    var thread = Thread.currentThread();
    var context = thread.getContextClassLoader();
    try (var loader = new WithoutProvider()) {
      assertNotSame(DBOS.class, loader.loadClass(DBOS.class.getName()));
      thread.setContextClassLoader(loader);
      var launch =
          loader
              .loadClass(WithoutProviderApplication.class.getName())
              .getDeclaredMethod("launch", String.class, String.class, String.class);
      launch.setAccessible(true);
      launch.invoke(null, pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    } catch (InvocationTargetException e) {
      throw e.getCause();
    } finally {
      thread.setContextClassLoader(context);
    }
  }

  @Test
  void anInactiveIntegrationIsNeitherCheckedNorStartedNorStopped() {
    // No key and no Conductor: checking the entitlement would fail the launch.
    try (var dbos = new DBOS(pgContainer.dbosConfig())) {
      var kafka = use(dbos, false);
      dbos.launch();
      dbos.shutdown();
      assertEquals(List.of(), kafka.events);
    }
  }

  @Test
  void anActiveIntegrationNeedsADbosKey() {
    try (var dbos = new DBOS(pgContainer.dbosConfig())) {
      var kafka = use(dbos, true);
      var thrown = assertThrows(IllegalStateException.class, dbos::launch);
      assertTrue(
          thrown.getMessage().startsWith("Consuming Kafka topics requires a DBOS key"),
          thrown.getMessage());
      // Never started, but stopped by the failed launch.
      assertEquals(List.of("stop"), kafka.events);
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void anActiveIntegrationNeedsTheEntitlement() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle("{\"messageQueueIntegration\": false, \"suspendWorkflows\": true}");
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        var kafka = use(dbos, true);
        var thrown = assertThrows(IllegalStateException.class, dbos::launch);
        assertTrue(thrown.getMessage().contains("messageQueueIntegration"), thrown.getMessage());
        assertEquals(List.of("stop"), kafka.events);
        assertEquals(1, conductor.requests.size());
        assertEquals("/v2/entitlements", conductor.requests.get(0).getKey());
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  @SuppressWarnings("removal")
  void anEntitledIntegrationStartsBeforeQueuesAndStopsFirst() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      // Everything close() stops: a Conductor connection (the test provider's) and an admin server
      // on a free port, besides the listeners, the scheduler and the queues.
      var config =
          pgContainer
              .dbosConfig()
              .withConductorDomain(conductor.url)
              .withConductorKey("test-key")
              .withAdminServer(true)
              .withAdminServerPort(0);
      try (var dbos = new DBOS(config)) {
        var kafka = use(dbos, true);
        dbos.integration()
            .registerLifecycleListener(
                new DBOSLifecycleListener() {
                  @Override
                  public void dbosLaunched(DBOS dbos) {}

                  @Override
                  public void dbosShutDown() {
                    kafka.listenersShutDown.set(true);
                  }
                });
        dbos.launch();
        assertEquals(List.of("start"), kafka.events);
        assertFalse(kafka.queuesRunningAtStart);
        assertEquals(1, conductor.requests.size());

        dbos.shutdown();
        assertEquals(List.of("start", "stop"), kafka.events);
        assertEquals(
            List.of("queues", "admin server", "conductor", "listeners", "scheduler"),
            kafka.runningAtStop);
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void aFailedStartFailsTheLaunchAndStopsTheIntegration() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        var kafka = use(dbos, true);
        var boom = new IllegalStateException("boom");
        kafka.onStart =
            engine -> {
              throw boom;
            };
        assertSame(boom, assertThrows(IllegalStateException.class, dbos::launch));
        assertEquals(List.of("start", "stop"), kafka.events);
        assertNull(DBOSTestAccess.getDbosExecutor(dbos));

        // The failed launch left nothing behind: the next one starts from scratch.
        kafka.onStart = engine -> {};
        dbos.launch();
        assertEquals(List.of("start", "stop", "start"), kafka.events);
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  @SuppressWarnings("removal")
  void internalQueuesAreRegisteredOnceAndOnlyBeforeQueuesStart() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        dbos.registerQueue(new Queue("app-queue"));
        var kafka = use(dbos, true);
        var registered = new ArrayList<Queue>();
        kafka.onStart =
            engine -> {
              var first =
                  engine.registerInternalQueue(
                      "kafka-ordered",
                      new QueueOptions()
                          .withPartitionConcurrency(1)
                          .withPollingInterval(Duration.ofMillis(10)));
              registered.add(first);
              // A second registration resolves the first, whatever it asks.
              registered.add(engine.registerInternalQueue("kafka-ordered", new QueueOptions()));
              registered.add(
                  engine.registerInternalQueue(Constants.DBOS_INTERNAL_QUEUE, new QueueOptions()));
              assertThrows(
                  IllegalArgumentException.class,
                  () -> engine.registerInternalQueue("app-queue", new QueueOptions()));
              assertThrows(
                  IllegalArgumentException.class,
                  () ->
                      engine.registerInternalQueue(
                          "bad", new QueueOptions().withPollingInterval(Duration.ZERO)));
            };
        dbos.launch();

        var ordered = registered.get(0);
        assertEquals("kafka-ordered", ordered.name());
        assertEquals(Integer.valueOf(1), ordered.partitionConcurrency());
        assertTrue(ordered.isPartitioned());
        assertEquals(Duration.ofMillis(10), ordered.pollingInterval());
        assertSame(ordered, registered.get(1));
        assertEquals(Constants.DBOS_INTERNAL_QUEUE, registered.get(2).name());
        assertFalse(registered.get(2).isPartitioned());

        var engine = kafka.engine;
        assertNotNull(engine);
        var thrown =
            assertThrows(
                IllegalStateException.class,
                () -> engine.registerInternalQueue("late", new QueueOptions()));
        assertTrue(thrown.getMessage().contains("after queues have started"), thrown.getMessage());
        assertSame(ordered, engine.registerInternalQueue("kafka-ordered", new QueueOptions()));

        // Found as the process's own queues, which is what makes the queue service ignore a
        // database queue of the same name.
        var executor = DBOSTestAccess.getDbosExecutor(dbos);
        assertSame(ordered, executor.findStaticQueue("kafka-ordered").orElseThrow());
        // The engine finds the process's queues before the database's; findQueue reads only the
        // database.
        assertSame(ordered, engine.findProcessQueue("kafka-ordered").orElseThrow());
        assertEquals("app-queue", engine.findProcessQueue("app-queue").orElseThrow().name());
        assertTrue(engine.findQueue("kafka-ordered").isEmpty());
        // Queues-table rows named like the process's queues, with other options: the process's
        // queues win.
        dbos.registerQueue("kafka-ordered", new QueueOptions().withConcurrency(7));
        dbos.registerQueue("app-queue", new QueueOptions().withConcurrency(9));
        assertEquals(
            Integer.valueOf(7), engine.findQueue("kafka-ordered").orElseThrow().concurrency());
        assertSame(ordered, engine.findProcessQueue("kafka-ordered").orElseThrow());
        assertNull(engine.findProcessQueue("app-queue").orElseThrow().concurrency());
        dbos.registerQueue("db-queue", new QueueOptions());
        assertEquals("db-queue", engine.findProcessQueue("db-queue").orElseThrow().name());
        assertTrue(engine.findProcessQueue("no-such-queue").isEmpty());
        assertEquals(
            List.of("app-queue", Constants.DBOS_INTERNAL_QUEUE, "kafka-ordered"),
            executor.getStaticQueues().stream().map(Queue::name).toList());
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void internalQueuesAreDequeuedWhateverListenQueuesSays() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      var config =
          pgContainer
              .dbosConfig()
              .withConductorDomain(conductor.url)
              .withListenQueues("some-other-queue");
      try (var dbos = new DBOS(config)) {
        var unordered = new KafkaTargetImpl();
        dbos.registerProxy(KafkaTarget.class, unordered);
        var kafka = use(dbos, true);
        kafka.onStart =
            engine -> {
              engine.registerInternalQueue(
                  "kafka-queue", new QueueOptions().withPollingInterval(Duration.ofMillis(10)));
              engine.registerInternalQueue(
                  "kafka-ordered",
                  new QueueOptions()
                      .withPartitionConcurrency(1)
                      .withPollingInterval(Duration.ofMillis(10)));
            };
        dbos.launch();
        var engine = kafka.engine;
        assertNotNull(engine);
        var wf = registered(dbos, KafkaTargetImpl.class);
        var prefix = UUID.randomUUID().toString();

        var rows = new ArrayList<WorkflowStatusInternal>();
        for (int i = 0; i < 3; i++) {
          rows.add(row(engine, wf, prefix + "-u" + i, "kafka-queue", null, "topic", 0, "u" + i));
        }
        var inserted = engine.enqueueWorkflows(rows);
        assertEquals(3, inserted.size());
        for (int i = 0; i < 3; i++) {
          assertEquals(
              "topic/0/u" + i, dbos.retrieveWorkflow(prefix + "-u" + i).getResult(), "row " + i);
        }
      }
    }
  }

  @Test
  @ResourceLock("Entitlements log")
  void aPartitionedInternalQueueRunsEachKeyOneAtATimeInOrder() throws Exception {
    try (var conductor = new EntitlementsTest.FakeConductor()) {
      conductor.entitle(ENTITLED);
      try (var dbos = new DBOS(pgContainer.dbosConfig().withConductorDomain(conductor.url))) {
        var target = new KafkaTargetImpl();
        dbos.registerProxy(KafkaTarget.class, target);
        var kafka = use(dbos, true);
        kafka.onStart =
            engine ->
                engine.registerInternalQueue(
                    "kafka-ordered",
                    new QueueOptions()
                        .withPartitionConcurrency(1)
                        .withPollingInterval(Duration.ofMillis(10)));
        dbos.launch();
        var engine = kafka.engine;
        assertNotNull(engine);
        var wf = registered(dbos, KafkaTargetImpl.class);
        var prefix = UUID.randomUUID().toString();

        // Two batches on one key, as two polls of one partition would enqueue them.
        var expected = new ArrayList<String>();
        for (int batch = 0; batch < 2; batch++) {
          var rows = new ArrayList<WorkflowStatusInternal>();
          for (int i = 0; i < 4; i++) {
            var value = "m" + (batch * 4 + i);
            expected.add(value);
            rows.add(
                row(engine, wf, prefix + "-" + value, "kafka-ordered", "g:t:0", "t", 0, value));
          }
          engine.enqueueWorkflows(rows);
        }
        for (var value : expected) {
          dbos.retrieveWorkflow(prefix + "-" + value).getResult();
        }
        assertEquals(expected, target.seen);
        assertEquals(1, target.maxRunning.get());
      }
    }
  }

  @Test
  void theEngineEncodesWithTheRegisteredSerialization() throws Exception {
    try (var dbos = new DBOS(pgContainer.dbosConfig())) {
      dbos.registerProxy(KafkaTarget.class, new KafkaTargetImpl());
      dbos.registerProxy(PortableTarget.class, new PortableTargetImpl());
      dbos.registerProxy(KafkaTarget.class, new KafkaTargetImpl(), "named");
      dbos.launch();
      var engine =
          new DBOSEnterpriseEngine(
              DBOSTestAccess.getDbosExecutor(dbos), DBOSTestAccess.getSystemDatabase(dbos));
      var className = KafkaTargetImpl.class.getName();

      Object[] args = {"topic", 3, "value"};
      var encoded = engine.encodeWorkflowInput("consume", className, null, args);
      assertEquals(DBOSJavaSerializer.NAME, encoded.serialization());
      assertArrayEquals(
          args,
          SerializationUtil.deserializePositionalArgs(
              encoded.input(), encoded.serialization(), null));

      var named = engine.encodeWorkflowInput("consume", className, "named", args);
      assertEquals(encoded, named);

      var portable =
          engine.encodeWorkflowInput(
              "consume", PortableTargetImpl.class.getName(), null, new Object[] {"v"});
      assertEquals(DBOSPortableSerializer.NAME, portable.serialization());

      assertThrows(
          DBOSWorkflowFunctionNotFoundException.class,
          () -> engine.encodeWorkflowInput("consume", className, "unknown", args));
      assertThrows(
          DBOSWorkflowFunctionNotFoundException.class,
          () -> engine.encodeWorkflowInput("missing", className, null, args));

      var unencodable =
          assertThrows(
              IllegalArgumentException.class,
              () ->
                  engine.encodeWorkflowInput(
                      "consume", className, null, new Object[] {"t", 0, new Unencodable()}));
      assertTrue(unencodable.getMessage().contains("Cannot encode"), unencodable.getMessage());
    }
  }

  /** A value the default serializer cannot write: reading its property throws. */
  static final class Unencodable {
    public String getValue() {
      throw new UnsupportedOperationException("unreadable");
    }
  }
}
