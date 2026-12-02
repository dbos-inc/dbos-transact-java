package dev.dbos.transact.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.DBOSTestAccess;
import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.execution.DBOSExecutorTestAccess;
import dev.dbos.transact.execution.DBOSLifecycleListener;
import dev.dbos.transact.spi.EnterpriseEngine;
import dev.dbos.transact.spi.KafkaIntegration;
import dev.dbos.transact.utils.PgContainer;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceLock;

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
}
