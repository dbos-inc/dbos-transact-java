package dev.dbos.transact.spi;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.conductor.ConductorConnection;
import dev.dbos.transact.conductor.ConductorOptions;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.WeakHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import org.jspecify.annotations.Nullable;

/**
 * Stands in for dev.dbos:transact-enterprise in this module's tests, so a launch with a Conductor
 * key, on DBOS Cloud or with suspend mode on finds a provider. Its connections connect to nothing,
 * and it records the options each was created with. Its suspend mode counts how often it is built
 * and suspends nothing. It builds a Kafka integration only for an instance a test provides one for.
 */
public final class TestEnterpriseProvider implements EnterpriseProvider {
  private static final List<ConductorOptions> created = new CopyOnWriteArrayList<>();
  private static final AtomicInteger suspendBackendsCreated = new AtomicInteger();
  // Keyed by instance, as tests launch concurrently; weakly, as every launch asks the provider.
  private static final Map<DBOS, KafkaIntegration> kafkaIntegrations =
      Collections.synchronizedMap(new WeakHashMap<>());
  private static final Map<DBOS, List<EnterpriseProvider>> askedForKafka =
      Collections.synchronizedMap(new WeakHashMap<>());

  /** Makes {@link #createKafkaIntegration} return {@code integration} for {@code dbos}. */
  public static void provideKafkaIntegration(DBOS dbos, KafkaIntegration integration) {
    kafkaIntegrations.put(dbos, integration);
  }

  /** The providers asked for {@code dbos}'s Kafka integration so far, oldest first. */
  public static List<EnterpriseProvider> askedForKafka(DBOS dbos) {
    return List.copyOf(askedForKafka.getOrDefault(dbos, List.of()));
  }

  /** The options of every connection created so far, oldest first. */
  public static List<ConductorOptions> created() {
    return List.copyOf(created);
  }

  /** How many times suspend mode has been built so far. */
  public static int suspendBackendsCreated() {
    return suspendBackendsCreated.get();
  }

  @Override
  public ConductorConnection createConductor(EnterpriseEngine engine, ConductorOptions options) {
    created.add(options);
    return new ConductorConnection() {
      @Override
      public void start() {}

      @Override
      public void stop() {}
    };
  }

  @Override
  public @Nullable KafkaIntegration createKafkaIntegration(DBOS dbos) {
    askedForKafka.computeIfAbsent(dbos, key -> new CopyOnWriteArrayList<>()).add(this);
    return kafkaIntegrations.get(dbos);
  }

  @Override
  public SuspendBackend createSuspendBackend(EnterpriseEngine engine) {
    suspendBackendsCreated.incrementAndGet();
    return new SuspendBackend() {
      @Override
      public @Nullable Object recvSuspend(
          String workflowId,
          int stepId,
          int timeoutStepId,
          @Nullable String topic,
          Duration timeout,
          String ownerXid) {
        throw new UnsupportedOperationException("the test provider suspends nothing");
      }

      @Override
      public Duration sleepSuspend(
          String workflowId, int functionId, Duration duration, String ownerXid) {
        throw new UnsupportedOperationException("the test provider suspends nothing");
      }

      @Override
      public void transitionSuspendedWorkflows() {}
    };
  }
}
