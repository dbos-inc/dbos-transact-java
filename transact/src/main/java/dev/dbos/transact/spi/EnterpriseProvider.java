package dev.dbos.transact.spi;

import dev.dbos.transact.DBOS;
import dev.dbos.transact.conductor.ConductorConnection;
import dev.dbos.transact.conductor.ConductorOptions;

import org.jspecify.annotations.Nullable;

/**
 * Builds what {@code dev.dbos:transact-enterprise} provides to a DBOS instance: the Conductor
 * client and every other enterprise feature. It is the one entry point DBOS Transact finds with
 * {@link java.util.ServiceLoader}; the enterprise artifact registers it in {@code
 * META-INF/services/dev.dbos.transact.spi.EnterpriseProvider}, and its constructor refuses a DBOS
 * Transact it was not built for. It is not application API.
 *
 * <p>The enterprise artifact implements this interface. An enterprise release runs only against the
 * DBOS Transact release of the same version; a milestone or release candidate also runs against
 * later DBOS Transact builds of the same minor version. Methods here change in place at a minor
 * version; within a minor, a method is only added, with a default for the enterprise builds that
 * predate it.
 *
 * <p>DBOS requires exactly one implementation when a Conductor key is set in {@code DBOSConfig},
 * when running in DBOS Cloud, or when an enterprise feature such as {@code suspendMode} is turned
 * on, and fails at launch without one. Otherwise, unless a {@link KafkaIntegration} is registered,
 * DBOS looks for one at each launch to build its Kafka consumers, and launches without them when it
 * finds none, more than one, or one that refuses this DBOS Transact.
 */
public interface EnterpriseProvider {
  /**
   * Builds a Conductor client, without connecting. DBOS calls this during launch, once the system
   * database is open and before queues, the scheduler or lifecycle listeners start, and starts the
   * returned connection at the end of launch.
   *
   * @param engine the DBOS instance, as the Conductor client may use it
   * @param options how to connect
   * @return the connection, not yet started
   */
  ConductorConnection createConductor(EnterpriseEngine engine, ConductorOptions options);

  /**
   * Builds suspend mode. DBOS calls this during launch when {@code suspendMode} is set, once the
   * system database is open, and starts calling {@link SuspendBackend#transitionSuspendedWorkflows}
   * once queues have started.
   *
   * @param engine the DBOS instance, as suspend mode may use it
   * @return suspend mode for the instance
   */
  SuspendBackend createSuspendBackend(EnterpriseEngine engine);

  /**
   * Builds the Kafka consumers of {@code dbos}. DBOS calls this during launch when no {@link
   * KafkaIntegration} is registered, once the system database is open, and then uses the returned
   * integration as a registered one.
   *
   * @param dbos the DBOS instance, among whose registered workflows the consumers are
   * @return the integration, or null for no Kafka consumers
   */
  default @Nullable KafkaIntegration createKafkaIntegration(DBOS dbos) {
    return null;
  }
}
