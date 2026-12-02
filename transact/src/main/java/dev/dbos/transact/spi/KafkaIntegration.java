package dev.dbos.transact.spi;

/**
 * The Kafka consumers of {@code dev.dbos:transact-enterprise}: registered once per DBOS instance
 * through {@link dev.dbos.transact.internal.DBOSIntegration#registerKafkaIntegration}, before
 * launch, or, when none is, built at each launch by {@link
 * EnterpriseProvider#createKafkaIntegration}. DBOS asks it at each launch whether it has consumers,
 * and starts and stops it with the instance. It is not application API.
 */
public interface KafkaIntegration {
  /**
   * Whether any consumer is registered. DBOS calls this at each launch, once the system database is
   * open; an inactive integration is neither checked nor started. A throw fails the launch.
   */
  boolean active();

  /**
   * Starts the consumers. DBOS calls this during launch, once Conductor reports the organization
   * entitled to {@code messageQueueIntegration}, and before queues start, so the internal queues it
   * registers through {@link EnterpriseEngine#registerInternalQueue} are dequeued. A throw fails
   * the launch, and DBOS then calls {@link #stop}.
   *
   * @param engine the DBOS instance, as the consumers may use it
   */
  void start(EnterpriseEngine engine);

  /**
   * Stops the consumers and waits for them to end. DBOS calls this on an active integration first
   * at shutdown, before any other component stops, and when the launch fails, whether or not {@link
   * #start} was called or returned.
   */
  void stop();
}
