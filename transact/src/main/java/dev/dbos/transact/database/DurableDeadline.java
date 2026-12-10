package dev.dbos.transact.database;

import java.time.Duration;
import java.time.Instant;

/**
 * A durable sleep's wake time or a blocking read's deadline, as recorded on the database's clock,
 * with a reading of that clock to measure the wait against.
 *
 * <p>The instant is recorded once and replayed by whichever executor recovers the workflow, so it
 * is never compared with this JVM's wall clock: the time left is measured from {@code clock},
 * carried forward by the monotonic clock. A getEvent outside a workflow records nothing and shares
 * nothing, so its deadline and reading are on this JVM's clock instead.
 *
 * @param at the wake time or deadline, on the database's clock
 * @param clock a reading of the database's clock, taken by the call that returned this
 */
public record DurableDeadline(Instant at, DatabaseTime clock) {

  /**
   * The time left until {@link #at} on the database's clock: zero or negative once it has passed.
   */
  public Duration remaining() {
    // Between instants, not by subtracting epoch milliseconds: a deadline held at the smallest or
    // largest instant would overflow the subtraction.
    return Duration.between(Instant.ofEpochMilli(clock.nowEpochMs()), at);
  }
}
