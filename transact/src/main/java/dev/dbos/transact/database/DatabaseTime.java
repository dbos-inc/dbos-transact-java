package dev.dbos.transact.database;

import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.TimeUnit;

/**
 * A reading of the system database's clock, carried forward by this JVM's monotonic clock.
 *
 * <p>Every executor sharing a system database shares its clock, so workflow deadlines are set and
 * compared on it. Between readings, time is measured with {@link System#nanoTime()}, which no
 * setting of this JVM's wall clock moves: a host whose clock is off waits exactly as long as one
 * whose clock is right.
 *
 * <p>A reading is taken from {@link SystemDatabase#CLOCK_TIMESTAMP_EPOCH_MS}, the clock as the
 * statement that returns it evaluates it, not from the transaction's start. So a statement that
 * waited on a lock before returning does not hand back time the wait already used. What it misses
 * is the trip back from the database, which makes a deadline measured from it fire a few
 * milliseconds late, never early.
 *
 * @param epochMs the database's clock when it was read, in epoch milliseconds
 * @param nanoTime {@link System#nanoTime()} when the reading arrived
 */
public record DatabaseTime(long epochMs, long nanoTime) {

  /** A reading of the column {@code column}, taken as it arrives. */
  public static DatabaseTime read(ResultSet rs, String column) throws SQLException {
    return new DatabaseTime(rs.getLong(column), System.nanoTime());
  }

  /** The database's clock now, as this reading and the time since it give it. */
  public long nowEpochMs() {
    return epochMs + TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - nanoTime);
  }

  /** How long until {@code instant} on the database's clock: negative once it has passed. */
  public Duration until(Instant instant) {
    return Duration.ofMillis(instant.toEpochMilli() - nowEpochMs());
  }

  /**
   * {@code duration} in whole milliseconds, rounded up. An exact number of milliseconds is
   * unchanged, so a stored deadline other SDKs read does not move. A negative duration is left as
   * {@link Duration#toMillis} records it, which already rounds toward positive.
   */
  public static long millisRoundedUp(Duration duration) {
    long millis = duration.toMillis();
    if (!duration.isNegative() && duration.getNano() % 1_000_000L != 0) {
      millis = Math.addExact(millis, 1);
    }
    return millis;
  }

  /**
   * {@code instant} in epoch milliseconds, rounded up. An exact millisecond is unchanged. A time
   * before the epoch is left as {@link Instant#toEpochMilli} records it.
   */
  public static long epochMilliRoundedUp(Instant instant) {
    long millis = instant.toEpochMilli();
    if (millis >= 0 && instant.getNano() % 1_000_000 != 0) {
      millis = Math.addExact(millis, 1);
    }
    return millis;
  }
}
