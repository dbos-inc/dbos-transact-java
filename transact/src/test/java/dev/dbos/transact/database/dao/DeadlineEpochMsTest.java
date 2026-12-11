package dev.dbos.transact.database.dao;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A recv and a getEvent record their deadline as whole milliseconds. Cutting the duration down
 * makes that deadline early; rounding it up does not, and an exact millisecond stays. A durable
 * sleep does not use this method: {@code DurableSleepEndTest} covers that path.
 */
class DeadlineEpochMsTest {

  private static final long NOW = 1_700_000_000_000L;

  @Test
  @DisplayName("a fractional millisecond is recorded on the next whole millisecond")
  void fractionalDurationRoundsUp() {
    assertEquals(NOW + 1, StepsDAO.deadlineEpochMs(NOW, Duration.ofNanos(1)));
    assertEquals(NOW + 1, StepsDAO.deadlineEpochMs(NOW, Duration.ofNanos(999_999)));
    assertEquals(NOW + 2, StepsDAO.deadlineEpochMs(NOW, Duration.ofNanos(1_000_001)));
    assertEquals(NOW + 2, StepsDAO.deadlineEpochMs(NOW, Duration.ofNanos(1_500_000)));
    assertEquals(NOW + 1001, StepsDAO.deadlineEpochMs(NOW, Duration.ofSeconds(1).plusNanos(1)));
  }

  @Test
  @DisplayName("an exact number of milliseconds is unchanged")
  void exactMillisecondsStay() {
    assertEquals(NOW, StepsDAO.deadlineEpochMs(NOW, Duration.ZERO));
    assertEquals(NOW + 1, StepsDAO.deadlineEpochMs(NOW, Duration.ofMillis(1)));
    assertEquals(NOW + 20, StepsDAO.deadlineEpochMs(NOW, Duration.ofMillis(20)));
    assertEquals(NOW + 1000, StepsDAO.deadlineEpochMs(NOW, Duration.ofSeconds(1)));
    assertEquals(NOW - 1, StepsDAO.deadlineEpochMs(NOW, Duration.ofMillis(-1)));
  }

  @Test
  @DisplayName("the recorded end is never before the timeout that was asked for")
  void recordedEndIsNotEarly() {
    Duration[] timeouts =
        new Duration[] {
          Duration.ofNanos(1),
          Duration.ofNanos(999_999),
          Duration.ofMillis(1),
          Duration.ofNanos(1_500_000),
          Duration.ofMillis(20),
          Duration.ofSeconds(1).plusNanos(1),
          Duration.ofMinutes(5)
        };
    for (var timeout : timeouts) {
      long storedMs = StepsDAO.deadlineEpochMs(NOW, timeout) - NOW;
      assertTrue(
          Duration.ofMillis(storedMs).compareTo(timeout) >= 0,
          timeout + " was stored as " + storedMs + " ms");
    }
  }

  @Test
  @DisplayName("a deadline past the largest instant is held there instead of overflowing")
  void overflowSaturates() {
    assertEquals(
        Long.MAX_VALUE, StepsDAO.deadlineEpochMs(Long.MAX_VALUE - 1, Duration.ofMillis(5)));
    assertEquals(Long.MAX_VALUE, StepsDAO.deadlineEpochMs(Long.MAX_VALUE, Duration.ofNanos(1)));
    assertEquals(
        Long.MIN_VALUE, StepsDAO.deadlineEpochMs(Long.MIN_VALUE + 1, Duration.ofMillis(-5)));
  }
}
