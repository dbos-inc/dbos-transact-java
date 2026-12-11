package dev.dbos.transact.database;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.config.DBOSConfig;
import dev.dbos.transact.migrations.MigrationManager;
import dev.dbos.transact.utils.PgContainer;
import dev.dbos.transact.utils.WorkflowStatusInternalBuilder;

import java.time.Duration;
import java.util.Objects;

import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

/**
 * A durable sleep records its wake time on the {@code isSleep} path, as whole milliseconds. A
 * duration that is not a whole number of milliseconds used to be cut down, so the sleep ended
 * before the time that was asked for. Rounding that duration up does not, and an exact millisecond
 * stays. The database clock is the same reading the wait is measured from, and is not rounded.
 */
public class DurableSleepEndTest {

  @AutoClose final PgContainer pgContainer = new PgContainer();

  DBOSConfig dbosConfig;
  @AutoClose SystemDatabase sysdb;

  @BeforeEach
  void beforeEach() {
    dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);
    sysdb = SystemDatabase.create(dbosConfig, null, dbosConfig.appName());
  }

  /** Records a sleep and returns how many milliseconds it stored past the clock it was set from. */
  private long recordedSleepMs(String workflowId, Duration duration) {
    var owner =
        sysdb
            .initWorkflowStatus(
                new WorkflowStatusInternalBuilder()
                    .workflowId(workflowId)
                    .workflowName("TestWorkflow")
                    .appVersion("1.0.0")
                    .priority(0)
                    .build(),
                null,
                null)
            .ownerXid();
    var wake = sysdb.sleepEnd(workflowId, 0, duration, Objects.requireNonNull(owner));
    return wake.at().toEpochMilli() - wake.clock().epochMs();
  }

  @Test
  @DisplayName("a durable sleep of 20 ms plus a fraction is not recorded short")
  void fractionalSleepIsNotRecordedEarly() {
    var duration = Duration.ofMillis(20).plusNanos(1);
    var recordedMs = recordedSleepMs("sleep-20ms-plus", duration);
    assertTrue(
        Duration.ofMillis(recordedMs).compareTo(duration) >= 0,
        "a sleep of " + duration + " was recorded as " + recordedMs + " ms");
    assertEquals(21, recordedMs);
  }

  @Test
  @DisplayName("a durable sleep shorter than one millisecond is not recorded as zero")
  void subMillisecondSleepIsNotZero() {
    var duration = Duration.ofNanos(1);
    var recordedMs = recordedSleepMs("sleep-1ns", duration);
    assertTrue(
        Duration.ofMillis(recordedMs).compareTo(duration) >= 0,
        "a sleep of " + duration + " was recorded as " + recordedMs + " ms");
    assertEquals(1, recordedMs);
  }

  @Test
  @DisplayName("an exact number of milliseconds is recorded unchanged")
  void exactMillisecondsStay() {
    assertEquals(20, recordedSleepMs("sleep-20ms", Duration.ofMillis(20)));
    assertEquals(0, recordedSleepMs("sleep-zero", Duration.ZERO));
    assertEquals(1000, recordedSleepMs("sleep-1s", Duration.ofSeconds(1)));
  }
}
