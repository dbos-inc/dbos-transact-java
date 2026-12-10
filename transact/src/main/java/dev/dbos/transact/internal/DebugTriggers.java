package dev.dbos.transact.internal;

import java.sql.SQLException;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public final class DebugTriggers {

  private DebugTriggers() {}

  public static final class DebugAction {
    /** Synchronous callback (optional). */
    private Runnable callback;

    /** SQLException to throw (optional). */
    private SQLException sqlExceptionToThrow;

    public Runnable getCallback() {
      return callback;
    }

    public DebugAction setCallback(Runnable callback) {
      this.callback = callback;
      return this;
    }

    public SQLException getSqlExceptionToThrow() {
      return this.sqlExceptionToThrow;
    }

    public DebugAction setSqlExceptionToThrow(SQLException sqle) {
      this.sqlExceptionToThrow = sqle;
      return this;
    }
  }

  private static final Map<String, DebugAction> pointTriggers = new ConcurrentHashMap<>();

  /**
   * Proceed according to the configured DebugAction: run its callback, then throw its exception.
   */
  public static void debugTriggerPoint(String name) throws SQLException {
    DebugAction action = pointTriggers.get(name);
    if (action == null) {
      return; // nothing to do
    }

    if (action.getCallback() != null) {
      action.getCallback().run();
    }

    SQLException sqle = action.getSqlExceptionToThrow();
    if (sqle != null) {
      action.setSqlExceptionToThrow(null); // Only do once
      throw sqle;
    }
  }

  public static void setDebugTrigger(String name, DebugAction action) {
    pointTriggers.put(name, action);
  }

  /**
   * Removes the trigger set under {@code name}. Tests run concurrently and share these triggers, so
   * each removes only the one it set.
   */
  public static void clearDebugTrigger(String name) {
    pointTriggers.remove(name);
  }

  // ----- Constants (Should use in just one place in the code) -----

  // public static final String DEBUG_TRIGGER_WORKFLOW_QUEUE_START =
  // "DEBUG_TRIGGER_WORKFLOW_QUEUE_START";
  // public static final String DEBUG_TRIGGER_WORKFLOW_ENQUEUE =
  // "DEBUG_TRIGGER_WORKFLOW_ENQUEUE";
  public static final String DEBUG_TRIGGER_STEP_COMMIT = "DEBUG_TRIGGER_STEP_COMMIT";
  public static final String DEBUG_TRIGGER_INITWF_COMMIT = "DEBUG_TRIGGER_INITWF_COMMIT";
  // Before a durable sleep's wake time or a recv's or getEvent's deadline is first recorded. A
  // prefix: the trigger's name is this followed by the workflow ID, so tests running at once each
  // trip only their own workflow's.
  public static final String DEBUG_TRIGGER_DURABLE_END_TIME_RECORD =
      "DEBUG_TRIGGER_DURABLE_END_TIME_RECORD:";
  // After a durable sleep's or deadline's clock reading is taken, before its recorded step is
  // looked up. A prefix, as DEBUG_TRIGGER_DURABLE_END_TIME_RECORD is.
  public static final String DEBUG_TRIGGER_DURABLE_END_TIME_LOOKUP =
      "DEBUG_TRIGGER_DURABLE_END_TIME_LOOKUP:";
  // Inside a debouncer's takeover transaction, after it cancels a stranded debouncer workflow and
  // before it creates the promised workflow.
  public static final String DEBUG_TRIGGER_DEBOUNCE_TAKEOVER = "DEBUG_TRIGGER_DEBOUNCE_TAKEOVER";
  // In startQueuedWorkflows after the candidate rows are locked, before they are marked PENDING.
  public static final String DEBUG_TRIGGER_FIND_AND_MARK_AFTER_SELECT =
      "DEBUG_TRIGGER_FIND_AND_MARK_AFTER_SELECT";
  // In startQueuedPartitionedWorkflows inside a batch's transaction, before it takes its partition
  // locks.
  public static final String DEBUG_TRIGGER_PARTITIONED_DEQUEUE_BEFORE_LOCKS =
      "DEBUG_TRIGGER_PARTITIONED_DEQUEUE_BEFORE_LOCKS";
  // In startQueuedPartitionedWorkflows between a batch's head re-pick and its row lock.
  public static final String DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES =
      "DEBUG_TRIGGER_PARTITIONED_DEQUEUE_AFTER_CANDIDATES";
  // In a batch rewind's transaction, after it reads the workflows' statuses and before it rewinds
  // any of them.
  public static final String DEBUG_TRIGGER_REWIND_AFTER_STATUS_READ =
      "DEBUG_TRIGGER_REWIND_AFTER_STATUS_READ";
}
