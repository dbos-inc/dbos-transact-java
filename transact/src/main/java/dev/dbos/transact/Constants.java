package dev.dbos.transact;

import java.time.Duration;

public class Constants {

  public static final String DB_SCHEMA = "dbos";

  public static final String POSTGRES_PASSWORD_ENV_VAR = "PGPASSWORD";
  public static final String POSTGRES_USER_ENV_VAR = "PGUSER";

  public static final String DEFAULT_APP_VERSION = "";
  public static final String DEFAULT_EXECUTORID = "local";

  public static final String DBOS_NULL_TOPIC = "__null__topic__";

  /** The suspend_key of a workflow SUSPENDED awaiting the first of several workflows. */
  public static final String DBOS_WAIT_FIRST_SUSPEND_KEY = "__dbos_wait_first__";

  /** The suspend_key of a workflow SUSPENDED awaiting {@code workflowId}'s result. */
  public static String resultSuspendKey(String workflowId) {
    return "__dbos_result__:" + workflowId;
  }

  public static final String DBOS_INTERNAL_QUEUE = "_dbos_internal_queue";

  public static final String DEBOUNCER_WORKFLOW_NAME = "debouncerWorkflow";
  public static final String DEBOUNCER_CLASS_NAME = "DBOS.InternalWorkflows";
  public static final String DEBOUNCER_TOPIC = "_dbos_debouncer_topic";
  // Event key published by the debouncer-workflow so callers can retrieve the pre-assigned
  // user workflow id without relying on Jackson deserialization of workflow inputs.
  public static final String DEBOUNCER_CHILD_ID_KEY = "_dbos_debouncer_child_id";
  // How long a debouncer waits for the debouncer workflow to acknowledge a forwarded call before
  // sending it again.
  public static final Duration DEBOUNCER_ACK_TIMEOUT = Duration.ofSeconds(1);
  // How many times in a row one debouncer workflow may fail to acknowledge before it is taken to be
  // stranded and taken over. A live one answers within milliseconds; one that holds the key and
  // stays silent this long was enqueued by an SDK version no remaining node runs.
  public static final int DEBOUNCER_MAX_SILENT_ACKS = 5;

  public static final String SYSTEM_JDBC_URL_ENV_VAR = "DBOS_SYSTEM_JDBC_URL";

  public static final int DEFAULT_MAX_RECOVERY_ATTEMPTS = 100;
}
