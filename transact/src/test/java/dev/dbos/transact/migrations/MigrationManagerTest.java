package dev.dbos.transact.migrations;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.Constants;
import dev.dbos.transact.database.SystemDatabase;
import dev.dbos.transact.utils.PgContainer;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import com.zaxxer.hikari.HikariDataSource;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.AutoClose;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * The suite-wide two-minute timeout does not fit this class, for the reason {@link
 * CockroachMigrationTest} gives. Most tests here migrate a fresh container from empty, and on
 * CockroachDB that is over a hundred online schema changes: 20-40s on a CI runner, but two to three
 * minutes on a slow one, where it degrades about five times as much as the pooled tests around it
 * (#529). The migration is what these tests exist to exercise, so it cannot be skipped, and an
 * in-memory store does not make it measurably cheaper on CI. Raised rather than removed, so a
 * genuine hang still fails rather than hanging CI.
 */
@Timeout(value = 5, unit = TimeUnit.MINUTES)
class MigrationManagerTest {

  // Expected tables after migrations
  static final String[] EXPECTED_TABLES = {
    "application_versions",
    "event_dispatch_kv",
    "external_objects",
    "notifications",
    "operation_outputs",
    "streams",
    "workflow_events_history",
    "workflow_events",
    "workflow_input",
    "workflow_output",
    "workflow_schedules",
    "workflow_status"
  };

  // Expected functions after migrations (always present)
  static final String[] EXPECTED_FUNCTIONS = {"enqueue_workflow", "send_message"};

  // Expected LISTEN/NOTIFY functions after migrations (PG only, absent on CRDB). Only the
  // notifications trigger survives: migrations 43 and 44 drop the streams and workflow_events ones,
  // whose wakeups the application now pushes itself.
  static final String[] EXPECTED_NOTIFY_FUNCTIONS = {"notifications_function"};

  // Expected LISTEN/NOTIFY triggers after migrations (PG only, absent on CRDB)
  static final String[] EXPECTED_NOTIFY_TRIGGERS = {"dbos_notifications_trigger"};

  // Dropped by migrations 43 and 44 (PG only; never created on CRDB)
  static final String[] RETIRED_NOTIFY_FUNCTIONS = {"streams_function", "workflow_events_function"};

  static final String[] RETIRED_NOTIFY_TRIGGERS = {
    "dbos_streams_trigger", "dbos_workflow_events_trigger"
  };

  @AutoClose final PgContainer pgContainer = PgContainer.createFresh();
  @AutoClose HikariDataSource dataSource;

  @BeforeEach
  void setup() throws Exception {
    dataSource = pgContainer.dataSource();
  }

  /**
   * A role holding only USAGE and CREATE on a pre-created DBOS schema, and nothing on the database,
   * can migrate a new system database. Migration 1 used to install uuid-ossp, which needs CREATE on
   * the database even for a trusted extension, and nothing in the schema used it (#576).
   */
  @Test
  void aSchemaScopedRoleCanMigrateANewSystemDatabase() throws Exception {
    Assumptions.assumeFalse(PgContainer.USE_COCKROACH_DB, "Postgres privilege model");

    var schema = Constants.DB_SCHEMA;
    var role = "dbos_schema_only";
    var password = "dbos_schema_only_pw";
    // An administrator provisions the database, the role and its schema; the role does the rest.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE ROLE %s LOGIN PASSWORD '%s'".formatted(role, password));
      stmt.execute("CREATE SCHEMA \"%s\"".formatted(schema));
      stmt.execute("GRANT USAGE, CREATE ON SCHEMA \"%s\" TO %s".formatted(schema, role));
    }

    assertDoesNotThrow(
        () -> MigrationManager.runMigrations(pgContainer.jdbcUrl(), role, password, schema, true));

    try (var conn = dataSource.getConnection()) {
      var metaData = conn.getMetaData();
      for (var table : EXPECTED_TABLES) {
        assertTableExists(metaData, table);
      }
    }
  }

  @Test
  void testRunMigrations_CreatesTables() throws Exception {

    var dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);

    // Assert
    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();

      // Verify all expected tables exist in the dbos schema
      for (String table : EXPECTED_TABLES) {
        assertTableExists(metaData, table);
      }

      for (String function : EXPECTED_FUNCTIONS) {
        assertFunctionExists(metaData, function);
      }
      if (!PgContainer.USE_COCKROACH_DB) {
        for (String function : EXPECTED_NOTIFY_FUNCTIONS) {
          assertFunctionExists(metaData, function);
        }
        for (String trigger : EXPECTED_NOTIFY_TRIGGERS) {
          assertTriggerExists(conn, trigger);
        }
      }

      var migrations =
          new ArrayList<>(
              MigrationManager.getMigrations(
                  Constants.DB_SCHEMA, true, PgContainer.USE_COCKROACH_DB));
      var version = getVersion(conn);
      assertEquals(migrations.size(), version);
      assertSuspendModeSchema(conn);
    }
  }

  @Test
  void testRunMigrations_NoNotify_OmitsTriggersAndFunctions() throws Exception {
    var dbosConfig = pgContainer.dbosConfig().withUseListenNotify(false);
    MigrationManager.runMigrations(dbosConfig);

    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();

      // All tables should still exist
      for (String table : EXPECTED_TABLES) {
        assertTableExists(metaData, table);
      }

      // enqueue_workflow and send_message are unaffected
      assertFunctionExists(metaData, "enqueue_workflow");
      assertFunctionExists(metaData, "send_message");

      // LISTEN/NOTIFY functions and triggers must be absent
      assertFunctionAbsent(conn, "notifications_function");
      assertFunctionAbsent(conn, "workflow_events_function");
      assertTriggerAbsent(conn, "dbos_notifications_trigger");
      assertTriggerAbsent(conn, "dbos_workflow_events_trigger");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"invalid\"schema", "invalid'schema"})
  void testRunMigrations_fails_invalid_schema(String invalidSchema) throws Exception {
    var dbosConfig = pgContainer.dbosConfig().withDatabaseSchema(invalidSchema);
    assertThrows(IllegalArgumentException.class, () -> MigrationManager.runMigrations(dbosConfig));
  }

  @ParameterizedTest
  @ValueSource(strings = {"F8nny_sCHem@-n@m3", "embedded\0null"})
  void testRunMigrations_customSchema(String schema) throws Exception {
    var dbosConfig = pgContainer.dbosConfig().withDatabaseSchema(schema);
    MigrationManager.runMigrations(dbosConfig);

    // Assert
    try (Connection conn = dataSource.getConnection()) {
      DatabaseMetaData metaData = conn.getMetaData();

      // Verify all expected tables exist in the custom schema
      for (String table : EXPECTED_TABLES) {
        assertTableExists(metaData, table, schema);
      }

      for (String function : EXPECTED_FUNCTIONS) {
        assertFunctionExists(metaData, function, schema);
      }
      if (!PgContainer.USE_COCKROACH_DB) {
        for (String function : EXPECTED_NOTIFY_FUNCTIONS) {
          assertFunctionExists(metaData, function, schema);
        }
        for (String trigger : EXPECTED_NOTIFY_TRIGGERS) {
          assertTriggerExists(conn, trigger, schema);
        }
      }

      var migrations =
          new ArrayList<>(
              MigrationManager.getMigrations(schema, true, PgContainer.USE_COCKROACH_DB));
      var version = getVersion(conn, schema);
      assertEquals(migrations.size(), version);
    }
  }

  @Test
  void testRunMigrations_CreatesDatabaseIfNotExists() throws Exception {
    var dbosConfig = pgContainer.dbosConfig();
    var pair = MigrationManager.extractDbAndPostgresUrl(pgContainer.jdbcUrl());

    // Verify the database does not exist before running migrations
    try (var conn =
        DriverManager.getConnection(pair.url(), pgContainer.username(), pgContainer.password())) {
      assertFalse(
          databaseExists(conn, pair.database()),
          "Database '%s' should not exist before runMigrations".formatted(pair.database()));
    }

    MigrationManager.runMigrations(dbosConfig);

    // Verify the database now exists after running migrations
    try (var conn =
        DriverManager.getConnection(pair.url(), pgContainer.username(), pgContainer.password())) {
      assertTrue(
          databaseExists(conn, pair.database()),
          "Database '%s' should exist after runMigrations".formatted(pair.database()));
    }
  }

  @Test
  void testRunMigrations_IsIdempotent() throws Exception {

    testRunMigrations_CreatesTables();

    var dbosConfig = pgContainer.dbosConfig();
    // Running migrations again
    assertDoesNotThrow(
        () -> {
          MigrationManager.runMigrations(dbosConfig);
        },
        "Migrations should run successfully multiple times");
  }

  @Test
  void testAddingNewMigration() throws Exception {
    testRunMigrations_CreatesTables();

    var migrations =
        new ArrayList<>(
            MigrationManager.getMigrations(
                Constants.DB_SCHEMA, true, PgContainer.USE_COCKROACH_DB));
    migrations.add("CREATE TABLE dummy_table(id SERIAL PRIMARY KEY);");

    try (var conn = dataSource.getConnection()) {
      MigrationManager.runDbosMigrations(conn, Constants.DB_SCHEMA, migrations);
    }

    // Validate the dummy_table was created
    try (Connection conn = dataSource.getConnection();
        ResultSet rs = conn.getMetaData().getTables(null, null, "dummy_table", null)) {
      Assertions.assertTrue(rs.next(), "Expected 'dummy_table' to exist after new migration.");
    }
  }

  @Test
  void testWayFutureVersion() throws Exception {
    testRunMigrations_CreatesTables();

    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate("UPDATE \"dbos\".\"dbos_migrations\" SET \"version\" = 10000;");
    }

    var dbosConfig = pgContainer.dbosConfig();
    assertDoesNotThrow(
        () -> {
          MigrationManager.runMigrations(dbosConfig);
        },
        "Migrations should run successfully multiple times");
  }

  @Test
  public void extractDbAndPostgresUrl() {
    var originalUrl = "jdbc:postgresql://localhost:5432/dbos_java_sys?user=alice&ssl=true";
    var pair = MigrationManager.extractDbAndPostgresUrl(originalUrl);

    assertEquals("dbos_java_sys", pair.database());
    assertEquals("jdbc:postgresql://localhost:5432/postgres?user=alice&ssl=true", pair.url());
  }

  @Test
  void testOriginalMigration1ThenAllMigrations_NotificationsPrimaryKey() throws Exception {
    Assumptions.assumeFalse(PgContainer.USE_COCKROACH_DB, "PG-only migration history test");

    // need to create database since we are connecting
    // the data source prior to dbos launch
    pgContainer.createDatabase();

    try (Connection conn = dataSource.getConnection()) {
      // Ensure schema and migration table exist
      MigrationManager.ensureDbosSchema(conn, Constants.DB_SCHEMA);
      MigrationManager.ensureMigrationTable(conn, Constants.DB_SCHEMA);

      // Run only the original migration1 (before primary key was added) to populate database with
      // initial structure
      var originalMigration1 = getOriginalMigration1().formatted(Constants.DB_SCHEMA);
      try (var stmt = conn.createStatement()) {
        stmt.execute(originalMigration1);
      }

      // Update migration version to 1
      var insertSql =
          "INSERT INTO \"%s\".dbos_migrations (version) VALUES (1)".formatted(Constants.DB_SCHEMA);
      try (var stmt = conn.prepareStatement(insertSql)) {
        stmt.executeUpdate();
      }

      // Verify notifications table was created
      DatabaseMetaData metaData = conn.getMetaData();
      assertTableExists(metaData, "notifications");

      // Now run all current migrations (including migration10 which ensures primary key)
      var allMigrations =
          MigrationManager.getMigrations(Constants.DB_SCHEMA, true, PgContainer.USE_COCKROACH_DB);
      MigrationManager.runDbosMigrations(conn, Constants.DB_SCHEMA, allMigrations);

      // Verify that the notifications table has a primary key
      assertNotificationTableHasPrimaryKey(metaData, "notifications", Constants.DB_SCHEMA);

      // Verify all migrations were applied
      var finalVersion = getVersion(conn);
      assertEquals(allMigrations.size(), finalVersion);
    }
  }

  @Test
  void testConcurrentMigrations() throws Exception {
    Assumptions.assumeFalse(
        PgContainer.USE_COCKROACH_DB, "PG-only: relies on Postgres advisory locks");
    var dbosConfig = pgContainer.dbosConfig();
    int numInstances = 10;

    var errors = new CopyOnWriteArrayList<String>();
    var threads = new ArrayList<Thread>();
    for (int i = 0; i < numInstances; i++) {
      final int idx = i;
      threads.add(
          new Thread(
              () -> {
                try {
                  MigrationManager.runMigrations(dbosConfig);
                } catch (Throwable e) {
                  errors.add(
                      "Instance %d: %s: %s"
                          .formatted(idx, e.getClass().getSimpleName(), e.getMessage()));
                }
              }));
    }
    for (var t : threads) t.start();
    for (var t : threads) t.join();

    assertTrue(
        errors.isEmpty(),
        "%d/%d concurrent migrations failed:\n%s"
            .formatted(errors.size(), numInstances, String.join("\n", errors)));

    try (var conn = dataSource.getConnection()) {
      var migrations =
          MigrationManager.getMigrations(Constants.DB_SCHEMA, true, PgContainer.USE_COCKROACH_DB);
      assertEquals(migrations.size(), getVersion(conn));
    }
  }

  @Test
  void testOnlineMigrationsAreIdempotent() throws Exception {
    Assumptions.assumeFalse(PgContainer.USE_COCKROACH_DB, "PG-only online migration test");

    var dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);

    var schema = Constants.DB_SCHEMA;
    var migrations = MigrationManager.getMigrations(schema, true, false);
    // min(ONLINE_MIGRATIONS) == 22, so rewind to 21
    int rewindTo = 21;
    int expectedFinal = migrations.size();

    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate(
          "UPDATE \"%s\".dbos_migrations SET version = %d".formatted(schema, rewindTo));
    }

    assertDoesNotThrow(
        () -> MigrationManager.runMigrations(dbosConfig),
        "Re-running online migrations against an already-migrated schema must succeed");

    try (var conn = dataSource.getConnection()) {
      assertEquals(expectedFinal, getVersion(conn));
    }
  }

  @Test
  void testVersionNotBumpedOnMigrationFailure() throws Exception {
    Assumptions.assumeFalse(
        PgContainer.USE_COCKROACH_DB, "PG-only: tests the online migration code path");

    var dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);

    var schema = Constants.DB_SCHEMA;
    int rewindTo = 31; // one before migration 32
    var allMigrations = MigrationManager.getMigrations(schema, true, false);
    int expectedFinal = allMigrations.size();

    // Rewind so migration 32 is pending again
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate(
          "UPDATE \"%s\".dbos_migrations SET version = %d".formatted(schema, rewindTo));
    }

    // Replace migration 32 (list index 31) with invalid SQL — must throw without bumping version
    var patchedMigrations = new ArrayList<>(allMigrations);
    patchedMigrations.set(31, "THIS IS NOT VALID SQL");

    try (var conn = dataSource.getConnection()) {
      assertThrows(
          RuntimeException.class,
          () -> MigrationManager.runDbosMigrations(conn, schema, patchedMigrations));
    }

    try (var conn = dataSource.getConnection()) {
      assertEquals(rewindTo, getVersion(conn));
    }

    // Re-run with real migrations: 32 recreates the index 116 dropped, and the IF [NOT] EXISTS
    // guards make everything after it idempotent against the original full migration run above.
    try (var conn = dataSource.getConnection()) {
      MigrationManager.runDbosMigrations(conn, schema, allMigrations);
    }

    try (var conn = dataSource.getConnection()) {
      assertEquals(expectedFinal, getVersion(conn));
    }
  }

  @Test
  void testRunnerResumesAfterInvalidIndex() throws Exception {
    Assumptions.assumeFalse(PgContainer.USE_COCKROACH_DB, "PG-only: relies on pg_index.indisvalid");

    var dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);

    var schema = Constants.DB_SCHEMA;
    String targetIndex = "idx_workflow_status_in_flight_v2";
    int rewindTo = 114; // one before migration 115 which creates targetIndex
    int expectedFinal = MigrationManager.getMigrations(schema, true, false).size();

    // Drop the valid index, create a non-CONCURRENTLY copy with the same name, then mark it
    // INVALID — this mimics what Postgres leaves behind when CREATE INDEX CONCURRENTLY aborts
    // mid-build.
    try (var conn = dataSource.getConnection()) {
      conn.setAutoCommit(true);
      try (var stmt = conn.createStatement()) {
        stmt.execute("DROP INDEX IF EXISTS \"%s\".\"%s\"".formatted(schema, targetIndex));
        stmt.execute(
            ("CREATE INDEX \"%s\" ON \"%s\".workflow_status"
                    + " (queue_name, status, priority, created_at) INCLUDE (application_name)"
                    + " WHERE status IN ('ENQUEUED', 'PENDING')")
                .formatted(targetIndex, schema));
        stmt.execute(
            ("UPDATE pg_index SET indisvalid = false"
                    + " WHERE indexrelid = '\"%s\".\"%s\"'::regclass")
                .formatted(schema, targetIndex));
      }
    }

    // Confirm the planted index is INVALID
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT indisvalid FROM pg_index WHERE indexrelid = ?::regclass")) {
      stmt.setString(1, "\"%s\".\"%s\"".formatted(schema, targetIndex));
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        assertFalse(rs.getBoolean("indisvalid"), "Index should be invalid before migration re-run");
      }
    }

    // Rewind version so the runner re-executes migration 115
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate(
          "UPDATE \"%s\".dbos_migrations SET version = %d".formatted(schema, rewindTo));
    }

    // Re-run migrations: cleanupInvalidIndexes should drop the invalid index, then 115 rebuild it
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));

    // Index now exists and is valid
    try (var conn = dataSource.getConnection();
        var stmt =
            conn.prepareStatement(
                "SELECT indisvalid FROM pg_index WHERE indexrelid = ?::regclass")) {
      stmt.setString(1, "\"%s\".\"%s\"".formatted(schema, targetIndex));
      try (var rs = stmt.executeQuery()) {
        assertTrue(rs.next());
        assertTrue(rs.getBoolean("indisvalid"), "Index should be valid after migration re-run");
      }
    }

    try (var conn = dataSource.getConnection()) {
      assertEquals(expectedFinal, getVersion(conn));
    }
  }

  @Test
  void testMigrations42To47_ConvergeOnTheOtherSDKsSchema() throws Exception {
    MigrationManager.runMigrations(pgContainer.dbosConfig());

    try (var conn = dataSource.getConnection()) {
      // 42: written by a peer SDK's debouncer, never by Java's.
      assertColumnExists(conn, "workflow_status", "debounce_deadline_epoch_ms");
      assertColumnExists(conn, "workflow_status", "is_debounced");

      // 43 and 44: the streams and workflow_events wakeups are pushed by the application now, so
      // their per-row triggers are gone. The notifications trigger stays — it fires in the writing
      // transaction so a recv is never woken before the row it would read has committed.
      if (!PgContainer.USE_COCKROACH_DB) {
        for (String function : RETIRED_NOTIFY_FUNCTIONS) {
          assertFunctionAbsent(conn, function);
        }
        for (String trigger : RETIRED_NOTIFY_TRIGGERS) {
          assertTriggerAbsent(conn, trigger);
        }
        assertTriggerExists(conn, "dbos_notifications_trigger");
      }

      // 46 supersedes 45, and 47 drops it. 117 and 118 then replace that with v3, leaving the one
      // index the partitioned dequeue reads.
      assertIndexExists(conn, "idx_workflow_status_partition_dequeue_v3");
      assertIndexAbsent(conn, "idx_workflow_status_partition_dequeue_v2");
      assertIndexAbsent(conn, "idx_workflow_status_partition_dequeue");
    }
  }

  @Test
  void testEmptyMigrationsStillAdvanceTheVersion() throws Exception {
    var schema = Constants.DB_SCHEMA;
    // Migration 39 creates the streams trigger, so it has nothing to do without LISTEN/NOTIFY.
    // The slot still has to be walked: skipping it outright would renumber every migration after
    // it, and the shared base at 100 requires every SDK to agree on the index.
    var migrations = MigrationManager.getMigrations(schema, false, PgContainer.USE_COCKROACH_DB);
    assertTrue(migrations.get(38).isBlank(), "Migration 39 is empty without LISTEN/NOTIFY");

    // The trigger drops are not gated the same way: they run either way, so a database whose
    // triggers exist is cleaned up by whichever process advances the version past them.
    assertFalse(migrations.get(42).isBlank(), "Migration 43 runs without LISTEN/NOTIFY");
    assertFalse(migrations.get(43).isBlank(), "Migration 44 runs without LISTEN/NOTIFY");

    var dbosConfig = pgContainer.dbosConfig().withUseListenNotify(false);
    MigrationManager.runMigrations(dbosConfig);

    // Rewind behind the empty slot and re-run: the runner must walk through it, not stall.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate("UPDATE \"%s\".dbos_migrations SET version = 38".formatted(schema));
    }
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));

    try (var conn = dataSource.getConnection()) {
      assertEquals(migrations.size(), getVersion(conn));
    }
  }

  @Test
  void testSharedMigrationsUpgradeADatabaseAtTheEndOfThisLanguagesHistory() throws Exception {
    var dbosConfig = pgContainer.dbosConfig();
    MigrationManager.runMigrations(dbosConfig);

    var schema = Constants.DB_SCHEMA;
    var latest = MigrationManager.getMigrations(schema, true, PgContainer.USE_COCKROACH_DB).size();
    assertEquals(136, latest, "The shared history currently ends at migration 136");

    // A database last migrated by a build that predates the shared base: the runner must walk the
    // padding between this language's own history and SHARED_MIGRATION_BASE without stalling.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate("UPDATE \"%s\".dbos_migrations SET version = 47".formatted(schema));
    }
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));

    try (var conn = dataSource.getConnection()) {
      assertEquals(latest, getVersion(conn));
      for (var table :
          List.of(
              "workflow_status",
              "queues",
              "workflow_schedules",
              "application_versions",
              "operation_outputs")) {
        assertColumnExists(conn, table, "application_name");
      }
      if (!PgContainer.USE_COCKROACH_DB) {
        assertIndexExists(conn, "uq_application_versions_owner_version");
        assertIndexExists(conn, "uq_application_versions_unclaimed_version");
      }
      for (var column :
          List.of(
              "partition_concurrency",
              "partition_worker_concurrency",
              "partition_rate_limit_max",
              "partition_rate_limit_period_sec")) {
        assertColumnExists(conn, "queues", column);
      }
      assertColumnExists(conn, "operation_outputs", "retention_timestamp");
      assertIndexExists(conn, "idx_operation_outputs_retention");

      assertIndexAbsent(conn, "idx_notifications");
      assertIndexExists(conn, "idx_workflow_topic");

      assertColumnExists(conn, "notifications", "consumed_by_function_id");
      assertSuspendModeSchema(conn);
      assertMigrations131To135Schema(conn);
      assertColumnExists(conn, "workflow_status", "result_waiter_ids");

      for (var index : REBUILT_INDEXES) {
        assertIndexExists(conn, index[1]);
        assertIndexAbsent(conn, index[0]);
      }
    }
  }

  // Migrations 115 to 120: each {superseded, replacement} pair. The replacements carry
  // application_name as an INCLUDE column.
  static final String[][] REBUILT_INDEXES = {
    {"idx_workflow_status_in_flight", "idx_workflow_status_in_flight_v2"},
    {"idx_workflow_status_partition_dequeue_v2", "idx_workflow_status_partition_dequeue_v3"},
    {
      "idx_operation_outputs_completed_at_function_name",
      "idx_operation_outputs_completed_at_function_name_v2"
    },
  };

  @Test
  void testMigrations115To120_RebuildTheHotIndexes() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 114.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 114));
      assertEquals(114, getVersion(conn));
      for (var index : REBUILT_INDEXES) {
        assertIndexExists(conn, index[0]);
        assertIndexAbsent(conn, index[1]);
      }
    }

    MigrationManager.runMigrations(dbosConfig);

    try (var conn = dataSource.getConnection()) {
      assertEquals(migrations.size(), getVersion(conn));
      for (var index : REBUILT_INDEXES) {
        assertIndexExists(conn, index[1]);
        assertIndexAbsent(conn, index[0]);
        assertIncludesApplicationName(conn, index[1]);
      }
    }

    // Re-running is a no-op.
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));
    try (var conn = dataSource.getConnection()) {
      assertEquals(migrations.size(), getVersion(conn));
    }
  }

  @Test
  void testMigration121_AddsConsumedByFunctionId() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 120.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 120));
      assertEquals(120, getVersion(conn));
      assertColumnAbsent(conn, "notifications", "consumed_by_function_id");
    }

    MigrationManager.runMigrations(dbosConfig);

    try (var conn = dataSource.getConnection()) {
      assertEquals(migrations.size(), getVersion(conn));
      assertColumnExists(conn, "notifications", "consumed_by_function_id");
    }
  }

  @Test
  void testMigrations124And125_IndexApplicationVersions() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var config = pgContainer.dbosConfig();
    var migrations =
        MigrationManager.getMigrations(
            schema, !PgContainer.USE_COCKROACH_DB, PgContainer.USE_COCKROACH_DB);
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 123));
      assertIndexAbsent(conn, "idx_application_versions_timestamp");
      assertIndexAbsent(conn, "idx_application_versions_owner_timestamp");
    }

    MigrationManager.runMigrations(config);
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      assertEquals(migrations.size(), getVersion(conn));
      for (var name :
          List.of(
              "idx_application_versions_timestamp", "idx_application_versions_owner_timestamp")) {
        assertIndexExists(conn, name);
        try (var result =
            stmt.executeQuery(
                "SELECT indexdef FROM pg_indexes WHERE schemaname = '%s' AND indexname = '%s'"
                    .formatted(schema, name))) {
          assertTrue(result.next());
          var definition = result.getString(1);
          assertTrue(definition.contains("version_timestamp DESC"));
          assertEquals(name.contains("owner"), definition.contains("application_name"));
          assertFalse(definition.contains("INCLUDE"));
        }
      }
      // Re-execute the DDL as well as the runner's normal already-current path.
      for (var migration : migrations.subList(123, 125)) {
        stmt.execute(migration);
      }
    }
    assertDoesNotThrow(() -> MigrationManager.runMigrations(config));
  }

  @Test
  void testMigration122_IndexesActiveDeadlines() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 121.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 121));
      assertEquals(121, getVersion(conn));
      assertIndexAbsent(conn, "idx_workflow_status_deadline");

      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 122));
      assertEquals(122, getVersion(conn));
      assertIndexExists(conn, "idx_workflow_status_deadline");
    }

    MigrationManager.runMigrations(dbosConfig);

    // Migration 129 drops it again, superseded by idx_workflow_status_deadline_v2 (migration 128).
    try (var conn = dataSource.getConnection()) {
      assertEquals(migrations.size(), getVersion(conn));
      assertIndexAbsent(conn, "idx_workflow_status_deadline");
      assertIndexExists(conn, "idx_workflow_status_deadline_v2");
    }

    // Re-running is a no-op.
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));
  }

  @Test
  void testMigration123_AddsCreatorXid() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 122.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 122));
      assertEquals(122, getVersion(conn));
      assertColumnAbsent(conn, "workflow_status", "creator_xid");
    }

    MigrationManager.runMigrations(dbosConfig);

    try (var conn = dataSource.getConnection()) {
      assertEquals(migrations.size(), getVersion(conn));
      assertColumnExists(conn, "workflow_status", "creator_xid");
    }

    // Re-running is a no-op.
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));
  }

  /**
   * Migrations 126 to 130 take a database at 125 to suspend mode, whichever SDK created it. Java's
   * migration 14 names send_message's fourth parameter idempotency_key and every other SDK's names
   * it message_id; 130 must succeed on both and leave message_id behind.
   */
  @ParameterizedTest
  @ValueSource(strings = {"idempotency_key", "message_id"})
  void testMigrations126To130_SuspendMode(String fourthParameter) throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 125.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 125));
      assertEquals(125, getVersion(conn));
      if (fourthParameter.equals("message_id")) {
        recreateSendMessageAsOtherSdksDo(conn);
      }
      assertEquals(fourthParameter, sendMessageFourthParameter(conn));
      assertColumnAbsent(conn, "workflow_status", "suspend_key");
      assertIndexAbsent(conn, "idx_workflow_status_suspended");
      assertIndexAbsent(conn, "idx_workflow_status_deadline_v2");
      assertIndexExists(conn, "idx_workflow_status_deadline");
    }

    MigrationManager.runMigrations(dbosConfig);

    try (var conn = dataSource.getConnection()) {
      assertEquals(136, migrations.size());
      assertEquals(migrations.size(), getVersion(conn));
      assertSuspendModeSchema(conn);
    }

    // Re-execute the DDL as well as the runner's normal already-current path.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      for (var migration : migrations.subList(125, 130)) {
        stmt.execute(migration);
      }
      assertSuspendModeSchema(conn);
    }
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));
  }

  /**
   * After migration 130, a send wakes its destination if it is parked SUSPENDED waiting on the
   * send's topic, and touches no other row.
   */
  @Test
  void testMigration130_SendMessageWakesASuspendedReceiver() throws Exception {
    MigrationManager.runMigrations(pgContainer.dbosConfig());

    var schema = Constants.DB_SCHEMA;
    var parked = 9_000_000_000_000L;
    try (var conn = dataSource.getConnection()) {
      // {workflow, status, suspend_key}
      String[][] rows = {
        {"waiting", "SUSPENDED", "topic"},
        {"waiting-null-topic", "SUSPENDED", "__null__topic__"},
        {"other-topic", "SUSPENDED", "elsewhere"},
        {"not-suspended", "PENDING", "topic"},
        {"not-addressed", "SUSPENDED", "topic"},
        {"no-key", "SUSPENDED", null},
      };
      var insert =
          "INSERT INTO \"%s\".workflow_status (workflow_uuid, status, name, suspend_key, delay_until_epoch_ms) VALUES (?, ?, 'wf', ?, ?)"
              .formatted(schema);
      try (var ps = conn.prepareStatement(insert)) {
        for (var row : rows) {
          ps.setString(1, row[0]);
          ps.setString(2, row[1]);
          ps.setString(3, row[2]);
          ps.setLong(4, parked);
          ps.addBatch();
        }
        ps.executeBatch();
      }

      sendMessage(conn, "waiting", "topic");
      sendMessage(conn, "waiting-null-topic", null);
      sendMessage(conn, "other-topic", "topic");
      sendMessage(conn, "not-suspended", "topic");
      sendMessage(conn, "no-key", "topic");

      assertEquals(0L, delayUntil(conn, "waiting"));
      assertEquals(0L, delayUntil(conn, "waiting-null-topic"));
      assertEquals(parked, delayUntil(conn, "other-topic"));
      assertEquals(parked, delayUntil(conn, "not-suspended"));
      assertEquals(parked, delayUntil(conn, "not-addressed"));
      assertEquals(parked, delayUntil(conn, "no-key"));

      // Each send still delivered its message, whether or not it woke anything.
      try (var stmt = conn.createStatement();
          var rs =
              stmt.executeQuery("SELECT count(*) FROM \"%s\".notifications".formatted(schema))) {
        assertTrue(rs.next());
        assertEquals(5, rs.getInt(1));
      }

      // A send to a workflow that does not exist still fails as it did before.
      var e =
          assertThrows(java.sql.SQLException.class, () -> sendMessage(conn, "missing", "topic"));
      assertTrue(
          e.getMessage().contains("DBOS non-existent workflow"),
          "Expected the non-existent workflow error, got: " + e.getMessage());
    }
  }

  private static void sendMessage(Connection conn, String destination, String topic)
      throws Exception {
    var sql = "SELECT \"%s\".send_message(?, ?::json, ?)".formatted(Constants.DB_SCHEMA);
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, destination);
      ps.setString(2, "\"hello\"");
      ps.setString(3, topic);
      ps.execute();
    }
  }

  private static long delayUntil(Connection conn, String workflowId) throws Exception {
    var sql =
        "SELECT delay_until_epoch_ms FROM \"%s\".workflow_status WHERE workflow_uuid = ?"
            .formatted(Constants.DB_SCHEMA);
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, workflowId);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next());
        return rs.getLong(1);
      }
    }
  }

  /**
   * Migrations 131 to 135 take a database at 130 to the schema the other SDKs migrate it to: the
   * external objects table, the clock_timestamp() defaults enqueue_workflow relies on, and the
   * archive_pending column with its partial index.
   */
  @Test
  void testMigrations131To135_ExternalObjectsClockDefaultsAndArchivePending() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 130.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 130));
      assertEquals(130, getVersion(conn));
      try (var rs = conn.getMetaData().getTables(null, schema, "external_objects", null)) {
        assertFalse(rs.next(), "external_objects should not exist before migration 131");
      }
      assertColumnAbsent(conn, "workflow_status", "archive_pending");
      assertIndexAbsent(conn, "idx_workflow_status_archive_pending");
      assertFalse(columnDefault(conn, "workflow_status", "created_at").contains("clock_timestamp"));
    }

    MigrationManager.runMigrations(dbosConfig);

    try (var conn = dataSource.getConnection()) {
      assertEquals(136, migrations.size());
      assertEquals(migrations.size(), getVersion(conn));
      assertMigrations131To135Schema(conn);
    }

    // Re-execute the DDL as well as the runner's normal already-current path.
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      for (var migration : migrations.subList(130, 135)) {
        stmt.execute(migration);
      }
      assertMigrations131To135Schema(conn);
    }
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));
  }

  /** Migration 136 adds the list of workflows SUSPENDED awaiting a workflow's result. */
  @Test
  void testMigration136_AddsResultWaiterIds() throws Exception {
    var schema = Constants.DB_SCHEMA;
    var dbosConfig = pgContainer.dbosConfig();
    var useListenNotify = !PgContainer.USE_COCKROACH_DB;
    var migrations =
        MigrationManager.getMigrations(schema, useListenNotify, PgContainer.USE_COCKROACH_DB);

    // A database last migrated by an SDK that stopped at 135.
    MigrationManager.createDatabaseIfNotExists(
        pgContainer.jdbcUrl(), pgContainer.username(), pgContainer.password());
    try (var conn = dataSource.getConnection()) {
      MigrationManager.ensureDbosSchema(conn, schema);
      MigrationManager.ensureMigrationTable(conn, schema);
      MigrationManager.runDbosMigrations(conn, schema, migrations.subList(0, 135));
      assertEquals(135, getVersion(conn));
      assertColumnAbsent(conn, "workflow_status", "result_waiter_ids");
    }

    MigrationManager.runMigrations(dbosConfig);

    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      assertEquals(migrations.size(), getVersion(conn));
      assertColumnExists(conn, "workflow_status", "result_waiter_ids");
      try (var rs =
          stmt.executeQuery(
              "SELECT data_type, column_default FROM information_schema.columns"
                  + " WHERE table_schema = '%s' AND table_name = 'workflow_status'"
                      .formatted(schema)
                  + " AND column_name = 'result_waiter_ids'")) {
        assertTrue(rs.next());
        assertEquals("ARRAY", rs.getString(1));
        assertNull(rs.getString(2));
      }
      // Re-execute the DDL as well as the runner's normal already-current path.
      stmt.execute(migrations.get(135));
    }
    assertDoesNotThrow(() -> MigrationManager.runMigrations(dbosConfig));
  }

  /** What migrations 131 to 135 leave behind. */
  static void assertMigrations131To135Schema(Connection conn) throws Exception {
    assertTableExists(conn.getMetaData(), "external_objects");
    for (var column : List.of("object_key", "store_id", "workflow_uuid", "created_at")) {
      assertColumnExists(conn, "external_objects", column);
    }
    assertEquals(List.of("store_id", "object_key"), primaryKey(conn, "external_objects"));
    assertIndexExists(conn, "idx_external_objects_store_created_at");
    for (var column :
        new String[][] {
          {"workflow_status", "created_at"},
          {"workflow_status", "updated_at"},
          {"workflow_input", "retention_timestamp"}
        }) {
      var defaultExpr = columnDefault(conn, column[0], column[1]);
      assertTrue(
          defaultExpr.contains("clock_timestamp"),
          "%s.%s should default to clock_timestamp(), got %s"
              .formatted(column[0], column[1], defaultExpr));
    }
    // 132's enqueue_workflow leaves created_at and updated_at to their defaults.
    var enqueue = functionSource(conn, "enqueue_workflow");
    assertFalse(enqueue.contains("v_now"), enqueue);
    if (!PgContainer.USE_COCKROACH_DB) {
      assertEquals(
          List.of("search_path=pg_catalog, pg_temp"),
          functionConfig(conn, "enqueue_workflow"),
          "enqueue_workflow keeps its search_path");
    }
    assertEquals("boolean", columnType(conn, "workflow_status", "archive_pending"));
    assertIndexExists(conn, "idx_workflow_status_archive_pending");
    var indexdef = indexDefinition(conn, "idx_workflow_status_archive_pending");
    if (PgContainer.USE_COCKROACH_DB) {
      assertTrue(
          indexdef.contains("(application_name ASC, completed_at ASC, workflow_uuid ASC)"),
          indexdef);
      assertTrue(indexdef.contains("WHERE (archive_pending IS true)"), indexdef);
    } else {
      assertTrue(indexdef.contains("(application_name, completed_at, workflow_uuid)"), indexdef);
      assertTrue(indexdef.contains("WHERE (archive_pending IS TRUE)"), indexdef);
    }
  }

  private static List<String> primaryKey(Connection conn, String table) throws Exception {
    var columns = new ArrayList<String>();
    try (var rs = conn.getMetaData().getPrimaryKeys(null, Constants.DB_SCHEMA, table)) {
      var bySeq = new java.util.TreeMap<Integer, String>();
      while (rs.next()) {
        bySeq.put(rs.getInt("KEY_SEQ"), rs.getString("COLUMN_NAME"));
      }
      columns.addAll(bySeq.values());
    }
    return columns;
  }

  private static String columnType(Connection conn, String table, String column) throws Exception {
    var sql =
        "SELECT data_type FROM information_schema.columns"
            + " WHERE table_schema = ? AND table_name = ? AND column_name = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, table);
      ps.setString(3, column);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "Column %s.%s should exist".formatted(table, column));
        return rs.getString(1);
      }
    }
  }

  private static String indexDefinition(Connection conn, String index) throws Exception {
    var sql = "SELECT indexdef FROM pg_indexes WHERE schemaname = ? AND indexname = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, index);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "Index %s should exist".formatted(index));
        return rs.getString(1);
      }
    }
  }

  private static String functionSource(Connection conn, String function) throws Exception {
    var sql =
        "SELECT p.prosrc FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid"
            + " WHERE n.nspname = ? AND p.proname = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, function);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "%s should exist".formatted(function));
        var source = rs.getString(1);
        assertFalse(rs.next(), "%s should have one overload".formatted(function));
        return source;
      }
    }
  }

  private static List<String> functionConfig(Connection conn, String function) throws Exception {
    var sql =
        "SELECT p.proconfig FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid"
            + " WHERE n.nspname = ? AND p.proname = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, function);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "%s should exist".formatted(function));
        var config = rs.getArray(1);
        return config == null ? List.of() : List.of((String[]) config.getArray());
      }
    }
  }

  private static String columnDefault(Connection conn, String table, String column)
      throws Exception {
    var sql =
        "SELECT column_default FROM information_schema.columns"
            + " WHERE table_schema = ? AND table_name = ? AND column_name = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, table);
      ps.setString(3, column);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "Column %s.%s should exist".formatted(table, column));
        var value = rs.getString(1);
        return value == null ? "" : value;
      }
    }
  }

  /** What migrations 126 to 130 leave behind. */
  static void assertSuspendModeSchema(Connection conn) throws Exception {
    assertColumnExists(conn, "workflow_status", "suspend_key");
    assertIndexExists(conn, "idx_workflow_status_suspended");
    assertIndexExists(conn, "idx_workflow_status_deadline_v2");
    assertIndexAbsent(conn, "idx_workflow_status_deadline");
    assertFunctionExists(conn.getMetaData(), "send_message");
    assertEquals("message_id", sendMessageFourthParameter(conn));
    if (!PgContainer.USE_COCKROACH_DB) {
      assertEquals(
          List.of("search_path=pg_catalog, pg_temp"),
          sendMessageConfig(conn),
          "send_message keeps the search_path migration 20 gave it");
    }
  }

  /** The name of send_message's fourth parameter, the one the SDKs disagreed on before 130. */
  private static String sendMessageFourthParameter(Connection conn) throws Exception {
    var sql =
        "SELECT p.proargnames FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid"
            + " WHERE n.nspname = ? AND p.proname = 'send_message'";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "send_message should exist");
        var names = (String[]) rs.getArray(1).getArray();
        assertFalse(rs.next(), "send_message should have one overload");
        assertEquals(4, names.length);
        return names[3];
      }
    }
  }

  private static List<String> sendMessageConfig(Connection conn) throws Exception {
    var sql =
        "SELECT p.proconfig FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid"
            + " WHERE n.nspname = ? AND p.proname = 'send_message'";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      try (var rs = ps.executeQuery()) {
        assertTrue(rs.next(), "send_message should exist");
        var config = rs.getArray(1);
        return config == null ? List.of() : List.of((String[]) config.getArray());
      }
    }
  }

  /**
   * Recreates send_message the way every SDK but Java creates it in migration 14 and secures it in
   * migration 20: the same function, with its fourth parameter named message_id.
   */
  private static void recreateSendMessageAsOtherSdksDo(Connection conn) throws Exception {
    var schema = Constants.DB_SCHEMA;
    var sql =
        """
        DROP FUNCTION "%1$s".send_message(TEXT, JSON, TEXT, TEXT);

        CREATE FUNCTION "%1$s".send_message(
            destination_id TEXT,
            message JSON,
            topic TEXT DEFAULT NULL,
            message_id TEXT DEFAULT NULL
        ) RETURNS VOID AS $$
        DECLARE
            v_topic TEXT := COALESCE(topic, '__null__topic__');
            v_message_id TEXT := COALESCE(message_id, gen_random_uuid()::TEXT);
        BEGIN
            INSERT INTO "%1$s".notifications (
                destination_uuid, topic, message, message_uuid, serialization
            ) VALUES (
                destination_id, v_topic, message, v_message_id, 'portable_json'
            )
            ON CONFLICT (message_uuid) DO NOTHING;
        EXCEPTION
            WHEN foreign_key_violation THEN
                RAISE EXCEPTION 'DBOS non-existent workflow'
                   USING DETAIL = format('Destination workflow %%s does not exist', destination_id),
                        ERRCODE = 'foreign_key_violation';
        END;
        $$ LANGUAGE plpgsql;
        """
            .formatted(schema);
    if (!PgContainer.USE_COCKROACH_DB) {
      sql +=
          """

          ALTER FUNCTION "%1$s".send_message(
              TEXT, JSON, TEXT, TEXT
          ) SET search_path = pg_catalog, pg_temp;
          """
              .formatted(schema);
    }
    try (var stmt = conn.createStatement()) {
      stmt.execute(sql);
    }
  }

  // application_name is the one non-key column: stored in the index, after the key columns.
  private static void assertIncludesApplicationName(Connection conn, String indexName)
      throws Exception {
    // CockroachDB reads INCLUDE as STORING, and also appends the primary key to every secondary
    // index as implicit columns, so those are left out.
    var sql =
        PgContainer.USE_COCKROACH_DB
            ? "SELECT column_name FROM information_schema.statistics"
                + " WHERE index_schema = ? AND index_name = ? AND storing = 'YES'"
                + " AND implicit = 'NO'"
            : "SELECT a.attname FROM pg_index ix"
                + " JOIN pg_class i ON i.oid = ix.indexrelid"
                + " JOIN pg_namespace n ON n.oid = i.relnamespace"
                + " JOIN pg_attribute a ON a.attrelid = ix.indrelid"
                + "   AND a.attnum = ANY (ix.indkey[ix.indnkeyatts:ix.indnatts - 1])"
                + " WHERE n.nspname = ? AND i.relname = ?";
    var included = new ArrayList<String>();
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, indexName);
      try (var rs = ps.executeQuery()) {
        while (rs.next()) {
          included.add(rs.getString(1));
        }
      }
    }
    assertEquals(
        List.of("application_name"),
        included,
        "Index %s should INCLUDE exactly application_name".formatted(indexName));
  }

  static void assertIndexExists(Connection conn, String indexName) throws Exception {
    assertTrue(indexExists(conn, indexName), "Index %s should exist".formatted(indexName));
  }

  static void assertIndexAbsent(Connection conn, String indexName) throws Exception {
    assertFalse(indexExists(conn, indexName), "Index %s should not exist".formatted(indexName));
  }

  private static boolean indexExists(Connection conn, String indexName) throws Exception {
    String sql =
        "SELECT 1 FROM pg_class c JOIN pg_namespace n ON c.relnamespace = n.oid"
            + " WHERE n.nspname = ? AND c.relname = ? AND c.relkind = 'i'";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, indexName);
      try (var rs = ps.executeQuery()) {
        return rs.next();
      }
    }
  }

  static void assertColumnExists(Connection conn, String tableName, String columnName)
      throws Exception {
    try (ResultSet rs =
        conn.getMetaData().getColumns(null, Constants.DB_SCHEMA, tableName, columnName)) {
      assertTrue(rs.next(), "Column %s.%s should exist".formatted(tableName, columnName));
    }
  }

  static void assertColumnAbsent(Connection conn, String tableName, String columnName)
      throws Exception {
    try (ResultSet rs =
        conn.getMetaData().getColumns(null, Constants.DB_SCHEMA, tableName, columnName)) {
      assertFalse(rs.next(), "Column %s.%s should not exist".formatted(tableName, columnName));
    }
  }

  static void assertTableExists(DatabaseMetaData metaData, String tableName) throws Exception {
    assertTableExists(metaData, tableName, Constants.DB_SCHEMA);
  }

  static void assertTableExists(DatabaseMetaData metaData, String tableName, String schemaName)
      throws Exception {
    schemaName = SystemDatabase.sanitizeSchema(schemaName);
    try (ResultSet rs = metaData.getTables(null, schemaName, tableName, null)) {
      assertTrue(rs.next(), "Table %s should exist in schema %s".formatted(tableName, schemaName));
    }
  }

  static void assertFunctionExists(DatabaseMetaData metaData, String functionName)
      throws Exception {
    assertFunctionExists(metaData, functionName, Constants.DB_SCHEMA);
  }

  static void assertFunctionExists(
      DatabaseMetaData metaData, String functionName, String schemaName) throws Exception {
    schemaName = SystemDatabase.sanitizeSchema(schemaName);
    try (ResultSet rs = metaData.getFunctions(null, schemaName, functionName)) {
      assertTrue(
          rs.next(), "Function %s should exist in schema %s".formatted(functionName, schemaName));
    }
  }

  @Test
  void testValidateSysDbVersion_RejectsUnversionedSchema() {
    // The database exists but nothing has been migrated into it, so dbos_migrations is absent.
    pgContainer.createDatabase();

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> MigrationManager.validateSysDbVersion(dataSource, Constants.DB_SCHEMA));
    assertTrue(
        e.getMessage().contains("dbos_migrations"),
        "Expected the message to name the missing table, got: " + e.getMessage());
  }

  @Test
  void testValidateSysDbVersion_RejectsTooOldSchema() throws Exception {
    MigrationManager.runMigrations(pgContainer.dbosConfig());

    var schema = Constants.DB_SCHEMA;
    var tooOld = MigrationManager.latestMigrationVersion() - 1;
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate(
          "UPDATE \"%s\".dbos_migrations SET version = %d".formatted(schema, tooOld));
    }

    var e =
        assertThrows(
            IllegalStateException.class,
            () -> MigrationManager.validateSysDbVersion(dataSource, schema));
    assertTrue(
        e.getMessage().contains(Integer.toString(tooOld))
            && e.getMessage().contains(Integer.toString(MigrationManager.latestMigrationVersion())),
        "Expected the message to report both versions, got: " + e.getMessage());
  }

  @Test
  void testValidateSysDbVersion_AcceptsMigratedSchema() {
    MigrationManager.runMigrations(pgContainer.dbosConfig());

    assertDoesNotThrow(
        () -> MigrationManager.validateSysDbVersion(dataSource, Constants.DB_SCHEMA),
        "A fully migrated schema must satisfy the version check");
  }

  @Test
  void testValidateSysDbVersion_AcceptsASchemaAheadOfThisSdk() throws Exception {
    MigrationManager.runMigrations(pgContainer.dbosConfig());

    // Migrated by a newer SDK during a rolling upgrade.
    var ahead = MigrationManager.latestMigrationVersion() + 5;
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.executeUpdate(
          "UPDATE \"%s\".dbos_migrations SET version = %d".formatted(Constants.DB_SCHEMA, ahead));
    }

    assertDoesNotThrow(
        () -> MigrationManager.validateSysDbVersion(dataSource, Constants.DB_SCHEMA));
  }

  /**
   * A schema another SDK created with sharding on keeps its own migration numbering in
   * dbos_migrations, and its tables lead with shard_key. Neither migrating nor validating may read
   * that number as this SDK's version, or touch the schema.
   */
  @Test
  void aShardedSchemaIsRefusedAndLeftUntouched() throws Exception {
    pgContainer.createDatabase();
    var schema = Constants.DB_SCHEMA;
    try (var conn = dataSource.getConnection();
        var stmt = conn.createStatement()) {
      stmt.execute("CREATE SCHEMA \"%s\"".formatted(schema));
      stmt.execute(
          ("CREATE TABLE \"%s\".workflow_status (shard_key TEXT NOT NULL, workflow_uuid TEXT NOT"
                  + " NULL, status TEXT, PRIMARY KEY (shard_key, workflow_uuid))")
              .formatted(schema));
      stmt.execute(
          "CREATE TABLE \"%s\".dbos_migrations (version BIGINT NOT NULL PRIMARY KEY)"
              .formatted(schema));
      stmt.execute("INSERT INTO \"%s\".dbos_migrations (version) VALUES (5)".formatted(schema));
    }
    var before = schemaSnapshot(schema);

    var migrate =
        assertThrows(
            IllegalStateException.class,
            () -> MigrationManager.runMigrations(pgContainer.dbosConfig()));
    var validate =
        assertThrows(
            IllegalStateException.class,
            () -> MigrationManager.validateSysDbVersion(dataSource, schema));

    for (var e : List.of(migrate, validate)) {
      assertTrue(e.getMessage().contains("is sharded"), e.getMessage());
      assertTrue(e.getMessage().contains(schema), e.getMessage());
    }
    assertEquals(before, schemaSnapshot(schema));
  }

  /** The schema's tables, and the versions in its dbos_migrations. */
  private List<String> schemaSnapshot(String schema) throws Exception {
    var snapshot = new ArrayList<String>();
    try (var conn = dataSource.getConnection()) {
      try (var stmt =
          conn.prepareStatement(
              "SELECT table_name FROM information_schema.tables WHERE table_schema = ?"
                  + " ORDER BY table_name")) {
        stmt.setString(1, schema);
        try (var rs = stmt.executeQuery()) {
          while (rs.next()) {
            snapshot.add("table " + rs.getString(1));
          }
        }
      }
      try (var stmt = conn.createStatement();
          var rs =
              stmt.executeQuery(
                  "SELECT version FROM \"%s\".dbos_migrations ORDER BY version"
                      .formatted(schema))) {
        while (rs.next()) {
          snapshot.add("version " + rs.getLong(1));
        }
      }
    }
    return snapshot;
  }

  // latestMigrationVersion() counts one configuration. A migration left out of another, instead
  // of emptied, would make a database migrated in that configuration look permanently behind.
  @Test
  void testLatestMigrationVersionIsTheLastMigration() {
    for (var useListenNotify : List.of(true, false)) {
      for (var isCockroach : List.of(true, false)) {
        assertEquals(
            MigrationManager.getMigrations(Constants.DB_SCHEMA, useListenNotify, isCockroach)
                .size(),
            MigrationManager.latestMigrationVersion());
      }
    }
  }

  static int getVersion(Connection conn) throws Exception {
    return getVersion(conn, Constants.DB_SCHEMA);
  }

  static int getVersion(Connection conn, String schema) throws Exception {
    schema = SystemDatabase.sanitizeSchema(schema);
    String sql = "SELECT version FROM \"%s\".dbos_migrations".formatted(schema);
    try (var stmt = conn.createStatement();
        var rs = stmt.executeQuery(sql)) {
      assertTrue(rs.next());
      var value = rs.getInt("version");
      assertFalse(rs.next());
      return value;
    }
  }

  static void assertFunctionAbsent(Connection conn, String functionName) throws Exception {
    String sql =
        "SELECT 1 FROM pg_proc p JOIN pg_namespace n ON p.pronamespace = n.oid"
            + " WHERE n.nspname = ? AND p.proname = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, functionName);
      try (var rs = ps.executeQuery()) {
        assertFalse(rs.next(), "Function %s should not exist".formatted(functionName));
      }
    }
  }

  static void assertTriggerExists(Connection conn, String triggerName) throws Exception {
    assertTriggerExists(conn, triggerName, Constants.DB_SCHEMA);
  }

  static void assertTriggerExists(Connection conn, String triggerName, String schema)
      throws Exception {
    schema = SystemDatabase.sanitizeSchema(schema);
    String sql =
        "SELECT 1 FROM pg_trigger t JOIN pg_class c ON t.tgrelid = c.oid"
            + " JOIN pg_namespace n ON c.relnamespace = n.oid"
            + " WHERE n.nspname = ? AND t.tgname = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, schema);
      ps.setString(2, triggerName);
      try (var rs = ps.executeQuery()) {
        assertTrue(
            rs.next(), "Trigger %s should exist in schema %s".formatted(triggerName, schema));
      }
    }
  }

  static boolean databaseExists(Connection conn, String dbName) throws Exception {
    try (ResultSet rs = conn.getMetaData().getCatalogs()) {
      while (rs.next()) {
        if (dbName.equals(rs.getString("TABLE_CAT"))) return true;
      }
      return false;
    }
  }

  static void assertTriggerAbsent(Connection conn, String triggerName) throws Exception {
    String sql =
        "SELECT 1 FROM pg_trigger t JOIN pg_class c ON t.tgrelid = c.oid"
            + " JOIN pg_namespace n ON c.relnamespace = n.oid"
            + " WHERE n.nspname = ? AND t.tgname = ?";
    try (var ps = conn.prepareStatement(sql)) {
      ps.setString(1, Constants.DB_SCHEMA);
      ps.setString(2, triggerName);
      try (var rs = ps.executeQuery()) {
        assertFalse(rs.next(), "Trigger %s should not exist".formatted(triggerName));
      }
    }
  }

  static void assertNotificationTableHasPrimaryKey(
      DatabaseMetaData metaData, String tableName, String schemaName) throws Exception {
    try (ResultSet rs = metaData.getPrimaryKeys(null, schemaName, tableName)) {
      assertTrue(
          rs.next(),
          "Table %s should have a primary key in schema %s".formatted(tableName, schemaName));
      assertEquals(
          "message_uuid",
          rs.getString("COLUMN_NAME"),
          "Primary key should be on message_uuid column");
    }
  }

  /**
   * Returns the original migration1 before primary key was added to notifications table. This
   * represents the state before migration10 was introduced to defensively add the primary key.
   */
  private static String getOriginalMigration1() {
    return """
      CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

      CREATE TABLE "%1$s".workflow_status (
          workflow_uuid TEXT PRIMARY KEY,
          status TEXT,
          name TEXT,
          authenticated_user TEXT,
          assumed_role TEXT,
          authenticated_roles TEXT,
          request TEXT,
          output TEXT,
          error TEXT,
          executor_id TEXT,
          created_at BIGINT NOT NULL DEFAULT (EXTRACT(epoch FROM now()) * 1000::numeric)::bigint,
          updated_at BIGINT NOT NULL DEFAULT (EXTRACT(epoch FROM now()) * 1000::numeric)::bigint,
          application_version TEXT,
          application_id TEXT,
          class_name VARCHAR(255) DEFAULT NULL,
          config_name VARCHAR(255) DEFAULT NULL,
          recovery_attempts BIGINT DEFAULT 0,
          queue_name TEXT,
          workflow_timeout_ms BIGINT,
          workflow_deadline_epoch_ms BIGINT,
          inputs TEXT,
          started_at_epoch_ms BIGINT,
          deduplication_id TEXT,
          priority INT4 NOT NULL DEFAULT 0
      );

      CREATE INDEX workflow_status_created_at_index ON "%1$s".workflow_status (created_at);
      CREATE INDEX workflow_status_executor_id_index ON "%1$s".workflow_status (executor_id);
      CREATE INDEX workflow_status_status_index ON "%1$s".workflow_status (status);

      ALTER TABLE "%1$s".workflow_status
      ADD CONSTRAINT uq_workflow_status_queue_name_dedup_id
      UNIQUE (queue_name, deduplication_id);

      CREATE TABLE "%1$s".operation_outputs (
          workflow_uuid TEXT NOT NULL,
          function_id INT4 NOT NULL,
          function_name TEXT NOT NULL DEFAULT '',
          output TEXT,
          error TEXT,
          child_workflow_id TEXT,
          PRIMARY KEY (workflow_uuid, function_id),
          FOREIGN KEY (workflow_uuid) REFERENCES "%1$s".workflow_status(workflow_uuid)
              ON UPDATE CASCADE ON DELETE CASCADE
      );

      CREATE TABLE "%1$s".notifications (
          message_uuid TEXT NOT NULL DEFAULT gen_random_uuid(),
          destination_uuid TEXT NOT NULL,
          topic TEXT,
          message TEXT NOT NULL,
          created_at_epoch_ms BIGINT NOT NULL DEFAULT (EXTRACT(epoch FROM now()) * 1000::numeric)::bigint,
          FOREIGN KEY (destination_uuid) REFERENCES "%1$s".workflow_status(workflow_uuid)
              ON UPDATE CASCADE ON DELETE CASCADE
      );
      CREATE INDEX idx_workflow_topic ON "%1$s".notifications (destination_uuid, topic);

      -- Create notification function
      CREATE OR REPLACE FUNCTION "%1$s".notifications_function() RETURNS TRIGGER AS $$
      DECLARE
          payload text := NEW.destination_uuid || '::' || NEW.topic;
      BEGIN
          PERFORM pg_notify('dbos_notifications_channel', payload);
          RETURN NEW;
      END;
      $$ LANGUAGE plpgsql;

      -- Create notification trigger
      CREATE TRIGGER dbos_notifications_trigger
      AFTER INSERT ON "%1$s".notifications
      FOR EACH ROW EXECUTE FUNCTION "%1$s".notifications_function();

      CREATE TABLE "%1$s".workflow_events (
          workflow_uuid TEXT NOT NULL,
          key TEXT NOT NULL,
          value TEXT NOT NULL,
          PRIMARY KEY (workflow_uuid, key),
          FOREIGN KEY (workflow_uuid) REFERENCES "%1$s".workflow_status(workflow_uuid)
              ON UPDATE CASCADE ON DELETE CASCADE
      );

      -- Create events function
      CREATE OR REPLACE FUNCTION "%1$s".workflow_events_function() RETURNS TRIGGER AS $$
      DECLARE
          payload text := NEW.workflow_uuid || '::' || NEW.key;
      BEGIN
          PERFORM pg_notify('dbos_workflow_events_channel', payload);
          RETURN NEW;
      END;
      $$ LANGUAGE plpgsql;

      -- Create events trigger
      CREATE TRIGGER dbos_workflow_events_trigger
      AFTER INSERT ON "%1$s".workflow_events
      FOR EACH ROW EXECUTE FUNCTION "%1$s".workflow_events_function();

      CREATE TABLE "%1$s".streams (
          workflow_uuid TEXT NOT NULL,
          key TEXT NOT NULL,
          value TEXT NOT NULL,
          "offset" INT4 NOT NULL,
          PRIMARY KEY (workflow_uuid, key, "offset"),
          FOREIGN KEY (workflow_uuid) REFERENCES "%1$s".workflow_status(workflow_uuid)
              ON UPDATE CASCADE ON DELETE CASCADE
      );

      CREATE TABLE "%1$s".event_dispatch_kv (
          service_name TEXT NOT NULL,
          workflow_fn_name TEXT NOT NULL,
          key TEXT NOT NULL,
          value TEXT,
          update_seq NUMERIC(38,0),
          update_time NUMERIC(38,15),
          PRIMARY KEY (service_name, workflow_fn_name, key)
      );
      """;
  }
}
