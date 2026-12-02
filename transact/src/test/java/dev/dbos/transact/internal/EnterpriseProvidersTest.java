package dev.dbos.transact.internal;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import dev.dbos.transact.conductor.ConductorConnection;
import dev.dbos.transact.conductor.ConductorOptions;
import dev.dbos.transact.spi.EnterpriseEngine;
import dev.dbos.transact.spi.EnterpriseProvider;
import dev.dbos.transact.spi.SuspendBackend;
import dev.dbos.transact.spi.TestEnterpriseProvider;
import dev.dbos.transact.utils.LogCapture;

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import ch.qos.logback.classic.Level;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class EnterpriseProvidersTest {

  /** A provider whose constructor refuses this DBOS, as one built for another version does. */
  public static final class Refusing implements EnterpriseProvider {
    static final String REASON = "built for another dev.dbos:transact";

    public Refusing() {
      throw new IllegalStateException(REASON);
    }

    @Override
    public ConductorConnection createConductor(EnterpriseEngine engine, ConductorOptions options) {
      throw new UnsupportedOperationException();
    }

    @Override
    public SuspendBackend createSuspendBackend(EnterpriseEngine engine) {
      throw new UnsupportedOperationException();
    }
  }

  /** A second provider class, beside {@link TestEnterpriseProvider}. */
  public static final class Another implements EnterpriseProvider {
    @Override
    public ConductorConnection createConductor(EnterpriseEngine engine, ConductorOptions options) {
      throw new UnsupportedOperationException();
    }

    @Override
    public SuspendBackend createSuspendBackend(EnterpriseEngine engine) {
      throw new UnsupportedOperationException();
    }
  }

  /**
   * A loader that sees the test class path's registration, and {@code provider}'s in {@code dir}.
   */
  static URLClassLoader registering(Path dir, Class<? extends EnterpriseProvider> provider)
      throws Exception {
    var registration = dir.resolve("META-INF/services/" + EnterpriseProvider.class.getName());
    Files.createDirectories(registration.getParent());
    Files.writeString(registration, provider.getName() + "\n");
    return new URLClassLoader(
        new URL[] {dir.toUri().toURL()}, EnterpriseProvidersTest.class.getClassLoader());
  }

  @Test
  public void loadsTheRegisteredProvider() {
    assertInstanceOf(
        TestEnterpriseProvider.class, EnterpriseProviders.load(EnterpriseProviders.CONDUCTOR));
  }

  @Test
  public void aContextLoaderThatDelegatesToDbosFindsItOnce() throws Exception {
    // The child sees the test registration through its parent; finding it twice would read as
    // two providers.
    var thread = Thread.currentThread();
    var previous = thread.getContextClassLoader();
    try (var child = new URLClassLoader(new URL[0], EnterpriseProvider.class.getClassLoader())) {
      thread.setContextClassLoader(child);
      assertInstanceOf(
          TestEnterpriseProvider.class, EnterpriseProviders.load(EnterpriseProviders.CONDUCTOR));
    } finally {
      thread.setContextClassLoader(previous);
    }
  }

  @Test
  public void findsTheRegisteredProvider() {
    assertInstanceOf(TestEnterpriseProvider.class, EnterpriseProviders.find("Some feature"));
  }

  @Test
  public void findsNoneWhereNoneIsRegistered() throws Exception {
    try (var empty = new URLClassLoader(new URL[0], null)) {
      assertNull(EnterpriseProviders.find("Some feature", List.of(empty)));
    }
  }

  @Test
  public void findsNoneAndWarnsWhenAProviderRefusesThisDbos(@TempDir Path dir) throws Exception {
    try (var loader = registering(dir, Refusing.class);
        var logs = new LogCapture(EnterpriseProviders.class)) {
      assertNull(EnterpriseProviders.find("Refused feature", List.of(loader)));
      var warnings = logs.messages(Level.WARN, "Refused feature is off");
      assertEquals(1, warnings.size(), warnings::toString);
      assertTrue(warnings.get(0).contains(Refusing.class.getName()), warnings.get(0));
      assertTrue(warnings.get(0).endsWith(": " + Refusing.REASON), warnings.get(0));
    }
  }

  @Test
  public void findsNoneAndWarnsWhenMoreThanOneIsRegistered(@TempDir Path dir) throws Exception {
    try (var loader = registering(dir, Another.class);
        var logs = new LogCapture(EnterpriseProviders.class)) {
      assertNull(EnterpriseProviders.find("Shared feature", List.of(loader)));
      var warnings = logs.messages(Level.WARN, "Shared feature is off");
      assertEquals(1, warnings.size(), warnings::toString);
      assertTrue(warnings.get(0).contains("Found more than one"), warnings.get(0));
      assertTrue(warnings.get(0).contains(Another.class.getName()), warnings.get(0));
    }
  }

  @Test
  public void selectsTheOnlyProvider() {
    var provider = new TestEnterpriseProvider();
    assertSame(
        provider,
        EnterpriseProviders.select(
            List.of(provider), "1.3.0", EnterpriseProviders.CONDUCTOR, false));
  }

  @Test
  public void noProviderNamesTheReleaseToAdd() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                EnterpriseProviders.select(
                    List.of(), "1.3.0", EnterpriseProviders.CONDUCTOR, false));
    assertEquals(
        "Connecting to DBOS Conductor requires dev.dbos:transact-enterprise on the class path."
            + " Add dev.dbos:transact-enterprise:1.3.0, the same version as dev.dbos:transact",
        e.getMessage());
  }

  @Test
  public void noProviderOnAPreviewNamesTheMinor() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                EnterpriseProviders.select(
                    List.of(), "1.3.0-m25", EnterpriseProviders.CONDUCTOR, false));
    assertEquals(
        "Connecting to DBOS Conductor requires dev.dbos:transact-enterprise on the class path."
            + " Add a dev.dbos:transact-enterprise 1.3 build, as dev.dbos:transact is 1.3.0-m25",
        e.getMessage());
  }

  @Test
  public void moreThanOneProviderIsRejected() {
    var providers =
        List.<EnterpriseProvider>of(new TestEnterpriseProvider(), new TestEnterpriseProvider());
    assertThrows(
        IllegalStateException.class,
        () -> EnterpriseProviders.select(providers, "1.3.0", EnterpriseProviders.CONDUCTOR, false));
  }

  @Test
  public void noProviderNamesTheFeatureThatNeedsIt() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                EnterpriseProviders.select(
                    List.of(), "1.4.0", "Suspending workflows on recv and sleep", false));
    assertEquals(
        "Suspending workflows on recv and sleep requires dev.dbos:transact-enterprise on the class"
            + " path. Add dev.dbos:transact-enterprise:1.4.0, the same version as"
            + " dev.dbos:transact",
        e.getMessage());
  }

  @Test
  public void anEnterpriseBuildTooOldToLoadIsNamedAsTheWrongVersion() {
    var e =
        assertThrows(
            IllegalStateException.class,
            () ->
                EnterpriseProviders.select(
                    List.of(), "1.4.0", EnterpriseProviders.CONDUCTOR, true));
    assertEquals(
        "Connecting to DBOS Conductor requires dev.dbos:transact-enterprise built for this"
            + " dev.dbos:transact, but the one on the class path is a 1.3 or earlier build."
            + " Replace it with dev.dbos:transact-enterprise:1.4.0, the same version as"
            + " dev.dbos:transact",
        e.getMessage());
  }

  @Test
  public void findsTheRegistrationOfAnEnterpriseBuildTooOldToLoad(@TempDir Path dir)
      throws Exception {
    var registration = dir.resolve(EnterpriseProviders.LEGACY_REGISTRATION);
    Files.createDirectories(registration.getParent());
    Files.writeString(registration, "dev.dbos.transact.enterprise.EnterpriseConductorProvider\n");

    try (var legacy = new URLClassLoader(new URL[] {dir.toUri().toURL()}, null);
        var empty = new URLClassLoader(new URL[0], null)) {
      assertTrue(EnterpriseProviders.hasLegacyRegistration(List.of(empty, legacy)));
      assertFalse(EnterpriseProviders.hasLegacyRegistration(List.of(empty)));
    }
  }
}
