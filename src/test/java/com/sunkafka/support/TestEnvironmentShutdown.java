package com.sunkafka.support;

import org.junit.platform.launcher.LauncherSession;
import org.junit.platform.launcher.LauncherSessionListener;

/**
 * Stops the shared {@link TestEnvironment} when the JUnit launcher session ends, i.e. after the last test of the whole
 * run (JUnit, Cucumber and Karate all run inside one session). Registered through
 * {@code META-INF/services/org.junit.platform.launcher.LauncherSessionListener}.
 */
public final class TestEnvironmentShutdown implements LauncherSessionListener {

    @Override
    public void launcherSessionClosed(LauncherSession session) {
        TestEnvironment.shutdown();
    }
}
