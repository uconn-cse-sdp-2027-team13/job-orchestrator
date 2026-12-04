package edu.uconn.cse.team13.common.logging;

import org.slf4j.Logger;
import org.slf4j.bridge.SLF4JBridgeHandler;

import java.util.Objects;

/** Routes JVM and library logging through the same backend in standalone services. */
public final class ServiceLogging {

    private ServiceLogging() {
    }

    public static void initialize(Logger logger) {
        Objects.requireNonNull(logger, "logger must not be null");
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        Thread.setDefaultUncaughtExceptionHandler((thread, failure) ->
                logger.error("Uncaught exception on thread {}", thread.getName(), failure));
    }
}
