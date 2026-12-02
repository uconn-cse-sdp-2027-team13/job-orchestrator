package edu.uconn.cse.team13.common.logging;

import org.slf4j.Logger;
import org.slf4j.bridge.SLF4JBridgeHandler;

/** Routes JVM and library logging through the same backend in standalone services. */
public final class ServiceLogging {

    private ServiceLogging() {
    }

    public static void initialize(Logger logger) {
        SLF4JBridgeHandler.removeHandlersForRootLogger();
        SLF4JBridgeHandler.install();
        Thread.setDefaultUncaughtExceptionHandler((thread, failure) ->
                logger.error("Uncaught exception on thread {}", thread.getName(), failure));
    }
}
