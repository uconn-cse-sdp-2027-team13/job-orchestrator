package edu.uconn.cse.team13.scheduler;

import io.fabric8.kubernetes.api.model.Quantity;

import java.nio.file.Path;
import java.util.Map;
import java.util.Objects;

/**
 * Settings for workload pods. Pods read their input from object storage using the S3 settings in
 * {@code environment}, so no node directory is needed.
 *
 * @param dataHostPath optional directory on the Kubernetes node to mount read-only at {@code /data};
 *                     {@code null} (the normal case) means the pod gets no {@code hostPath} volume
 */
public record KubernetesJobConfig(
        String namespace,
        String image,
        String dataHostPath,
        Map<String, String> environment,
        Map<String, Quantity> requests,
        Map<String, Quantity> limits,
        long activeDeadlineSeconds,
        int ttlSecondsAfterFinished) {

    private static final String DEFAULT_CPU_REQUEST = "100m";
    private static final String DEFAULT_MEMORY_REQUEST = "128Mi";
    private static final String DEFAULT_CPU_LIMIT = "1";
    private static final String DEFAULT_MEMORY_LIMIT = "512Mi";

    /** Small local-demo defaults; database settings can be supplied in environment. */
    public KubernetesJobConfig(
            String namespace, String image, String dataHostPath, Map<String, String> environment) {
        this(namespace, image, dataHostPath, environment, Map.of());
    }

    /** Reads Kubernetes resource quantities from the consumer's environment. */
    public KubernetesJobConfig(
            String namespace, String image, String dataHostPath, Map<String, String> environment,
            Map<String, String> consumerEnvironment) {
        this(namespace, image, dataHostPath, environment,
                Map.of("cpu", quantity(consumerEnvironment, "WORKLOAD_CPU_REQUEST", DEFAULT_CPU_REQUEST),
                        "memory", quantity(consumerEnvironment, "WORKLOAD_MEMORY_REQUEST", DEFAULT_MEMORY_REQUEST)),
                Map.of("cpu", quantity(consumerEnvironment, "WORKLOAD_CPU_LIMIT", DEFAULT_CPU_LIMIT),
                        "memory", quantity(consumerEnvironment, "WORKLOAD_MEMORY_LIMIT", DEFAULT_MEMORY_LIMIT)),
                3600, 3600);
    }

    public KubernetesJobConfig {
        Objects.requireNonNull(namespace, "namespace must not be null");
        if (namespace.length() > 63 || !namespace.matches("[a-z0-9]([-a-z0-9]*[a-z0-9])?")) {
            throw new IllegalArgumentException("namespace must be a Kubernetes DNS label");
        }
        Objects.requireNonNull(image, "image must not be null");
        if (image.isBlank()) {
            throw new IllegalArgumentException("image must not be blank");
        }
        if (dataHostPath != null && !Path.of(dataHostPath).isAbsolute()) {
            throw new IllegalArgumentException("dataHostPath must be absolute");
        }
        environment = Map.copyOf(environment);
        if (environment.containsKey("JOB_ID") || environment.containsKey("FILE_PATH")) {
            throw new IllegalArgumentException("JOB_ID and FILE_PATH come from JobMessage");
        }
        requests = Map.copyOf(requests);
        limits = Map.copyOf(limits);
        for (String resource : new String[]{"cpu", "memory"}) {
            Quantity request = Objects.requireNonNull(requests.get(resource), resource + " request is required");
            Quantity limit = Objects.requireNonNull(limits.get(resource), resource + " limit is required");
            if (request.getNumericalAmount().signum() <= 0 || limit.compareTo(request) < 0) {
                throw new IllegalArgumentException(resource + " request must be positive and no greater than its limit");
            }
        }
        if (activeDeadlineSeconds <= 0 || ttlSecondsAfterFinished < 0) {
            throw new IllegalArgumentException("deadline must be positive and TTL must be non-negative");
        }
    }

    private static Quantity quantity(Map<String, String> env, String key, String defaultValue) {
        String value = env.get(key);
        try {
            Quantity quantity = new Quantity(value == null || value.isBlank() ? defaultValue : value.trim());
            quantity.getNumericalAmount();
            return quantity;
        } catch (IllegalArgumentException ex) {
            throw new IllegalArgumentException(key + " must be a Kubernetes resource quantity", ex);
        }
    }
}
