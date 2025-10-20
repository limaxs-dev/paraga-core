package org.abp.paraga.shared.infra.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.quarkus.scheduler.Scheduled;
import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.ApplicationScoped;
import lombok.RequiredArgsConstructor;
import org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

@ApplicationScoped
@RequiredArgsConstructor
public class RetryScheduler {


    private static final org.slf4j.Logger log = LoggerFactory.getLogger(RetryScheduler.class);

    private static final int MAX_INVALID_ATTEMPTS = 10;
    private final ObjectMapper mapper = new ObjectMapper();
    private final AtomicBoolean running = new AtomicBoolean(false);

    private final FallbackFileHandler fallback;

    private final KafkaProducerService producer;

    @Scheduled(every = "{app.retry.every}")
    void retryScheduler() {
        if (!running.compareAndSet(false, true)) return;

        log.debug("Retry scheduler triggered");

        fallback.listFiles()
                .flatMap(this::processFilesSequentially)
                .eventually(() -> {
                    running.set(false);
                    return Uni.createFrom().voidItem();
                })
                .subscribe().with(
                        ignored -> log.debug("Retry scheduler done"),
                        err -> log.error("RetryScheduler error", err)
                );
    }

    private Uni<Void> processFilesSequentially(List<String> files) {
        if (files.isEmpty()) {
            log.debug("No fallback files to process");
            return Uni.createFrom().voidItem();
        }
        return processNext(files, 0);
    }

    private Uni<Void> processNext(List<String> files, int index) {
        if (index >= files.size()) return Uni.createFrom().voidItem();

        String filename = files.get(index);
        log.debug("Processing fallback file: {}", filename);

        return fallback.readFile(filename)
                .flatMap(content -> {
                    // Cek JSON valid
                    try {
                        mapper.readTree(content);
                    } catch (Exception e) {
                        int attempt = fallback.getAttemptCount(filename);
                        if (attempt >= MAX_INVALID_ATTEMPTS)
                            return fallback.moveToFailed(filename).replaceWithVoid();
                        else
                            return fallback.renameFile(filename, fallback.incrementAttemptName(filename))
                                    .replaceWithVoid();
                    }

                    // JSON valid, kirim ke Kafka
                    return producer.send(content)
                            .onItem().transformToUni(v -> fallback.deleteFile(filename)
                                    .flatMap(x -> processNext(files, index + 1)))
                            .onFailure().recoverWithUni(err -> {
                                log.error("Kafka send failed for {}: {}", filename, err.getMessage());
                                // stop di sini, biar retry berikutnya yang lanjut
                                return Uni.createFrom().voidItem();
                            });
                })
                .onFailure().recoverWithUni(err -> {
                    log.error("Failed reading file {}: {}", filename, err.getMessage());
                    return processNext(files, index + 1);
                });
    }
}
