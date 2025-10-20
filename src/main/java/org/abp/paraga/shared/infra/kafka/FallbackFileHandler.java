package org.abp.paraga.shared.infra.kafka;


import io.smallrye.mutiny.Uni;
import io.vertx.mutiny.core.Vertx;
import io.vertx.mutiny.core.buffer.Buffer;
import io.vertx.mutiny.core.file.FileSystem;
import jakarta.enterprise.context.ApplicationScoped;
import lombok.RequiredArgsConstructor;
import org.eclipse.microprofile.config.inject.ConfigProperty;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

@ApplicationScoped
@RequiredArgsConstructor
public class FallbackFileHandler {

    private static final Logger log = LoggerFactory.getLogger(FallbackFileHandler.class);

    private final Vertx vertx;

    @ConfigProperty(name = "app.fallback.path", defaultValue = "/data/fallback")
    String fallbackPath;

    private FileSystem fs() {
        return vertx.fileSystem();
    }

    public Uni<String> savePayload(String json) {
        String name = String.format("%d_%s_attempt1.json", Instant.now().toEpochMilli(), UUID.randomUUID());
        String path = "%s/%s".formatted(fallbackPath, name);

        return fs().mkdirs(fallbackPath)
                .chain(v -> fs().writeFile(path, Buffer.buffer(json)))
                .map(v -> {
                    log.warn("Saved fallback file: {}", name);
                    return name;
                });
    }

    public Uni<List<String>> listFiles() {
        return fs().exists(fallbackPath)
                .flatMap(exists -> Boolean.TRUE.equals(exists) ? fs().readDir(fallbackPath) : Uni.createFrom().item(List.<String>of()))
                .map(list -> list.stream()
                        .map(p -> p.substring(p.lastIndexOf('/') + 1))
                        .filter(f -> f.endsWith(".json"))
                        .sorted()
                        .toList());
    }

    public Uni<String> readFile(String filename) {
        return fs().readFile(fallbackPath + "/" + filename)
                .map(Buffer::toString);
    }

    public Uni<Void> deleteFile(String filename) {
        return fs().delete(fallbackPath + "/" + filename)
                .invoke(() -> log.info("Deleted fallback file: {}", filename))
                .replaceWithVoid();
    }

    public Uni<String> moveToFailed(String filename) {
        String failedDir = fallbackPath + "/failed";
        return fs().mkdirs(failedDir)
                .chain(v -> fs().move(fallbackPath + "/" + filename, failedDir + "/" + filename))
                .invoke(() -> log.error("Moved file to failed: {}", filename))
                .map(v -> filename);
    }

    public String incrementAttemptName(String filename) {
        try {
            int aIdx = filename.indexOf("_attempt");
            int dotIdx = filename.lastIndexOf('.');
            int current = Integer.parseInt(filename.substring(aIdx + 8, dotIdx));
            return filename.substring(0, aIdx) + "_attempt" + (current + 1) + ".json";
        } catch (Exception e) {
            return filename.replace(".json", "_attempt1.json");
        }
    }

    public int getAttemptCount(String filename) {
        try {
            int aIdx = filename.indexOf("_attempt");
            int dotIdx = filename.lastIndexOf('.');
            return Integer.parseInt(filename.substring(aIdx + 8, dotIdx));
        } catch (Exception e) {
            return 1;
        }
    }

    public Uni<String> renameFile(String oldName, String newName) {
        return fs().move(fallbackPath + "/" + oldName, fallbackPath + "/" + newName)
                .map(v -> newName);
    }
}
