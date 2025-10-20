package org.abp.paraga.shared.infra.kafka;

import io.smallrye.mutiny.Uni;
import io.smallrye.reactive.messaging.MutinyEmitter;
import io.smallrye.reactive.messaging.kafka.Record;
import jakarta.enterprise.context.ApplicationScoped;
import lombok.RequiredArgsConstructor;
import org.eclipse.microprofile.reactive.messaging.Channel;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@ApplicationScoped
@RequiredArgsConstructor
public class KafkaProducerService {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerService.class);

    @Channel("events-out")
    private final MutinyEmitter<Record<String, String>> emitter;

    /**
     * Kirim payload ke Kafka fixed topic.
     * Reactive Uni<Void> -> bisa di-chain untuk fallback kalau gagal.
     */
    public Uni<Void> send(String payload) {
        return emitter.send(Record.of(null, payload))
                .invoke(() -> log.debug("Sent payload to Kafka (len={})", payload.length()))
                .onFailure().invoke(err -> log.error("Kafka send failed", err));
    }
}
