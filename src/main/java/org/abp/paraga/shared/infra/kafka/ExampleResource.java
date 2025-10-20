package org.abp.paraga.shared.infra.kafka;

import io.smallrye.mutiny.Uni;
import jakarta.enterprise.context.RequestScoped;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Response;
import lombok.RequiredArgsConstructor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@Path("/events")
@RequestScoped
@RequiredArgsConstructor
public class ExampleResource {


    private static final Logger log = LoggerFactory.getLogger(ExampleResource.class);


    private final KafkaProducerService producer;

    private final FallbackFileHandler fallback;


    @POST
    public Uni<Response> sendEvent(String payload) {
        log.debug("Received event");

        // contoh: kalau ada proses ke third-party, tetap reactive
        return hitThirdParty(payload)
                .onItem().transformToUni(thirdPartyResponse -> {
                    // setelah third-party success, kirim Kafka async tanpa nunggu hasilnya
                    sendToKafkaAsync(payload);
                    // langsung balas ke client tanpa peduli hasil Kafka
                    return Uni.createFrom().item(
                            Response.ok(thirdPartyResponse)
                                    .status(Response.Status.ACCEPTED)
                                    .build()
                    );
                })
                .onFailure().recoverWithItem(err -> {
                    log.error("Third party call failed", err);
                    return Response.serverError().entity("Third party failed").build();
                });
    }

    /**
     * Contoh simulasi call ke third-party (bisa diganti dengan actual logic)
     */
    private Uni<String> hitThirdParty(String payload) {
        // misal HTTP call / logic lain, tetap reactive
        return Uni.createFrom().item("OK from third-party");
    }

    /**
     * Kirim ke Kafka tanpa blocking response (hit and run).
     * Kalau Kafka gagal -> fallback simpan file, tapi tetap background.
     */
    private void sendToKafkaAsync(String payload) {
        producer.send(payload)
                .subscribe().with(
                        success -> log.debug("Kafka send async success"),
                        failure -> {
                            log.warn("Kafka send async failed: {}", failure.getMessage());
                            // fallback async juga
                            fallback.savePayload(payload)
                                    .subscribe().with(
                                            name -> log.info("Saved to fallback: {}", name),
                                            err -> log.error("Failed saving fallback file", err)
                                    );
                        }
                );
    }
}
