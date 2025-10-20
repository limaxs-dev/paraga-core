package org.abp.paraga.application.logger;

import io.smallrye.mutiny.Uni;
import org.jboss.resteasy.reactive.server.ServerExceptionMapper;
import jakarta.ws.rs.core.Response;
import java.time.Instant;
import java.util.*;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class GlobalExceptionLogger {

    private static final Logger LOG = LoggerFactory.getLogger("http-logger");
    private static final ObjectMapper MAPPER = new ObjectMapper();

    @ServerExceptionMapper
    public Uni<Response> handleThrowable(Throwable exception) {
        String traceId = UUID.randomUUID().toString();

        Map<String, Object> event = new LinkedHashMap<>();
        event.put("event", "exception");
        event.put("timestamp", Instant.now().toString());
        event.put("traceId", traceId);
        event.put("exception", exception.getClass().getName());
        event.put("message", exception.getMessage());

        StackTraceElement[] st = exception.getStackTrace();
        if (st != null && st.length > 0) {
            event.put("at", st[0].toString());
        }

        try {
            LOG.error(MAPPER.writeValueAsString(event));
        } catch (Exception e) {
            LOG.error("exception while logging exception", e);
        }

        return Uni.createFrom().item(
                Response.status(Response.Status.INTERNAL_SERVER_ERROR)
                        .entity(Map.of(
                                "traceId", traceId,
                                "error", "Internal Server Error"
                        ))
                        .build()
        );
    }
}
