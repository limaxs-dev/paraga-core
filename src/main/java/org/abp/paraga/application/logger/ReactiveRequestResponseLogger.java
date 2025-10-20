package org.abp.paraga.application.logger;


import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.mutiny.Uni;
import jakarta.ws.rs.container.ContainerRequestContext;
import jakarta.ws.rs.container.ContainerResponseContext;
import jakarta.ws.rs.ext.Provider;
import org.jboss.logging.Logger;
import org.jboss.resteasy.reactive.server.ServerRequestFilter;
import org.jboss.resteasy.reactive.server.ServerResponseFilter;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

@Provider
public class ReactiveRequestResponseLogger {

    private static final Logger LOG = Logger.getLogger("http-logger");
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String TRACE_ID_KEY = "traceId";
    private static final String START_TIME_KEY = "startTime";

    @ServerRequestFilter
    public Uni<Void> logRequest(ContainerRequestContext ctx) {
        final String traceId = UUID.randomUUID().toString();
        final long startTime = System.currentTimeMillis();
        ctx.setProperty(TRACE_ID_KEY, traceId);
        ctx.setProperty(START_TIME_KEY, startTime);

        Map<String, Object> req = new LinkedHashMap<>();
        req.put("event", "request");
        req.put("timestamp", Instant.ofEpochMilli(startTime).toString());
        req.put(TRACE_ID_KEY, traceId);
        req.put("method", ctx.getMethod());
        req.put("path", ctx.getUriInfo().getPath());
        req.put("query", ctx.getUriInfo().getRequestUri().getQuery());
        req.put("remote", ctx.getHeaderString("X-Forwarded-For"));
        req.put("userAgent", ctx.getHeaderString("User-Agent"));
        logJson(req);

        return Uni.createFrom().voidItem(); // reactive-safe, non-blocking
    }

    @ServerResponseFilter
    public Uni<Void> logResponse(ContainerRequestContext reqCtx, ContainerResponseContext resCtx) {
        final long end = System.currentTimeMillis();
        final String traceId = (String) reqCtx.getProperty(TRACE_ID_KEY);
        final Long startTime = (Long) reqCtx.getProperty(START_TIME_KEY);
        final long duration = startTime != null ? (end - startTime) : -1;

        Map<String, Object> res = new LinkedHashMap<>();
        res.put("event", "response");
        res.put("timestamp", Instant.ofEpochMilli(end).toString());
        res.put(TRACE_ID_KEY, traceId);
        res.put("status", resCtx.getStatus());
        res.put("durationMs", duration);
        res.put("mediaType", resCtx.getMediaType() != null ? resCtx.getMediaType().toString() : null);
        logJson(res);

        return Uni.createFrom().voidItem();
    }

    private void logJson(Map<String, Object> map) {
        try {
            LOG.info(MAPPER.writeValueAsString(map));
        } catch (Exception e) {
            LOG.error("Failed to serialize log", e);
        }
    }
}
