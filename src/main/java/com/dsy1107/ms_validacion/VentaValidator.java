package com.dsy1107.ms_validacion;

import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import tools.jackson.databind.json.JsonMapper;

@Component
public class VentaValidator {

    public record Resultado(boolean valido, String motivo, String eventId,
                            String correlationId, String storeId, String payloadNormalizado) {

        public static Resultado ok(String eventId, String correlationId, String storeId, String payload) {
            return new Resultado(true, null, eventId, correlationId, storeId, payload);
        }

        public static Resultado rechazo(String eventId, String correlationId, String motivo) {
            return new Resultado(false, motivo, eventId, correlationId, null, null);
        }
    }

    private final JsonMapper json;
    private final int maxCantidad;
    private final long maxAdelantoSegundos;

    public VentaValidator(JsonMapper json,
                          @Value("${app.validation.max-quantity:1000}") int maxCantidad,
                          @Value("${app.validation.max-future-skew-seconds:300}") long maxAdelantoSegundos) {
        this.json = json;
        this.maxCantidad = maxCantidad;
        this.maxAdelantoSegundos = maxAdelantoSegundos;
    }

    @SuppressWarnings("unchecked")
    public Resultado validar(String payload) {
        Map<String, Object> m;
        try {
            m = json.readValue(payload, Map.class);
        } catch (Exception e) {
            return Resultado.rechazo(null, null, "JSON_INVALIDO");
        }
        if (m == null) {
            return Resultado.rechazo(null, null, "JSON_INVALIDO");
        }

        String eventId = uuidONull(m.get("eventId"));
        String correlationId = uuidONull(m.get("correlationId"));

        if (!(m.get("schemaVersion") instanceof Number v) || v.intValue() != 1) {
            return Resultado.rechazo(eventId, correlationId, "SCHEMA_VERSION_NO_SOPORTADA");
        }
        if (eventId == null) {
            return Resultado.rechazo(null, correlationId, "EVENT_ID_INVALIDO");
        }
        if (correlationId == null) {
            return Resultado.rechazo(eventId, null, "CORRELATION_ID_INVALIDO");
        }

        Instant eventTime;
        try {
            eventTime = Instant.parse(String.valueOf(m.get("eventTime")));
        } catch (Exception e) {
            return Resultado.rechazo(eventId, correlationId, "EVENT_TIME_INVALIDO");
        }
        // Un evento TARDÍO es válido (lo trata el procesador 2). Solo se rechaza el futuro.
        if (eventTime.isAfter(Instant.now().plusSeconds(maxAdelantoSegundos))) {
            return Resultado.rechazo(eventId, correlationId, "EVENT_TIME_FUTURO");
        }

        String storeId = textoONull(m.get("storeId"));
        if (storeId == null) {
            return Resultado.rechazo(eventId, correlationId, "STORE_ID_VACIO");
        }
        String customerId = textoONull(m.get("customerId"));
        if (customerId == null) {
            return Resultado.rechazo(eventId, correlationId, "CUSTOMER_ID_VACIO");
        }
        if (!(m.get("items") instanceof List<?> items) || items.isEmpty()) {
            return Resultado.rechazo(eventId, correlationId, "ITEMS_VACIO");
        }

        List<Map<String, Object>> itemsNorm = new ArrayList<>();
        for (Object o : items) {
            if (!(o instanceof Map<?, ?> it)) {
                return Resultado.rechazo(eventId, correlationId, "ITEM_INVALIDO");
            }
            String sku = textoONull(it.get("sku"));
            if (sku == null) {
                return Resultado.rechazo(eventId, correlationId, "SKU_VACIO");
            }
            if (!(it.get("quantity") instanceof Number q)
                    || q.doubleValue() != Math.rint(q.doubleValue())
                    || q.intValue() < 1 || q.intValue() > maxCantidad) {
                return Resultado.rechazo(eventId, correlationId, "CANTIDAD_INVALIDA");
            }
            if (!(it.get("unitPrice") instanceof Number p) || p.doubleValue() <= 0) {
                return Resultado.rechazo(eventId, correlationId, "PRECIO_INVALIDO");
            }
            Map<String, Object> n = new LinkedHashMap<>();
            n.put("sku", sku.toUpperCase(Locale.ROOT));
            n.put("quantity", q.intValue());
            n.put("unitPrice", p);
            itemsNorm.add(n);
        }

        String storeNorm = storeId.toLowerCase(Locale.ROOT);
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("schemaVersion", 1);
        out.put("eventId", eventId);
        out.put("correlationId", correlationId);
        out.put("eventTime", eventTime.toString());
        out.put("storeId", storeNorm);
        out.put("customerId", customerId);
        out.put("items", itemsNorm);

        return Resultado.ok(eventId, correlationId, storeNorm, json.writeValueAsString(out));
    }

    private static String textoONull(Object o) {
        if (o instanceof String s && !s.isBlank()) {
            return s.trim();
        }
        return null;
    }

    private static String uuidONull(Object o) {
        String s = textoONull(o);
        if (s == null) {
            return null;
        }
        try {
            return UUID.fromString(s).toString();
        } catch (IllegalArgumentException e) {
            return null;
        }
    }
}
