package com.dsy1107.ms_validacion;

import static org.junit.jupiter.api.Assertions.*;

import java.time.Instant;
import java.time.temporal.ChronoUnit;

import org.junit.jupiter.api.Test;

import tools.jackson.databind.json.JsonMapper;

class VentaValidatorTest {

    private final VentaValidator v = new VentaValidator(JsonMapper.builder().build(), 1000, 300);

    private static String evento(Instant eventTime, String storeId, int cantidad, String precio) {
        return """
            {"schemaVersion":1,"eventId":"11111111-1111-1111-1111-111111111111",
             "correlationId":"22222222-2222-2222-2222-222222222222",
             "eventTime":"%s","storeId":"%s","customerId":"demo-user",
             "items":[{"sku":"sku-100","quantity":%s,"unitPrice":%s}]}"""
            .formatted(eventTime, storeId, cantidad, precio);
    }

    @Test
    void ventaValidaSeNormaliza() {
        var r = v.validar(evento(Instant.now().minusSeconds(60), "Tienda-01", 2, "4990.00"));
        assertTrue(r.valido());
        assertEquals("tienda-01", r.storeId());
        assertTrue(r.payloadNormalizado().contains("SKU-100"));
    }

    @Test
    void cantidadCeroSeRechazaYConservaCorrelationId() {
        var r = v.validar(evento(Instant.now().minusSeconds(60), "tienda-01", 0, "4990.00"));
        assertFalse(r.valido());
        assertEquals("CANTIDAD_INVALIDA", r.motivo());
        assertEquals("22222222-2222-2222-2222-222222222222", r.correlationId());
    }

    @Test
    void precioNegativoSeRechaza() {
        var r = v.validar(evento(Instant.now().minusSeconds(60), "tienda-01", 1, "-5"));
        assertEquals("PRECIO_INVALIDO", r.motivo());
    }

    @Test
    void storeIdVacioSeRechaza() {
        var r = v.validar(evento(Instant.now().minusSeconds(60), "", 1, "4990.00"));
        assertEquals("STORE_ID_VACIO", r.motivo());
    }

    @Test
    void jsonRotoSeRechazaSinCorrelationId() {
        var r = v.validar("esto no es json");
        assertFalse(r.valido());
        assertEquals("JSON_INVALIDO", r.motivo());
        assertNull(r.correlationId());
    }

    @Test
    void eventoTardioEsValido() {
        var r = v.validar(evento(Instant.now().minus(30, ChronoUnit.DAYS), "tienda-01", 1, "4990.00"));
        assertTrue(r.valido(), "un evento tardío no debe confundirse con uno inválido");
    }

    @Test
    void eventoDelFuturoSeRechaza() {
        var r = v.validar(evento(Instant.now().plus(1, ChronoUnit.DAYS), "tienda-01", 1, "4990.00"));
        assertEquals("EVENT_TIME_FUTURO", r.motivo());
    }
}
