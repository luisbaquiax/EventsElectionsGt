package com.luisbaquiax.electionsgt.eventos.contrato;

import com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones.InvalidEventException;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ContratoEventosTest {

    record Datos(String cui, int cantidad) {
    }

    private static final TipoEvento<Datos> TIPO =
            new TipoEvento<>("CosaCreada", 1, "pruebas.cosa.creada", Datos.class);

    private final ConvertidorEventos convertidor = new ConvertidorEventos();

    @Test
    void laLlaveIndicaElProductorYElAgregado() {
        assertThat(TIPO.productor()).isEqualTo("pruebas");
        assertThat(TIPO.agregado()).isEqualTo("cosa");
        assertThatIllegalArgumentException()
                .isThrownBy(() -> new TipoEvento<>("X", 1, "sin-segmentos", Datos.class));
    }

    @Test
    void elSobreConservaSusDatos() {
        SobreEvento<Datos> original = sobre(1);

        SobreEvento<Datos> leido = convertidor.interpretar(
                convertidor.leerSobre(convertidor.serializar(original)),
                TIPO);

        assertThat(leido).isEqualTo(original);
    }

    @Test
    void ignoraCamposDesconocidos() {
        String json = new String(convertidor.serializar(sobre(1)), StandardCharsets.UTF_8)
                .replace("\"cantidad\"", "\"nuevo\":true,\"cantidad\"");

        assertThat(convertidor.interpretar(
                convertidor.leerSobre(json.getBytes(StandardCharsets.UTF_8)), TIPO).datos())
                .isEqualTo(new Datos("1234567890123", 2));
    }

    @Test
    void rechazaOtraVersionYMensajesInvalidos() {
        SobreEvento<Datos> version2 = sobre(2);

        assertThatThrownBy(() -> convertidor.interpretar(
                convertidor.leerSobre(convertidor.serializar(version2)), TIPO))
                .isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> convertidor.leerSobre("no es json".getBytes()))
                .isInstanceOf(InvalidEventException.class);
        assertThatThrownBy(() -> convertidor.leerSobre("{}".getBytes()))
                .isInstanceOf(InvalidEventException.class);
    }

    @Test
    void niElSobreNiLosErroresMuestranDatosPersonales() {
        assertThat(sobre(1).toString()).doesNotContain("1234567890123");

        String json = new String(convertidor.serializar(sobre(1)), StandardCharsets.UTF_8)
                .replace("\"cantidad\":2", "\"cantidad\":\"1234567890123\"");
        assertThatThrownBy(() -> convertidor.interpretar(
                convertidor.leerSobre(json.replace("1234567890123\"}", "abc-1234567890123\"}")
                        .getBytes(StandardCharsets.UTF_8)), TIPO))
                .isInstanceOf(InvalidEventException.class)
                .hasMessageNotContaining("1234567890123");
    }

    private static SobreEvento<Datos> sobre(int version) {
        return new SobreEvento<>(
                UUID.randomUUID(),
                "CosaCreada",
                version,
                Instant.parse("2026-12-27T10:00:00Z"),
                "pruebas",
                "7",
                "traza",
                new Datos("1234567890123", 2));
    }
}
