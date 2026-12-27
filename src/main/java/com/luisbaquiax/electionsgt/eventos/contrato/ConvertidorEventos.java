package com.luisbaquiax.electionsgt.eventos.contrato;

import com.luisbaquiax.electionsgt.eventos.mensajeria.excepciones.InvalidEventException;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/**
 * Convierte el sobre a JSON y viceversa. Usa su propio {@link JsonMapper} para que el contrato no
 * dependa de la configuración de cada servicio. Los campos desconocidos se ignoran: un productor
 * puede agregar campos sin romper a sus consumidores.
 */
public class ConvertidorEventos {

    private final JsonMapper mapper = JsonMapper.builder()
            .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .build();

    public String aJson(Object datos) {
        return mapper.writeValueAsString(datos);
    }

    public JsonNode leerArbol(String json) {
        return mapper.readTree(json);
    }

    public byte[] serializar(SobreEvento<?> sobre) {
        return mapper.writeValueAsBytes(sobre);
    }

    /** Lee el sobre sin interpretar todavía los datos. */
    public SobreEvento<JsonNode> leerSobre(byte[] cuerpo) {
        SobreEvento<JsonNode> sobre;
        try {
            sobre = mapper.readValue(
                    cuerpo,
                    mapper.getTypeFactory().constructParametricType(
                            SobreEvento.class,
                            JsonNode.class));
        } catch (RuntimeException ex) {
            // Sin el mensaje de Jackson: puede citar valores del cuerpo, como un CUI.
            throw new InvalidEventException("El mensaje no es un sobre válido");
        }
        if (sobre == null || sobre.idEvento() == null || sobre.tipoEvento() == null)
            throw new InvalidEventException("Falta idEvento o tipoEvento en el sobre");
        if (sobre.datos() == null || sobre.datos().isNull())
            throw new InvalidEventException("El evento no trae datos");
        return sobre;
    }

    /** Convierte los datos a la clase que declaró el consumidor. */
    public <T> SobreEvento<T> interpretar(SobreEvento<JsonNode> sobre, TipoEvento<T> tipo) {
        if (sobre.versionEvento() != tipo.version())
            throw new InvalidEventException("Versión no admitida de " + tipo.nombre()
                    + ": " + sobre.versionEvento());
        T datos;
        try {
            datos = mapper.treeToValue(sobre.datos(), tipo.datos());
        } catch (RuntimeException ex) {
            throw new InvalidEventException("Los datos no corresponden a " + tipo.nombre());
        }
        return new SobreEvento<>(
                sobre.idEvento(),
                sobre.tipoEvento(),
                sobre.versionEvento(),
                sobre.ocurridoEn(),
                sobre.servicioProductor(),
                sobre.idAgregado(),
                sobre.traceId(),
                datos);
    }
}
