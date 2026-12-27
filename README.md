# EventsElectionsGt

Librería compartida de los microservicios de ElectionsGT. Contiene la infraestructura de eventos, para
que ningún servicio la reescriba. Es una adaptación de la librería de eventos de TransportesGT.

| Qué resuelve | Clases |
|---|---|
| Sobre común del evento y su definición | `SobreEvento<T>`, `TipoEvento<T>` |
| Outbox transaccional: guardar, publicar y limpiar | `RegistroOutbox`, `PublicadorOutbox` |
| Consumidor idempotente, con reintentos y DLQ | `ManejadorEvento<T>`, `DespachadorEventos` |
| Exchanges, colas, enlaces y listeners de RabbitMQ | se crean a partir de los manejadores |
| Traza (`traceId`) entre peticiones y eventos | `ContextoTraza` |

**No contiene eventos de negocio.** Cada servicio declara los suyos, con sus propios datos. Así un
cambio en un evento no obliga a actualizar la librería en todos los servicios.

## Organización del código

Paquete base: `com.luisbaquiax.electionsgt.eventos`.

| Carpeta | Responsabilidad |
|---|---|
| `contrato` | Sobre, tipo de evento y conversión JSON |
| `mensajeria/publicacion` | Outbox |
| `mensajeria/consumo` | Consumo idempotente |
| `mensajeria/rabbit` | Nombres de exchanges y colas |
| `mensajeria/excepciones` | Errores que envían el mensaje a la DLQ |
| `contexto` | Traza de la operación actual |
| `configuracion` | Activación y propiedades |

## 1. Usarla en un microservicio

`pom.xml`:

```xml
<repositories>
    <repository>
        <id>jitpack.io</id>
        <url>https://jitpack.io</url>
    </repository>
</repositories>

<dependency>
    <groupId>com.github.luisbaquiax</groupId>
    <artifactId>EventsElectionsGt</artifactId>
    <version>v1.0.0</version>
</dependency>
```

El servicio debe tener `spring-boot-starter-rabbitmq`, `spring-boot-starter-data-jpa` (o `-jdbc`) y
Jackson, que ya trae `spring-boot-starter-webmvc`. La librería los declara `provided`: no impone versiones.

Clase principal:

```java
@EnableEventsElections
@SpringBootApplication
public class UsersApplication { ... }
```

`application.properties`:

```properties
# Nombre corto: primer segmento de sus llaves, prefijo de sus colas y processed_event.consumer
eventos.servicio=users
# Esquema de PostgreSQL con las tablas de la sección 2
eventos.esquema=users
```

Un servicio que solo consume, como el de notificaciones, agrega `eventos.outbox.habilitado=false`.

### Propiedades opcionales

| Propiedad | Por defecto | Uso |
|---|---|---|
| `eventos.outbox.habilitado` | `true` | `false` si el servicio no publica |
| `eventos.outbox.intervalo` | `1s` | Pausa entre ciclos de publicación |
| `eventos.outbox.lote` | `50` | Eventos por ciclo |
| `eventos.outbox.espera-confirmacion` | `5s` | Tiempo máximo para que RabbitMQ confirme |
| `eventos.outbox.retencion` | `1d` | Cuánto se conservan los publicados |
| `eventos.outbox.limpieza-cron` | `0 30 3 * * *` | Cuándo se borran |
| `spring.rabbitmq.listener.simple.retry.*` | 4 reintentos: 1, 2, 4 y 8 s | Reintentos del consumidor |

La librería ya activa las confirmaciones de RabbitMQ. No cambiar `spring.rabbitmq.publisher-confirm-type`:
sin ellas el servicio no arranca.

## 2. Tablas

Van en la migración de Flyway de cada servicio, en su esquema. `outbox_event` solo hace falta si publica
y `processed_event` solo si consume.

```sql
CREATE TABLE users.outbox_event (
    id             UUID         PRIMARY KEY,
    aggregate_type VARCHAR(50)  NOT NULL,
    aggregate_id   VARCHAR(50)  NOT NULL,
    event_type     VARCHAR(100) NOT NULL,
    event_version  INT          NOT NULL DEFAULT 1,
    routing_key    VARCHAR(150) NOT NULL,
    trace_id       VARCHAR(64),
    payload        JSONB        NOT NULL,
    occurred_at    TIMESTAMPTZ  NOT NULL,
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT now(),
    published_at   TIMESTAMPTZ,
    attempts       INT          NOT NULL DEFAULT 0,
    last_error     VARCHAR(500)
);
CREATE INDEX ix_outbox_event_pending ON users.outbox_event (created_at) WHERE published_at IS NULL;

CREATE TABLE users.processed_event (
    event_id     UUID         NOT NULL,
    consumer     VARCHAR(100) NOT NULL,
    processed_at TIMESTAMPTZ  NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, consumer)
);
```

## 3. Publicar un evento

Declarar el evento y sus datos en el servicio que lo publica:

```java
/** Solo los datos personales que necesita el consumidor. */
public record CuentaRegistrada(long cuentaId, String correo) {

    public static final TipoEvento<CuentaRegistrada> TIPO = new TipoEvento<>(
            "CuentaRegistrada",
            1,
            "users.cuenta.registrada",
            CuentaRegistrada.class);
}
```

Registrarlo dentro de la transacción del cambio de negocio:

```java
@Component
@RequiredArgsConstructor
public class RegistrarCiudadanoTransaccion {

    private final IUsuarioRepository usuarios;
    private final RegistroOutbox outbox;
    private final Clock reloj;

    @Transactional
    public RegistrarCiudadanoResult registrar(...) {
        Usuario usuario = usuarios.guardar(...);
        outbox.registrar(
                CuentaRegistrada.TIPO,
                usuario.id(),
                reloj.instant(),
                new CuentaRegistrada(usuario.id(), usuario.correo()));
        return RegistrarCiudadanoResult.desde(usuario);
    }
}
```

- La llave es `{productor}.{agregado}.{acción}`. El productor debe coincidir con `eventos.servicio`.
- `registrar` falla si no hay una transacción activa o si el evento pertenece a otro servicio.
- `PublicadorOutbox` lo envía cada segundo y lo marca como publicado solo cuando RabbitMQ lo confirma.

## 4. Consumir un evento

El consumidor declara el mismo nombre, versión y llave, con su propio record. Solo incluye los campos que
usa: los demás se ignoran. Un bean por evento:

```java
@Component
@RequiredArgsConstructor
class CuentaRegistradaManejador implements ManejadorEvento<CuentaRegistrada> {

    private final RegistrarNotificacionUseCase registrar;

    @Override
    public TipoEvento<CuentaRegistrada> tipo() {
        return CuentaRegistrada.TIPO;
    }

    @Override
    public void manejar(SobreEvento<CuentaRegistrada> evento) {
        registrar.ejecutar(...);
    }
}
```

No hay que escribir `@RabbitListener` ni declarar colas. Por cada productor, la librería crea la cola
`{servicio}.{productor}.q`, enlazada solo a los eventos con manejador, y su DLQ `{servicio}.{productor}.dlq`.

| Situación | Resultado |
|---|---|
| Evento repetido | Se ignora sin llamar al manejador |
| El manejador lanza cualquier excepción | Se revierte todo y se reintenta; al agotarse, va a la DLQ |
| El manejador lanza `NonRecoverableEventException` | Se revierte y va directo a la DLQ |
| JSON inválido, otra versión o evento sin manejador | Directo a la DLQ |

### Transacciones

- La librería abre la transacción del consumidor con `TransactionTemplate`. Incluye la inserción en
  `processed_event` y el manejador, así que ambos se confirman o se revierten juntos.
- Un UseCase con `@Transactional` llamado desde el manejador se une a esa transacción.
- El manejador no debe llamar a RENAP, SMTP, MinIO ni a otro servicio. Para enviar un correo, registra la
  notificación y la envía después otro proceso.

## 5. Traza

El filtro HTTP de cada servicio guarda la traza en el MDC con la clave `traceId`. La librería la copia al
evento, y al consumirlo la vuelve a fijar, de modo que aparece en los logs de ambos servicios.

## 6. Publicarla en JitPack

1. Subir los cambios a `main`; el repositorio debe ser público.
2. Crear el tag: `git tag v1.0.0 && git push origin v1.0.0`.
3. Abrir `https://jitpack.io/#luisbaquiax/EventsElectionsGt` y pulsar **Get it** en `v1.0.0`. La primera
   compilación tarda unos minutos; el *Log* muestra el resultado.
4. Un tag publicado no se modifica. Para corregir algo, publicar `v1.0.1` y cambiar la versión en los servicios.
5. Antes de la entrega, comprobar que JitPack ya compiló la versión que usan los servicios.

Para probar sin JitPack: `sh ./mvnw install -DskipTests`. Usa las mismas coordenadas, pero solo sirve en
el equipo local: Docker no ve ese repositorio.

## 7. Pruebas

```bash
sh ./mvnw test    # necesita Docker
```

`OutboxYConsumoTest` recorre el camino completo con PostgreSQL y RabbitMQ reales: publicación con traza,
evento repetido, reversión, reintentos, DLQ y evento sin cola. `ContratoEventosTest` cubre el sobre.

## 8. Límites conocidos

- **Al menos una vez:** un evento puede repetirse. `processed_event` evita el segundo efecto.
- **Orden:** los eventos salen en el orden de `outbox_event` y cada cola tiene un solo consumidor. Un evento
  que se reintenta o termina en la DLQ no detiene a los siguientes, y con varias instancias del mismo servicio
  el orden no se garantiza. No hay orden entre eventos de productores distintos.
- **Un fallo detiene los siguientes:** si un evento no se puede publicar, los posteriores esperan. Así se
  conserva el orden.
- **Evento sin cola:** queda pendiente hasta que exista alguna. Si tiene varios consumidores, basta la cola de
  uno para darlo por publicado: cada consumidor debe arrancar al menos una vez antes de publicar.
- **Transacción abierta durante el envío:** `PublicadorOutbox` espera a RabbitMQ con la transacción abierta para
  que dos instancias no publiquen la misma fila. El lote y la espera limitan su duración.

## Diferencias con la librería de TransportesGT

| TransportesGT | Aquí |
|---|---|
| Incluye los datos de todos los eventos | Cada servicio declara los suyos |
| Marca publicado sin esperar a RabbitMQ | Espera la confirmación y que alguna cola lo reciba |
| Ids de agregado `UUID` | Cualquier id, guardado como texto |
| Tablas `outbox_evento` y `evento_procesado` | `outbox_event` y `processed_event`, en el esquema del servicio |
| Ignora un evento sin manejador | Lo envía a la DLQ |
