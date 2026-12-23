<p align="center">
  <img src="assets/banner.jpg" alt="A brass periscope rising above a sea-green ocean, looking over a chain of glowing blocks" width="100%">
  <br><img src="assets/banner.svg" alt="Periscope — See the ledger through your own node." width="100%">
</p>

<p align="center">
  <img alt="Licencia: Apache-2.0" src="https://img.shields.io/badge/license-Apache--2.0-0F4C45">
  <img alt="Rust 1.92" src="https://img.shields.io/badge/rust-1.92-D4A537">
  <img alt="Red: Stokenet" src="https://img.shields.io/badge/network-Stokenet-3FA48F">
</p>

<p align="center">
  <b>Mira el ledger a través de tu propio nodo.</b><br>
  <a href="README.md">English</a> · <a href="docs/design.md">Notas de diseño (en inglés)</a> · <a href="#nombre">Por qué «Periscope»</a>
</p>

---

Casi todos los bots, vigilantes y backends de dApps de Radix miran el ledger por la misma ventana: un único Gateway
público. Cuando esa ventana se empaña, va lenta o se cierra, se quedan ciegos todos a la vez, y un vigilante que
comprueba el trabajo de otro acaba leyendo la verdad de una fuente que no controla. **Periscope** te da tu propia
línea de visión. Es un Gateway ligero de Radix que se ejecuta junto a tu nodo completo, sirve un subconjunto de la
[Gateway API de Radix](https://github.com/radixdlt/babylon-gateway) a partir de la Core API del nodo e indexa solo los
componentes que te interesan. Tu cliente cambia la URL base y nada más.

## Qué es

Un único binario en Rust, sin base de datos, que funciona encima de un nodo completo de Radix (`babylon-node`):

- lee todas las transacciones confirmadas del stream de la **Core API** del nodo;
- se queda solo con las transacciones cuyos eventos emiten **tus componentes** (o entidades suyas, como sus bóvedas) y
  las guarda ya en el formato JSON del Gateway, con los eventos descodificados según su esquema en el ledger;
- responde a los endpoints de la Gateway API que necesita un bot o el backend de una dApp, con las mismas peticiones y
  respuestas, de modo que a un cliente existente le basta con cambiar la URL base.

No sustituye al Gateway completo. Cubre un subconjunto elegido a propósito y rechaza todo lo demás, y lo dice.

## Por qué

- **Sin un único punto de fallo.** Casi todos los clientes de Radix dependen de un solo Gateway público. Su
  financiación y su continuidad no están garantizadas, y cuando va lento o se cae, se paran con él todos los clientes
  que dependen de él.
- **Fuentes independientes.** Un vigilante, un árbitro o un bot que comprueba lo que hace otro necesita una fuente de
  verdad distinta de la que vigila. Tu propio nodo más Periscope te la da.
- **Latencia y control.** El índice vive junto a tu nodo; tú decides qué se indexa, cuánto se guarda y cuándo se
  actualiza.

No hemos encontrado ningún Gateway ligero publicado para Radix. El Gateway oficial indexa el ledger entero
(PostgreSQL y varios servicios): mucho barco que mantener a flote para quien solo sigue unos pocos componentes.

## Para qué sirve

Para bots, vigilantes, oráculos, *keepers* y backends de dApps que siguen **unos pocos componentes** y necesitan leer
sus eventos, enviar transacciones y consultar su estado sin depender de un servicio de terceros.

Periscope nació como fuente de datos de un nodo de inferencia fuera de la cadena y de su vigilante, en un proyecto de
investigación en Stokenet, y después se hizo genérico.

## Cómo funciona

```mermaid
flowchart LR
    subgraph node["Tu nodo completo (babylon-node, Docker)"]
        core["Core API :3333<br/>/stream/transactions<br/>/transaction/*, /lts/*"]
        engine["Engine State API :3336<br/>esquemas, info de entidades,<br/>metadatos, código de paquetes"]
    end
    subgraph psc["Periscope"]
        idx["Indexador<br/>filtro por emisor global,<br/>SBOR → JSON del Gateway"]
        store[("index.jsonl<br/>cursor.json")]
        api["API HTTP :5208<br/>subconjunto de la Gateway API"]
        chk["Comprobador cruzado<br/>y sonda de latencia"]
    end
    pub["Gateway público"]
    client["Tu bot / vigilante / dApp<br/>GATEWAY=http://127.0.0.1:5208"]

    core -- "transacciones confirmadas" --> idx
    engine -- "esquemas, entidades raíz" --> idx
    idx --> store
    store --> api
    core -- "envío, estado, recibo, saldos" --> api
    engine -- "metadatos, detalles" --> api
    api <--> client
    store --> chk
    pub -- "mismas consultas" --> chk
```

1. El **indexador** recorre `/core/stream/transactions` en lotes de 1.000, sigue la época y la ronda con las
   transacciones de cambio de ronda y resuelve el **emisor global** de cada evento (una entidad interna, como una
   bóveda, se asigna a su componente raíz a través de la Engine State API). Así reproduce el filtro
   `event_global_emitters_filter` del Gateway.
2. La Core API da los eventos en SBOR sin esquema. El indexador pide el esquema del paquete por su hash (con caché) y
   serializa cada evento como **JSON programático con nombres de tipo y de campo**, que es lo que devuelve el Gateway.
3. Las transacciones indexadas se añaden a `data/index.jsonl`, y la posición de lectura se guarda en
   `data/cursor.json`. Al reiniciar se recarga el índice; si han cambiado los componentes o la versión inicial, se
   vuelve a leer el stream.
4. La **API HTTP** sirve los streams desde el índice y reenvía al nodo el envío, el estado, los recibos, los saldos y
   los metadatos, traducidos al formato del Gateway.
5. El **comprobador cruzado**, opcional, compara cada minuto y componente a componente su stream con el del Gateway
   público (campos de la transacción y eventos completos), y una **sonda de latencia** anota cuándo tuvo cada fuente
   cada transacción. Es la segunda marcación sobre el mismo blanco: así Periscope se mantiene honesto.

Más detalle en [docs/design.md](docs/design.md).

## Resultados

Medido en Stokenet con `babylon-node` v1.4.0.0 en un portátil (i7-7700HQ, 8 hilos, 23 GB de RAM, WSL2 y Docker). Las
pruebas se hicieron con el nombre anterior del proyecto, `gateway-lite`; el comportamiento es el mismo.

| Prueba | Resultado |
|---|---|
| Comprobación cruzada continua con el Gateway público (12 componentes de terceros y el faucet, versiones de estado 1 a 3.488.438) | **2.657 transacciones comparadas, 0 diferencias** (campos de la transacción, estado del recibo y eventos completos) |
| Lectura del stream como lo hace un cliente (Asc, 100 por página, cursor y `at_ledger_state`) | 2.642 transacciones y 4.489 eventos de los componentes, **idénticos**, con el mismo número de páginas |
| `committed-details` y `transaction/status` de 48 transacciones al azar | **48/48 iguales**: campos, `fee_summary`, eventos, `output` (hex), `new_global_entities`, `error_message`, `status` e `intent_status` |
| Tiempo de lectura del stream de 13 componentes | **1,9 s** con Periscope frente a **16,2 s** con el Gateway público (por página: 10-150 ms frente a 150-700 ms) |
| RAM de Periscope | **2 MB** en espera; unos **400 MB** (320-440 MB) con 2.450 transacciones de 13 componentes en memoria |
| Puesta al día del indexador | ~4.000 tx/s con la máquina libre; siempre muy por delante del nodo |
| De punta a punta | Única fuente de datos de un nodo de inferencia fuera de la cadena y de su vigilante en Stokenet: 3 peticiones en vivo enviadas, respondidas y verificadas a través de Periscope, y el informe del nodo idéntico al obtenido con el Gateway público (14/14 peticiones) |

Lee la comparación de 1,9 s frente a 16,2 s por lo que es: **localhost frente a un servicio remoto**. Mide sobre todo
la latencia de red, no una implementación más rápida. En la punta del ledger, donde primero tiene que confirmar el
propio nodo, la ventaja medida fue de unos 0,5 s (mediana de 2,8 s frente a un máximo de 3,3 s desde la marca de
tiempo de la ronda, con solo 9 muestras).

Diferencias encontradas por la comprobación cruzada durante el desarrollo, todas corregidas: la época de las
transacciones de génesis, la época y la ronda que mantiene el Gateway tras la ronda que cierra una época, y un campo
`element_name` que `sbor` 1.4.0 añade a las listas de tipos con nombre y el Gateway no (ver
[docs/design.md](docs/design.md#differences-found-and-fixed)).

## Endpoints

Todos los endpoints del Gateway se llaman con un `POST` JSON, como en la Gateway API.

| Endpoint | Fuente | Notas |
|---|---|---|
| `POST /status/gateway-status` | índice | `ledger_state` es la última versión **indexada** (no la del nodo), para que «punta y luego stream» no pierda ninguna transacción |
| `POST /status/network-configuration` | Core API | `network_id`, `network_name`, `well_known_addresses` |
| `POST /stream/transactions` | índice | `event_global_emitters_filter` es **obligatorio** y solo admite componentes configurados (en AND, como el Gateway); admite `from_ledger_state`, `at_ledger_state`, `cursor`, `order`, `limit_per_page` (≤ 100), `kind_filter` `User`/`All` y `opt_ins.receipt_events` |
| `POST /transaction/submit` | Core API | devuelve `{duplicate}`; los errores del nodo pasan con su código |
| `POST /transaction/status` | Core API | el estado de la Core API traducido a `status` e `intent_status` del Gateway (`PermanentRejection` → `PermanentlyRejected`, `InMempool` → `Pending`, `NotSeen` → `Unknown`…) |
| `POST /transaction/committed-details` | recibo de la Core API | cualquier transacción confirmada, no solo las indexadas; opt-ins `receipt_fee_summary`, `receipt_output`, `receipt_events` (con esquema) y `receipt_state_changes`, que **solo** da `new_global_entities` |
| `POST /state/entity/details` | Core LTS y Engine State API | saldos fungibles de cuentas (`aggregation_level` `Global`), metadatos explícitos (valor `typed`) y `details` de componentes (paquete, blueprint) y de paquetes (hash del código, tipo de VM y código) |
| `GET`/`POST /periscope/health` | Periscope | punta indexada, punta del nodo, retraso, transacciones indexadas, componentes y contadores de la comprobación cruzada. `/lite/health` se mantiene como alias, con la misma respuesta |

**Lo que queda fuera de este subconjunto devuelve 400 a propósito**: un filtro u opt-in no admitido, o un componente
que no se indexa, se rechaza con un mensaje explícito en vez de devolver una lista vacía que parezca correcta. Las
rutas desconocidas devuelven 404.

## Puesta en marcha

Requisitos: Docker, Rust (1.92 o posterior), `openssl` y `sha256sum`, y sitio para un nodo completo (ver
[Requisitos del nodo completo](#requisitos-del-nodo-completo)).

**1. Prepara el directorio del nodo** (clave, contraseña del almacén y génesis):

```bash
./deploy/prepare-node-dir.sh          # crea ~/.periscope/stokenet-node (cámbialo con NODE_DIR)
```

Crea `key/` (700), donde el nodo genera su propia clave al arrancar por primera vez, y `node.env` (600) con una
`RADIX_NODE_KEYSTORE_PASSWORD` aleatoria que nunca se imprime. Después descarga el `genesis.bin` de Stokenet
(669 bytes) como indican las instrucciones para operadores de Stokenet publicadas tras el reinicio de la red del
29-08-2026, ponlo en `~/.periscope/stokenet-node/genesis/` y vuelve a ejecutar el script: comprueba el SHA-256
(`0006347310c9d155fe4d625f1317e86e43bd3a550d2be2b656a2968163f95108`).

**2. Arranca el nodo completo** y espera a que sincronice (horas, ver más abajo):

```bash
./deploy/run-node.sh
curl -s -X POST localhost:3333/core/status/network-status \
  -H 'content-type: application/json' -d '{"network":"stokenet"}' | grep -o '"state_version":[0-9]*' | head -1
```

> **No imprimas nunca los `docker logs` del nodo sin filtrar**: el entrypoint de la imagen escribe su entorno, con la
> contraseña del almacén. Usa, por ejemplo,
> `docker logs --tail 200 periscope-stokenet-node 2>&1 | grep -v -i password`.

**3. Compila:**

```bash
cargo build --release --locked
```

**4. Configura:** copia la plantilla y pon tus componentes; fija `start_state_version` justo antes del despliegue del
más antiguo.

```bash
cp config.example.json config.json
$EDITOR config.json
```

**5. Arráncalo** directamente o en un contenedor:

```bash
./target/release/periscope config.json      # en primer plano
./deploy/run-periscope.sh                   # o en segundo plano, en Docker (red del host)
```

**6. Compruébalo:**

```bash
curl -s localhost:5208/periscope/health
# {"indexed_state_version":…,"node_state_version":…,"lag":0,"started":true,"check":{"differences":0,…},…}
```

**7. Apunta tu cliente a él.** A un cliente que lee la URL base del Gateway de su configuración le basta con:

```bash
GATEWAY=http://127.0.0.1:5208
```

Para comparar tú mismo el stream de un componente y una muestra de transacciones con el Gateway público:

```bash
python3 tools/compare_stream.py http://127.0.0.1:5208 <dirección_del_componente> --from <versión> --sample 5
```

## Configuración

`config.json` (ruta como primer argumento; por defecto, `./config.json`). `config.example.json` es una plantilla
comentada. Las rutas de datos son relativas al fichero de configuración.

| Clave | Por defecto | Significado |
|---|---|---|
| `start_state_version` | obligatoria | Primera versión de estado indexada. Ponla justo antes del despliegue de tu componente más antiguo. Bajarla reconstruye el índice |
| `components` | obligatoria | Direcciones de los componentes: cadenas u objetos `{"address", "name", "probe"}`. `name` es una nota; `probe` (por defecto `true`) incluye el componente en la sonda de latencia. Añadir uno reconstruye el índice |
| `core_api` | `http://127.0.0.1:3333/core` | Core API de tu nodo |
| `engine_state_api` | `http://127.0.0.1:3336/engine-state` | Engine State API de tu nodo |
| `listen` | `127.0.0.1:5208` | Dirección de la API HTTP (mantenla en localhost) |
| `data_dir` | `data` | Índice, cursor y registros |
| `public_gateway` | ninguno | Gateway público para la comprobación cruzada y la sonda de latencia; si falta, se desactivan las dos. Stokenet: `https://stokenet.radixdlt.com` |
| `check_interval_secs` | `60` | Segundos entre rondas de comprobación |

Ficheros en `data_dir`: `index.jsonl` (transacciones indexadas), `cursor.json` (posición, componentes y versión
inicial), `check.jsonl` (rondas y diferencias de la comprobación), `latency.jsonl` (sonda de latencia),
`indexer.jsonl` (eventos y errores del indexador) y `requests.jsonl` (peticiones que fallaron o tardaron más de 2 s).
Al reconstruir el índice, los `index.jsonl` y `cursor.json` anteriores se guardan como `*.before-<ms>`.

Los scripts de despliegue leen estas variables de entorno: `NODE_DIR`, `NODE_CONTAINER`, `LEDGER_VOLUME`,
`NODE_MEMORY`, `NODE_HEAP` (`run-node.sh`), `GW_CONTAINER` y `CONFIG` (`run-periscope.sh`).

**¿Vienes de `gateway-lite`?** Los valores por defecto usan ahora el prefijo `periscope`: directorio del nodo
`~/.periscope/stokenet-node`, contenedores `periscope-stokenet-node` y `periscope`, volumen del ledger
`periscope-stokenet-ledger`. Para conservar un nodo ya sincronizado, apunta los scripts a los nombres antiguos con
`NODE_DIR`, `NODE_CONTAINER`, `LEDGER_VOLUME` y `GW_CONTAINER`. El formato del directorio de datos, el fichero de
configuración y la API no cambian.

## Requisitos del nodo completo

Periscope es diminuto; lo caro es el nodo completo. Medido en Stokenet (`babylon-node` v1.4.0.0, diciembre de 2026):

| | Medido |
|---|---|
| Ledger a sincronizar | ~44,7 M versiones de estado desde el reinicio del 29-08-2026 (la mayoría, rondas vacías) |
| Velocidad | 450-700 tx/s con el portátil libre (i7-7700HQ); 310-410 tx/s con la máquina cargada. Una VPS en la nube (Xeon Skylake 2,0 GHz) hizo ~430 tx/s |
| Tiempo | **~29 h de sincronización activa** en un portátil compartido (unas 18 h estimadas con él libre) |
| Disco | **37-54 GB** en la punta según las compactaciones; máximo de 63 GB durante la sincronización |
| RAM | 1,2 GB al arrancar; 4,6-4,8 GB a los 3 M de versiones (límite del contenedor 12 GB, heap de Java 6 GB) |
| Instantáneas | ninguna para Stokenet: las instrucciones para operadores dicen que no hay instantánea que restaurar |

La sincronización usa **un solo hilo** (`SyncRunner` al 92-100 % de un núcleo): más núcleos no ayudan, solo un núcleo
más rápido. El perfil del nodo de `run-node.sh` activa el índice de ejecución local de transacciones (lo exige el
stream de la Core API) y desactiva el índice de cambios de cuenta y los valores históricos de substates, que
Periscope no necesita.

## Limitaciones

- **Confías en tu propio nodo.** No hay pruebas de inclusión: Periscope sirve lo que dice tu nodo. Es un Gateway
  propio, no un cliente ligero.
- **Solo los componentes configurados.** Los streams de cualquier otra cosa se rechazan. Añadir un componente obliga a
  releer el stream desde `start_state_version` (se hace solo en el siguiente arranque).
- **Subconjunto de la API.** Sin `manifest_classes`, `affected_global_entities` ni otros opt-ins del stream;
  `receipt_state_changes` solo da `new_global_entities`; metadatos solo como `typed` (sin `raw_hex` ni
  `last_updated_at_state_version`).
- **Sin TLS ni autenticación.** Está pensado para escuchar solo en `127.0.0.1`, junto al cliente.
- **Solo Stokenet.** La red está fijada a Stokenet en el código y solo se ha probado ahí.
- El índice vive en memoria (unos 400 MB con 2.450 transacciones): sirve para unos pocos componentes, no para
  componentes muy activos con millones de transacciones.
- Sin puerto P2P entrante, el nodo sincroniza y reenvía transacciones, pero no sirve a otros pares.

## Hoja de ruta

- **Un cliente ligero de verdad:** verificar eventos y estado con pruebas de Merkle servidas por el nodo, para no tener
  que confiar en él. Hace falta que el nodo sirva esas pruebas, y hoy no lo hace.
- **Mainnet**, después de rodarlo lo suficiente en Stokenet.
- **Más endpoints y opt-ins**, según lo que necesiten de verdad los clientes (cambios de substates, más detalles de
  entidades).

## Nombre

Un periscopio deja ver la superficie sin salir del propio casco. Esa es toda la idea: miras el ledger a través de tu
propio nodo, no por la ventana de otro. También es un instrumento estrecho a propósito: enseña aquello a lo que lo
apuntas (tus componentes) y nada más, y no finge ver más de lo que ve. El proyecto se llamó primero `gateway-lite`;
`/lite/health` sigue como alias para que las comprobaciones que ya existen sigan funcionando.

## Licencia

Apache License 2.0. Ver [LICENSE](LICENSE).

## Agradecimientos

- A [Radix](https://www.radixdlt.com/) y al equipo de [babylon-node](https://github.com/radixdlt/babylon-node): el
  nodo completo, sus Core API y Engine State API, y el crate `radix-common`, que descodifica SBOR exactamente como la
  red.
- Al [Gateway de Radix](https://github.com/radixdlt/babylon-gateway), cuya API y comportamiento reproduce este
  proyecto.
