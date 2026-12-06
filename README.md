# @nevi-dev/Ellen-Bails

Fork de [Baileys](https://github.com/WhiskeySockets/Baileys) pensado para un problema muy concreto: **el bot se queda "conectado" pero deja de recibir mensajes** hasta que alguien reinicia el proceso a mano. A eso se le suma **caché inteligente** para bajar la latencia y la cantidad de IQs, y un montón de protecciones para que la sesión no se caiga de la nada.

Es un reemplazo directo: la API es la de Baileys (`makeWASocket`, `sock.sendMessage`, `sock.ev.on(...)`, etc.). Solo se agregan cosas en `sock.ellen`.

```bash
npm install github:nevi-dev/Ellen-Bails
```

```js
import makeWASocket from '@nevi-dev/Ellen-Bails'

const sock = makeWASocket({
  auth: { creds, keys },
  ellen: { label: 'principal', logger: console },
})
```

---

## 1. El problema que arregla

El keepalive de Baileys solo cierra la conexión si **no llega absolutamente nada** en `keepAliveIntervalMs + 5s`. Pero el ACK del `iq` de ping cuenta como "algo":

- el socket responde pings → Baileys cree que está sano;
- el pipeline de la aplicación (mensajes, recibos, notificaciones) puede estar muerto;
- resultado: horas con el bot "en línea" y sin entregar un solo mensaje.

A esto se suman dos formas más de quedar mudo sin que salte ningún error:

1. **Handshake colgado**: el socket nunca llega a `open` ni a `close`. Los reintentos se quedan esperando y el bot queda muerto en silencio.
2. **Event loop tapado**: si cuatro tareas lentas (descargas, IA, APIs externas) se cuelgan, la cola de mensajes deja de avanzar aunque el socket esté perfecto.

Ellen-Bails ataca las tres desde el lado del paquete, y deja ganchos (`sock.ellen.health`) para que el bot también vigile su propio proceso.

## 2. Caché inteligente (`lib/ellen/cache.js`)

`SmartCache` es una LRU acotada con:

- **TTL por entrada** (fresco) y **ventana stale** opcional (se sirve al instante y se revalida en segundo plano);
- **single-flight**: si cinco comandos piden el mismo grupo a la vez, se hace **una** consulta al servidor y los cinco reciben la misma promesa;
- **TTL dinámico** según el valor (por ejemplo "no tiene foto" se recuerda 2 minutos y una foto real 10);
- **invalidación por prefijo** y por evento de grupo;
- **métricas** (`hits`, `staleHits`, `misses`, `coalesced`, `hitRate`).

Lo que se cachea automáticamente:

| Llamada | TTL | Invalidación |
| --- | --- | --- |
| `groupMetadata(jid)` | 90 s, **sin** ventana stale | `groups.update`, `group-participants.update`, `groups.upsert` |
| `groupFetchAllParticipating()` | 60 s | TTL |
| `communityMetadata(jid)` | 120 s | TTL |
| `profilePictureUrl(jid, type)` | 10 min (negativos 2 min) | TTL |
| `onWhatsApp(...números)` | 6 h | TTL |

**Por qué `groupMetadata` no sirve datos viejos:** si un grupo promueve a alguien y la caché devolviera la lista anterior, el bot contestaría "no eres admin" a un admin recién puesto. Con TTL corto + single-flight se mantiene la ganancia de milisegundos sin mentir. Además existe `refreshGroup` para pedir el dato en vivo:

```js
const meta = await sock.ellen.refreshGroup('123@g.us') // salta la caché
```

## 3. Watchdog del stream (`lib/ellen/health.js`)

Se instala solo y vigila cada 20 s:

- **actividad real de aplicación**: frames `message`, `receipt`, `presence`, `notification`, `ib`, `call`. Los `iq` (pings) **no** cuentan como actividad;
- **ping propio cada 60 s** (`iq w:p`): mide el RTT real y detecta el stream muerto antes de que el servidor lo recicle. Tres fallos seguidos → recicla el socket;
- **sonda profunda** tras `silentThresholdMs` (12 min) sin actividad de aplicación: consulta `encrypt/digest`, que obliga al servidor a responder por el pipeline de aplicación. Dos fallos seguidos → `sock.end()` con `connectionLost`, la sesión **no** se borra;
- **handshake colgado**: si el socket está registrado y no llegó a `open` en 3 min, lo cierra para que el cliente reconecte;
- **websocket cerrado sin evento**: si el ws está cerrado y no llegó `connection.update`, lo detecta igual;
- **lag del event loop**: mide el retraso de su propio intervalo y avisa cuando el proceso se bloquea;
- **cooldown** de 5 min entre reciclados para no entrar en un bucle de reconexiones.

Los mensajes de la sonda no son ruido: cada `iq` sin respuesta queda en el log con el tiempo de silencio, para poder diagnosticar después.

## 4. API extra: `sock.ellen`

```js
sock.ellen.version        // '7.1.0-ellen.1'
sock.ellen.cache          // { group, participating, pfp, exists, community }
sock.ellen.health         // instancia de StreamHealth
sock.ellen.refreshGroup   // (jid) => metadata fresca sin caché
sock.ellen.stats()        // snapshot listo para logs o para un comando
```

Ejemplo de `stats()`:

```json
{
  "version": "7.1.0-ellen.1",
  "caches": {
    "group": { "size": 12, "hits": 40, "misses": 3, "hitRate": 93.4 },
    "pfp": { "size": 3, "hitRate": 100 }
  },
  "health": {
    "idleMs": 45000,
    "probes": 3, "probesOk": 3,
    "reconnects": 1, "lastReconnectReason": "sin datos de aplicación hace 781s",
    "ping": { "lastMs": 34, "failures": 0 },
    "latency": { "p50": 24, "p95": 318 }
  }
}
```

Con eso se puede armar un comando de diagnóstico sin exponer nada sensible (versión, ping, estado del socket, silencio, sondas, caché, RAM).

## 5. Configuración

Todo es opt-out. Valores por defecto y cómo cambiarlos:

```js
makeWASocket({
  // ...
  ellen: {
    label: 'principal',      // prefijo en los logs
    logger: console,         // logger estilo pino (info/warn/error/debug)
    cache: false,            // desactiva toda la caché
    health: {
      tickMs: 20_000,
      silentThresholdMs: 12 * 60_000,
      probeTimeoutMs: 15_000,
      maxProbeFailures: 2,
      reconnectCooldownMs: 5 * 60_000,
      keepAlivePingMs: 60_000,
      openTimeoutMs: 180_000,
      maxPingFailures: 3,
    },
  },
})
```

`ellen: false` desactiva el fork por completo y deja el Baileys de siempre.

## 6. Qué NO hace

- No reemplaza la lógica de reconexión de tu bot: si tu proceso deja de programar reintentos, esto no lo arregla. (En `ellen-final` hay además un watchdog a nivel de proceso que cubre ese caso.)
- No recupera mensajes que WhatsApp decidió no entregar (por ejemplo, si el servidor cortó el stream antes de que la sonda lo detectara).
- No evita los cierres normales del servidor (500/408/428): esos existen y son del lado de WhatsApp. Lo que hace es que el cliente vuelva **en segundos** en lugar de quedarse mudo, y que nunca se quede "abierto" sin recibir.

## 7. Compatibilidad

- Node.js >= 20 (probado en Node 26).
- La API pública es la de Baileys; `lib/` corresponde al runtime `7.0.0-rc14`, que es el que usa `ellen-final` en producción. El fork mantiene su propia versión (`7.1.0-ellen.1`).
- Requiere las dependencias nativas normales de Baileys (`whatsapp-rust-bridge`, `libsignal`, `ws`, `pino`…), ya declaradas en `package.json`.

## 8. Créditos y licencia

Fork de **Baileys** de [WhiskeySockets](https://github.com/WhiskeySockets/Baileys) / Rajeh Taher, bajo licencia MIT. Las mejoras de caché, watchdog y las protecciones de estabilidad son de [nevi-dev](https://github.com/nevi-dev).
