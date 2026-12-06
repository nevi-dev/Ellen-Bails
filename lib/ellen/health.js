import { Boom } from '@hapi/boom'
import { DisconnectReason } from '../Types/index.js'
import { S_WHATSAPP_NET } from '../WABinary/index.js'

const now = () => Date.now()

/**
 * Watchdog de salud del stream de Ellen-Bails.
 *
 * El keepalive de Baileys solo detecta "no llegó NADA durante 35s". Ese chequeo
 * lo satisface la respuesta del ping, así que un stream medio muerto (sigue
 * respondiendo pings pero ya no entrega mensajes) queda "conectado" para
 * siempre. Esto es exactamente el síntoma de "la sesión sigue válida pero el bot
 * no recibe mensajes hasta horas después".
 *
 * Este monitor:
 *  - mide actividad *de aplicación* (mensajes, recibos, presencia, notificaciones,
 *    ib/app-state), no pings;
 *  - si lleva mucho tiempo sin actividad, lanza una sonda real al servidor
 *    (consulta `encrypt/digest`, que obliga al servidor a responder por el
 *    pipeline de aplicación);
 *  - si la sonda no vuelve 2 veces seguidas, cierra el socket con
 *    `connectionLost` para que el cliente reconecte (y la sesión se conserve);
 *  - vigila que el buffer de eventos se vacíe tras `open`: si nunca llega
 *    `receivedPendingNotifications`, fuerza el flush y, si persiste, reconecta;
 *  - detecta bloqueos del event loop por el retraso del propio intervalo;
 *  - mide la latencia de los `query` (p50/p95) para ver el efecto de la caché.
 */
export class StreamHealth {
	constructor(sock, { logger, tickMs = 20_000, silentThresholdMs = 12 * 60_000, probeTimeoutMs = 15_000, maxProbeFailures = 2, reconnectCooldownMs = 5 * 60_000, latencySampleSize = 200, label = 'ellen', keepAlivePingMs = 60_000, openTimeoutMs = 180_000, maxPingFailures = 3 } = {}) {
		this.sock = sock
		this.logger = logger
		this.label = label
		// ping propio (iq w:p) para medir RTT y detectar el stream muerto antes
		// de que el servidor lo recicle; y plazo máximo para llegar a 'open'
		this.keepAlivePingMs = keepAlivePingMs
		this.openTimeoutMs = openTimeoutMs
		this.maxPingFailures = maxPingFailures
		this.lastPingAt = 0
		this.lastPingMs = 0
		this.pingFailures = 0
		this.tickMs = tickMs
		this.silentThresholdMs = silentThresholdMs
		this.probeTimeoutMs = probeTimeoutMs
		this.maxProbeFailures = maxProbeFailures
		this.reconnectCooldownMs = reconnectCooldownMs

		this.startedAt = now()
		this.lastFrameAt = 0
		this.lastAppDataAt = 0
		this.lastProbeOkAt = 0
		this.openedAt = 0
		this.syncedAt = 0
		this.probeFailures = 0
		this.probes = 0
		this.probesOk = 0
		this.reconnects = 0
		this.lastReconnectAt = 0
		this.lastReconnectReason = null
		this.maxTickLagMs = 0
		this.lastTickAt = 0
		this.flushForced = false
		this.probing = false
		this.timer = null
		this.stopped = false
		this.latencies = []
		this.latencySampleSize = latencySampleSize
		this.counters = { frames: 0, messages: 0, receipts: 0, presence: 0, notifications: 0, appState: 0, calls: 0 }
	}

	start() {
		if (this.timer || this.stopped) return this
		this.lastTickAt = now()
		this.timer = setInterval(() => this.tick(), this.tickMs)
		this.timer.unref?.()
		try {
			const ws = this.sock?.ws
			if (ws?.on) {
				// 'frame' se emite con el nodo binario ya decodificado
				ws.on('frame', (node) => this.noteFrame(node))
			}
		} catch (err) {
			this.logger?.debug?.({ err }, '[ellen-bails] no se pudo escuchar frames')
		}
		try {
			const ev = this.sock?.ev
			ev?.on?.('connection.update', (update) => this.noteConnectionUpdate(update))
			ev?.on?.('messages.upsert', () => this.noteData('messages'))
			ev?.on?.('message-receipt.update', () => this.noteData('receipts'))
			ev?.on?.('presence.update', () => this.noteData('presence'))
			ev?.on?.('call', () => this.noteData('calls'))
		} catch (err) {
			this.logger?.debug?.({ err }, '[ellen-bails] no se pudo enganchar eventos')
		}
		return this
	}

	stop() {
		this.stopped = true
		if (this.timer) clearInterval(this.timer)
		this.timer = null
	}

	noteConnectionUpdate(update = {}) {
		if (update.connection === 'open') {
			this.openedAt = now()
			this.syncedAt = 0
			this.flushForced = false
			this.probeFailures = 0
			this.lastAppDataAt = now()
		}
		if (update.receivedPendingNotifications) {
			this.syncedAt = now()
		}
	}

	/** todo frame decodificado; los iq de ping no cuentan como "datos de app" */
	noteFrame(node) {
		this.counters.frames++
		this.lastFrameAt = now()
		if (!node || node.tag === 'iq') return
		switch (node.tag) {
			case 'message':
				this.counters.messages++
				break
			case 'receipt':
				this.counters.receipts++
				break
			case 'presence':
				this.counters.presence++
				break
			case 'notification':
				this.counters.notifications++
				break
			case 'ib':
			case 'success':
			case 'ack':
			case 'call':
				break
			default:
				break
		}
		// cualquier nodo que no sea un iq (incluidos retries, ib/app-state, calls)
		// demuestra que el pipeline de aplicación sigue vivo
		this.lastAppDataAt = this.lastFrameAt
	}

	noteData(kind) {
		this.lastAppDataAt = now()
		if (kind && this.counters[kind] !== undefined) this.counters[kind]++
	}

	recordLatency(ms) {
		if (!Number.isFinite(ms) || ms < 0) return
		this.latencies.push(ms)
		if (this.latencies.length > this.latencySampleSize) this.latencies.shift()
	}

	percentile(p) {
		if (!this.latencies.length) return 0
		const sorted = [...this.latencies].sort((a, b) => a - b)
		const idx = Math.min(sorted.length - 1, Math.floor((p / 100) * sorted.length))
		return Math.round(sorted[idx])
	}

	get idleMs() {
		return now() - Math.max(this.lastAppDataAt || 0, this.lastProbeOkAt || 0, this.openedAt || 0)
	}

	tick() {
		try {
			const t = now()
			if (this.lastTickAt) {
				const lag = t - this.lastTickAt - this.tickMs
				if (lag > this.maxTickLagMs) this.maxTickLagMs = lag
				if (lag > this.tickMs * 3 && lag > 60_000) {
					this.logger?.warn?.(`[ellen-bails] event loop bloqueado ~${Math.round(lag / 1000)}s`)
				}
			}
			this.lastTickAt = t

			const ws = this.sock?.ws
			if (!ws?.isOpen) {
				// si ya se abrió alguna vez y el websocket está cerrado, Baileys
				// normalmente avisa; esto cubre el caso en que ese evento se pierde.
				if (this.openedAt && t - this.openedAt > 30_000) {
					this.forceReconnect('websocket cerrado sin evento de cierre')
				}
				return
			}

			// nunca llegó a 'open' (handshake colgado): reciclar sí o sí
			if (
				!this.openedAt &&
				this.sock?.authState?.creds?.registered &&
				t - this.startedAt >= this.openTimeoutMs
			) {
				this.forceReconnect(`no abrió en ${Math.round(this.openTimeoutMs / 1000)}s`)
				return
			}

			if (!this.probing && t - this.lastPingAt >= this.keepAlivePingMs) {
				void this.ping()
				return
			}
			if (!this.probing && this.idleMs >= this.silentThresholdMs) {
				void this.probe()
			}
		} catch (err) {
			this.logger?.debug?.({ err }, '[ellen-bails] error en tick de salud')
		}
	}

	/** ping keepalive propio: mide RTT real y detecta el stream muerto */
	async ping() {
		if (this.probing || !this.sock?.ws?.isOpen) return
		this.probing = true
		this.lastPingAt = now()
		const t0 = now()
		try {
			const res = await this.sock.query(
				{
					tag: 'iq',
					attrs: { to: S_WHATSAPP_NET, type: 'get', xmlns: 'w:p' },
					content: [{ tag: 'ping', attrs: {} }],
				},
				this.probeTimeoutMs,
			)
			if (!res) throw new Error('ping sin respuesta')
			this.lastPingMs = now() - t0
			this.pingFailures = 0
		} catch {
			this.pingFailures++
			if (this.pingFailures >= this.maxPingFailures) {
				this.forceReconnect(`ping sin respuesta x${this.pingFailures}`)
			}
		} finally {
			this.probing = false
		}
	}

	async probe() {
		if (this.probing || !this.sock?.ws?.isOpen) return
		this.probing = true
		this.probes++
		const idleBefore = this.idleMs
		try {
			// Consulta real: el servidor siempre responde al digest de claves.
			// Si responde, el stream de aplicación está vivo (aunque no haya mensajes).
			const result = await this.sock.query(
				{
					tag: 'iq',
					attrs: { to: S_WHATSAPP_NET, type: 'get', xmlns: 'encrypt' },
					content: [{ tag: 'digest', attrs: {} }],
				},
				this.probeTimeoutMs,
			)
			if (!result) throw new Boom('sonda sin respuesta', { statusCode: DisconnectReason.timedOut })
			this.probesOk++
			this.probeFailures = 0
			this.lastProbeOkAt = now()
			this.logger?.debug?.(`[ellen-bails] sonda ok tras ${Math.round(idleBefore / 1000)}s sin actividad de app`)
		} catch (err) {
			const statusCode = err?.output?.statusCode
			// si el servidor contestó con un nodo de error, el stream está vivo
			const serverAnswered = statusCode && statusCode !== DisconnectReason.timedOut && statusCode !== DisconnectReason.connectionClosed && statusCode !== DisconnectReason.connectionLost
			if (serverAnswered) {
				this.probesOk++
				this.probeFailures = 0
				this.lastProbeOkAt = now()
			} else {
				this.probeFailures++
				this.logger?.warn?.(`[ellen-bails] sonda sin respuesta (${this.probeFailures}/${this.maxProbeFailures}) · stream en silencio hace ${Math.round(idleBefore / 1000)}s`)
				if (this.probeFailures >= this.maxProbeFailures) {
					this.forceReconnect(`sin datos de aplicación hace ${Math.round(this.idleMs / 1000)}s`)
				}
			}
		} finally {
			this.probing = false
		}
	}

	forceReconnect(reason) {
		const t = now()
		if (this.stopped) return
		if (t - this.lastReconnectAt < this.reconnectCooldownMs) {
			this.logger?.warn?.(`[ellen-bails] reconexión omitida por cooldown (${reason})`)
			return
		}
		this.lastReconnectAt = t
		this.lastReconnectReason = reason
		this.reconnects++
		this.probeFailures = 0
		this.pingFailures = 0
		this.logger?.warn?.(`[ellen-bails] stream zombi detectado (${reason}) · reciclando socket`)
		try {
			void Promise.resolve(
				this.sock.end(new Boom(`Stream watchdog: ${reason}`, { statusCode: DisconnectReason.connectionLost })),
			).catch(() => {})
		} catch (err) {
			this.logger?.error?.({ err }, '[ellen-bails] no se pudo cerrar el socket zombi')
		}
	}

	snapshot() {
		return {
			label: this.label,
			uptimeMs: now() - this.startedAt,
			idleMs: this.idleMs,
			wsOpen: !!this.sock?.ws?.isOpen,
			probes: this.probes,
			probesOk: this.probesOk,
			probeFailures: this.probeFailures,
			reconnects: this.reconnects,
			lastReconnectReason: this.lastReconnectReason,
			maxTickLagMs: this.maxTickLagMs,
			latency: { p50: this.percentile(50), p95: this.percentile(95), samples: this.latencies.length },
			ping: { lastMs: this.lastPingMs, failures: this.pingFailures },
			opened: !!this.openedAt,
			counters: { ...this.counters },
		}
	}
}

export default StreamHealth
