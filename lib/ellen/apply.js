import { SmartCache } from './cache.js'
import { StreamHealth } from './health.js'

export const ELLEN_BAILS_VERSION = '7.1.0-ellen.1'

const SIX_HOURS = 6 * 60 * 60_000
const HALF_HOUR = 30 * 60_000

/**
 * Instala el núcleo de Ellen-Bails en un socket ya construido.
 *
 * - caché inteligente para las llamadas "calientes" (metadata de grupo, foto de
 *   perfil, onWhatsApp, comunidades): menos IQs, menos ms, menos rate-limit
 * - watchdog de salud del stream (el arreglo de "conectado pero sin mensajes")
 * - métricas de latencia de las consultas
 *
 * Todo es opt-out: `makeWASocket({ ellen: false })` lo desactiva, y
 * `ellen: { cache: false }` / `ellen: { health: false }` desactiva por partes.
 */
export const installEllenImprovements = (sock, config = {}) => {
	if (!sock || sock.__ellenInstalled) return sock
	const ellen = config.ellen === false ? false : (config.ellen || {})
	if (ellen === false) return sock
	sock.__ellenInstalled = true

	const logger = ellen.logger || config.logger
	const cacheOpts = ellen.cache || {}
	const healthOpts = ellen.health || {}
	const label = ellen.label || 'ellen'

	const caches = {
		group: new SmartCache({ name: 'group', max: 500, ttl: 90_000, staleTtl: 90_000, logger }),
		participating: new SmartCache({ name: 'participating', max: 4, ttl: 60_000, staleTtl: 60_000, logger }),
		pfp: new SmartCache({ name: 'pfp', max: 800, ttl: 10 * 60_000, staleTtl: HALF_HOUR, logger }),
		exists: new SmartCache({ name: 'exists', max: 2000, ttl: SIX_HOURS, staleTtl: SIX_HOURS, logger }),
		community: new SmartCache({ name: 'community', max: 200, ttl: 120_000, staleTtl: 120_000, logger }),
	}

	let groupApi = null
	if (cacheOpts !== false) {
		groupApi = wrapGroupMetadata(sock, caches, cacheOpts)
		wrapProfilePicture(sock, caches, cacheOpts)
		wrapOnWhatsApp(sock, caches, cacheOpts)
	}

	const health = new StreamHealth(sock, { logger, label, ...(healthOpts === false ? { tickMs: 1e12 } : healthOpts) })
	health.logger = healthOpts.logger || logger

	// métricas de latencia de las consultas
	if (healthOpts !== false) {
		const originalQuery = sock.query?.bind(sock)
		if (originalQuery) {
			sock.query = async (node, timeoutMs) => {
				const start = Date.now()
				try {
					return await originalQuery(node, timeoutMs)
				} finally {
					health.recordLatency(Date.now() - start)
				}
			}
			// el watchdog usa el query instrumentado
			health.sock = sock
		}
		try {
			health.start()
		} catch (err) {
			logger?.debug?.({ err }, '[ellen-bails] no se pudo arrancar el watchdog')
		}
	}

	sock.ellen = {
		version: ELLEN_BAILS_VERSION,
		cache: caches,
		health,
		// lectura sin caché (se usa cuando la caché podría estar desfasada, ej:
		// acaban de promover a alguien y el mensaje llega antes que el evento)
		refreshGroup: groupApi?.refresh,
		stats: () => ({
			version: ELLEN_BAILS_VERSION,
			caches: Object.fromEntries(Object.entries(caches).map(([k, c]) => [k, c.snapshot()])),
			health: health.snapshot(),
		}),
	}

	// el watchdog muere con la conexión
	const originalEnd = sock.end
	if (typeof originalEnd === 'function') {
		sock.end = async (error) => {
			try {
				health.stop()
			} catch {}
			return originalEnd(error)
		}
	}

	return sock
}

function wrapGroupMetadata(sock, caches, cacheOpts) {
	const original = sock.groupMetadata?.bind(sock)
	if (!original) return null
	const ttl = cacheOpts.groupTtlMs || 90_000
	// Sin ventana "stale" a propósito: servir metadata vieja de un grupo puede
	// hacer que un admin recién promovido figure como no-admin o que falten
	// participantes. Con TTL corto y single-flight la ganancia de ms se mantiene.
	sock.groupMetadata = async (jid, opts = {}) => {
		const key = String(jid)
		return caches.group.wrap(key, () => original(jid), {
			ttl,
			staleTtl: 0,
			force: !!opts?.fresh,
		})
	}
	// Refresco explícito: salta la caché, trae del servidor y deja el valor nuevo
	// cacheado. Devuelve el valor fresco.
	const refresh = async (jid) => {
		const key = String(jid)
		caches.group.del(key)
		return caches.group.wrap(key, () => original(jid), { ttl, staleTtl: 0, force: true })
	}
	// invalidación inmediata cuando el grupo cambia
	const invalidate = (id) => {
		if (!id) return
		const raw = String(id)
		caches.group.del(raw)
		if (!raw.includes('@')) caches.group.del(`${raw}@g.us`)
	}
	sock.ev?.on?.('groups.update', (updates) => {
		for (const u of updates || []) invalidate(u?.id)
	})
	sock.ev?.on?.('group-participants.update', ({ id } = {}) => invalidate(id))
	sock.ev?.on?.('groups.upsert', (groups) => {
		for (const g of groups || []) invalidate(g?.id)
	})
	sock.ev?.on?.('group.update', (u) => invalidate(u?.id))
	// metadata de comunidades y listado completo, también cacheados
	const originalCommunity = sock.communityMetadata?.bind(sock)
	if (originalCommunity) {
		sock.communityMetadata = async (jid) =>
			caches.community.wrap(String(jid), () => originalCommunity(jid), { ttl: 120_000, staleTtl: 120_000 })
	}
	const originalParticipating = sock.groupFetchAllParticipating?.bind(sock)
	if (originalParticipating) {
		sock.groupFetchAllParticipating = async () =>
			caches.participating.wrap('all', () => originalParticipating(), { ttl: 60_000, staleTtl: 60_000 })
	}
	return { refresh }
}

function wrapProfilePicture(sock, caches, cacheOpts) {
	const original = sock.profilePictureUrl?.bind(sock)
	if (!original) return
	const ttl = cacheOpts.pfpTtlMs || 10 * 60_000
	sock.profilePictureUrl = async (jid, type = 'preview', timeoutMs) =>
		caches.pfp.wrap(`${jid}|${type}`, () => original(jid, type, timeoutMs), {
			ttl,
			staleTtl: HALF_HOUR,
			// "no tiene foto" se recuerda menos tiempo que una foto real
			ttlFor: (value) => (value ? ttl : 120_000),
		})
}

function wrapOnWhatsApp(sock, caches, cacheOpts) {
	const original = sock.onWhatsApp?.bind(sock)
	if (!original) return
	const ttl = cacheOpts.onWhatsAppTtlMs || SIX_HOURS
	sock.onWhatsApp = async (...numbers) => {
		if (!numbers.length) return original(...numbers)
		const key = [...numbers].map(String).sort().join(',')
		return caches.exists.wrap(key, () => original(...numbers), { ttl, staleTtl: SIX_HOURS })
	}
}

export default installEllenImprovements
