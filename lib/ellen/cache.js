import { LRUCache } from 'lru-cache'

const now = () => Date.now()

/**
 * Caché inteligente de Ellen-Bails.
 *
 * - LRU acotada (no crece sin control)
 * - TTL por entrada (fresco) + ventana "stale" (se sirve al instante y se
 *   revalida en segundo plano: cero espera para el usuario)
 * - Single-flight: si 5 comandos piden el mismo grupo a la vez, se hace 1 sola
 *   consulta al servidor y los 5 reciben la misma promesa
 * - TTL dinámico según el valor (ej: "no tiene foto" se cachea menos tiempo)
 * - Métricas: hits, stale hits, misses, coalesced, hitRate
 */
export class SmartCache {
	constructor({ name = 'ellen', max = 1000, ttl = 60_000, staleTtl = 5 * 60_000, logger } = {}) {
		this.name = name
		this.logger = logger
		this.defaultTtl = ttl
		this.defaultStaleTtl = staleTtl
		this.store = new LRUCache({ max, ttlAutopurge: false })
		this.pending = new Map()
		this.stats = { hits: 0, staleHits: 0, misses: 0, coalesced: 0, errors: 0, sets: 0 }
	}

	get size() {
		return this.store.size
	}

	/** devuelve solo valores frescos */
	get(key) {
		const entry = this.store.get(key)
		if (!entry) {
			this.stats.misses++
			return undefined
		}
		if (entry.expiresAt > now()) {
			this.stats.hits++
			return entry.value
		}
		this.stats.misses++
		return undefined
	}

	has(key) {
		const entry = this.store.get(key)
		return !!entry && entry.expiresAt > now()
	}

	set(key, value, { ttl, staleTtl } = {}) {
		const expiresAt = now() + (ttl ?? this.defaultTtl)
		this.store.set(
			key,
			{
				value,
				expiresAt,
				staleUntil: expiresAt + (staleTtl ?? this.defaultStaleTtl),
			},
			{ ttl: (ttl ?? this.defaultTtl) + (staleTtl ?? this.defaultStaleTtl) + 1000 },
		)
		this.stats.sets++
		return value
	}

	del(key) {
		this.pending.delete(key)
		return this.store.delete(key)
	}

	clear() {
		this.pending.clear()
		this.store.clear()
	}

	/** borra por prefijo (útil para invalidar `g.us` de un grupo concreto) */
	invalidatePrefix(prefix) {
		for (const key of this.store.keys()) {
			if (key.startsWith(prefix)) this.del(key)
		}
	}

	/**
	 * Devuelve el valor cacheado o lo calcula.
	 * `ttlFor(value)` permite TTL distinto según el resultado.
	 */
	async wrap(key, factory, { ttl, staleTtl, ttlFor, force = false } = {}) {
		if (!force) {
			const entry = this.store.get(key)
			if (entry) {
				if (entry.expiresAt > now()) {
					this.stats.hits++
					return entry.value
				}
				if (entry.staleUntil > now()) {
					this.stats.staleHits++
					// se sirve ya; se revalida en background sin bloquear
					this.refresh(key, factory, { ttl, staleTtl, ttlFor }).catch(() => {})
					return entry.value
				}
			}
		}
		this.stats.misses++
		return this.load(key, factory, { ttl, staleTtl, ttlFor })
	}

	refresh(key, factory, { ttl, staleTtl, ttlFor } = {}) {
		const entry = this.store.get(key)
		if (entry) entry.staleUntil = 0 // evita tormentas de refresh
		return this.load(key, factory, { ttl, staleTtl, ttlFor })
	}

	async load(key, factory, { ttl, staleTtl, ttlFor } = {}) {
		const inFlight = this.pending.get(key)
		if (inFlight) {
			this.stats.coalesced++
			return inFlight
		}
		const run = (async () => {
			try {
				const value = await factory()
				const finalTtl = typeof ttlFor === 'function' ? ttlFor(value) : ttl
				this.set(key, value, { ttl: finalTtl, staleTtl })
				return value
			} catch (err) {
				this.stats.errors++
				throw err
			} finally {
				this.pending.delete(key)
			}
		})()
		this.pending.set(key, run)
		return run
	}

	snapshot() {
		const total = this.stats.hits + this.stats.staleHits + this.stats.misses
		return {
			name: this.name,
			size: this.size,
			...this.stats,
			hitRate: total ? +(100 * (this.stats.hits + this.stats.staleHits) / total).toFixed(1) : 0,
		}
	}
}

export default SmartCache
