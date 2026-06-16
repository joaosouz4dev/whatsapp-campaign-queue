/**
 * Token bucket simples para limitar a taxa de operacoes por segundo.
 *
 * A ideia: o "balde" comeca cheio com `ratePerSecond` tokens. Cada acquire()
 * consome um token. Os tokens sao repostos continuamente ao longo do tempo,
 * na taxa de `ratePerSecond` por segundo. Quando nao ha token disponivel,
 * acquire() resolve apenas quando o proximo token estiver pronto, o que faz
 * com que o ritmo de envios respeite o rate limit da Cloud API.
 */
export class RateLimiter {
  /**
   * @param {number} ratePerSecond Tokens (operacoes permitidas) por segundo.
   * @param {number} [burst] Capacidade maxima do balde. Por padrao igual a ratePerSecond.
   */
  constructor(ratePerSecond, burst = ratePerSecond) {
    if (!(ratePerSecond > 0)) {
      throw new Error("ratePerSecond deve ser um numero maior que zero");
    }
    this.ratePerSecond = ratePerSecond;
    this.capacity = Math.max(1, burst);
    this.tokens = this.capacity;
    this.lastRefill = now();
  }

  /** Repoe tokens de acordo com o tempo decorrido desde o ultimo refill. */
  _refill() {
    const current = now();
    const elapsedSeconds = (current - this.lastRefill) / 1000;
    if (elapsedSeconds <= 0) return;
    const refill = elapsedSeconds * this.ratePerSecond;
    this.tokens = Math.min(this.capacity, this.tokens + refill);
    this.lastRefill = current;
  }

  /**
   * Aguarda ate que haja um token disponivel e o consome.
   * Resolve respeitando a taxa configurada.
   * @returns {Promise<void>}
   */
  async acquire() {
    this._refill();

    if (this.tokens >= 1) {
      this.tokens -= 1;
      return;
    }

    // Calcula quanto tempo falta para o proximo token ficar pronto.
    const missing = 1 - this.tokens;
    const waitMs = (missing / this.ratePerSecond) * 1000;
    await sleep(waitMs);
    // Repete: apos esperar, ja deve haver token disponivel.
    return this.acquire();
  }
}

function now() {
  return Date.now();
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
}
