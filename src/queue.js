import { RateLimiter } from "./rateLimiter.js";

/**
 * Fila com prioridade em 2 niveis e worker pool com rate limiter.
 *
 * Prioridades:
 *   - "high": mensagens transacionais (passam na frente).
 *   - "low":  mensagens de marketing / campanha (so saem quando nao ha high).
 *
 * Recursos:
 *   - Worker pool com concorrencia configuravel.
 *   - Cada envio passa por um RateLimiter compartilhado (token bucket).
 *   - Retry com backoff exponencial.
 *   - Dead Letter Queue (DLQ) para jobs que esgotaram as tentativas.
 *   - Backpressure: enqueue rejeita quando a fila atinge maxDepth.
 *   - Metricas: depth() e contadores de processados / falhas.
 */
export class CampaignQueue {
  /**
   * @param {object} options
   * @param {(job: any) => Promise<any>} options.handler Funcao que de fato envia a mensagem.
   * @param {number} [options.ratePerSecond] Taxa global de envios por segundo.
   * @param {number} [options.concurrency] Numero de workers simultaneos.
   * @param {number} [options.maxRetries] Tentativas extras por job antes da DLQ.
   * @param {number} [options.baseBackoffMs] Backoff base para o retry exponencial.
   * @param {number} [options.maxDepth] Limite da fila para aplicar backpressure (0 = ilimitado).
   * @param {RateLimiter} [options.rateLimiter] Permite injetar um limiter pronto.
   */
  constructor({
    handler,
    ratePerSecond = 20,
    concurrency = 5,
    maxRetries = 3,
    baseBackoffMs = 200,
    maxDepth = 0,
    rateLimiter,
  }) {
    if (typeof handler !== "function") {
      throw new Error("handler deve ser uma funcao async");
    }
    this.handler = handler;
    this.concurrency = Math.max(1, concurrency);
    this.maxRetries = Math.max(0, maxRetries);
    this.baseBackoffMs = baseBackoffMs;
    this.maxDepth = maxDepth;
    this.rateLimiter = rateLimiter ?? new RateLimiter(ratePerSecond);

    // Duas filas: alta e baixa prioridade.
    this.high = [];
    this.low = [];

    // Dead Letter Queue.
    this.dlq = [];

    // Metricas.
    this.processed = 0;
    this.failed = 0;
    this.retried = 0;

    this.running = false;
    this._workers = [];
  }

  /**
   * Enfileira um job.
   * @param {any} job Conteudo arbitrario (ex.: { to, template, ... }).
   * @param {"high"|"low"} [priority]
   * @returns {boolean} true se aceito; false se rejeitado por backpressure.
   */
  enqueue(job, priority = "low") {
    if (this.maxDepth > 0 && this.depth() >= this.maxDepth) {
      // Backpressure: sinaliza ao produtor que deve desacelerar.
      return false;
    }
    const entry = { job, priority, attempts: 0 };
    if (priority === "high") {
      this.high.push(entry);
    } else {
      this.low.push(entry);
    }
    return true;
  }

  /** Profundidade atual (high + low). */
  depth() {
    return this.high.length + this.low.length;
  }

  /** Remove o proximo item respeitando a prioridade. */
  _next() {
    if (this.high.length > 0) return this.high.shift();
    if (this.low.length > 0) return this.low.shift();
    return null;
  }

  /** Inicia o worker pool. */
  start() {
    if (this.running) return;
    this.running = true;
    this._workers = [];
    for (let i = 0; i < this.concurrency; i += 1) {
      this._workers.push(this._worker(i));
    }
  }

  /** Sinaliza parada e aguarda os workers drenarem o que estiver em andamento. */
  async stop() {
    this.running = false;
    await Promise.all(this._workers);
    this._workers = [];
  }

  /**
   * Aguarda a fila esvaziar completamente (e os workers ficarem ociosos).
   * Util em scripts / demos.
   */
  async drain() {
    while (this.depth() > 0) {
      await sleep(25);
    }
    // Da uma folga para o ultimo job em voo concluir.
    await sleep(this.baseBackoffMs);
  }

  async _worker(id) {
    while (this.running) {
      const entry = this._next();
      if (!entry) {
        // Fila vazia no momento: pequena espera para nao ocupar a CPU.
        await sleep(15);
        continue;
      }

      // Respeita o rate limit global antes de cada envio.
      await this.rateLimiter.acquire();

      try {
        await this.handler(entry.job);
        this.processed += 1;
      } catch (err) {
        await this._handleFailure(entry, err);
      }
    }
  }

  async _handleFailure(entry, err) {
    if (entry.attempts < this.maxRetries) {
      entry.attempts += 1;
      this.retried += 1;
      // Backoff exponencial com jitter leve.
      const backoff =
        this.baseBackoffMs * 2 ** (entry.attempts - 1) +
        Math.floor(Math.random() * 50);
      await sleep(backoff);
      // Reenfileira mantendo a prioridade original.
      if (entry.priority === "high") {
        this.high.push(entry);
      } else {
        this.low.push(entry);
      }
    } else {
      // Esgotou as tentativas: vai para a DLQ.
      this.failed += 1;
      this.dlq.push({
        job: entry.job,
        priority: entry.priority,
        attempts: entry.attempts,
        error: err?.message ?? String(err),
      });
    }
  }

  /** Snapshot das metricas. */
  metrics() {
    return {
      depth: this.depth(),
      high: this.high.length,
      low: this.low.length,
      processed: this.processed,
      retried: this.retried,
      failed: this.failed,
      dlq: this.dlq.length,
    };
  }
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, Math.max(0, ms)));
}
