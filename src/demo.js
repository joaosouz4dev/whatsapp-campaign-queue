import { CampaignQueue } from "./queue.js";

/**
 * Demo: enfileira um mix de mensagens transacionais (high) e de marketing (low),
 * inicia o worker pool e loga o progresso, mostrando o throughput limitado pelo
 * rate limiter.
 *
 * O "envio" e simulado: a funcao fakeSend apenas espera alguns ms, entao roda
 * sem credenciais reais da Cloud API.
 */

const MESSAGES_PER_SECOND = Number(process.env.MESSAGES_PER_SECOND ?? 10);
const TOTAL_LOW = 60; // marketing / campanha
const TOTAL_HIGH = 8; // transacional
const CONCURRENCY = 4;

// Falha proposital em ~8% dos envios para exercitar retry + DLQ.
const FAILURE_RATE = 0.08;

/** Simula o envio para a WhatsApp Cloud API. */
async function fakeSend(job) {
  const latency = 40 + Math.floor(Math.random() * 80);
  await sleep(latency);
  if (Math.random() < FAILURE_RATE) {
    throw new Error(`falha temporaria ao enviar para ${job.to}`);
  }
  return { id: `wamid.fake.${job.id}` };
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function main() {
  console.log("WhatsApp Campaign Queue - demo");
  console.log(
    `rate limit: ${MESSAGES_PER_SECOND} msg/s | concorrencia: ${CONCURRENCY} workers`
  );
  console.log("");

  const queue = new CampaignQueue({
    handler: fakeSend,
    ratePerSecond: MESSAGES_PER_SECOND,
    concurrency: CONCURRENCY,
    maxRetries: 3,
    baseBackoffMs: 150,
    maxDepth: 0,
  });

  // Enfileira marketing (low).
  for (let i = 0; i < TOTAL_LOW; i += 1) {
    queue.enqueue(
      { id: `mkt-${i}`, to: `+5511900000${String(i).padStart(3, "0")}`, kind: "marketing" },
      "low"
    );
  }

  // Enfileira transacional (high). Entram depois, mas devem sair na frente.
  for (let i = 0; i < TOTAL_HIGH; i += 1) {
    queue.enqueue(
      { id: `tx-${i}`, to: `+5511980000${String(i).padStart(3, "0")}`, kind: "transacional" },
      "high"
    );
  }

  const total = TOTAL_LOW + TOTAL_HIGH;
  console.log(`enfileiradas ${total} mensagens (${TOTAL_HIGH} high, ${TOTAL_LOW} low)`);
  console.log("");

  const startedAt = Date.now();
  queue.start();

  // Loga progresso periodicamente.
  const ticker = setInterval(() => {
    const m = queue.metrics();
    const elapsed = (Date.now() - startedAt) / 1000;
    const throughput = elapsed > 0 ? (m.processed / elapsed).toFixed(1) : "0.0";
    console.log(
      `t=${elapsed.toFixed(1)}s | profundidade=${m.depth} (high=${m.high} low=${m.low}) | ` +
        `processadas=${m.processed} | retried=${m.retried} | dlq=${m.dlq} | ` +
        `throughput=${throughput} msg/s`
    );
  }, 500);

  await queue.drain();
  await queue.stop();
  clearInterval(ticker);

  const elapsed = (Date.now() - startedAt) / 1000;
  const m = queue.metrics();
  console.log("");
  console.log("concluido");
  console.log(
    `tempo total: ${elapsed.toFixed(2)}s | processadas: ${m.processed} | ` +
      `falhas finais (DLQ): ${m.dlq}`
  );
  console.log(
    `throughput medio: ${(m.processed / elapsed).toFixed(1)} msg/s ` +
      `(teto configurado: ${MESSAGES_PER_SECOND} msg/s)`
  );

  if (m.dlq > 0) {
    console.log("");
    console.log("amostra da DLQ:");
    for (const item of queue.dlq.slice(0, 3)) {
      console.log(`  - ${item.job.id} (${item.priority}): ${item.error}`);
    }
  }
}

main().catch((err) => {
  console.error("erro na demo:", err);
  process.exit(1);
});
