# whatsapp-campaign-queue

Exemplo minimo, em Node.js (ESM) e sem dependencias externas, de uma **fila com rate limiter** para disparos em massa no WhatsApp respeitando o rate limit da Cloud API. Cobre backpressure, priorizacao (transacional na frente do marketing), retry com backoff e Dead Letter Queue (DLQ).

Acompanha o artigo **Arquitetura de fila para picos de campanha no WhatsApp**:
https://joaovictorsouza.dev/blog/fila-picos-campanha-whatsapp

## Problema

Campanhas de marketing no WhatsApp geram picos: voce quer disparar dezenas de milhares de mensagens em poucos minutos. Mas a Cloud API impõe um rate limit (mensagens por segundo) e responde com erros (throttling) se voce ultrapassar.

Disparar tudo de uma vez tem tres problemas:

1. **Estoura o rate limit** e a API passa a rejeitar mensagens.
2. **Afoga o transacional.** Confirmacoes de pedido, OTPs e avisos importantes ficam presos atras de milhares de mensagens de campanha.
3. **Sem controle de pressao.** Se o produtor enfileira mais rapido do que o sistema consegue enviar, a memoria cresce sem limite.

A solucao e colocar uma fila entre quem produz as mensagens e quem envia, com um rate limiter na saida, priorizacao por tipo e backpressure para proteger o sistema.

## Arquitetura

```
  produtor(es)                fila com prioridade            worker pool
 (campanha / app)        +------------------------+      +----------------+
                         |  high (transacional)   |      |  worker 0      |
   enqueue(job, prio) -> |  [tx][tx]              | ---> |  worker 1      | -> Cloud API
                         |  low  (marketing)      |      |  worker 2      |
                         |  [mkt][mkt][mkt]...    |      |  worker N      |
                         +------------------------+      +----------------+
                                  ^                            |
                          backpressure                  rate limiter
                       (maxDepth -> rejeita)          (token bucket, msg/s)
                                                             |
                                                       retry + backoff
                                                             |
                                                            DLQ
```

- **Produtor -> fila.** O produtor chama `enqueue(job, priority)`. A fila tem dois niveis: `high` (transacional) e `low` (marketing). O `high` sempre sai na frente.
- **Backpressure.** Se a fila atinge `maxDepth`, `enqueue` retorna `false` e o produtor sabe que deve desacelerar (ou persistir em outro lugar). Isso evita crescimento ilimitado de memoria.
- **Worker pool.** Um conjunto de workers (concorrencia configuravel) consome a fila em paralelo.
- **Rate limiter (token bucket).** Antes de cada envio, o worker faz `await rateLimiter.acquire()`. O token bucket garante que o ritmo global respeite o teto de mensagens por segundo, independentemente de quantos workers existam.
- **Retry com backoff.** Falhas temporarias sao reenfileiradas com backoff exponencial, mantendo a prioridade original.
- **DLQ.** Jobs que esgotam as tentativas vao para uma Dead Letter Queue para inspecao posterior, sem travar a fila.

### Arquivos

- `src/rateLimiter.js` - token bucket (`RateLimiter`) com `acquire()` async.
- `src/queue.js` - fila com prioridade, worker pool, retry/backoff, DLQ e metricas (`CampaignQueue`).
- `src/demo.js` - demonstracao com envio simulado.

## Como rodar

Requer Node.js 18 ou superior.

```bash
# 1. (opcional) configure as variaveis de ambiente
cp .env.example .env

# 2. rode a demo (envio simulado, nao precisa de credenciais)
npm run demo
```

A demo enfileira um mix de mensagens transacionais (`high`) e de marketing (`low`), inicia os workers e loga o progresso a cada meio segundo: profundidade da fila, processadas, retries, DLQ e throughput. Voce vai ver as mensagens `high` saindo primeiro e o throughput medio ficando abaixo do teto configurado em `MESSAGES_PER_SECOND`, comprovando o rate limit.

Ajuste a taxa com a variavel de ambiente:

```bash
MESSAGES_PER_SECOND=5 npm run demo
```

### Variaveis de ambiente

Veja `.env.example`:

- `WHATSAPP_TOKEN` - token de acesso da Cloud API.
- `PHONE_NUMBER_ID` - ID do numero de telefone do WhatsApp Business.
- `MESSAGES_PER_SECOND` - teto de envios por segundo (alimenta o rate limiter).
- `PORT` - porta para um eventual endpoint de health check / metricas.

## Integrando com a Cloud API real

Na demo, o envio e a funcao `fakeSend`. Para enviar de verdade, troque o `handler` da `CampaignQueue` por uma funcao que faz a chamada HTTP ao endpoint `POST /{PHONE_NUMBER_ID}/messages` da Cloud API usando o seu `WHATSAPP_TOKEN`. Mantenha `MESSAGES_PER_SECOND` alinhado com o limite real da sua conta.

## Nota do artigo

Este repositorio e um exemplo didatico que acompanha o artigo **Arquitetura de fila para picos de campanha no WhatsApp** (https://joaovictorsouza.dev/blog/fila-picos-campanha-whatsapp). O foco e ilustrar o padrao fila + rate limiter + priorizacao + backpressure de forma minima e legivel. Em producao, considere uma fila duravel (Redis, SQS, RabbitMQ), persistencia da DLQ, observabilidade (metricas e tracing) e um rate limiter distribuido quando houver mais de uma instancia enviando.

## Licenca

MIT. Veja [LICENSE](./LICENSE).
