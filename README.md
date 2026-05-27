# KafkaJS Slack-like Demo

A minimal Slack/Discord-style demo showing the **core KafkaJS concepts** in one app:

- **Topics** = channels
- **Partitions** = parallelism inside a channel
- **Producer** = posting a message
- **Consumer Groups** = a team of bots/listeners that share work
- **Different groups on same topic** = each group gets its own copy (fan-out)
- **Same group, multiple consumers** = messages spread across partitions (load balancing)

## Prerequisites

- Node.js 20+
- Kafka running and reachable. Defaults to `mac2.local:9092` (see the prior `docker run` for a single-node KRaft Kafka).

## Run

```bash
npm install
npm start
```

Then open http://localhost:3000

Set a different broker with:

```bash
KAFKA_BROKERS=localhost:9092 npm start
```

## What to try (in order)

1. **Admin tab** -> create a topic `general` with **3 partitions**.
2. **Producer tab** -> select `general`, send 5 messages with **no key**. Notice they round-robin across partitions.
3. Send 5 more messages with key `alice` -> they all go to the **same partition** (key-based routing).
4. **Consumer tab** -> start consumer `c1` in group `team-A` on topic `general`, `fromBeginning: true`. You'll see all past messages replay.
5. Start consumer `c2` in **same group** `team-A`. Send new messages -> they split between c1 and c2 (load balancing within group).
6. Start consumer `c3` in **different group** `team-B`. New messages now go to (c1 or c2) AND c3 (fan-out across groups).

Watch the **backend console** -- it logs every Kafka event with explanations.

## File map

| File | What it does |
|---|---|
| `src/kafka.ts` | Single shared `Kafka` client |
| `src/admin.ts` | Topic/group admin operations |
| `src/producer.ts` | One shared producer, `send()` wrapper |
| `src/consumers.ts` | Start/stop named consumers, in-memory message buffer |
| `src/server.ts` | Fastify routes + SSE stream + static UI |
| `public/` | Plain HTML/JS UI |
