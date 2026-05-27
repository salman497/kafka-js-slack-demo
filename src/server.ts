import Fastify from 'fastify';
import fastifyStatic from '@fastify/static';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

import * as adminOps from './admin.js';
import * as prod from './producer.js';
import * as cons from './consumers.js';

const __dirname = dirname(fileURLToPath(import.meta.url));
const app = Fastify({ logger: false });

await app.register(fastifyStatic, {
  root: join(__dirname, '..', 'public'),
  prefix: '/',
});

// ---------- admin ----------
app.get('/api/admin/cluster', async () => adminOps.describeCluster());
app.get('/api/admin/topics', async () => adminOps.listTopics());
app.post<{ Body: { name: string; partitions: number } }>(
  '/api/admin/topics',
  async (req) => adminOps.createTopic(req.body.name, req.body.partitions),
);
app.delete<{ Params: { name: string } }>('/api/admin/topics/:name', async (req) =>
  adminOps.deleteTopic(req.params.name),
);
app.get('/api/admin/groups', async () => adminOps.listGroups());

// ---------- producer ----------
app.post<{ Body: { topic: string; value: string; key?: string } }>(
  '/api/producer/send',
  async (req) => prod.sendMessage(req.body.topic, req.body.value, req.body.key || undefined),
);
app.get('/api/producer/recent', async () => prod.recentSent());

// ---------- consumer ----------
app.get('/api/consumers', async () => cons.listConsumers());
app.post<{ Body: { name: string; groupId: string; topic: string; fromBeginning?: boolean } }>(
  '/api/consumers',
  async (req) =>
    cons.startConsumer({
      name: req.body.name,
      groupId: req.body.groupId,
      topic: req.body.topic,
      fromBeginning: !!req.body.fromBeginning,
    }),
);
app.delete<{ Params: { name: string } }>('/api/consumers/:name', async (req) =>
  cons.stopConsumer(req.params.name),
);
app.get<{ Params: { name: string } }>('/api/consumers/:name/messages', async (req) =>
  cons.getConsumerMessages(req.params.name),
);

// Server-Sent Events: live stream of every consumed message
app.get('/api/stream', (req, reply) => {
  reply.raw.writeHead(200, {
    'Content-Type': 'text/event-stream',
    'Cache-Control': 'no-cache',
    Connection: 'keep-alive',
  });
  reply.raw.write(`: connected\n\n`);

  const onMessage = (m: cons.ConsumedMessage) => {
    reply.raw.write(`data: ${JSON.stringify(m)}\n\n`);
  };
  cons.bus.on('message', onMessage);

  const ping = setInterval(() => reply.raw.write(`: ping\n\n`), 15000);

  req.raw.on('close', () => {
    cons.bus.off('message', onMessage);
    clearInterval(ping);
  });
});

// ---------- error handler ----------
app.setErrorHandler((err, _req, reply) => {
  console.error(`[error]`, err.message);
  reply.status(500).send({ error: err.message });
});

const port = Number(process.env.PORT ?? 3100);
await app.listen({ port, host: '0.0.0.0' });
console.log(`\n  KafkaJS demo ready -> http://localhost:${port}\n`);

const shutdown = async () => {
  console.log('\n[server] shutting down...');
  await app.close();
  await cons.shutdownAllConsumers();
  await prod.shutdownProducer();
  await adminOps.shutdownAdmin();
  process.exit(0);
};
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
