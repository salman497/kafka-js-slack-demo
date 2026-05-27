import { kafka } from './kafka.js';

const producer = kafka.producer();
let connected = false;

async function ensureConnected() {
  if (!connected) {
    await producer.connect();
    connected = true;
    console.log('[producer] connected');
  }
}

export type SentRecord = {
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string;
  timestamp: string;
};

const recent: SentRecord[] = [];

export async function sendMessage(topic: string, value: string, key?: string) {
  await ensureConnected();
  console.log(`[producer] send topic=${topic} key=${key ?? '<none>'} value=${value}`);

  // KafkaJS returns one record per partition the batch hit.
  // With a single message we get one entry; pull partition + base offset.
  const result = await producer.send({
    topic,
    messages: [{ key: key ?? null, value }],
  });

  const r = result[0];
  const record: SentRecord = {
    topic,
    partition: r.partition,
    offset: r.baseOffset ?? '?',
    key: key ?? null,
    value,
    timestamp: new Date().toISOString(),
  };
  console.log(`[producer]  -> landed at partition=${record.partition} offset=${record.offset}`);

  recent.unshift(record);
  if (recent.length > 50) recent.pop();
  return record;
}

export function recentSent() {
  return recent;
}

export async function shutdownProducer() {
  if (connected) await producer.disconnect();
}
