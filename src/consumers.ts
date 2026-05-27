import { Consumer } from 'kafkajs';
import { EventEmitter } from 'node:events';
import { kafka } from './kafka.js';

export type ConsumedMessage = {
  consumerName: string;
  groupId: string;
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  value: string;
  timestamp: string;
};

type ManagedConsumer = {
  name: string;
  groupId: string;
  topic: string;
  fromBeginning: boolean;
  consumer: Consumer;
  messages: ConsumedMessage[];
  startedAt: string;
};

const consumers = new Map<string, ManagedConsumer>();

// SSE broadcaster: every new message is emitted; server.ts pipes to clients.
export const bus = new EventEmitter();

export async function startConsumer(opts: {
  name: string;
  groupId: string;
  topic: string;
  fromBeginning: boolean;
}) {
  if (consumers.has(opts.name)) {
    throw new Error(`consumer "${opts.name}" already running`);
  }
  console.log(`[consumer:${opts.name}] starting group=${opts.groupId} topic=${opts.topic} fromBeginning=${opts.fromBeginning}`);

  const consumer = kafka.consumer({ groupId: opts.groupId });
  await consumer.connect();
  await consumer.subscribe({ topic: opts.topic, fromBeginning: opts.fromBeginning });

  const managed: ManagedConsumer = {
    name: opts.name,
    groupId: opts.groupId,
    topic: opts.topic,
    fromBeginning: opts.fromBeginning,
    consumer,
    messages: [],
    startedAt: new Date().toISOString(),
  };
  consumers.set(opts.name, managed);

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const m: ConsumedMessage = {
        consumerName: opts.name,
        groupId: opts.groupId,
        topic,
        partition,
        offset: message.offset,
        key: message.key?.toString() ?? null,
        value: message.value?.toString() ?? '',
        timestamp: new Date(Number(message.timestamp)).toISOString(),
      };
      console.log(
        `[consumer:${opts.name}] got msg group=${opts.groupId} ` +
        `partition=${partition} offset=${message.offset} key=${m.key ?? '<none>'} value=${m.value}`
      );
      managed.messages.unshift(m);
      if (managed.messages.length > 100) managed.messages.pop();
      bus.emit('message', m);
    },
  });

  console.log(`[consumer:${opts.name}] running`);
  return describe(managed);
}

export async function stopConsumer(name: string) {
  const m = consumers.get(name);
  if (!m) throw new Error(`no consumer "${name}"`);
  console.log(`[consumer:${name}] stopping`);
  await m.consumer.disconnect();
  consumers.delete(name);
  return { stopped: name };
}

export function listConsumers() {
  return Array.from(consumers.values()).map(describe);
}

export function getConsumerMessages(name: string) {
  return consumers.get(name)?.messages ?? [];
}

function describe(m: ManagedConsumer) {
  return {
    name: m.name,
    groupId: m.groupId,
    topic: m.topic,
    fromBeginning: m.fromBeginning,
    startedAt: m.startedAt,
    messageCount: m.messages.length,
  };
}

export async function shutdownAllConsumers() {
  for (const [name, m] of consumers) {
    console.log(`[consumer:${name}] disconnecting on shutdown`);
    await m.consumer.disconnect();
  }
  consumers.clear();
}
