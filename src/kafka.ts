import { Kafka, logLevel } from 'kafkajs';

const brokers = (process.env.KAFKA_BROKERS ?? 'mac2.local:9092').split(',');

console.log(`[kafka] connecting to brokers: ${brokers.join(', ')}`);

export const kafka = new Kafka({
  clientId: 'slack-demo',
  brokers,
  logLevel: logLevel.NOTHING,
});
