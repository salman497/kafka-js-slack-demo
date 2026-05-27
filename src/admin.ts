import { kafka } from './kafka.js';

const admin = kafka.admin();
let connected = false;

async function ensureConnected() {
  if (!connected) {
    await admin.connect();
    connected = true;
    console.log('[admin] connected');
  }
}

export async function listTopics() {
  await ensureConnected();
  const topics = await admin.listTopics();
  const userTopics = topics.filter(t => !t.startsWith('__'));
  console.log(`[admin] listTopics -> ${userTopics.length} user topics`);
  const metadata = await admin.fetchTopicMetadata({ topics: userTopics });
  return metadata.topics.map(t => ({
    name: t.name,
    partitions: t.partitions.length,
  }));
}

export async function createTopic(name: string, numPartitions: number) {
  await ensureConnected();
  console.log(`[admin] createTopic name=${name} partitions=${numPartitions}`);
  const created = await admin.createTopics({
    waitForLeaders: true,
    topics: [{ topic: name, numPartitions, replicationFactor: 1 }],
  });
  return { created, name, numPartitions };
}

export async function deleteTopic(name: string) {
  await ensureConnected();
  console.log(`[admin] deleteTopic name=${name}`);
  await admin.deleteTopics({ topics: [name] });
  return { deleted: name };
}

export async function listGroups() {
  await ensureConnected();
  const { groups } = await admin.listGroups();
  console.log(`[admin] listGroups -> ${groups.length} groups`);
  return groups;
}

export async function describeCluster() {
  await ensureConnected();
  const info = await admin.describeCluster();
  console.log(`[admin] describeCluster controller=${info.controller} brokers=${info.brokers.length}`);
  return info;
}

export async function shutdownAdmin() {
  if (connected) await admin.disconnect();
}
