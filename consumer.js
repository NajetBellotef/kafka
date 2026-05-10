require('dotenv').config();

const { Kafka } = require('kafkajs');
const { connectDB, getMessagesCollection, closeDB } = require('./db');

const kafka = new Kafka({
  clientId: 'tp-consumer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const consumer = kafka.consumer({
  groupId: process.env.KAFKA_GROUP_ID || 'tp-mongo-group',
});

const topicName = process.env.KAFKA_TOPIC || 'test-topic';

const run = async () => {
  await connectDB();

  const collection = await getMessagesCollection();

  await consumer.connect();
  console.log('Consommateur Kafka connecté.');

  await consumer.subscribe({
    topic: topicName,
    fromBeginning: true,
  });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const value = message.value ? message.value.toString() : null;
      const key = message.key ? message.key.toString() : null;

      let payload;

      try {
        payload = JSON.parse(value);
      } catch (error) {
        payload = {
          raw: value,
          parseError: true,
        };
      }

      const document = {
        topic: topic,
        partition: partition,
        offset: message.offset,
        key: key,
        payload: payload,
        receivedAt: new Date(),
      };

      try {
        const result = await collection.insertOne(document);

        console.log('Message inséré dans MongoDB:', {
          id: result.insertedId.toString(),
          topic: document.topic,
          partition: document.partition,
          offset: document.offset,
          key: document.key,
          payload: document.payload,
        });
      } catch (error) {
        if (error.code === 11000) {
          console.log('Message déjà existant ignoré:', {
            topic: document.topic,
            partition: document.partition,
            offset: document.offset,
          });
        } else {
          console.error('Erreur insertion MongoDB:', error.message);
        }
      }
    },
  });
};

const shutdown = async () => {
  await consumer.disconnect();
  await closeDB();
  console.log('Consommateur déconnecté.');
  process.exit(0);
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

run().catch(console.error);