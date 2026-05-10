require('dotenv').config();

const { Kafka } = require('kafkajs');

const kafka = new Kafka({
  clientId: 'tp-producer',
  brokers: [process.env.KAFKA_BROKER || 'localhost:9092'],
});

const producer = kafka.producer();
const topic = process.env.KAFKA_TOPIC || 'test-topic';

let intervalId;

const run = async () => {
  await producer.connect();
  console.log('Producteur Kafka connecté.');

  intervalId = setInterval(async () => {
    const event = {
      deviceId: 'sensor-01',
      temperature: Number((20 + Math.random() * 10).toFixed(2)),
      createdAt: new Date().toISOString(),
    };

    try {
      await producer.send({
        topic,
        messages: [
          {
            key: event.deviceId,
            value: JSON.stringify(event),
          },
        ],
      });

      console.log('Message produit:', event);
    } catch (error) {
      console.error('Erreur production message:', error.message);
    }
  }, 1000);
};

const shutdown = async () => {
  clearInterval(intervalId);
  await producer.disconnect();
  console.log('Producteur déconnecté.');
  process.exit(0);
};

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

run().catch(console.error);