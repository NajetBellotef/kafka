const { connectDB, getMessagesCollection, closeDB } = require('./db');

async function initDB() {
  try {
    await connectDB();

    const collection = await getMessagesCollection();

    await collection.createIndex(
      { topic: 1, partition: 1, offset: 1 },
      { unique: true }
    );

    console.log('Collection kafka_messages prête.');
    console.log('Index unique créé sur topic + partition + offset.');
  } catch (error) {
    console.error('Erreur init MongoDB:', error.message);
  } finally {
    await closeDB();
  }
}

initDB();