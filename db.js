require('dotenv').config();

const { MongoClient } = require('mongodb');

const uri = process.env.MONGO_URI || 'mongodb://127.0.0.1:27017';
const dbName = process.env.MONGO_DB_NAME || 'tp_kafka';
const collectionName = process.env.MONGO_COLLECTION || 'kafka_messages';

let client;
let database;

async function connectDB() {
  if (database) {
    return database;
  }

  client = new MongoClient(uri);
  await client.connect();

  database = client.db(dbName);
  console.log(`Connecté à MongoDB : ${dbName}`);

  return database;
}

async function getMessagesCollection() {
  const db = await connectDB();
  return db.collection(collectionName);
}

async function closeDB() {
  if (client) {
    await client.close();
    console.log('Connexion MongoDB fermée.');
  }
}

module.exports = {
  connectDB,
  getMessagesCollection,
  closeDB,
};