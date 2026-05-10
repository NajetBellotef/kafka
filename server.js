require('dotenv').config();

const express = require('express');
const { ObjectId } = require('mongodb');
const { connectDB, getMessagesCollection } = require('./db');

const app = express();
const port = process.env.PORT || 3000;

app.use(express.json());

app.get('/', (req, res) => {
  res.json({
    message: 'API TP9 Kafka MongoDB fonctionne.',
    endpoints: [
      'GET /messages',
      'GET /messages/:id',
    ],
  });
});

app.get('/messages', async (req, res) => {
  try {
    const collection = await getMessagesCollection();

    const messages = await collection
      .find({})
      .sort({ receivedAt: -1 })
      .limit(100)
      .toArray();

    res.json(messages);
  } catch (error) {
    console.error('Erreur GET /messages:', error.message);
    res.status(500).json({
      error: 'Erreur serveur',
    });
  }
});

app.get('/messages/:id', async (req, res) => {
  try {
    const id = req.params.id;

    if (!ObjectId.isValid(id)) {
      return res.status(400).json({
        error: 'ID MongoDB invalide',
      });
    }

    const collection = await getMessagesCollection();

    const message = await collection.findOne({
      _id: new ObjectId(id),
    });

    if (!message) {
      return res.status(404).json({
        error: 'Message non trouvé',
      });
    }

    res.json(message);
  } catch (error) {
    console.error('Erreur GET /messages/:id:', error.message);
    res.status(500).json({
      error: 'Erreur serveur',
    });
  }
});

const startServer = async () => {
  try {
    await connectDB();

    app.listen(port, () => {
      console.log(`API démarrée sur http://localhost:${port}`);
    });
  } catch (error) {
    console.error('Impossible de démarrer API:', error.message);
    process.exit(1);
  }
};

startServer();