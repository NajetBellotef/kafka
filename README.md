## Tests avec Postman

Après le démarrage de Kafka, MongoDB, du producteur, du consommateur et de l’API Express, nous avons testé les routes REST avec Postman.

### 1. Test de la route principale


<img width="650" height="550" alt="image" src="https://github.com/user-attachments/assets/5c28e1f6-1be5-42c9-bece-75998ff33e3c" />

Cette route permet de vérifier que le serveur Express est bien lancé.

---

### 2. Test de récupération de tous les messages

**Méthode :**

<img width="650" height="550" alt="image" src="https://github.com/user-attachments/assets/dd8f63bb-07a2-4b68-bdc2-29391d829c9c" />


Cette route permet de récupérer tous les messages consommés depuis Kafka et enregistrés dans MongoDB.

---

### 3. Test de récupération d’un message par ID

Après avoir récupéré la liste des messages avec `/messages`, on copie un champ `_id`.

**Méthode :**

<img width="650" height="550" alt="image" src="https://github.com/user-attachments/assets/a3ff96ae-a738-498a-9eac-a136482ba76d" />


Cette route permet de récupérer un seul message à partir de son identifiant MongoDB.

---

## Validation du flux complet

Les tests Postman confirment que :

1. L’API Express est bien démarrée.
2. Les messages produits par Kafka sont consommés par le consommateur Node.js.
3. Les messages sont enregistrés dans MongoDB.
4. L’API permet de récupérer tous les messages.
5. L’API permet de récupérer un message spécifique par son identifiant.
---
## Conclusion

Ce TP nous a permis de mettre en place un flux complet de traitement de données en temps réel avec Apache Kafka 4.2 en mode KRaft, Node.js et MongoDB. Nous avons commencé par configurer Kafka sans ZooKeeper, puis nous avons créé un topic nommé `test-topic` pour assurer la communication entre les différentes parties de l’application.

Ensuite, nous avons développé un producteur Kafka avec KafkaJS capable d’envoyer périodiquement des messages JSON représentant des données de capteur. Ces messages ont ensuite été consommés par un consommateur Node.js, qui les a parsés puis enregistrés dans une base de données MongoDB. Cette étape a permis de comprendre comment intégrer Kafka avec une base NoSQL pour stocker les événements reçus.

Enfin, nous avons créé une API REST avec Express.js permettant de récupérer les messages enregistrés grâce aux routes `GET /messages` et `GET /messages/:id`. Les tests réalisés avec Postman ont confirmé le bon fonctionnement du flux complet : production des messages, consommation, insertion dans MongoDB et consultation via l’API.

Ce TP a donc permis de comprendre le rôle de Kafka dans une architecture orientée événements, ainsi que son intégration avec des technologies modernes comme Node.js, KafkaJS, MongoDB et Express.js.
