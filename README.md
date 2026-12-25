# Dashboard Service (CQRS) — MSOA E-commerce

Microservice de lecture qui agrège l'activité de la plateforme (utilisateurs, commandes, expéditions, produits consultés) sans interroger les bases des autres microservices. Il consomme leurs événements Kafka et tient à jour son propre modèle de lecture (Read Model) dans PostgreSQL.

## Technologies

- Python 3.13 / FastAPI / Uvicorn
- confluent-kafka (consommateur, commit manuel des offsets)
- PostgreSQL 16 (Read Model)
- Docker

## Événements consommés

| Topic | Producteur | Événements |
|---|---|---|
| `auth-events` | AUTH | `UserRegistered`, `UserLoggedIn`, `UserLoggedOut` |
| `order-saga-events` | Saga de commande | `OrderSagaCompleted`, `OrderSagaFailed` |
| `shipping-events` | Shipping | événements de création et de changement de statut |
| `ecommerce.events` | Catalog | `ProductConsulted` |

Les deux formats de l'équipe sont acceptés (`event_id`/`event_type` et `eventId`/`eventType`). Un événement déjà traité est ignoré (table `processed_events`) et l'offset n'est validé qu'après la mise à jour du Read Model.

## Endpoints

| Méthode | Endpoint | Description |
|---|---|---|
| GET | `/api/dashboard` | Indicateurs agrégés |
| GET | `/` | État du service |

## Configuration

| Variable | Rôle | Valeur par défaut |
|---|---|---|
| `DATABASE_URL` | base du Read Model | `postgresql://dashboard:dashboard_pwd@localhost:5432/dashboard_db` |
| `KAFKA_BOOTSTRAP_SERVERS` | broker Kafka | `localhost:9092` |
| `KAFKA_TOPICS` | topics consommés | `auth-events,order-saga-events,shipping-events,ecommerce.events` |
| `KAFKA_GROUP_ID` | groupe de consommateurs | `dashboard-read-model` |

## Lancement

Avec Docker Compose (service, base et Kafka) :

```bash
docker compose up -d --build
```

Avec l'image publiée :

```bash
docker pull hibahypen1/dashboard-service:1.0
```

En local :

```bash
python -m venv .venv
.venv/Scripts/python.exe -m pip install -r requirements.txt
.venv/Scripts/python.exe -m uvicorn main:app --port 8093
```

## Conception (LAB 8, Problème 3)

**12.**
- a. **Pourquoi ne pas interroger directement les bases des autres microservices :**
  - le tableau de bord dépendrait du schéma interne de chaque service : un renommage de colonne le casserait ;
  - il faudrait partager des identifiants de base entre équipes ;
  - les technologies diffèrent (PostgreSQL, MySQL, SQLite), et aucune jointure n'est possible entre elles ;
  - les requêtes d'agrégation chargeraient les bases transactionnelles ;
  - la panne d'un service rendrait le tableau de bord indisponible.

  Tout cela casse l'indépendance des microservices.
- b. **Ce qu'apporte CQRS :** on sépare le côté écriture du côté lecture. Les écritures restent dans la base de chaque service. Les lectures du tableau de bord passent par une base dédiée (le Read Model), organisée exactement pour l'affichage, et alimentée par les événements que publient les services. Le tableau de bord n'interroge que sa propre base. Le prix à payer : il est cohérent à terme, avec quelques secondes de décalage.
- c. **Informations affichées :**
  - utilisateurs inscrits, nombre de connexions, sessions ouvertes (Auth) ;
  - commandes passées, abouties, compensées et échouées, chiffre d'affaires des commandes abouties (Saga) ;
  - expéditions par statut (Shipping) ;
  - produits les plus consultés (Catalog) ;
  - date du dernier événement traité.

**13. Événements publiés par AUTH**
- a. **Opérations qui modifient ces informations :**
  - `INSERT` dans `users` (inscription) : événement `UserRegistered` ;
  - `INSERT` dans `revoked_tokens` (déconnexion, première révocation seulement) : événement `UserLoggedOut` ;
  - le login n'écrit pas en base mais ouvre une session : événement `UserLoggedIn`.

  La suppression des tokens expirés ne change aucune information affichée, et AUTH n'a pas d'opération de modification ou de suppression d'utilisateur.
- b. Chaque événement est publié après le commit de la transaction : jamais d'événement pour une écriture annulée. `UserRegistered` porte maintenant le rôle de l'utilisateur. Le contrat ne contient toujours ni email, ni mot de passe, ni token.

  Limite connue : si Kafka est indisponible au moment du commit, l'événement est perdu. Le pattern Transactional Outbox y répondrait, en enregistrant l'événement dans la même transaction et en le publiant ensuite.

**14. Service `dashboard-service`**
- a. **Read Model :** base PostgreSQL `dashboard_db`, avec les tables :
  - `users_view`, `orders_view`, `shipments_view`, `products_view` ;
  - `processed_events`, pour ne jamais compter deux fois un événement.
- b. **Consommateur Kafka :**
  - il écoute `auth-events`, `order-saga-events`, `shipping-events` et `ecommerce.events`, dans les formats publiés par AUTH, la Saga, Shipping et Catalog ;
  - chaque événement met à jour le Read Model dans une transaction ;
  - l'offset n'est validé qu'après cette mise à jour (livraison « au moins une fois ») ;
  - un événement déjà traité est ignoré grâce à son identifiant.
- c. **Endpoint `GET /api/dashboard`**, résultat obtenu (`tests/04_cqrs_dashboard.log`) :

```json
{
  "users": {"registered": 2, "logins": 3, "openSessions": 2},
  "orders": {"total": 5, "completed": 1, "compensated": 2, "failed": 2, "revenue": 200.0},
  "shipments": {"total": 2, "byStatus": {"PREPARING": 1, "SHIPPED": 1}},
  "topProducts": [{"productId": "1", "consultations": 2}, {"productId": "2", "consultations": 1}]
}
```

Après une nouvelle inscription et une nouvelle commande, le tableau de bord passe à 3 inscrits et 6 commandes, pour un chiffre d'affaires de 250, sans aucun appel aux autres services. Après un redémarrage du service, les chiffres restent identiques : les événements relus ne sont pas comptés deux fois.

L'utilisateur migré de SQLite vers PostgreSQL dans AUTH apparaît dans les connexions mais pas dans les inscriptions : il s'était inscrit avant la création de ce topic Kafka. Les événements Shipping et Catalog du test ont été publiés au format exact de ces services.

## Dépôts liés

| Composant | GitHub | Docker Hub |
|---|---|---|
| Authentication (AUTH) | [hibahypen/AUTH_micro](https://github.com/hibahypen/AUTH_micro) | [hibahypen1/auth-service](https://hub.docker.com/r/hibahypen1/auth-service) |
| Saga de commande | [hibahypen/order-saga-orchestrator](https://github.com/hibahypen/order-saga-orchestrator) | [hibahypen1/order-saga-orchestrator](https://hub.docker.com/r/hibahypen1/order-saga-orchestrator) |
| Tableau de bord CQRS | [hibahypen/dashboard-service](https://github.com/hibahypen/dashboard-service) | [hibahypen1/dashboard-service](https://hub.docker.com/r/hibahypen1/dashboard-service) |
| Gateway, configurations et déploiement de l'équipe | [ayamoujoud/msoa-ecommerce-backend](https://github.com/ayamoujoud/msoa-ecommerce-backend) | — |
