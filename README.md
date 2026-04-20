# Java Microservices CQRS & Event Sourcing with Kafka

## Informe del Taller

### Objetivo

Probar los endpoints del proyecto CQRS + Event Sourcing con Kafka y demostrar la implementacion de consumo ordenado de eventos usando un unico topic de Kafka.

### Estudiante

- Nombre: Carlos Arredondo
- Codigo: A00274596

### Entorno local usado

- Sistema operativo: Windows
- Infraestructura Docker: Kafka, Zookeeper, MongoDB y MySQL
- Kafka bootstrap server: `localhost:39092`
- MongoDB: `localhost:27018`
- MySQL: `localhost:3307`
- Command API: `http://localhost:5000`
- Query API: `http://localhost:5001`

### Evidencias generales

| Paso | Evidencia | Archivo |
| --- | --- | --- |
| 1 | Contenedores Docker activos | `capturas/01-docker-compose-ps.png` |
| 2 | Servicio `account.cmd` iniciado | `capturas/02-account-cmd-running.png` |
| 3 | Servicio `account.query` iniciado | `capturas/03-account-query-running.png` |

![Contenedores Docker activos](capturas/01-docker-compose-ps.png)

![Servicio account.cmd iniciado](capturas/02-account-cmd-running.png)

![Servicio account.query iniciado](capturas/03-account-query-running.png)

### Parte 1: Prueba de Endpoints

| Paso | Endpoint | Metodo | Captura |
| --- | --- | --- | --- |
| 4 | `/api/v1/openBankAccount` | POST | `capturas/04-open-account-a.png` |
| 5 | `/api/v1/depositFunds/{id}` | PUT | `capturas/05-deposit-funds.png` |
| 6 | `/api/v1/withdrawFunds/{id}` | PUT | `capturas/06-withdraw-funds.png` |
| 7 | `/api/v1/bankAccountLookup/` | GET | `capturas/07-get-all-accounts.png` |
| 8 | `/api/v1/bankAccountLookup/byId/{id}` | GET | `capturas/08-get-account-by-id.png` |
| 9 | `/api/v1/bankAccountLookup/byHolder/{accountHolder}` | GET | `capturas/09-get-account-by-holder.png` |
| 10 | `/api/v1/bankAccountLookup/withBalance/GREATER_THAN/{balance}` | GET | `capturas/10-get-account-with-balance.png` |
| 11 | `/api/v1/openBankAccount` | POST | `capturas/11-open-account-b.png` |
| 12 | `/api/v1/closeBankAccount/{id}` | DELETE | `capturas/12-close-account-b.png` |
| 13 | `/api/v1/restoreReadDb` | POST | `capturas/13-restore-read-db.png` |

#### Paso 4: Abrir cuenta A

Se realizo una solicitud `POST` al endpoint `http://localhost:5000/api/v1/openBankAccount` para crear una cuenta bancaria inicial. La respuesta confirma la creacion de la cuenta y retorna el identificador generado, que se usa en las siguientes pruebas de deposito, retiro y consulta por ID.

Request:

```json
{
  "accountHolder": "Carlos A",
  "accountType": "SAVINGS",
  "openingBalance": 1000
}
```

![Abrir cuenta A](capturas/04-open-account-a.png)

#### Paso 5: Depositar fondos

Se realizo una solicitud `PUT` al endpoint `http://localhost:5000/api/v1/depositFunds/{id}` usando el identificador generado al abrir la cuenta A. Esta operacion valida que la cuenta exista en el Event Store y genera un evento `FundsDepositedEvent`.

Request:

```json
{
  "amount": 300
}
```

![Depositar fondos](capturas/05-deposit-funds.png)

#### Paso 6: Retirar fondos

Se realizo una solicitud `PUT` al endpoint `http://localhost:5000/api/v1/withdrawFunds/{id}` usando la misma cuenta A. Esta operacion valida que el saldo sea suficiente y genera un evento `FundsWithdrawnEvent`.

Request:

```json
{
  "amount": 150
}
```

![Retirar fondos](capturas/06-withdraw-funds.png)

#### Paso 7: Obtener todas las cuentas

Se realizo una solicitud `GET` al endpoint `http://localhost:5001/api/v1/bankAccountLookup/` para consultar la proyeccion de lectura. Este endpoint pertenece al servicio `account.query` y retorna las cuentas almacenadas en MySQL despues de consumir los eventos publicados por el servicio de comandos.

![Obtener todas las cuentas](capturas/07-get-all-accounts.png)

#### Paso 8: Buscar cuenta por ID

Se realizo una solicitud `GET` al endpoint `http://localhost:5001/api/v1/bankAccountLookup/byId/{id}` usando el identificador de la cuenta A. La respuesta permite validar que la proyeccion de lectura puede consultar una cuenta especifica por su ID.

![Buscar cuenta por ID](capturas/08-get-account-by-id.png)

#### Paso 9: Buscar cuenta por titular

Se realizo una solicitud `GET` al endpoint `http://localhost:5001/api/v1/bankAccountLookup/byHolder/{accountHolder}` para consultar una cuenta por el nombre del titular. Para esta prueba se uso un titular unico, de forma que la consulta retorne una sola cuenta desde la proyeccion de lectura.

![Buscar cuenta por titular](capturas/09-get-account-by-holder.png)

#### Paso 10: Buscar cuentas por balance

Se realizo una solicitud `GET` al endpoint `http://localhost:5001/api/v1/bankAccountLookup/withBalance/GREATER_THAN/500` para consultar las cuentas con balance mayor a `500`. Esta prueba valida una consulta filtrada sobre la proyeccion de lectura.

![Buscar cuentas por balance](capturas/10-get-account-with-balance.png)

#### Paso 11: Abrir cuenta B

Se realizo una segunda solicitud `POST` al endpoint `http://localhost:5000/api/v1/openBankAccount` para crear una cuenta adicional. Esta cuenta se usa especificamente para probar el endpoint de cierre sin afectar la cuenta A usada en las consultas anteriores.

Request:

```json
{
  "accountHolder": "Carlos B",
  "accountType": "CURRENT",
  "openingBalance": 500
}
```

![Abrir cuenta B](capturas/11-open-account-b.png)

#### Paso 12: Cerrar cuenta B

Se realizo una solicitud `DELETE` al endpoint `http://localhost:5000/api/v1/closeBankAccount/{id}` usando el identificador de la cuenta B. Esta operacion genera un evento `AccountClosedEvent` y elimina la cuenta de la proyeccion de lectura.

![Cerrar cuenta B](capturas/12-close-account-b.png)

#### Paso 13: Restaurar base de lectura

Se realizo una solicitud `POST` al endpoint `http://localhost:5000/api/v1/restoreReadDb`. Este comando republica los eventos almacenados en el Event Store para reconstruir la proyeccion de lectura del servicio `account.query`.

![Restaurar base de lectura](capturas/13-restore-read-db.png)

### Parte 2: Guarantee Event Consume Order

| Paso | Actividad | Captura |
| --- | --- | --- |
| 14 | Configuracion de topic unico `BankAccountEvents` | `capturas/14-topic-unico-config.png` |
| 15 | Cambio en productor y replay para publicar al topic unico | `capturas/15-producer-topic-unico.png` |
| 16 | Cambio en consumidor para usar un solo listener con `BaseEvent` | `capturas/16-consumer-base-event.png` |
| 17 | Logs de consumo ordenado durante el replay | `capturas/17-ordered-event-logs.png` |
| 18 | Consulta final despues de restaurar la base de lectura | `capturas/18-query-after-replay.png` |

#### Paso 14: Configuracion de topic unico

Se reviso la configuracion de Kafka en los servicios `account.cmd` y `account.query`. Para garantizar el consumo ordenado durante el replay, se agrego la propiedad `spring.kafka.topic` con el valor `BankAccountEvents` en ambos servicios. Tambien se configuro `poll-timeout: 900000` en el listener del servicio de consultas para evitar timeouts durante la depuracion. El topic `BankAccountEvents` se creo con una sola particion para que los eventos compartan una unica secuencia de offsets.

![Configuracion de topic unico](capturas/14-topic-unico-config.png)

#### Paso 15: Productor y replay usando el topic unico

Se modificaron las clases `AccountEventStore` y `AccountEventSourcingHandler` para obtener el topic desde la propiedad `spring.kafka.topic`. Antes se publicaba cada evento en un topic con el nombre de la clase del evento; ahora todos los eventos se publican y republican en `BankAccountEvents`.

![Productor y replay usando topic unico](capturas/15-producer-topic-unico.png)

#### Paso 16: Consumidor con un solo listener

Se modifico `EventConsumer` para recibir un `BaseEvent` y se reemplazaron los listeners por tipo de evento en `AccountEventConsumer` por un unico `@KafkaListener` apuntando a `${spring.kafka.topic}`. El consumidor usa reflexion para invocar el metodo `on` correspondiente segun la clase real del evento recibido.

![Consumidor con BaseEvent](capturas/16-consumer-base-event.png)

#### Paso 17: Logs de consumo ordenado

Se ejecuto nuevamente `POST http://localhost:5000/api/v1/restoreReadDb` para disparar el replay de eventos. En los logs del servicio `account.query` se observa el consumo de eventos desde el topic unico, mostrando el tipo de evento, el identificador del agregado y la version aplicada.

![Logs de consumo ordenado](capturas/17-ordered-event-logs.png)

#### Paso 18: Consulta final despues del replay

Despues de ejecutar el replay, se realizo una consulta `GET` al endpoint `http://localhost:5001/api/v1/bankAccountLookup/` para validar que la proyeccion de lectura continua disponible y reconstruida a partir de los eventos consumidos desde `BankAccountEvents`.

![Consulta final despues del replay](capturas/18-query-after-replay.png)

### Explicacion del flujo probado

La API de comandos recibe operaciones de escritura como abrir cuenta, depositar, retirar y cerrar cuenta. Cada operacion genera un evento de dominio que se guarda en MongoDB como Event Store y se publica en Kafka. La API de consultas consume esos eventos y actualiza una proyeccion de lectura en MySQL. Las consultas GET se realizan contra esa proyeccion.

### Explicacion del orden de consumo

Para garantizar el orden durante la reproduccion de eventos, los eventos deben publicarse en un unico topic de Kafka. De esta forma, el consumidor procesa una sola secuencia de eventos al reconstruir la base de lectura. En CQRS y Event Sourcing esto es importante porque la proyeccion debe aplicar los cambios en el mismo orden en que ocurrieron en el modelo de escritura.

### Estado del taller

- [x] Infraestructura Docker levantada
- [x] Servicios `account.cmd` y `account.query` ejecutandose
- [x] Endpoints de comandos probados
- [x] Endpoints de consultas probados
- [x] Restauracion de base de lectura probada
- [x] Cambios de consumo ordenado implementados
- [x] Replay validado con logs
- [x] Capturas agregadas en la carpeta `capturas`

---

A production-ready implementation of the **CQRS (Command Query Responsibility Segregation)** and **Event Sourcing** patterns using Spring Boot microservices, powered by Apache Kafka for event streaming and polyglot persistence.

## 📋 Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Key Concepts](#key-concepts)
- [Project Structure](#project-structure)
- [Technologies](#technologies)
- [Design Patterns](#design-patterns)
- [Getting Started](#getting-started)
- [API Endpoints](#api-endpoints)
- [Event Flow](#event-flow)

---

## 🎯 Overview

This project demonstrates a banking system that separates read and write operations into distinct microservices, following CQRS principles. All state changes are persisted as a sequence of events (Event Sourcing), enabling complete audit trails, temporal queries, and the ability to reconstruct system state at any point in time.

### Why CQRS + Event Sourcing?

- **Scalability**: Read and write operations can be scaled independently
- **Performance**: Optimized data models for queries vs commands
- **Audit Trail**: Complete history of all state changes
- **Temporal Queries**: Reconstruct state at any point in time
- **Event-Driven**: Enables reactive, loosely-coupled microservices
- **Flexibility**: Multiple read models from the same event stream

---

## 🏗️ Architecture

![CQRS Architecture](architecture.png)

### Command Side (Write Model)
The **Bank Account Command API** handles all write operations:
- Receives commands via HTTP REST endpoints
- Validates business rules in the **AccountAggregate**
- Persists events to the **Event Store** (MongoDB)
- Publishes events to **Kafka** for asynchronous processing

### Query Side (Read Model)
The **Bank Account Query API** handles all read operations:
- Consumes events from **Kafka**
- Updates optimized read models in **MySQL**
- Provides fast query endpoints for various access patterns
- Maintains eventually consistent views

### Event Backbone
**Apache Kafka** serves as the event streaming platform:
- Decouples command and query services
- Ensures reliable event delivery
- Enables multiple consumers for the same events
- Provides event replay capabilities

---

## 💡 Key Concepts

### CQRS (Command Query Responsibility Segregation)
Separates read operations (queries) from write operations (commands):
- **Commands**: Change state, validated by business logic
- **Queries**: Return data, optimized for specific access patterns
- **Benefits**: Independent scaling, optimized models, clear separation of concerns

### Event Sourcing
Instead of storing current state, stores all changes as events:
- **Event Store**: Append-only log of all domain events
- **Aggregate**: Reconstructs current state by replaying events
- **Benefits**: Complete audit trail, temporal queries, event replay

### Domain-Driven Design (DDD)
- **Aggregates**: Consistency boundaries (AccountAggregate)
- **Domain Events**: Capture business-meaningful state changes
- **Repository**: Abstraction over data access

---

## 📁 Project Structure

```
cqrs-event-sourcing-kafka/
├── cqrs-es/
│   └── cqrs.core/                    # Core CQRS/ES framework
│       ├── commands/                 # Command infrastructure
│       ├── queries/                  # Query infrastructure
│       ├── domain/                   # Aggregate root, entities
│       ├── events/                   # Event base classes
│       ├── handlers/                 # Event sourcing handler
│       ├── infrastructure/           # Dispatchers, event store
│       └── producers/                # Event producer interface
│
├── bank-account/
│   ├── account.common/               # Shared library
│   │   ├── dto/                      # Data transfer objects
│   │   └── events/                   # Domain events
│   │       ├── AccountOpenedEvent
│   │       ├── AccountClosedEvent
│   │       ├── FundsDepositedEvent
│   │       └── FundsWithdrawnEvent
│   │
│   ├── account.cmd/                  # Command Service (Write Side)
│   │   ├── api/
│   │   │   ├── commands/            # Command definitions
│   │   │   └── controllers/         # REST controllers
│   │   ├── domain/                   # AccountAggregate
│   │   └── infrastructure/
│   │       ├── AccountEventStore    # Event persistence
│   │       ├── AccountEventProducer # Kafka producer
│   │       └── AccountCommandDispatcher
│   │
│   └── account.query/                # Query Service (Read Side)
│       ├── api/
│       │   ├── queries/             # Query definitions
│       │   └── controllers/         # REST controllers
│       ├── domain/                   # BankAccount entity, repository
│       └── infrastructure/
│           ├── AccountEventConsumer # Kafka consumer
│           ├── AccountEventHandler  # Event handlers
│           └── AccountQueryDispatcher
```

---

## 🛠️ Technologies

### Backend
- **Java 11+** - Programming language
- **Spring Boot** - Application framework
- **Spring Data JPA** - ORM for query side
- **Spring Data MongoDB** - Event store persistence
- **Lombok** - Reduce boilerplate code

### Messaging & Streaming
- **Apache Kafka** - Event streaming platform
- **Spring Kafka** - Kafka integration

### Databases
- **MongoDB** - Event Store (write database)
- **MySQL** - Read Database (query projections)

### Build & Dependencies
- **Maven** - Dependency management and build tool

---

## 🎨 Design Patterns

### 1. Mediator Pattern

![Mediator Pattern](mediator-pattern.png)

The **Dispatcher** acts as a mediator between queries/commands and their handlers:

**Query Dispatcher**:
```
Query → QueryDispatcher → QueryHandler
```

**Command Dispatcher**:
```
Command → CommandDispatcher → CommandHandler
```

**Benefits**:
- Decouples queries/commands from handlers
- Single point for cross-cutting concerns (logging, validation)
- Easy to add new handlers without modifying callers

### 2. Repository Pattern
Abstracts data access logic:
- `EventStoreRepository` - Manages event persistence
- `AccountRepository` - Manages read model access

### 3. Aggregate Pattern
`AccountAggregate` encapsulates business logic and ensures consistency:
- Validates commands
- Applies business rules
- Generates domain events
- Maintains invariants

### 4. Event Sourcing Handler
`EventSourcingHandler` manages aggregate lifecycle:
- Loads aggregates by replaying events
- Saves new events to the event store
- Publishes events to Kafka

---

## 🚀 Getting Started

### Prerequisites
- Java 11 or higher
- Maven 3.6+
- Docker & Docker Compose (for Kafka, MongoDB, MySQL)
- Your favorite IDE (IntelliJ IDEA recommended)

### 1. Start Infrastructure Services

```bash
# Start Kafka, Zookeeper, MongoDB, and MySQL using Docker Compose
docker-compose up -d
```

### 2. Build the Project

```bash
# Build all modules
mvn clean install
```

### 3. Run the Command Service

```bash
cd bank-account/account.cmd
mvn spring-boot:run
```

The Command API will start on `http://localhost:5000`

### 4. Run the Query Service

```bash
cd bank-account/account.query
mvn spring-boot:run
```

The Query API will start on `http://localhost:5001`

---

## 📡 API Endpoints

### Command API (Port 5000)

#### Open Account
```http
POST http://localhost:5000/api/v1/openBankAccount
Content-Type: application/json

{
  "accountHolder": "John Doe",
  "accountType": "SAVINGS",
  "openingBalance": 1000.00
}
```

#### Deposit Funds
```http
PUT http://localhost:5000/api/v1/depositFunds/{accountId}
Content-Type: application/json

{
  "amount": 500.00
}
```

#### Withdraw Funds
```http
PUT http://localhost:5000/api/v1/withdrawFunds/{accountId}
Content-Type: application/json

{
  "amount": 200.00
}
```

#### Close Account
```http
DELETE http://localhost:5000/api/v1/closeBankAccount/{accountId}
```

#### Restore Read Database
```http
POST http://localhost:5000/api/v1/restoreReadDb
```

---

### Query API (Port 5001)

#### Find All Accounts
```http
GET http://localhost:5001/api/v1/bankAccountLookup
```

#### Find Account by ID
```http
GET http://localhost:5001/api/v1/bankAccountLookup/byId/{accountId}
```

#### Find Account by Holder
```http
GET http://localhost:5001/api/v1/bankAccountLookup/byHolder/{accountHolder}
```

#### Find Accounts with Balance
```http
GET http://localhost:5001/api/v1/bankAccountLookup/withBalance/{equalityType}/{balance}
```

**Equality Types**: `GREATER_THAN`, `LESS_THAN`, `EQUAL_TO`

Example:
```http
GET http://localhost:5001/api/v1/bankAccountLookup/withBalance/GREATER_THAN/1000
```

---

## 🔄 Event Flow

### Write Flow (Command Side)
1. **Client** sends HTTP command to Command API
2. **Controller** dispatches command to `CommandDispatcher`
3. **CommandDispatcher** routes to appropriate `CommandHandler`
4. **CommandHandler** loads aggregate via `EventSourcingHandler`
5. **Aggregate** validates and processes command
6. **Aggregate** generates domain event(s)
7. **EventSourcingHandler** saves events to Event Store (MongoDB)
8. **EventProducer** publishes events to Kafka topic

### Read Flow (Query Side)
1. **EventConsumer** receives events from Kafka
2. **EventHandler** processes event
3. **Repository** updates read model in MySQL
4. **Client** queries Query API
5. **Controller** dispatches query to `QueryDispatcher`
6. **QueryDispatcher** routes to appropriate `QueryHandler`
7. **QueryHandler** fetches data from read model
8. **Response** returned to client

### Event Replay Flow
1. Command API triggers `RestoreReadDbCommand`
2. All events replayed from Event Store
3. Read database reconstructed from scratch
4. Ensures eventual consistency

---

## 📝 Domain Events

### AccountOpenedEvent
```java
{
  "id": "uuid",
  "accountHolder": "string",
  "accountType": "SAVINGS|CURRENT",
  "openingBalance": double,
  "timestamp": datetime
}
```

### FundsDepositedEvent
```java
{
  "id": "uuid",
  "amount": double,
  "timestamp": datetime
}
```

### FundsWithdrawnEvent
```java
{
  "id": "uuid",
  "amount": double,
  "timestamp": datetime
}
```

### AccountClosedEvent
```java
{
  "id": "uuid",
  "timestamp": datetime
}
```

---

## 🧪 Testing

Run unit and integration tests:

```bash
# Test all modules
mvn test

# Test specific module
cd bank-account/account.cmd
mvn test
```

---

## 🔍 Monitoring & Observability

### Kafka Topics
Monitor the Kafka topic for events:
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic BankAccountEvents \
  --from-beginning
```

### Event Store (MongoDB)
Connect to MongoDB to view stored events:
```bash
docker exec -it mongodb mongo
use eventStore
db.eventStore.find().pretty()
```

### Read Database (MySQL)
Connect to MySQL to view query projections:
```bash
docker exec -it mysql mysql -u root -p
use bankAccount
SELECT * FROM bank_account;
```

---

## 🎓 Learning Resources

### CQRS
- [Martin Fowler - CQRS](https://martinfowler.com/bliki/CQRS.html)
- [Microsoft - CQRS Pattern](https://docs.microsoft.com/en-us/azure/architecture/patterns/cqrs)

### Event Sourcing
- [Martin Fowler - Event Sourcing](https://martinfowler.com/eaaDev/EventSourcing.html)
- [Greg Young - CQRS Documents](https://cqrs.files.wordpress.com/2010/11/cqrs_documents.pdf)

### Domain-Driven Design
- [Eric Evans - Domain-Driven Design](https://domainlanguage.com/ddd/)

---

## 🤝 Contributing

Contributions are welcome! Please feel free to submit a Pull Request.

1. Fork the project
2. Create your feature branch (`git checkout -b feature/AmazingFeature`)
3. Commit your changes (`git commit -m 'Add some AmazingFeature'`)
4. Push to the branch (`git push origin feature/AmazingFeature`)
5. Open a Pull Request

---

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

## 🙏 Acknowledgments

- Spring Boot team for the excellent framework
- Apache Kafka for reliable event streaming
- The CQRS and Event Sourcing community for patterns and best practices

---

**Happy Coding! 🚀**
