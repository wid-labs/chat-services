# Chat Services

A distributed chat system built with **Hexagonal Architecture**, featuring real-time messaging via WebSocket and cross-instance broadcasting through Kafka.

Each service chooses its own tech stack based on its workload characteristics — Go for high-concurrency WebSocket handling, Java/Spring WebFlux for reactive OAuth2 authentication.

![Go](https://img.shields.io/badge/Go-1.22-00ADD8?logo=go&logoColor=white)
![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.2-6DB33F?logo=springboot&logoColor=white)
![Kotlin](https://img.shields.io/badge/Kotlin-1.9-7F52FF?logo=kotlin&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white)

## Highlights

- **Hexagonal Architecture** across all services — domain logic is fully decoupled from infrastructure (DB, messaging, HTTP framework)
- **Cross-instance message broadcasting** — Kafka enables horizontal scaling; each Chat Service instance consumes all messages and broadcasts to its local WebSocket clients
- **OAuth2 + JWT authentication** — Google and GitHub login with reactive token management (5-min access / 14-day refresh)

## System Architecture (시스템 아키텍처)

```mermaid
graph TB
    Client["Client<br/>(React Native / Expo)"]

    subgraph Gateway["API Gateway (Kotlin / Spring Cloud Gateway)"]
    end

    subgraph ChatService["Chat Service (Go)"]
        CS_REST["REST + WebSocket<br/>(Gin)"]
        CS_Domain["Domain<br/>(RoomManager)"]
    end

    subgraph UserService["User Service (Java)"]
        US_REST["REST<br/>(Spring WebFlux)"]
        US_Domain["Domain<br/>(Auth + User)"]
    end

    subgraph Infrastructure
        MongoDB[(MongoDB)]
        Kafka["Kafka Cluster<br/>(3-broker KRaft)"]
        OAuth2["OAuth2 Providers<br/>(Google, GitHub)"]
    end

    Client --> Gateway
    Gateway -.->|TODO| ChatService
    Gateway -.->|TODO| UserService
    Client -->|WebSocket| CS_REST
    Client -->|HTTP| US_REST
    CS_REST --> CS_Domain
    US_REST --> US_Domain
    CS_Domain --> MongoDB
    CS_Domain --> Kafka
    US_Domain --> MongoDB
    US_Domain --> OAuth2
```

## Hexagonal Architecture (헥사고날 아키텍처)

Both services follow the Ports & Adapters pattern. External concerns (DB, Kafka, HTTP) are pushed to the boundary, keeping domain logic independent of any framework.

```mermaid
graph LR
    subgraph Driver["Driver Adapters (Inbound)"]
        REST["REST Controller"]
        WS["WebSocket Handler"]
    end

    subgraph Core["Application Core"]
        DP["Driver Ports<br/>(Use Case Interfaces)"]
        UC["Use Cases"]
        Domain["Domain Entities<br/>& Services"]
        DnP["Driven Ports<br/>(Repository / Broker Interfaces)"]
    end

    subgraph Driven["Driven Adapters (Outbound)"]
        Repo["MongoDB Repository"]
        Broker["Kafka Message Broker"]
        OAuthClient["OAuth2 Client"]
    end

    REST --> DP
    WS --> DP
    DP --> UC
    UC --> Domain
    UC --> DnP
    DnP --> Repo
    DnP --> Broker
    DnP --> OAuthClient
```

### Chat Service — Layer Structure (레이어 구조)

| Layer                | Path                                       | Responsibility                                                                                      |
| -------------------- | ------------------------------------------ | --------------------------------------------------------------------------------------------------- |
| **Domain**           | `domain/entity/`, `domain/service/`        | LiveRoom (thread-safe participant map), RoomManager (lifecycle + broadcast), Message, Room entities |
| **Application**      | `application/usecase/`, `application/dto/` | Join, Leave, Send (messenger), ReadMulti (message), DTOs, Mappers                                   |
| **Port (Driver)**    | `port/driver/`                             | Use case interfaces consumed by REST/WebSocket adapters                                             |
| **Port (Driven)**    | `port/driven/`                             | Repository, MessageBroker, Logger interfaces                                                        |
| **Adapter (Driver)** | `adapter/driver/rest/`                     | Gin HTTP handlers, WebSocket upgrade endpoint                                                       |
| **Adapter (Driven)** | `adapter/driven/`                          | MongoDB repositories, Kafka producer/consumer, config loader                                        |

### User Service — Layer Structure (레이어 구조)

| Layer                 | Path                                       | Responsibility                                                          |
| --------------------- | ------------------------------------------ | ----------------------------------------------------------------------- |
| **Domain**            | `domain/entity/`                           | User (email, name, profile, loginType), Authentication (JWT generation) |
| **Application**       | `application/service/`, `application/dto/` | AuthService (OAuth2 flow), UserService, DTOs, MapStruct mappers         |
| **Port (Driving)**    | `port/driving/`                            | AuthServicePort, UserServicePort                                        |
| **Port (Driven)**     | `port/driven/`                             | Oauth2ClientPort, UserRepositoryPort                                    |
| **Adapter (Driving)** | `adapter/driving/rest/`                    | Spring WebFlux controllers                                              |
| **Adapter (Driven)**  | `adapter/driven/`                          | Google/GitHub OAuth2 clients, MongoDB reactive repository               |

## Tech Decisions (기술 선택)

### Why Go for Chat Service

Go's goroutine model handles thousands of concurrent WebSocket connections with minimal memory overhead. Each connection maps to a lightweight goroutine rather than an OS thread. The Kafka consumer runs in its own goroutine alongside the HTTP server — no thread pool tuning required.

### Why Spring WebFlux for User Service

OAuth2 login involves multiple sequential HTTP calls (token exchange → user resource fetch → DB upsert → JWT generation). WebFlux's reactive pipeline keeps these I/O-bound operations non-blocking. Spring's mature OAuth2 ecosystem also reduces boilerplate for multi-provider support.

### Why Kafka over Redis Pub/Sub

The system needs cross-instance message broadcasting — when a user sends a message, all Chat Service instances must relay it to their local WebSocket clients. Kafka's consumer group model with unique group IDs per instance ensures every instance receives every message. The 3-broker KRaft cluster eliminates ZooKeeper dependency while maintaining fault tolerance.

### Why MongoDB

Chat messages are naturally document-shaped (userId, roomId, message, timestamps). Schema flexibility supports evolving message formats without migrations. Cursor-based pagination over `_id` provides efficient message history queries.

## Message Flow (메시지 흐름)

```mermaid
sequenceDiagram
    participant C1 as Client A
    participant S1 as Chat Service (Instance 1)
    participant K as Kafka
    participant S2 as Chat Service (Instance 2)
    participant C2 as Client B

    C1->>S1: WebSocket message
    S1->>S1: Persist to MongoDB
    S1->>K: Publish to chat topic
    K->>S1: Consume (own message)
    K->>S2: Consume (same message)
    S1->>C1: Broadcast to local clients
    S2->>C2: Broadcast to local clients
```

Each instance generates a **unique Kafka consumer group ID** (appending UUID at startup), so every instance receives all messages independently — enabling horizontal scaling without shared state.

## API Endpoints

### Chat Service

| Method | Path                                                   | Description                                 |
| ------ | ------------------------------------------------------ | ------------------------------------------- |
| `GET`  | `/api/v1/chat?roomId={id}&userId={id}`                 | WebSocket upgrade — join a chat room        |
| `GET`  | `/api/v1/messages/room/:room_id?cursor={id}&limit={n}` | Query messages with cursor-based pagination |

### User Service

| Method | Path                                  | Description                                 |
| ------ | ------------------------------------- | ------------------------------------------- |
| `POST` | `/auth/v1/login/oauth2`               | OAuth2 login (exchange code for JWT tokens) |
| `GET`  | `/auth/v1/token/access/:refreshToken` | Refresh access token                        |
| `GET`  | `/api/v1/user/{userId}`               | Get user by ID                              |
| `POST` | `/api/v1/user`                        | Create user (test endpoint)                 |

## Getting Started (시작하기)

### Requirements

- Docker >= 26.0.0
- Go 1.22
- Java 17

### Chat Service

**Environment variables:**

| Variable                                         | Description                   |
| ------------------------------------------------ | ----------------------------- |
| `REST_PORT`                                      | HTTP server port              |
| `MONGODB_HOST`, `MONGODB_PORT`                   | MongoDB connection            |
| `MONGODB_USER`, `MONGODB_PASSWORD`, `MONGODB_DB` | MongoDB credentials           |
| `KAFKA_{1,2,3}_HOST`, `KAFKA_{1,2,3}_PORT`       | Kafka broker addresses        |
| `KAFKA_CHAT_TOPIC`                               | Kafka topic for chat messages |
| `KAFKA_CLIENT_ID`, `KAFKA_GROUP_ID`              | Kafka client identifiers      |

```sh
# Start infrastructure (MongoDB, 3 Kafka brokers, Kafka UI, Mongo Express)
cd server/chat-service
docker-compose up -d

# Run server
go run cmd/main/main.go
```

### User Service

**Environment variables:**

| Variable                                                                            | Description         |
| ----------------------------------------------------------------------------------- | ------------------- |
| `REST_PORT`                                                                         | HTTP server port    |
| `MONGODB_HOST`, `MONGODB_PORT`                                                      | MongoDB connection  |
| `MONGODB_USER`, `MONGODB_PASSWORD`, `MONGODB_DB`, `MONGODB_AUTH_DB`                 | MongoDB credentials |
| `GOOGLE_OAUTH_CLIENT_ID`, `GOOGLE_OAUTH_CLIENT_SECRET`, `GOOGLE_OAUTH_REDIRECT_URI` | Google OAuth2       |
| `GITHUB_OAUTH_CLIENT_ID`, `GITHUB_OAUTH_CLIENT_SECRET`, `GITHUB_OAUTH_REDIRECT_URI` | GitHub OAuth2       |

```sh
# Start infrastructure (MongoDB, Mongo Express)
cd server/user-service
docker-compose up -d

# Run server
./run.sh
```

## Project Structure (프로젝트 구조)

```
chat-services/
├── client/                              # React Native (Expo)
│   └── src/screen/                      # App screens (signin, home, profile)
├── server/
│   ├── chat-service/                    # Go — real-time chat
│   │   ├── cmd/main/                    # Entry point + DI
│   │   └── internal/
│   │       ├── adapter/
│   │       │   ├── driver/rest/         # Gin handlers (messenger, message)
│   │       │   └── driven/             # MongoDB repos, Kafka broker, config
│   │       ├── application/            # Use cases, DTOs, mappers
│   │       ├── domain/                 # Entities (LiveRoom, Message, Room), RoomManager service
│   │       └── port/                   # Driver + Driven interfaces
│   ├── user-service/                    # Java — authentication
│   │   └── src/main/java/.../
│   │       ├── adapter/
│   │       │   ├── driving/rest/       # Spring WebFlux controllers
│   │       │   └── driven/            # OAuth2 clients, MongoDB repository
│   │       ├── application/           # Services, DTOs, MapStruct mappers
│   │       ├── domain/                # User, Authentication entities
│   │       └── port/                  # Driving + Driven interfaces
│   └── gateway/                        # Kotlin — API Gateway (TODO)
└── .github/                            # Issue + PR templates
```

## Status (현황)

- [x] **Chat Service** — WebSocket, Kafka broadcasting, MongoDB persistence, cursor pagination
- [x] **User Service** — OAuth2 (Google, GitHub), JWT (access + refresh), reactive MongoDB
- [ ] **API Gateway** — Spring Cloud Gateway routing rules
- [ ] **Client** — Full UI implementation (currently stub screens)
- [ ] **Test coverage** — Expand beyond concurrency tests
