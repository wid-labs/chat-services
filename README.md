# Chat Services

**Hexagonal Architecture**로 구축한 분산 채팅 시스템으로, WebSocket을 통한 실시간 메시징과 Kafka를 통한 인스턴스 간 broadcasting을 제공합니다.

각 서비스는 워크로드 특성에 맞춰 기술 스택을 선택합니다 — 높은 동시성의 WebSocket 처리에는 Go를, reactive OAuth2 인증에는 Java/Spring WebFlux를 사용합니다.

![Go](https://img.shields.io/badge/Go-1.22-00ADD8?logo=go&logoColor=white)
![Java](https://img.shields.io/badge/Java-17-ED8B00?logo=openjdk&logoColor=white)
![Spring Boot](https://img.shields.io/badge/Spring_Boot-3.2-6DB33F?logo=springboot&logoColor=white)
![Kotlin](https://img.shields.io/badge/Kotlin-1.9-7F52FF?logo=kotlin&logoColor=white)
![Kafka](https://img.shields.io/badge/Kafka-KRaft-231F20?logo=apachekafka&logoColor=white)
![MongoDB](https://img.shields.io/badge/MongoDB-47A248?logo=mongodb&logoColor=white)

## 주요 특징 (Highlights)

- **Hexagonal Architecture** — 모든 서비스에 적용. 도메인 로직이 인프라(DB, messaging, HTTP framework)와 완전히 분리됩니다
- **인스턴스 간 메시지 broadcasting** — Kafka로 수평 확장을 지원. 각 Chat Service 인스턴스는 모든 메시지를 consume하여 자신에게 연결된 local WebSocket 클라이언트에게 broadcast합니다
- **OAuth2 + JWT 인증** — Google·GitHub 로그인과 reactive 토큰 관리(access 5분 / refresh 14일)

## 시스템 아키텍처 (System Architecture)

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

## 헥사고날 아키텍처 (Hexagonal Architecture)

두 서비스 모두 Ports & Adapters 패턴을 따릅니다. 외부 관심사(DB, Kafka, HTTP)를 경계 바깥으로 밀어내어 도메인 로직이 어떤 framework에도 의존하지 않도록 유지합니다.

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

### Chat Service — 레이어 구조 (Layer Structure)

| Layer                | Path                                       | 책임                                                                                              |
| -------------------- | ------------------------------------------ | ------------------------------------------------------------------------------------------------- |
| **Domain**           | `domain/entity/`, `domain/service/`        | LiveRoom (thread-safe participant map), RoomManager (lifecycle + broadcast), Message, Room entity |
| **Application**      | `application/usecase/`, `application/dto/` | Join, Leave, Send (messenger), ReadMulti (message), DTO, Mapper                                   |
| **Port (Driver)**    | `port/driver/`                             | REST/WebSocket adapter가 소비하는 use case interface                                              |
| **Port (Driven)**    | `port/driven/`                             | Repository, MessageBroker, Logger interface                                                       |
| **Adapter (Driver)** | `adapter/driver/rest/`                     | Gin HTTP handler, WebSocket upgrade endpoint                                                      |
| **Adapter (Driven)** | `adapter/driven/`                          | MongoDB repository, Kafka producer/consumer, config loader                                        |

### User Service — 레이어 구조 (Layer Structure)

| Layer                 | Path                                       | 책임                                                              |
| --------------------- | ------------------------------------------ | ----------------------------------------------------------------- |
| **Domain**            | `domain/entity/`                           | User (email, name, profile, loginType), Authentication (JWT 생성) |
| **Application**       | `application/service/`, `application/dto/` | AuthService (OAuth2 flow), UserService, DTO, MapStruct mapper     |
| **Port (Driving)**    | `port/driving/`                            | AuthServicePort, UserServicePort                                  |
| **Port (Driven)**     | `port/driven/`                             | Oauth2ClientPort, UserRepositoryPort                              |
| **Adapter (Driving)** | `adapter/driving/rest/`                    | Spring WebFlux controller                                         |
| **Adapter (Driven)**  | `adapter/driven/`                          | Google/GitHub OAuth2 client, MongoDB reactive repository          |

## 기술 선택 (Tech Decisions)

### Chat Service에 Go를 선택한 이유

Go의 goroutine 모델은 최소한의 메모리 오버헤드로 수천 개의 동시 WebSocket 연결을 처리합니다. 각 연결은 OS thread가 아닌 경량 goroutine에 매핑됩니다. Kafka consumer는 HTTP 서버와 함께 자체 goroutine에서 실행되므로 thread pool 튜닝이 필요 없습니다.

### User Service에 Spring WebFlux를 선택한 이유

OAuth2 로그인은 여러 개의 순차적 HTTP 호출(token 교환 → user resource 조회 → DB upsert → JWT 생성)을 포함합니다. WebFlux의 reactive pipeline은 이런 I/O-bound 작업을 non-blocking으로 유지합니다. 또한 Spring의 성숙한 OAuth2 생태계는 다중 provider 지원에 필요한 boilerplate를 줄여줍니다.

### Redis Pub/Sub 대신 Kafka를 선택한 이유

이 시스템은 인스턴스 간 메시지 broadcasting이 필요합니다 — 사용자가 메시지를 보내면 모든 Chat Service 인스턴스가 각자의 local WebSocket 클라이언트에게 이를 전달해야 합니다. 인스턴스마다 고유한 group ID를 갖는 Kafka의 consumer group 모델은 모든 인스턴스가 모든 메시지를 받도록 보장합니다. 3-broker KRaft 클러스터는 ZooKeeper 의존성을 제거하면서도 fault tolerance를 유지합니다.

### MongoDB를 선택한 이유

채팅 메시지는 본질적으로 document 형태(userId, roomId, message, timestamp)입니다. schema 유연성 덕분에 migration 없이 변화하는 메시지 포맷을 수용할 수 있습니다. `_id` 기반의 cursor pagination은 효율적인 메시지 히스토리 조회를 제공합니다.

## 메시지 흐름 (Message Flow)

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

각 인스턴스는 **고유한 Kafka consumer group ID**를 생성하므로(시작 시 UUID를 덧붙임), 모든 인스턴스가 독립적으로 모든 메시지를 받습니다 — 공유 상태 없이 수평 확장이 가능합니다.

## API Endpoints

### Chat Service

| Method | Path                                                   | 설명                              |
| ------ | ------------------------------------------------------ | --------------------------------- |
| `GET`  | `/api/v1/chat?roomId={id}&userId={id}`                 | WebSocket upgrade — 채팅방 입장   |
| `GET`  | `/api/v1/messages/room/:room_id?cursor={id}&limit={n}` | cursor pagination으로 메시지 조회 |

### User Service

| Method | Path                                  | 설명                                     |
| ------ | ------------------------------------- | ---------------------------------------- |
| `POST` | `/auth/v1/login/oauth2`               | OAuth2 로그인 (code를 JWT 토큰으로 교환) |
| `GET`  | `/auth/v1/token/access/:refreshToken` | access token 갱신                        |
| `GET`  | `/api/v1/user/{userId}`               | ID로 사용자 조회                         |
| `POST` | `/api/v1/user`                        | 사용자 생성 (테스트용 endpoint)          |

## 시작하기 (Getting Started)

### 요구 사항 (Requirements)

- Docker >= 26.0.0
- Go 1.22
- Java 17

### Chat Service

**환경 변수:**

| Variable                                         | 설명                      |
| ------------------------------------------------ | ------------------------- |
| `REST_PORT`                                      | HTTP 서버 포트            |
| `MONGODB_HOST`, `MONGODB_PORT`                   | MongoDB 연결              |
| `MONGODB_USER`, `MONGODB_PASSWORD`, `MONGODB_DB` | MongoDB 인증 정보         |
| `KAFKA_{1,2,3}_HOST`, `KAFKA_{1,2,3}_PORT`       | Kafka broker 주소         |
| `KAFKA_CHAT_TOPIC`                               | 채팅 메시지용 Kafka topic |
| `KAFKA_CLIENT_ID`, `KAFKA_GROUP_ID`              | Kafka client 식별자       |

```sh
# 인프라 실행 (MongoDB, Kafka broker 3개, Kafka UI, Mongo Express)
cd server/chat-service
docker-compose up -d

# 서버 실행
go run cmd/main/main.go
```

### User Service

**환경 변수:**

| Variable                                                                            | 설명              |
| ----------------------------------------------------------------------------------- | ----------------- |
| `REST_PORT`                                                                         | HTTP 서버 포트    |
| `MONGODB_HOST`, `MONGODB_PORT`                                                      | MongoDB 연결      |
| `MONGODB_USER`, `MONGODB_PASSWORD`, `MONGODB_DB`, `MONGODB_AUTH_DB`                 | MongoDB 인증 정보 |
| `GOOGLE_OAUTH_CLIENT_ID`, `GOOGLE_OAUTH_CLIENT_SECRET`, `GOOGLE_OAUTH_REDIRECT_URI` | Google OAuth2     |
| `GITHUB_OAUTH_CLIENT_ID`, `GITHUB_OAUTH_CLIENT_SECRET`, `GITHUB_OAUTH_REDIRECT_URI` | GitHub OAuth2     |

```sh
# 인프라 실행 (MongoDB, Mongo Express)
cd server/user-service
docker-compose up -d

# 서버 실행
./run.sh
```

## 프로젝트 구조 (Project Structure)

```
chat-services/
├── client/                              # React Native (Expo)
│   └── src/screen/                      # 앱 화면 (signin, home, profile)
├── server/
│   ├── chat-service/                    # Go — 실시간 채팅
│   │   ├── cmd/main/                    # 진입점 + DI
│   │   └── internal/
│   │       ├── adapter/
│   │       │   ├── driver/rest/         # Gin handler (messenger, message)
│   │       │   └── driven/             # MongoDB repo, Kafka broker, config
│   │       ├── application/            # Use case, DTO, mapper
│   │       ├── domain/                 # Entity (LiveRoom, Message, Room), RoomManager service
│   │       └── port/                   # Driver + Driven interface
│   ├── user-service/                    # Java — 인증
│   │   └── src/main/java/.../
│   │       ├── adapter/
│   │       │   ├── driving/rest/       # Spring WebFlux controller
│   │       │   └── driven/            # OAuth2 client, MongoDB repository
│   │       ├── application/           # Service, DTO, MapStruct mapper
│   │       ├── domain/                # User, Authentication entity
│   │       └── port/                  # Driving + Driven interface
│   └── gateway/                        # Kotlin — API Gateway (TODO)
└── .github/                            # Issue + PR 템플릿
```

## 현황 (Status)

- [x] **Chat Service** — WebSocket, Kafka broadcasting, MongoDB 영속화, cursor pagination
- [x] **User Service** — OAuth2 (Google, GitHub), JWT (access + refresh), reactive MongoDB
- [ ] **API Gateway** — Spring Cloud Gateway 라우팅 규칙
- [ ] **Client** — 전체 UI 구현 (현재 stub 화면)
- [ ] **Test coverage** — 동시성 테스트 외 범위 확장
