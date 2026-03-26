# MatchMaking System

A distributed matchmaking backend built with .NET 9, Kafka, and Redis.

## Architecture

```
Player → POST /matchmaking/search
              ↓
         MatchMaking.Service  →  Kafka [matchmaking.request]  →  MatchMaking.Worker (x2)
                                                                          ↓
                                                                    Redis (shared queue)
                                                                          ↓
         MatchMaking.Service  ←  Kafka [matchmaking.complete] ←  MatchMaking.Worker
              ↓
         Redis (match results per userId)
              ↓
Player ← GET /matchmaking/match
```

Two worker instances consume from the same Kafka consumer group. A Redis Lua script ensures atomic match formation — no duplicate matches, no lost players.

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/)

That's it. No .NET SDK or other tools required on the client machine.

## Running the Solution

### 1. Clone the repository

```bash
git clone https://github.com/MrGeoSerge/MatchMaking.git
cd MatchMaking/Backend
```

### 2. Start all services

```bash
docker compose up --build
```

This will build and start:
- Zookeeper + Kafka
- Redis
- MatchMaking.Service (HTTP API on port 8080)
- MatchMaking.Worker (2 instances)

**First startup takes ~1–2 minutes** while Docker downloads base images and builds the projects.

### 3. Verify everything is running

```bash
docker compose ps
```

All containers should show `Up` or `running (healthy)`.

### 4. Stop everything

```bash
docker compose down
```

---

## Testing

### Send match search requests

Send requests for 3 different players (all need to be different users to form a match):

```bash
curl -X POST "http://localhost:8080/matchmaking/search?userId=player1"
curl -X POST "http://localhost:8080/matchmaking/search?userId=player2"
curl -X POST "http://localhost:8080/matchmaking/search?userId=player3"
```

All three return `204 No Content`.

### Check match result

Wait a moment for the worker to process, then:

```bash
curl "http://localhost:8080/matchmaking/match?userId=player1"
```

Expected response (`200 OK`):
```json
{
  "matchId": "45ae548e-d72f-438d-bf1a-f1692a699a81",
  "userIds": ["player1", "player2", "player3"]
}
```

If the match isn't formed yet, you'll receive `404 Not Found` — just wait a second and retry.

### Test rate limiting

Send two requests for the same user within 100ms:

```bash
curl -X POST "http://localhost:8080/matchmaking/search?userId=player1"
curl -X POST "http://localhost:8080/matchmaking/search?userId=player1"
```

The second request returns `429 Too Many Requests`.

### Send 6 players — expect 2 matches

```bash
for i in 1 2 3 4 5 6; do
  curl -X POST "http://localhost:8080/matchmaking/search?userId=player$i"
  sleep 0.2
done
```

Then check any player — they should each be in a match of 3.

### Invalid request

```bash
curl -X POST "http://localhost:8080/matchmaking/search"
# → 400 Bad Request: userId is required

curl "http://localhost:8080/matchmaking/match?userId=unknown"
# → 404 Not Found
```

---

## Configuration

| Setting | Default | Description |
|---------|---------|-------------|
| `MatchMaking:MatchSize` | `3` | Number of players required to form a match |
| `Kafka:BootstrapServers` | `localhost:9092` | Kafka broker address |
| `Redis:ConnectionString` | `localhost:6379` | Redis connection string |

To change match size, edit `MatchMaking__MatchSize` in `docker-compose.yml` under both worker services.

---

## Project Structure

```
Backend/
├── docker-compose.yml
├── README.md
├── MatchMaking/                        # MatchMaking.Service — HTTP API
│   ├── Controllers/
│   │   └── MatchMakingController.cs
│   ├── Models/
│   │   ├── MatchResult.cs
│   │   └── MatchCompleteMessage.cs
│   ├── Services/
│   │   ├── KafkaProducerService.cs
│   │   └── KafkaConsumerService.cs
│   └── Program.cs
└── MatchMaking.Worker/                 # MatchMaking.Worker — Background processor
    ├── Models/
    │   └── MatchCompleteMessage.cs
    ├── Services/
    │   └── MatchMakingWorkerService.cs
    └── Program.cs
```
