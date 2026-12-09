# Continuum

A fault-tolerant distributed task scheduling and execution engine developed for demonstrating how distributed systems work.

## Technology Stack

- Java 21
- Spring Boot
- Maven
- gRPC and Protocol Buffers (planned)
- SQLite (planned)
- React and TypeScript
- Docker Compose (planned)

## Project Structure

| Directory | Responsibility |
|---|---|
| `backend/protocol` | Shared communication contracts |
| `backend/core` | Core distributed algorithms |
| `backend/scheduler` | Scheduler node application |
| `backend/worker` | Task execution application |
| `backend/integration-tests` | Distributed system testing |
| `frontend` | Web dashboard |
| `infrastructure` | Deployment and monitoring |
| `scripts` | Automation and fault injection |
| `docs` | Project documentation |

## Prerequisites

- Java 21
- Node.js 24 LTS
- Docker (for future cluster deployment)

## Build the Backend

Windows:

```powershell
cd backend
.\mvnw.cmd clean install
```

Linux/macOS:

```bash
cd backend
./mvnw clean install
```

## Run the Scheduler

From the backend directory:

```bash
java -jar scheduler/target/scheduler-0.1.0-SNAPSHOT.jar
```

Health endpoint: http://localhost:8080/actuator/health

## Run the Frontend

```bash
cd frontend
npm install
npm run dev
```

Frontend: http://localhost:5173

## Development Status

Initial project setup. Distributed mechanisms are under development.