# Admin Fault Injection API Contracts

## Overview

These endpoints allow administrators to simulate failures in the Continuum distributed system for fault-tolerance testing.

All fault injection endpoints must only be available when:

`FAULTS_ENABLED=true`

---

## 1. Network Partition

**Endpoint:** `POST /admin/faults/partition`

**Purpose:** Simulates network partitioning by blocking communication between selected nodes.

**Request Body:**

```json
{
  "blockedPeers": ["worker-2", "worker-3"]
}
```

**Expected Response:**

- HTTP 200 OK when partition is applied.
- HTTP 400 Bad Request for invalid peer information.
- HTTP 403 Forbidden when fault injection is disabled.

## 2. Heal Network Partition

**Endpoint:** `POST /admin/faults/heal`

**Purpose:** Restores communication between previously blocked nodes.

**Request Body:**

```json
{
  "blockedPeers": ["worker-2", "worker-3"]
}
```

**Expected Response:**

- HTTP 200 OK when communication is restored.
- HTTP 403 Forbidden when fault injection is disabled.

## 3. Clock Offset

**Endpoint:** `POST /admin/faults/clock-offset`

**Purpose:** Simulates clock differences between distributed nodes.

**Request Body:**

```json
{
  "nodeId": "worker-2",
  "offsetMs": 5000
}
```

**Expected Response:**

- HTTP 200 OK when clock offset is applied.
- HTTP 400 Bad Request for invalid values.
- HTTP 403 Forbidden when fault injection is disabled.

## 4. Pause Node

**Endpoint:** `POST /admin/faults/pause`

**Purpose:** Temporarily pauses a selected node to simulate an unavailable node.

**Request Body:**

```json
{
  "nodeId": "worker-2",
  "durationMs": 10000
}
```

**Expected Response:**

- HTTP 200 OK when pause is initiated.
- HTTP 400 Bad Request for invalid values.
- HTTP 403 Forbidden when fault injection is disabled.

---

## Security and Safety

- Fault injection endpoints must be disabled by default.
- Only authorized administrators should access these endpoints.
- All fault injection operations should be logged.
- Fault injection must not be enabled in production environments.

## Testing

The endpoints should be tested for:

- Successful fault injection.
- Invalid request parameters.
- Behaviour when `FAULTS_ENABLED=false`.
- Recovery after faults are removed.
