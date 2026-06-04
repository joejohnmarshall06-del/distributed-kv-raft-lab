# Distributed KV Raft Lab

An interview-grade distributed systems project: a deterministic Raft-inspired replicated key-value store with leader election, log replication, quorum commit, network partitions, healing, and scenario tests.

This project is intentionally small enough to explain in an interview and deep enough to support serious follow-up questions about consistency, fault tolerance, leader election, quorum behavior, and state-machine replication.

## Why This Is Interview-Grade

- Demonstrates distributed consensus fundamentals.
- Includes deterministic failure scenarios instead of only happy-path demos.
- Models network partitions and recovery.
- Separates protocol logic from tests and demos.
- Uses no framework magic, so every important behavior is inspectable.

## Features

- Raft-style terms, votes, leaders, and followers
- Majority quorum leader election
- Replicated append-only command log
- Commit after majority acknowledgement
- State-machine application into a key-value store
- Network partition and heal simulation
- Stale leader rejection through term checks
- Deterministic tests using Node's built-in test runner
- CLI demo scenario

## Run

```powershell
npm test
npm run demo
```

## Core Files

- `src/raft.js`: cluster, node, election, replication, partition logic
- `src/demo.js`: runnable scenario
- `test/raft.test.js`: deterministic correctness tests
- `docs/system-design.md`: architecture and interview discussion notes

## Example

```js
import { Cluster } from "./src/raft.js";

const cluster = new Cluster(["n1", "n2", "n3"]);
cluster.elect("n1");
cluster.put("n1", "feature_flag", "enabled");

console.log(cluster.read("n2", "feature_flag"));
```

## Interview Talking Points

- Why Raft elects one leader per term under majority quorum.
- Why writes require a majority before commit.
- What happens when a former leader is partitioned.
- Why followers reject stale terms.
- How log replay creates deterministic state-machine replication.
- What this model intentionally omits from production Raft.

