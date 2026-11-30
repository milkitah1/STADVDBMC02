# STADVDB MCO2 – Steps 2 & 3 (distributed DB, concurrency + replication)

Data: NYC yellow taxi trips 2025, all 12 parquet months, 5,000 sampled rows/month (60,000 rows).
Table `trips`: trip_id, pickup_datetime, pu_location_id, trip_distance, fare_amount, payment_type (+ replication metadata).

| Node | Port | Contents |
|---|---|---|
| 1 central | 3407 | all rows |
| 2 | 3408 | pickup month Jan–Jun |
| 3 | 3409 | pickup month Jul–Dec |

## Run
```
python scripts/prepare_data.py      # parquet -> db/seed/node{1,2,3}.sql (DDB-level fragmentation)
docker compose up -d                # 3 MySQL nodes, same schema (db/schema.sql), seeded on first start
npm install
npm run verify                      # Step 2 checks (schema, fragmentation, no overlap, N2+N3 == N1)
npm run step3                       # Step 3: cases 1, 2, 3a, 3b x3 runs + isolation comparison
```
Logs go to `tests/results/`. Multi-VM deployment: run one compose service per VM and set `DB1_HOST/DB2_HOST/DB3_HOST` (and `_PORT`).

## Design (src/cluster.js)
- **Sharding (app level):** `fragmentOf(pickup_datetime)`: month ≤ 6 → node 2, else node 3; central holds everything. Pickup time is immutable so rows never change fragment.
- **Transparency:** every op is issued at any coordinator node; reads are routed to a node holding the row, writes to central or the owning node.
- **Replication:** write commits locally together with an `outbox` row (transactional outbox) for each other holder (fragment node → central, central → fragment node), then is pushed immediately; failures stay queued and are retried (`flushAll`, `recover`).
- **Concurrency control:** InnoDB row locks (`SELECT … FOR UPDATE`) serialise writers per node; replicas apply idempotently with last-writer-wins on `(version, origin_node)`, so concurrent writes from different nodes converge; deletes are tombstones so they replicate too.
- **Isolation level: REPEATABLE READ.** Measured in `npm run step3`: READ COMMITTED / UNCOMMITTED give non-repeatable reads; SERIALIZABLE keeps repeatable reads but readers take shared locks, so a writer waited ~470 ms for a 600 ms reader transaction; REPEATABLE READ (MVCC snapshots) gives repeatable reads with readers and writers not blocking each other.

## CCS Cloud deployment (done)
| Node | VM | Proxmox host | SSH | MySQL (forwarded to VM :3306) | Rows |
|---|---|---|---|---|---|
| 1 central | stadvdb-s03-11-server0 | hera | 20082 | 61081 | 60,000 |
| 2 | stadvdb-s03-11-server1 | artemis | 20083 | 61082 | 30,000 (Jan–Jun) |
| 3 | stadvdb-s03-11-server2 | athena | 20084 | 61083 | 30,000 (Jul–Dec) |

Host `103.231.240.136`; containers must be *Started* in Proxmox. MySQL 8 installed with apt (LXC, no Docker); schema = `db/schema.sql`, data = `db/seed/nodeN.sql`. SSH is key-only (root password login disabled).
Credentials for the DB user are in `.env.cloud` (gitignored: `DB_USER`, `DB_PASSWORD`, `DB_NAME`). Run the tests against the cloud:
```
# bash                                    # PowerShell: $env:NAME="value" for each, plus the .env.cloud values
set -a; . ./.env.cloud; set +a
export DB1_HOST=103.231.240.136 DB1_PORT=61081 DB2_HOST=103.231.240.136 DB2_PORT=61082 DB3_HOST=103.231.240.136 DB3_PORT=61083
npm run verify && npm run step3
```
Inside the VMs the nodes can reach each other on their internal IPs 10.20.200.82 / .83 / .84, port 3306.
