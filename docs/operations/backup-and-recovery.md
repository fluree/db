# Planning backup and recovery

Use this page to decide how to run Fluree in production: how many machines, in how many zones, how often to back up, and how long you would be down after losing something. The times were measured on AWS, on the machines and data [described below](#how-these-were-measured). For the procedures, see [Raft clusters](raft-clusters.md#backup-and-restore) and [`fluree backup`](../cli/backup.md).

## What protects you from what

| What happens | How you recover | Effect on writes | Data lost |
| --- | --- | --- | --- |
| One node of a [three-zone cluster](#a-cluster-across-three-zones) fails, or its whole zone does | The other two nodes take over by themselves | Writes pause for 2–5 seconds | None |
| You restart or upgrade a cluster, one node at a time | The other two nodes take over by themselves | Writes pause for under a second when a follower restarts, and for about 4 seconds when the leader does | None |
| A person or an application changes or deletes the wrong data | Undo the commit with [`fluree branch revert`](../cli/branch.md#fluree-branch-revert), or look up the earlier data with [time travel](../concepts/time-travel.md) | Writes do not stop | None |
| Someone deletes a ledger with [`fluree drop --hard`](../cli/drop.md) | Restore a backup taken before the drop into a separate cluster | Writes to other ledgers do not stop | What was written to that ledger after that backup |
| Every node and its disk is lost, or the bucket is | Restore the last backup into a new cluster | Writes stop until the new cluster is up and [the restore is done](#how-long-a-backup-and-a-restore-take) | What was written after the last backup |
| The whole region is lost | Restore the last backup into a new cluster in the region that holds the repository, which must be a different one | Writes stop until the new cluster is up and [the restore is done](#how-long-a-backup-and-a-restore-take) | What was written after the last backup |

A cluster and a backup do not replace each other. A cluster keeps working when a machine fails, but it carries out a wrong delete on every node like any other write, and its nodes share one store. A backup is a second copy of that store, together with the record of which commit each ledger is at.

## How often to back up

A run copies only what the repository does not have yet, and it does not pause the cluster. So the first backup is the long one, and you can afford to run the later ones often:

| Run | Time, at every size measured |
| --- | --- |
| Nothing changed since the last one | 1 s |
| 1,000 commits since the last one | 4 s |

**What you can lose is what was written since the last finished run.** Every 15 minutes is a sound default, and every 5 minutes is cheap for most deployments. Only one run works on a repository at a time, so leave more time between runs than a run takes.

## How long a backup and a restore take

Both stores are in S3, in one region:

| Data | Triples | Store | Files | First backup | Restore |
| --- | --: | --: | --: | --: | --: |
| Orders and customers | 10 million | 0.2 GB | 200 | 5 s | 7 s |
| Orders and customers | 100 million | 2.3 GB | 1,800 | 25 s | 28 s |
| Orders and customers | 500 million | 11.8 GB | 8,900 | 2 min 31 s | 3 min 16 s |
| DBLP bibliography | 10 million | 0.4 GB | 66,000 | 2 min 56 s | 2 min 58 s |
| DBLP bibliography | 100 million | 4.3 GB | 68,000 | 3 min 32 s | 3 min 30 s |
| DBLP bibliography | 574 million | 24.7 GB | 78,000 | 5 min 25 s | 6 min 9 s |

**To estimate yours, allow one minute for every 5 GB or every 20,000 files in the store, whichever comes to more.** Plan with twice that. The store holds a few more than a backup copies. Count both with:

```bash
aws s3 ls --recursive --summarize s3://fluree-prod/cluster/ | tail -2
```

The files matter because each is a request of its own. DBLP has so many because its identifiers begin in tens of thousands of different ways, and Fluree keeps files for each beginning (a [namespace](../concepts/iri-and-context.md)). The orders data uses six. A store that takes many small transactions has many files too, as a backup copies one for each commit.

An [encrypted](../cli/backup.md#encryption) repository took 5–15% longer. Its files pass through the machine that runs the command instead of going from bucket to bucket, so give that machine a good network.

If a run or a restore stops partway, run the same command again. It carries on from what it had copied. A long restore can stop on a single slow upload: one of the four at 500 million triples did, on a commit file of 270 MB that was not through after 35 s. On a slow network, raise [`s3WriteTimeoutMs`](../reference/connection-config-jsonld.md) in the connection config.

### After a restore

Ledgers and branches appear all at once when the restore finishes, and take writes and queries at once. The first query of a ledger loads its index and reads the commits the index does not cover yet. That took 0.1 s for the orders data, 4–5 s when there were 1,000 such commits, and up to 14 s for DBLP. BM25 and vector indexes are rebuilt from their ledgers, and add their own time. See [Restoring into a new cluster](raft-clusters.md#restoring-into-a-new-cluster) for the steps.

### A whole cluster lost and brought back

Three nodes in three zones served 48 ledgers with 84,000 commits. Clients went on writing 24 commits a second while the backups ran. Then all three nodes were killed, and three new ones took their place over an empty store:

| Step | Time |
| --- | --: |
| First backup, with clients writing | 2 min 19 s |
| The next one, a minute later | 14 s |
| The last one before the loss | 5 s |
| *All three nodes are lost* | |
| Start three new nodes and initialize the first | 1 s |
| Restore | 2 min 23 s |
| Add the other two nodes | under 1 s |
| Open 24 of the ledgers for the first time | 6 s |
| **From the first new node to serving everything** | **2 min 30 s** |

The clients did not notice the backups: commits took as long during the first one as before it. After the restore, each of the 63,720 writes that clients had been told succeeded was there, once.

Time to notice, to decide and to start machines comes on top, and is usually most of it. **Practise a restore** into a separate cluster and a separate bucket before you need one, and again when your data has grown a few times over.

## A cluster across three zones

Run three nodes, one in each of three zones of a region, over one shared bucket. A majority must be up to commit, so:

| Nodes | Zones | What it can lose and still accept writes |
| --- | --- | --- |
| 3 | 3 (1 + 1 + 1) | Any one node, or any one zone |
| 3 | 2 (2 + 1) | Any one node. Losing the zone with two nodes stops writes |
| 5 | 3 (2 + 2 + 1) | Any two nodes, or any one zone |

Two zones are not enough however many nodes you run: the zone with the majority takes the cluster down with it. Five nodes are for keeping a spare while one is out for an upgrade or a repair.

**Distance between zones costs little.** Zones of a region are about a millisecond apart. With one small transaction at a time per ledger and 24 ledgers, a commit on S3 took 107 ms at the median and 170 ms at the 99th percentile.

### What clients see when a node is lost

Writes pause while the other nodes take over: 2–3 seconds for the branches a lost follower was committing, and 4–5 seconds for all of them when the leader is lost. Reads go on at the other nodes. A leader that was cut off and does not know it has been replaced cannot commit anything, because every commit needs a majority of the nodes to accept it. In 80 induced failures no acknowledged write was lost and none ran twice. [How long a failure lasts](raft-clusters.md#how-long-a-failure-lasts) has each case, the rare longer election included.

"Zero downtime" therefore means that a write may be slow or need a retry for a few seconds, not that no client ever notices. Three things on the client's side decide whether anyone does:

- **Retry `502`, `503` and `504`, with the same `Idempotency-Key`.** Then a write that did go through is not made twice.
- **Set a timeout, and try another node when it passes.** A machine that loses power answers nothing, so a request sent to it waits for as long as the client allows. A client that allowed 3 s had its write in 3–10 s, depending on how often it went back to the dead node. One that allowed 15 s waited 15 s or more. Allow long transactions more.
- **Put a load balancer in front, checking `/health` every few seconds.** It stops sending requests to a dead node. `/health` says that a node's process answers, not that the node is up to date: one cut off from the others still answers, and serves reads that fall behind.

### When the indexes fall behind

Each node builds the indexes of the branches it commits. On S3 a node kept up with about 40 small commits a second. Above that rate the indexes fall behind, and two things slow down until they catch up: queries, which read the unindexed commits from memory, and taking over a dead node's branches, because the new owner first reads each unindexed commit from S3, at about 25 ms each. With 340 of them it took 8 s instead of 2.

Watch the gap between a ledger's `commit_t` and `index_t` ([`fluree info`](../cli/info.md) shows both). If it keeps growing, combine small transactions into larger ones, spread the load over more ledgers and nodes, or raise `--reindex-min-bytes` so that each build covers more commits.

## What to provision

- **Nodes:** each must hold the working set of the whole cluster in memory, not a third of it, since any node serves any read, and two must carry the load of three when one is out. See [Hardware sizing](hardware-benchmarks.md) for processors and disks.
- **Local disk:** very little for Raft itself: 11 MB after 43,000 commits. It must be durable, and each node needs its own.
- **The bucket:** one, in the cluster's region. S3 keeps its own copies in three zones, so the bucket needs no attention when a zone is lost.
- **The machine that backs up:** 2 CPUs and 8 GB of memory. Held to 2 CPUs, the backup of 500 million triples took as long as with 16. A run used up to 4 GB. It can be a small instance started by a schedule, and need not be one of the nodes.
- **The repository:** as large as the store, plus what later checkpoints add. Keep it in another account so that whoever can delete the cluster cannot delete its backups, and in another region if you must survive losing one.

## How these were measured

December 2026, in AWS `us-east-1`, with the server and command of that month's main branch. The command ran on an `m7a.4xlarge` (16 vCPU, 64 GB). The cluster was three `m7a.2xlarge` (8 vCPU, 32 GB) in three zones, over one S3 bucket.

- **Orders and customers** is generated: customers, products, orders and order lines, about 22 triples an order. Its times are medians of four runs, or three for the largest restore, whose fourth stopped as described above. Each was within 25% of its median.
- **DBLP** is the public bibliography used in [Hardware sizing](hardware-benchmarks.md), and its first 10 and 100 million triples. Each was measured once.
- **Node losses** were made under a steady 24 commits a second, over 24 ledgers. Each kind was repeated 7 to 15 times. A node was stopped (`systemctl stop`), killed (`SIGKILL`), crashed (an immediate reboot) or cut off (all its traffic dropped).
