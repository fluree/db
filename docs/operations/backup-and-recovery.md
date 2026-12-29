# Planning backup and recovery

Use this page to decide how to run Fluree in production: how many nodes to run, how many availability zones to spread them over, how often to back up, and how long an outage could last. The times were measured on AWS, with the machines and data [described below](#how-these-were-measured). For step-by-step instructions, see [Raft clusters](raft-clusters.md#backup-and-restore) and [`fluree backup`](../cli/backup.md).

## What protects you from what

| What happens | How you recover | Effect on writes | Data lost |
| --- | --- | --- | --- |
| One node of a [three-zone cluster](#a-cluster-across-three-zones) fails, or its whole zone does | The other two nodes take over by themselves | Writes pause for 2–5 seconds | None |
| You restart or upgrade a cluster, one node at a time | The other two nodes take over by themselves | Writes pause for under a second when a follower restarts, and for about 4 seconds when the leader does | None |
| A person or an application changes or deletes the wrong data | Undo the commit with [`fluree branch revert`](../cli/branch.md#fluree-branch-revert), or look up the earlier data with [time travel](../concepts/time-travel.md) | Writes do not stop | None |
| Someone deletes a ledger with [`fluree drop --hard`](../cli/drop.md) | Restore a backup taken before the drop into a separate cluster | Writes to other ledgers do not stop | What was written to that ledger after that backup |
| Every node and its disk is lost, or the bucket is | Restore the last backup into a new cluster | Writes stop until the new cluster is up and [the restore is done](#how-long-a-backup-and-a-restore-take) | What was written after the last backup |
| The whole region is lost | Restore the last backup into a new cluster in the region that holds the repository, which must be a different one | Writes stop until the new cluster is up and [the restore is done](#how-long-a-backup-and-a-restore-take) | What was written after the last backup |

You need both a cluster and backups. A cluster keeps working when a machine fails, but a wrong delete takes effect on every node, and all the nodes share one store. A backup is a separate copy of that store, together with a record of the latest commit of each ledger.

## How often to back up

The first backup copies the whole store. Each later backup copies only what has changed since the one before it, so it is quick enough to run often. The cluster keeps serving reads and writes while a backup runs.

| Changes since the last backup | Backup time |
| --- | --- |
| None | 1 s |
| 1,000 commits | 4 s |

These times were the same at every data size we measured.

**If you have to restore, you lose whatever was written after the last completed backup.** Backing up every 15 minutes is a good default, and every 5 minutes is inexpensive for most deployments. Only one backup can run on a repository at a time, so leave more time between backups than one backup takes.

## How long a backup and a restore take

For these measurements, the cluster's store and the backup repository were both in S3, in the same region:

| Data | Triples | Store size | Files | First backup | Restore |
| --- | --: | --: | --: | --: | --: |
| Orders and customers | 10 million | 0.2 GB | 200 | 5 s | 7 s |
| Orders and customers | 100 million | 2.3 GB | 1,800 | 25 s | 28 s |
| Orders and customers | 500 million | 11.8 GB | 8,900 | 2 min 31 s | 3 min 16 s |
| DBLP bibliography | 10 million | 0.4 GB | 66,000 | 2 min 56 s | 2 min 58 s |
| DBLP bibliography | 100 million | 4.3 GB | 68,000 | 3 min 32 s | 3 min 30 s |
| DBLP bibliography | 574 million | 24.7 GB | 78,000 | 5 min 25 s | 6 min 9 s |

**To estimate the time for your own data, allow one minute for every 5 GB or one minute for every 20,000 files, whichever gives the longer time. Then double it to be safe.** This command shows the size of your store and the number of files in it:

```bash
aws s3 ls --recursive --summarize s3://fluree-prod/cluster/ | tail -2
```

It counts slightly more than a backup copies, because some files in the store do not need to be backed up.

The number of files matters because each file is copied by a request of its own. A store can have many files for two reasons:

- **Many namespaces.** Fluree keeps separate files for each [namespace](../concepts/iri-and-context.md), which is the first part of an IRI. The DBLP data has tens of thousands of namespaces, and the orders data has six.
- **Many small transactions.** Each commit is a separate file.

Backups and restores took 5–15% longer when the repository was [encrypted](../cli/backup.md#encryption). Without encryption, S3 copies the index files directly from one bucket to the other. With encryption, they pass through the machine that runs the command, so give that machine a fast network connection.

If a backup or a restore stops before it finishes, run the same command again. It continues from where it stopped. One cause is a single large file that takes too long to upload. This stopped one of our four restores of 500 million triples, when a 270 MB commit file took longer than the limit of 35 seconds. On a slow network, raise the limit with [`s3WriteTimeoutMs`](../reference/connection-config-jsonld.md) in the connection config.

### After a restore

All ledgers and branches become available together when the restore finishes, and you can query and update them immediately. The first query on each ledger is slower than usual, because it loads the index and reads any commits that are not indexed yet. That first query took 0.1 s for the orders data, 4–5 s when 1,000 commits were not indexed yet, and up to 14 s for DBLP.

Backups do not include BM25 and vector indexes. Rebuild them from their ledgers after the restore, and allow extra time for that. See [Restoring into a new cluster](raft-clusters.md#restoring-into-a-new-cluster) for the steps.

### Example: losing a whole cluster

We ran three nodes in three zones, with 48 ledgers and 84,000 commits, and backed the cluster up while clients wrote 24 commits a second. Then we killed all three nodes and started three new ones with an empty store:

| Step | Time |
| --- | --: |
| First backup, while clients were writing | 2 min 19 s |
| Second backup, one minute later | 14 s |
| Last backup before the failure | 5 s |
| *All three nodes are killed* | |
| Start three new nodes and initialize the first | 1 s |
| Restore the last backup | 2 min 23 s |
| Add the other two nodes to the cluster | under 1 s |
| Load 24 of the ledgers for the first time | 6 s |
| **Total time to recover, from starting the new nodes** | **2 min 30 s** |

The backups did not slow the clients down: commits took no longer during the first backup than before it. After the restore, all 63,720 writes that the cluster had confirmed to clients were there, and each had been applied exactly once.

In a real outage, you also need time to notice the problem, decide to restore, and start new machines. That usually takes longer than the restore itself. **Practise a restore before you need one**, with a separate cluster and a separate bucket, and practise again as your data grows.

## A cluster across three zones

Run three nodes, each in a different availability zone of the same region, and have them all use the same S3 bucket. A commit needs a majority of the nodes, so the number of nodes and zones decides which failures the cluster can survive:

| Nodes | Zones | What it can lose and still accept writes |
| --- | --- | --- |
| 3 | 3 (1 + 1 + 1) | Any one node, or any one zone |
| 3 | 2 (2 + 1) | Any one node. Losing the zone with two nodes stops writes |
| 5 | 3 (2 + 2 + 1) | Any two nodes, or any one zone |

Two zones are not enough, however many nodes you run, because writes stop if you lose the zone that has the majority of the nodes. With five nodes, the cluster can survive a failure even while one node is down for an upgrade or a repair.

**Spreading the nodes over three zones adds little delay.** Zones in the same region are about a millisecond apart. In a test with 24 ledgers and one small transaction at a time on each, a commit took 107 ms at the median and 170 ms at the 99th percentile, with the store in S3.

### What clients see when a node is lost

Writes pause while the other nodes take over. If a follower fails, writes pause for 2–3 seconds, and only on the branches which that node was committing. If the leader fails, all writes pause for 4–5 seconds. The remaining nodes keep serving reads.

We caused 80 failures on purpose. No confirmed write was lost, and none was applied twice. A leader that is cut off from the other nodes, and does not know that it has been replaced, cannot commit anything, because every commit needs a majority of the nodes to accept it. [How long a failure lasts](raft-clusters.md#how-long-a-failure-lasts) covers each kind of failure, including the rare case in which choosing a new leader took longer.

"Zero downtime" therefore means that some writes are slow or need a retry for a few seconds. It does not mean that clients never notice a failure. How much they notice depends on three things that you control:

- **Retry requests that return `502`, `503` or `504`, with the same `Idempotency-Key`.** The key prevents a write that did succeed from being applied a second time.
- **Set a request timeout, and send the retry to a different node.** A machine that has lost power does not respond at all, so without a timeout the client keeps waiting. Clients with a timeout of 3 s completed their writes in 3–10 s, depending on how often they tried the failed node again. Clients with a timeout of 15 s needed at least 15 s. Allow more time for long transactions.
- **Put a load balancer in front of the nodes, and have it check `/health` every few seconds.** It then stops sending requests to a failed node. `/health` shows only that a node is running, not that its data is current. A node that is cut off from the others still responds, and its query results become out of date.

### When indexing falls behind

Each node builds the indexes for the branches it commits. With the store in S3, one node could index about 40 small commits a second. If commits arrive faster than that, indexing falls behind, and two things become slower until it catches up:

- **Queries**, which have to read the commits that are not indexed yet from memory.
- **Recovery from a failed node**, because the node that takes over a branch first reads each commit that is not indexed yet from S3, at about 25 ms each. With 340 such commits, this took 8 s instead of 2 s.

To check for this, compare a ledger's `commit_t` and `index_t` in the output of [`fluree info`](../cli/info.md). If the difference keeps growing, combine small transactions into larger ones, spread the writes over more ledgers and nodes, or raise `--reindex-min-bytes` so that each index build covers more commits.

## What to provision

- **Nodes:** Any node can serve any query, so give each node enough memory for all the data that is in active use across the cluster, not a third of it. Give each node enough processing power that two of them can handle the full load while the third is down. See [Hardware sizing](hardware-benchmarks.md).
- **Local disk:** Raft needs very little space. It used 11 MB after 43,000 commits. Each node needs its own disk, and the disk must keep its contents when the machine restarts.
- **S3 bucket:** Use one bucket, in the same region as the cluster. S3 keeps copies of the data in at least three zones, so you do not need to do anything if a zone is lost.
- **Machine that runs the backups:** 2 CPUs and 8 GB of memory are enough. Backing up 500 million triples took as long with 2 CPUs as with 16, and used up to 4 GB of memory. You can use a small instance that starts on a schedule. It does not have to be one of the cluster's nodes.
- **Backup repository:** Allow as much space as the store uses, plus room for what later backups add. Keep the repository in a different AWS account, so that someone who can delete the cluster cannot also delete its backups. If you need to survive the loss of a region, keep it in a different region too.

## How these were measured

We ran these tests in December 2026 in the AWS region `us-east-1`, with the server and the `fluree` command built from that month's main branch. The backup and restore commands ran on an `m7a.4xlarge` (16 vCPU, 64 GB). The cluster was three `m7a.2xlarge` machines (8 vCPU, 32 GB) in three zones, with one S3 bucket.

- **Orders and customers** is generated data: customers, products, orders and order lines, with about 22 triples for each order. The times are medians of four runs, except the restore of 500 million triples. That is the median of three, because the fourth stopped as described above. Every run was within 25% of its median.
- **DBLP** is the public bibliography that [Hardware sizing](hardware-benchmarks.md) also uses. The two smaller sizes are its first 10 million and 100 million triples. Each size was measured once.
- **Node failures** were caused while clients wrote a steady 24 commits a second to 24 ledgers. We repeated each kind of failure 7 to 15 times. A node was stopped (`systemctl stop`), killed (`SIGKILL`), crashed (an immediate reboot), or cut off from the network (all its traffic dropped).
