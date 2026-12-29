# fluree backup

Back up a Raft cluster into a repository while it keeps running, and restore a new cluster from one.

A backup asks the cluster's leader for a checkpoint of its replicated nameservice: every ledger and branch with its heads, as of one log entry. It then copies every object that checkpoint names from the cluster's store into the repository, checks each object against its content id, and publishes the checkpoint once all of them are there. The cluster is not paused. If an object disappears while the run is reading it, the run takes a new checkpoint and carries on. The first backup copies everything. Each later backup copies only what has changed since the one before it, so its cost depends on how much was written in between. A ledger that has not changed since the last checkpoint costs no storage requests at all.

For the procedure in context, see [Backup and restore](../operations/raft-clusters.md#backup-and-restore) in the Raft clusters guide. For how long it takes and how often to run it, see [Planning backup and recovery](../operations/backup-and-recovery.md).

## Where it runs

Run `fluree backup` from any machine that can:

- reach the admin listener (`--raft-listen-addr`) of the cluster's members,
- read the cluster's store: the shared folder the nodes use as `--storage-path`, or the S3 storage their `--connection-config` names, with credentials to read it,
- read and write the repository.

The repository can be a folder or an S3 location, and it does not have to use the same kind of storage as the cluster. A common setup is a bucket in another region or account.

The command backs up Raft clusters only. A deployment that keeps its nameservice in DynamoDB or in files has no checkpoint to ask for.

## What a backup holds

- Every ledger and branch, with its full commit history and transaction payloads. Soft-dropped ledgers are included until they are purged. A commit whose transaction payload the cluster does not have, as in a ledger pushed from a [clone made with `--no-txns`](clone.md), is backed up without it, and so is one whose payload is damaged. No query reads a payload. Each run and each restore lists these commits.
- Each branch's index, when every file of it can be copied as it stands at the checkpoint. When one cannot, the branch is restored without an index and the restore lists its ledger to reindex.
- Reasoning indexes, ledger configuration, and retention registrations and schedules.
- Graph-source definitions, and the mapping documents stored with them. BM25 and vector indexes are not copied; they are rebuilt from their ledgers after a restore. Geo indexes are not copied either, and this release cannot rebuild one, so each run lists every geo graph source that has an index among the items it did not copy.

Not included:

- Data that lives outside the store, such as the Iceberg tables a graph source reads.
- A mapping document stored at a `fluree:` address of its own. The run reports each one; copy them separately.
- The cluster's membership, Raft log and queued transactions. A restored cluster keeps its own membership.

Permanently erased commits are held as their erasures, never as the originals; see [Permanent erasures and removals](#permanent-erasures-and-removals).

**Protect the repository as you protect the cluster's own store.** It holds all of your data, [encrypted](#encryption) only if you give it a key, and any credential stored with a graph source: a definition created with a literal secret is copied with the secret in it. To keep secrets out of both, name an environment variable instead, as with [`azure_client_secret_env`](../graph-sources/delta.md) and the other `_env` settings.

## Encryption

Give the repository a key and everything in it is encrypted with AES-256-GCM: objects, checkpoints and the repository's own records. File names stay readable, and they include ledger and branch names.

```bash
export FLUREE_BACKUP_KEY=$(fluree encryption generate-key)
fluree backup init --repo s3://fluree-backups/prod
```

Pass the same key to every later command, as `--repo-key` or in `FLUREE_BACKUP_KEY`. **Store it somewhere other than the repository and the cluster.** Without it, no backup in the repository can be read.

The repository's key has nothing to do with the cluster's. A backup reads the cluster's store with the keys in its `--connection-config`, checks each object, and encrypts it again under the repository's key. So:

- Rotating the cluster's key changes nothing for backups, and an old checkpoint never needs a key the cluster has retired.
- A restore writes the new store under whatever key the new cluster's `--connection-config` gives, which can be another one.
- S3 does not copy index files between the buckets itself when either side is encrypted. Their bytes pass through the machine that runs the command.

If the cluster's storage is encrypted and the repository is not, `run` and `sync-erasures` stop rather than store its data unencrypted. A restore stops the same way when the repository is encrypted and the new cluster's store is not. Pass `--allow-plaintext` if that is what you want.

Encryption is chosen when the repository is initialized. To encrypt one that is not, initialize another with a key and back up into it.

### Changing the repository's key

Describe the repository in a connection config instead, with a [set of keys](../security/encryption.md), and pass `--repo-config` in place of `--repo`:

```json
{
  "@context": {
    "@base": "https://example.org/config/",
    "@vocab": "https://ns.flur.ee/system#"
  },
  "@graph": [
    {
      "@id": "repository",
      "@type": "Storage",
      "s3Bucket": "fluree-backups",
      "s3Prefix": "prod",
      "AES256Keys": [
        { "keyId": 0, "AES256Key": { "envVar": "FLUREE_BACKUP_KEY" } },
        { "keyId": 1, "AES256Key": { "envVar": "FLUREE_BACKUP_KEY_2" } }
      ],
      "AES256CurrentKey": 1
    },
    { "@id": "connection", "@type": "Connection", "indexStorage": { "@id": "repository" } }
  ]
}
```

A key given with `--repo-key` has id `0`. New objects are encrypted under the current key, and older ones stay under theirs, so keep every key listed. To stop needing an old key, start a new repository and delete the old one once you no longer need its checkpoints.

## Permanent erasures and removals

A [permanent erasure](../transactions/permanent-erasure.md) destroys data in the cluster, and a [targeted removal](../transactions/history-retention.md#targeted-removal) hides it. Checkpoints taken earlier still hold that data, so the repository follows both:

- **Every run brings them up to date**, whether or not it publishes a checkpoint. `fluree backup sync-erasures` does only that, for running more often than you back up.
- **Every restore applies all of them**, whichever checkpoint it restores. An erased commit comes back as its erasure. An index from before the erasure is left out, and the restore lists its ledger to reindex. History that was removed is refused.
- **A run deletes erased data from the repository**, from every checkpoint, once the cluster has [purged](../transactions/permanent-erasure.md#purge) its own storage. It checks the erasure's proofs first. `--no-collect` skips this. A run lists what it could not verify and keeps it. A run that finishes a checkpoint begun before the erasure does not wait for the cluster's purge. That costs one more copy of the index and loses nothing.

What to know:

- **A restore needs every record of them.** If the repository has lost one, or holds a damaged one, the restore stops before it writes anything, because it would bring back what was erased. The message names the file. Run `fluree backup sync-erasures` against the cluster to replace it. If the file is damaged rather than gone, delete it first. If the cluster is gone too, there is nothing to replace it from, and nothing in the repository can be restored: no option restores without the record.
- **The last sync is the limit.** If the cluster is lost after an erasure and before the next sync, the repository never learns of the erasure, and a restore brings the data back. The restore reports the time of the last sync, and `fluree backup list` shows it.
- **A bucket with versioning keeps what is deleted.** S3 hides a deleted object and keeps it as an old version, for longer still under Object Lock. If the repository's bucket has versioning on, add a lifecycle rule that expires noncurrent versions. The erased data is gone only when that rule has removed them.
- **Until the cluster purges an erasure, runs leave out the affected indexes.** The run reports each one, and the first run after the purge copies it. From then on the repository knows that the erasure was purged. The cluster's own record of that goes with the branch the erasure was requested on, so if you drop that branch before any backup has run after the purge, no later run can tell. The indexes of the other branches the erasure reached then stay out of the backup, and a restore lists those ledgers to reindex.
- **An erasure covers the commits its request named.** Commits of a branch or ledger that was dropped before the request were not part of it, and neither were commits that a rebase had replaced by then. A checkpoint from before that still restores them, with what they hold. They are deleted once the last such checkpoint has expired. To make that sooner, shorten how long checkpoints are kept with `fluree backup policy`.
- **Deleting for an erasure reads the ledger's history.** To find commits that no checkpoint reaches any more, the run reads every commit the repository has of the ledger, once. It does so again when a checkpoint expires that held a branch dropped or rebased since.
- **Restore erased history into file storage.** A server cannot read an erased commit from S3, so a restore into S3 is refused.
- **A value that was removed but not erased can come back.** If it was current at the checkpoint, it is current in the restored ledger. The restore lists those ledgers; make the removal again.

## Common options

| Option | Description |
|--------|-------------|
| `--repo <LOCATION>` | The repository: a folder, or `s3://bucket/prefix`. |
| `--repo-endpoint <URL>` | Endpoint of an S3-compatible service that holds the repository. |
| `--repo-key <KEY>` | Key the repository is encrypted under: 32 bytes in base64. Also read from `FLUREE_BACKUP_KEY`. See [Encryption](#encryption). |
| `--repo-config <PATH>` | The repository as a connection config (JSON-LD), in place of `--repo`, `--repo-endpoint` and `--repo-key`. For a set of keys, or S3 settings the other options do not cover. The config gives the keys: if it gives none while `FLUREE_BACKUP_KEY` is set, the command stops rather than ignore the key. |
| `--storage-path <DIR>` | The cluster's store, as the nodes' `--storage-path`. |
| `--connection-config <PATH>` | The nodes' connection config (JSON-LD), for S3 or encrypted storage. Use this or `--storage-path`. |
| `--cluster <URL>` | Admin URL of a cluster member (e.g. `http://node-1-private:9090`). Repeat it for each member; the leader answers. |
| `--admin-token <TOKEN>` | Bearer token for the admin routes when the nodes require one. Also read from `FLUREE_ADMIN_TOKEN`. |

S3 credentials come from the standard AWS environment (environment variables, profile, or instance role). One set of credentials is used for both stores, and it needs:

| Store | S3 permissions |
|-------|----------------|
| The repository | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` |
| The cluster being backed up | `s3:GetObject`, `s3:ListBucket` |
| The new cluster, for a restore | `s3:GetObject`, `s3:PutObject`, `s3:DeleteObject`, `s3:ListBucket` |

When the repository and the cluster's store are both on the same S3 service, S3 copies index files from one bucket to the other itself, and their bytes do not pass through the machine that runs the command. The copy is checked by the SHA-256 that S3 returns for it. Where S3 refuses such a copy or returns no SHA-256, the command reads and writes the files instead. Commits and transactions are always read and checked on the machine.

## fluree backup init

Create an empty repository. Give each cluster its own: nothing in a repository says which cluster a checkpoint came from, and a restore takes the newest one unless told otherwise.

```bash
fluree backup init --repo s3://fluree-backups/prod [--keep-days 30]
```

With a key (`--repo-key`, `FLUREE_BACKUP_KEY` or `--repo-config`), the repository is [encrypted](#encryption).

| Option | Description |
|--------|-------------|
| `--keep-days <N>` | How many days back a restore can reach. A checkpoint expires once the checkpoint after it is more than `N` days old, so one that stayed current for weeks because nothing changed can still be restored for `N` days after it was replaced. The newest checkpoint is always kept. Default: keep every checkpoint. |

Fails if a repository already exists at that location.

## fluree backup policy

Change how long the repository keeps checkpoints.

```bash
fluree backup policy --repo s3://fluree-backups/prod --keep-days 14
fluree backup policy --repo s3://fluree-backups/prod --keep-all
```

The policy takes effect at the end of the next run.

## fluree backup run

Take a checkpoint, copy what changed, publish it, then expire and collect according to the repository's policy.

```bash
fluree backup run \
  --repo s3://fluree-backups/prod \
  --connection-config /etc/fluree/s3.jsonld \
  --cluster http://node-1-private:9090 \
  --cluster http://node-2-private:9090 \
  --cluster http://node-3-private:9090
```

| Option | Description |
|--------|-------------|
| `--no-collect` | Publish without expiring or collecting. |
| `--time-limit <DURATION>` | Stop copying after this long, for example `14m` or `2h`, and exit with code `5`. See [Limiting how long a run takes](#limiting-how-long-a-run-takes). |
| `--allow-plaintext` | Back up a cluster whose storage is encrypted into a repository that is not. |
| `--json` | Print the report as JSON. |

The report gives the published checkpoint's id, term and log index, and what the run copied. It also flags:

- each index that could not be copied, reasoning indexes included,
- each item it did not copy, such as data held outside the store,
- commits backed up without their transaction payload, by branch. `--json` lists each commit.

A checkpoint identical to the newest one is not published again. One that differs only in its log position is published without copying anything.

If backups run from more than one machine, keep the machines' clocks in sync. Leases and the retention window go by the clock of the machine that runs the command.

One backup runs against a repository at a time; a second run while one is going fails and says how long the first one's lease has left. If a run is stopped partway, its lease ends within 10 minutes, and the next run picks up where it left off instead of starting over: it keeps the same checkpoint and does not copy again what the stopped run recorded as copied.

Expiry runs at the end of each successful run. Collection then deletes index files that no remaining checkpoint uses, along with the folders of ledgers and branches that no remaining checkpoint names. Commit history is kept as long as any remaining checkpoint names its ledger, so for a ledger that stays in every checkpoint the repository grows with its history.

Collection keeps what it cannot read. If an index in the repository is damaged, collection keeps every index file that index might use and lists it in the report. A restore of that checkpoint still brings back the branch's commits and lists the ledger to reindex. If a checkpoint's file in the repository is not the file the backup published, collection deletes nothing at all until it is repaired. Collection waits while any other job is registered, including a restore that stopped partway; run that restore again or [abort](#fluree-backup-abort) it.

Run it on a schedule, for example from cron:

```bash
# Every hour
0 * * * * fluree backup run --repo s3://fluree-backups/prod --connection-config /etc/fluree/s3.jsonld --cluster http://node-1-private:9090 --cluster http://node-2-private:9090 --cluster http://node-3-private:9090
```

### Limiting how long a run takes

Where a job may only run for so long, such as a function with a 15-minute timeout, give the run a limit a little shorter than that:

```bash
fluree backup run --time-limit 14m --repo s3://fluree-backups/prod ...
```

A run that reaches its limit finishes the transfers it has begun, records what it copied, and exits with code `5` without publishing. It gives up its lease, so the next run continues at once. Run the command again until it exits with `0`. A run that has published but has no time left skips expiry and collection, and a later run does them.

The limit covers copying, and waiting for a collection that another run has under way. Publishing and collection run to their end once started, so leave them some time: a run that is cut off while it publishes keeps its lease for up to 10 minutes, and one cut off while it collects leaves the collection for the next run to finish first. To keep it out of time-limited runs altogether, pass `--no-collect` to them and let a run without a limit collect.

| Exit code | Meaning |
|-----------|---------|
| `0` | The backup finished. |
| `1` | It failed; the message says why. |
| `2` | The command was given wrong options. |
| `5` | It reached `--time-limit`. Run it again to continue. |

## fluree backup sync-erasures

Bring the repository's [permanent erasures and removals](#permanent-erasures-and-removals) up to date without a backup.

```bash
fluree backup sync-erasures --repo s3://fluree-backups/prod --storage-path /mnt/fluree
```

It reads only the cluster's store, not its admin routes, and copies what changed since the last sync. Run it as often as you need a restore to know of an erasure. It can run beside a backup, and waits up to 5 minutes for a collection to finish. Erased data leaves the repository at a later `run`, not here.

| Option | Description |
|--------|-------------|
| `--allow-plaintext` | Sync from a cluster whose storage is encrypted into a repository that is not. |
| `--json` | Print the result as JSON. |

## fluree backup list

List the repository's checkpoints, newest first, with any running jobs and the policy.

```bash
fluree backup list --repo s3://fluree-backups/prod [--json]
```

`SOURCE` is where in the cluster's log the checkpoint was taken: the Raft term and log index. A checkpoint marked `PINNED` is being read by a restore and will not expire until that restore finishes. A job whose lease has expired belongs to a run that stopped: the next run of its kind takes it over, or `fluree backup abort` drops it. The list also says how far erasures and removals are synced, and whether checkpoints may still hold erased data.

## fluree backup restore

Restore a checkpoint into a new cluster whose store is empty.

```bash
fluree backup restore \
  --repo s3://fluree-backups/prod \
  --connection-config /etc/fluree/s3-restored.jsonld \
  --cluster http://new-1-private:9090 \
  [--checkpoint <ID>]
```

| Option | Description |
|--------|-------------|
| `--checkpoint <ID>` | The checkpoint to restore, as `list` shows it. Default: the newest. |
| `--allow-plaintext` | Restore an encrypted repository into a cluster whose storage is not encrypted. |
| `--json` | Print the report as JSON. |

Here `--storage-path` or `--connection-config` names the **new** cluster's store, and `--cluster` names its members. The new cluster must already be initialized (`fluree cluster init`), with its leader running, and every member must run a release with the restore route.

The restore copies the checkpoint's objects into the new store, then installs the checkpoint through the leader. Ledgers and branches appear all at once, at their heads as of the checkpoint.

Before it copies anything, the restore asks the cluster whether it reads the store the command was given, and stops if it does not. The leader looks in its own store for the marker the restore left there, `@backup/restore.json`, so a mistyped path or bucket is found at once.

A restore refuses a store that already holds data. If it stops partway, run the same command again: it resumes in the store it started. If the cluster had already installed the restore, for example because only its answer was lost, the new run changes nothing in the store and reports what the first one did. It then also says whether the repository has learned of permanent erasures in between, which the restored cluster still needs.

The report lists what needs attention afterwards:

- **Ledgers to reindex.** Their index was not in the backup, so queries read from commits until a reindex runs: `fluree reindex <ledger> --remote <name>`, or `POST /v1/fluree/reindex`.
- **Reasoning indexes to refresh.** Their registrations are restored, but what they had derived was not in the backup: `fluree reasoning-indexes refresh <ledger> --index <id>`.
- **Graph sources to rebuild.** BM25 indexes rebuild with `fluree bm25 sync --index <name>` or `POST /v1/fluree/bm25/sync`. Vector indexes rebuild with `resync_vector_index` in the Rust API.
- **Values that are current again.** They were removed after the checkpoint and not erased. Make the removal again.
- **Graph sources this release cannot rebuild.** Geo graph sources come back without their index (`cannotRebuild` in the JSON report).

A restore that stopped holds its checkpoint and keeps collection waiting until it is run again. To give one up instead, use `fluree backup abort`.

## fluree backup abort

Drop a job whose run stopped and that no later run should finish.

```bash
fluree backup abort --repo s3://fluree-backups/prod <JOB>
```

`<JOB>` is the job's id, as `fluree backup list` shows it. The command refuses a job whose lease is still live; a stopped run's lease ends within 10 minutes.

A restore is aborted in the cluster it restores into as well, so name that cluster:

```bash
fluree backup abort --repo s3://fluree-backups/prod <JOB> --cluster http://new-1-private:9090
```

The cluster drops whatever part of the install it had received, and the repository releases the checkpoint the restore held. The target store keeps what the restore copied, so empty it before restoring into it again.

If the cluster had already installed the restore, the abort refuses and changes nothing. The restore finished in the cluster but not in the repository, so its store is in use: do not empty it. Run the same `fluree backup restore` again, which finishes the job and reports the same log index.

| Option | Description |
|---|---|
| `--cluster <URL>` | For a restore: admin URL of a member of the cluster it restores into (repeatable). |
| `--admin-token <TOKEN>` | Bearer token for the admin routes when the nodes require one. Also read from `FLUREE_ADMIN_TOKEN`. |
| `--repository-only` | For a restore into a cluster you are discarding: drop the job without asking the cluster. Whether that cluster installed the restore stays unknown, and any part it received keeps it from taking another restore. |
