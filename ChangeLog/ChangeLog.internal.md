# ChangeLog

> **Audience: framework contributors.**
> Documents implementation details, class-level changes, architectural decisions, and bug root causes for each release.
> This file will be kept updated until the stable version, at which point [ChangeLog.md](ChangeLog.md) will be populated from it as the user-facing release notes.

### JobMaster 0.0.14-alpha

#### Storage errors recognized through the classifier in services (2026-12-26)
The rule: services and the engine recognize a storage error only through the classifier,
`catch (Exception ex) when (exceptionClassifier.Classify(ex) == StorageErrorKind.X)`, never by exception type. A
repository may throw `StorageDuplicateException` / `StorageVersionConflictException`, let the provider's own exception
through, or use its own provider's classifier (the SQL jobs repository's `IsDupeViolation`, `IsBatchConflict` and
per-row deadlock retry stay). The cluster classifier recognizes the Sdk exceptions and asks each provider's classifier
about the rest.
- **Changed to the classifier** (all caught by type in 0.0.12):
  - `MasterJobsService` and `MasterRecurringSchedulesService`: the duplicate rethrow in `AddAsync`, the version
    conflict log in `Update` / `UpdateAsync`.
  - `WorkerClusterOperations`: the "added by another process" catches of the three upserts, and the three
    `ExecWithRetry` methods (new private `IsDuplicateOrVersionConflict`). It now takes
    `IClusterStorageExceptionClassifier` in its constructor.
  - `JobsExecutionEngine`: the version conflicts in `PreEnqueue`, the Completing drain and the save after success
    (classifier from `GetClusterAwareComponent`).
  - `RetryVersionConflictPolicy` takes a `Func<Exception, StorageErrorKind?>` first, like `RetryDeadlockPolicy`;
    `JobMasterSchedulerClusterAware` takes the classifier in its constructor and builds the policy there.
- **Behavior:** repositories already threw the Sdk exceptions for jobs and schedules, so most of this is consistency.
  The difference: a provider's own duplicate or version conflict, recognized by its classifier, is no longer retried by
  `ExecWithRetry`, and `AddAsync` rethrows it without the extra `ExistsAsync` read.
- **RavenDB:** new `RavenDbStorageExceptionClassifier` (registered for master and agent). A `ConcurrencyException`
  with an empty expected change vector is `DuplicateKey`: it's what a store with the empty change vector ("must not
  exist") throws when the document exists. Checked on a RavenDB 7.2 server: a stale update, an update of a missing
  document and an optimistic-concurrency session update all carry the change vector they sent. Cluster-wide
  transactions (`ClusterTransactionConcurrencyException`) are left out; JobMaster doesn't use them.
- **Tests:** the scheduler, cluster operations and engine tests pass the real `ClusterStorageExceptionClassifier`
  (no provider classifiers); `RetryVersionConflictPolicyTests` passes a classify function.
  `RepositoryGenericRecordsConformanceTests`: a duplicate insert (over an expired entry too) throws what the cluster
  classifier reports as `DuplicateKey`, sync and async, and keeps the first entry. Passed on all four providers.

#### Abort a job: the engine side (2026-12-25)
`JobsExecutionEngine` acts on `JobAbort` signals; nothing sends them yet (`AbortJobAsync` and the API come next).
`JobRecordStatus.Aborted` existed in 0.0.12 but was never set.
- **All in one place:** `JobExecutionAborter`, one per engine. The engine calls it from the pulse, after each save and
  around a job's run, and lends it the staging list through two delegates. Its `AbortSignalsAsync` runs with each
  pulse, at most once a second. It reads the abort signals from
  memory and keeps those whose job this engine holds: in the task queue, in onboarding or staged (`jobsToFlush`). It
  then reads those jobs
  from master: a signal applies only when its `ScheduledAt` matches the stored job's (`JobAbortSignals.IsForRun`,
  within 1 s, since storages round times). A signal for a job that is missing, already final or on another run (it was
  rescheduled since) is acked without doing anything. At most one master batch of jobs per check;
  the rest wait for the next one.
- **In the task queue (running or waiting):** the job is marked as aborting and its token is cancelled
  (`ITaskQueueControl.TryAbort(id)`). While the handler runs, any exception after the request ends the job `Aborted`,
  before the worker-stopping and retry paths: not retried, no failure counted, the execution recorded as failed with
  "Aborted after N ms: an abort was requested." A job that hasn't started yet ends `Aborted` at the start of its run
  ("Not run: an abort was requested."). A handler that ignores the token and finishes ends `Succeeded`.
- **In onboarding or staged:** the stored copies are saved `Aborted` in one bulk save. A staged job is then taken out
  of the staging list. In onboarding, the copy in memory is dropped by the version conflict in `PreEnqueue`, which now
  treats any final status as "ended before being enqueued" (0.0.12: `Cancelled` only).
- **Ack:** once a job's final status is saved (whichever), its signal is acked with the others at the start of the next
  check; signals a check finishes with are acked at its end; and the rest when the flush to master ends. At most one
  master batch per ack, the rest wait for the next one. A failed ack is tried again; an onboarding or flush-pending
  save that fails leaves the signal for the next check.
- **Sdk:** `SdkJobRecordTransitions.MarkAsAborted`, `JobAbortSignals` (`Data`, `TryRead` returning a
  `JobAbortSignalData` or `null`, `IsForRun`, `ResourceId`, `ScheduledAtKey`), `ITaskQueueControl.TryAbort`.
- **Not covered yet:** a signal whose job never reaches an engine again (deleted, cancelled from outside) stays until
  it expires; it's harmless, since a later run has another `ScheduledAt`.
- **Tests:** `JobsExecutionEngineTests` `Abort_*`: handler honouring the token, ignoring it then throwing, ignoring it
  then finishing, job waiting in onboarding, job staged for the flush, signal for another run.

#### Signals: requests to the process that owns a job or a worker (2026-12-25)
Aborting a running job or stopping a worker can only be done by the process that owns it, so another process (the
API, another worker) needs a way to ask. This adds the storage and the service; nothing sends or reads signals yet
(aborting jobs, stopping workers and their API endpoints come next).
- **Sdk:** `IMasterSignalService` (`SendAsync(type, resourceId, data)` returning whether it was saved, `AckAsync`,
  `DeleteAsync`, `GetAsync(type, params resourceIds)`), `SignalRecord`
  (`IJobMasterCloneable`, `Data` as `IDictionary<string, string>`), `SignalType` (`JobAbort`, `WorkerGracefulStop`,
  `WorkerImmediateStop`), the groups `JobAbortSignal`, `WorkerGracefulStopSignal` and `WorkerImmediateStopSignal`, and
  `JobMasterConstants.SignalsTimeToLive` (24 h). How often a type is checked and its max age, per type
  (`SignalsAllowDiscrepancy(type)`, `SignalsMaxAge(type)`): job aborts 5 s / 1 min, immediate stops 10 s / 2 min,
  graceful stops 30 s / 3 min.
- **`MasterSignalService`** (engine): one signal per type and resource, entry ID = resource ID. A send inserts it and
  returns `false` while one is still pending (that one is kept); only an expired one, not deleted yet, is replaced.
  The service builds the record and sets its time to live, 24 h whatever the type. An ack deletes it (a stored signal
  means "not done yet"). The `SignalRecord` itself is stored, like the worker record; `Data` is one JSON value, so a
  replaced signal can't keep old keys. A failed insert is a duplicate when the classifier says `DuplicateKey`; what's
  stored is then read (expired ones included) to tell pending from expired. `SendAsync` refuses an empty resource ID.
- **`DeleteAsync(type, resourceId, reason)`:** deletes a signal nobody acked, such as one left behind by a job that
  ended before it was seen. Unlike an ack it logs a warning with the reason (category `Job` for aborts, `AgentWorker`
  for stops), only when a signal was there: the repository's delete doesn't say, so it reads first.
- **Read only from memory:** one `SentinelRefreshedSnapshot` per type (sentinel and cache key `{type}Signals`),
  checked and reloaded at the type's intervals (above), so a change to one type doesn't reload the others and a
  process that never reads signals never queries them. Signals that expire while in memory are left out. Whoever acts
  on a signal checks it against the resource, since the copy can be a few seconds old.
- **The sentinel is notified before the write**, like the other master records: if the notify fails, nothing is
  written.
- **Providers:** the SQL providers keep the three groups in the `_runtime` tables, with the heartbeats; RavenDB waits
  for its index when loading them, like the other groups read through the cache.
- **Tests:** `MasterSignalServiceTests` (a new reader sees sends and acks; a second send while one is pending returns
  `false` and keeps the first; a send over an expired one replaces it whole; a failed insert with nothing stored
  throws;
  `GetAsync` with and without IDs; a signal that expires in memory is hidden; validation; notify before the write; a
  failed notify saves nothing; `DeleteAsync` logs only when a signal was there) and
  `RepositorySignalsConformanceTests` for Postgres, MySQL, SQL Server and RavenDB (passed on all four).

#### Host statistics removed (2026-12-24)
0.0.12 saved CPU, memory and disk figures on each host, but the only `IHostStatsProvider` was `NullHostStatsProvider`,
which returned `null` for all of them. `KeepAliveHostRunner` still called `UpdateStatsAsync` every 5 s for each
worker (without awaiting it): each call wrote the hosts sentinel and the whole host row, so every process reloaded the
host list. Machine metrics belong to monitoring tools (OpenTelemetry, Prometheus, ...). A dashboard that shows them
later reads them from there and matches a host by `HostDisplayName` and `ProcessId` (their `host.name` and
`process.pid`).
- **Removed:** `HostRecord.StatisticsAt`, `CpuUsagePercent`, `DiskAvailableBytes`, `MemoryTotalBytes` and
  `MemoryUsedBytes`, and `IMasterHostService.UpdateStatsAsync` (Sdk); `IHostStatsProvider`, `NullHostStatsProvider`,
  `HostStatsInfo` and `HostStatsInput` (engine). `MasterHostService` no longer takes the provider.
- **`ProcessorCount`** is `Environment.ProcessorCount`, set when the host registers (it was always `null`).
- **`KeepAliveHostRunner`** only sends the heartbeat.
- Hosts saved by 0.0.12 read the same; their statistics keys are ignored.
- **API:** `ApiHostModel` loses `statisticsAt`, `cpuUsagePercent`, `memoryTotalBytes`, `memoryUsedBytes` and
  `diskAvailableBytes`. The dashboard's hosts pages and `schema.d.ts` are unchanged for now: the CPU and memory cards
  and columns show "N/A", as they always did.
- The `JobMaster.Engine.Abstractions.Models.Hosts` namespace is gone; its unused `using` was removed from 23 files.
- **Tests:** the `KeepAliveHostRunner` stats test removed.

#### Master resources kept in memory and refreshed in the background (2026-12-24)
In 0.0.12 buckets, workers, agent connections, hosts and the cluster configuration were read through
`SentinelCachedReader`, with an `allowedDiscrepancy` per call. `SelectBucket` ran for every scheduled job and, through
the cache, copied the whole bucket list on every call; after a change, the next call reloaded inline while other
callers waited (up to 2 s). A write cleared the writer's cached sentinel, so the same process reloaded on its next read.
- **`SentinelRefreshedSnapshot<T>`** (engine, `Engine/Cache`): holds a `List<T>` loaded by a delegate. A loop started
  by the first read asks `SentinelCachedReader` every `checkInterval` plus 0–250 ms of jitter (`allowedDiscrepancy` =
  the interval), so it reloads on a sentinel change or after `maxAge`; a failed load keeps the previous list and logs a
  warning. `Query()` / `QueryAsync()` read without a database query and return a `SnapshotQuery<T>`: `Where` and
  `OrderBy(Descending)` run on the shared items, and `ToList()` / `FirstOrDefault()` return copies of only what's left.
  `QueryFresh` / `QueryFreshAsync` load now (concurrent calls share a load that started after them, by `Stopwatch`
  timestamp) and replace the list every reader uses.
- **`SentinelRefreshedSnapshotFactory`:** registered once per cluster (`ClusterConfigBuilder`); services inject it and
  call `Create`. Its `Dispose` stops the loops of the snapshots it created. The clusters' service providers are never
  disposed, so `JobMasterRuntime.Dispose` / `DisposeAsync` dispose each cluster's factory after stopping the workers.
- **Check intervals** are the resources' allowed discrepancies: workers and connections 10 s, hosts 30 s, cluster
  configuration 2 min, buckets `JobMasterConstants.BucketAllowDiscrepancy` 5 s (was `BucketFastAllowDiscrepancy`,
  10 s; `MinBucketStatusTransitionInterval` is 10 s instead of 15 s). `BucketDefaultAllowDiscrepancy` removed. Max
  age: the new `JobMasterConstants.MasterRecordsMaxAge`, 15 min: the longest a change missed by a process stays unseen
  (a save that committed later than the sentinel's 1 s padding, a database node behind on replication after a
  failover). Reads don't wait for a reload.
- **A process's own changes** are seen within the check interval, as in the other processes. Startup never relies
  on the in-memory copy, it reads fresh: `MasterBucketsService.CreateAsync` reads the worker with
  `GetWorkerFreshAsync`, `JobMasterRuntime` calls `GetFresh()` after saving the cluster configuration, and a worker
  calls `QueryAllFreshAsync()` once after creating its buckets, so the bucket runners find them on the first tick.
- **`IMasterBucketsService`:** `allowedDiscrepancy` removed from `SelectBucket`, `SelectBucketAsync`, `Get`, `Query`
  and `QueryAsync`. `QueryAllNoCache(Async)` renamed `QueryAllFresh(Async)`, `GetNoCacheAsync` renamed
  `GetFreshAsync`. `Query` went to the database; it reads memory now, and so do the API's bucket list and count.
  `MasterAgentConnectionService.HasBucketsAsync`, which decides a connection's delete, uses `QueryAllFreshAsync`.
  The per-bucket sentinel (written on every bucket change) and cache entry are removed.
- **`IMasterAgentWorkersService`:** the sync `GetWorker` read the database; it reads memory now, like
  `GetWorkerAsync`, so only the `Fresh` names go to the database. `GetWorkerFreshAsync` added. `QueryWorkers` with
  `useCache: false` loads fresh.
- **Connections:** `QueryAllAsync` and the cached `GetConnectionAsync` read memory (the latter reads one heartbeat,
  not all). **Hosts:** `QueryAllAsync` reads memory. **Cluster configuration:** a list of one (the defaults when none
  is saved); `Get` reads memory, `GetFresh` loads fresh, loads go through `repository.GetAsync` (was the sync `Get`).
- **`SentinelCachedReader`:** `Invalidate(cacheKey)` added; the sync `GetOrFetch` removed. Retries
  (`RetryDeadlockPolicy`) wrap only the database query, not the sentinel check.
- **Constructors:** the five services take the factory instead of the in-memory cache; unused dependencies removed
  (buckets: distributed locker, cluster configuration service; workers: cluster configuration service).
- **Tests:** `SentinelRefreshedSnapshotTests`: forced loads arriving during a load share the next one; a failed forced
  load is never reused by a call waiting for it; the loop keeps the last list after a failed load and tries again
  (every wait limited to 10 s, so a broken snapshot fails instead of hanging the run). `MasterBucketsServiceTests`:
  select (sync and async) loads once, `Get` returns copies, after an update `QueryAllFresh` makes `Get` see it.
  `MasterHostServiceTests`: a reader whose copy predates a delete doesn't return the deleted host. The services'
  tests use a real `JobMasterInMemoryCache` through the factory.

#### Copies made by Mapperly; the in-memory cache no longer copies (2026-12-24)
In 0.0.12 the cache copied every value on set and get through the generic record storage conversion
(`DeepCloneViaGenericEntry`, reflection, about 2.4 µs per bucket).
- **`IJobMasterCloneable<T>`** (Sdk, public): `T Clone()`, a deep copy. `BucketRecord`, `ClusterConfigurationRecord`,
  `AgentWorkerRecord`, `AgentConnectionRecord` and `HostRecord` implement it through `RecordCloneMapper` (Sdk,
  internal, Mapperly with `UseDeepCloning` and `RequiredMappingStrategy.Both`): a new property is copied without
  changes there. `ClusterConfigurationRecord.AdditionalConfig` is copied by hand after the generated clone, since
  Mapperly can't see `JobMasterConfigDictionary`'s private dictionary (the copy starts unlocked).
- **`SentinelRefreshedSnapshot<T>`**, `SnapshotQuery<T>` and `SentinelRefreshedSnapshotFactory.Create<T>` require
  `T : IJobMasterCloneable<T>`; `SnapshotQuery.ToList()` / `FirstOrDefault()` call `Clone()`.
- **`JobMasterInMemoryCache`** keeps and returns values as they are (documented on `IJobMasterInMemoryCache`): its
  users don't change them.
- **Removed:** `GenericRecordEntries.DeepClone` and `DeepCloneViaGenericEntry`.
- **Tests:** `ClusterConfigurationRecordCloneTests`: `AdditionalConfig` is copied as its own dictionary.

#### Workers, connections and hosts saved as their Sdk records (2026-12-24)
In 0.0.12 each service saved its own private class (`AgentWorkerRecord`, `AgentConnectionRecord`, `HostRecord`) that
left the heartbeat out. Those classes are removed, and the services save and read the Sdk records of the same names
directly. Rows saved by 0.0.12 read the same.
- **`[GenericRecordIgnore]`** (Sdk, public): a property `GenericRecordEntries.Create` doesn't save and `ToObject`
  doesn't read. On `AgentWorkerRecord.LastHeartbeat`, `HostRecord.LastHeartbeat` and
  `AgentConnectionRecord.LastHeartbeatAt`, which every read fills in from the heartbeats.
- **`[OptionalRecordKeyNames(...)]`** (Sdk, public): other keys `ToObject` reads a property from when the entry has no
  value under its own name, in the given order; it's always saved under its own name. For renames that keep old
  entries readable.
- **Connections:** the repository type is stored as `RepoType`, the name used by the record, the JSON config and the
  API (0.0.12: `RepositoryTypeId`), with `[OptionalRecordKeyNames("RepositoryTypeId")]`.
- **Buckets:** `BucketModel.RepositoryTypeId` renamed `RepoType` (as on `BucketRecord`), with
  `[OptionalRecordKeyNames("RepositoryTypeId")]`: buckets saved by 0.0.12 read the same and are saved under
  `RepoType` from their next update.
- **Workers:** a coordinator's missing connection is saved as `null` (0.0.12: `""`); one saved as `""` reads as
  `null`. The mode is saved as `AgentWorkerRecordMode`, with the same numbers as `AgentWorkerMode`.
- **Hosts:** `LastStatsId` (never set) is no longer saved; a stored one is ignored.
- The three records' doc comments say they're saved as they are: renaming or retyping a property changes what's stored.
- **Tests:** the workers' register test checks the `null` connection and that `LastHeartbeat` isn't saved.
  `GenericRecordEntriesKeyNamesTests`: optional keys are read in order and only without the property's own key, and
  only the own key is saved.

#### Key classes: `For(clusterId)` instead of `new` (2026-12-24)
`JobMasterLockKeys` (Sdk), `JobMasterSentinelKeys`, `JobMasterInMemoryKeys` and `JobMasterNatsJetStreamLockKeys` have a
private constructor and a static `For(clusterId)`, which returns one shared instance per cluster (they only hold the
cluster prefix). The 52 `new …Keys(clusterId)` calls were replaced; creating one no longer allocates and re-validates
the cluster ID each time.

#### Fix: a change saved during a slow cache load could be missed (2026-12-23)
`JobMasterInMemoryCache.GetOrSet` / `GetOrSetAsync` stamped the entry's `CreatedAt` after the factory returned. The
sentinel check compares the sentinel against `CreatedAt`, so a change notified and saved while the load was running
(and read before the save) looked already loaded once the load took longer than the 1 s sentinel padding: the stale
value stayed until the next change or the entry's expiry.
- **Fix:** `CreatedAt` is the time before the factory runs (private `SetCore`); the public `Set` is unchanged.
- **Cost:** a load that started just before a change but read the new row is reloaded once more.
- **Tests:** `JobMasterInMemoryCacheTests` (`GetOrSet` and `GetOrSetAsync`: `CreatedAt` is before the load).

#### The runtime doesn't start when the machine's clock is too far from the master database (2026-12-22)
The engine pads times compared across processes (locks, deadlines, record locks) by `MaxClockSkewPadding` (15 s),
which only holds while any two processes are within 15 s of each other. Nothing checked it.
- **Limit:** `JobMasterClock.MaxClockSkewFromDatabase` = half of `MaxClockSkewPadding` (7.5 s), so two processes on
  opposite sides of the database are still within the padding.
- **Where:** `JobMasterDbClockSkewUpdater` (Sdk, `JobMaster.Sdk.Utils`, next to `JobMasterClock`), one per cluster
  with an `IMasterClockRepository`. It measures, checks (`Validate`) and logs; the runtime only creates one per cluster
  (`CreateClockSkewUpdaters`), collects the startup errors and starts the periodic loops.
- **At startup** (`UpdateOnStartupAsync`, right after `OnBeforeStartAsync`): a skew over the limit returns a validation
  message (the difference, which way, the cluster, the limit, "Synchronize the machine's clock (NTP)") and the start
  fails after provisioning, before any record is saved. A measurement that fails or takes longer than
  `MaxClockSkewRoundTrip` (500 ms) is retried, 3 attempts 500 ms apart; with none, the runtime starts on its own clock
  and logs a warning (an unknown skew isn't a bad clock; a database that's down fails elsewhere).
- **While running** (`RunPeriodicallyAsync` → `UpdateAsync`, every 5 min, one attempt): over the limit logs an error
  (category `Cluster`) and keeps running, since a clock jump (VM resume, NTP step) is usually corrected by the next
  sync. The measured skew is still used. A failed read logs a warning; a slow one is skipped.
- Agent databases aren't measured. No setting to turn it off.
- **Tests:** `JobMasterDbClockSkewUpdaterTests`: the 7.5 s limit, the message direction both ways, measuring, startup (within limit, too far, retries then success, always
  failing, always slow) and running (too far logs an error and keeps the skew, a failed read warns once).

#### Clock skew measured against the master database; the change sentinel uses database time (2026-12-22)
The sentinel compared the writer's clock with the reader's and tolerated 1 s, so a change could be missed when two
processes' clocks differed by more (until the next change or the cache expiry).
- **Sdk:** `IMasterClockRepository.GetUtcNowAsync()` (optional per provider). `JobMasterClock` keeps one skew per
  cluster (static dictionary, cluster ID case ignored): `DbNowUtcPlusMinSkewTolerance(clusterId)` (own clock + skew +
  `MinClockSkewPadding`), `GetDbClockSkew` / `TryGetDbClockSkew` (null when unknown) / `SetDbClockSkew` /
  `ClearDbClockSkew`. Measuring lives in `JobMasterDbClockSkewUpdater`: `ComputeClockSkew` (database time minus the
  middle of the call), `MeasureAsync` (discards a round trip over `MaxClockSkewRoundTrip`, half of
  `MinClockSkewPadding`: 500 ms, so two processes' errors leave at least 500 ms of the padding for the save after a
  notify). A measurement older than `ClockSkewMaxAge`
  (16 min) is ignored, so a process falls back to its own clock. `MinClockSkewPadding` (1 s) replaces
  `JobMasterConstants.SentinelNotifyPadding`.
- **Providers:** Postgres `clock_timestamp() AT TIME ZONE 'UTC'`, SQL Server `SYSUTCDATETIME()`, MySQL
  `UTC_TIMESTAMP(6)` (shared `SqlMasterClockRepository`). RavenDB has no time query: it upserts one `ClockProbes`
  document per process and cluster (expires after a day) and reads the server-stamped `@last-modified` from the save.
- **Runtime:** measures every cluster (through `JobMasterDbClockSkewUpdater`) after `OnBeforeStartAsync` (providers ready, before anything writes a time) and
  then every 5 min (`ClockSkewMeasureInterval`) plus up to 20 s at random (`ClockSkewMeasureJitter`, so processes
  started together don't read at the same time) until it stops. Not a runner, so processes without workers (scheduling
  only, API) measure too. A failure logs a warning (category `Cluster`) and keeps the previous measurement.
- **Sentinel:** `NotifyChanges(key)` writes `JobMasterClock.DbNowUtcPlusMinSkewTolerance(clusterId)`; `HasChangesAfter`
  adds this process's skew to `lastUpdate` before comparing. Each process corrects with its own skew, so any clock
  difference is covered. `NotifyChanges(key, lastUpdate)` removed from `IMasterChangesSentinelService` (only tests
  used it); it's private now and takes database time.
- **Tests:** `JobMasterClockTests`, `JobMasterDbClockSkewUpdaterTests`, sentinel tests with a measured skew on each side, and `RepositoryClockConformanceTests`
  for the four providers (12/12 against the Docker databases).

#### Cache expiry: one default for the master resources, 8 h as the maximum (2026-12-21)
Buckets, workers and the cluster configuration were cached for 8 h, hosts and agent connections for 5 min: commit
`1fda7307` moved the first three to the new constant and missed the other two. All five now use
`JobMasterConstants.DefaultCacheEntryExpiry`, now 45 min (was 8 h). The new `MaxCacheEntryExpiry` (8 h) is the longest
an entry may live: `JobMasterInMemoryCache.ResolveExpiry` cuts longer times to it and gives the default when none is
passed. The expiry is the safety net when the change sentinel misses a change (see the sentinel item in
`ChangeLog/reminders.md`). The dashboard's caches use ASP.NET's `IMemoryCache` and aren't affected.

#### `JobMaster.Api` on the Sdk only (2026-12-21)
The Api referenced `JobMaster` and used its internals through `InternalsVisibleTo("JobMaster.Api")`. It now
references `JobMaster.Sdk` only (compile-private, like the providers). The "API-only runtime" redesign (own selectors,
no runtime) was dropped: an API process registers its clusters with `AddJobMasterCluster` and starts the runtime like
any app, which also lets it produce jobs through agent connections.
- **Sdk contracts (new):**
  - `IJobMasterClusters` (`JobMaster.Sdk.Services`): `GetAll(includeNotReady)`, `TryGet(id, includeNotReady)`,
    `DefaultClusterId`, `GetComponent<T>(clusterId)` (a started cluster's service, or null). Implemented by the engine's
    `JobMasterClusters` over `JobMasterClusterConnectionConfig` and `JobMasterClusterAwareComponentFactories`; registered
    with `TryAddSingleton` in `ClusterConfigBuilder.Finish()`.
  - `IJobMasterLogReader` (`QueryAsync` / `CountAsync` / `GetAsync`). The internal `IJobMasterLogger` now extends it,
    and the cluster container registers it next to `IJobMasterLogWriter`.
  - No `GetOrDefault()` on `IMasterClusterConfigurationService`: `Get()` already returns the defaults when nothing is
    saved, so the cluster endpoint uses it and answers 404 on null.
- **Api:**
  - Endpoints take an internal `ApiClusters` (registered by `UseJobMasterApi`, wraps `IJobMasterClusters`; the hook
    for part 2's exposed / hidden clusters) instead of the static `EndpointUtils.GetClusterAwareComponent`.
    `MapJobMasterApi` throws if no `IJobMasterClusters` is registered.
  - `ApiEnums.cs`: the Api's own enums (same names and values as the public ones, so the OpenAPI schema names and the
    dashboard's generated types don't change), cast from the Sdk record enums (`ToApi()` / `ToRecord()`). Mapperly
    considered for them and for the models, and left for later.
  - Every type in `ApiModels` (32 models, criteria and enums) is now `internal`: nothing outside the Api used them,
    and internal enums can't clash with `JobMaster`'s in an app's code. OpenAPI output byte-identical before and after;
    System.Text.Json, `[AsParameters]` binding and Swashbuckle work with internal types.
  - `ApiJobModel` / `ApiRecurringScheduleModel` map the records directly (`StorageJson.ReadValues` for message data
    and metadata). A job whose host ID can't be parsed now shows it as stored, where the engine's `Job.FromModel` threw.
  - JWT: the random signing key uses `JobMasterRandomUtil` instead of the engine's `Random()` extension.
  - `ApiClusterModel.IsDefault`; `.Produces<>()` on the three `clusters` endpoints (they had none, so
    `ApiClusterModel` wasn't in the schema).
- **Removed:** `AddJobMasterClusterForApi` (`JobMasterClusterApiExtensions.cs`), the internal `AllowOmittedTimeZone`
  (selector, `ClusterDefinition`, the `JobMasterRuntime` time zone check), `InternalsVisibleTo("JobMaster.Api")`.
- **Cluster exposure (part 2):** `JobMasterApiOptions.ExposeClusters` / `HideClusters` (accumulate, case ignored;
  both → `InvalidOperationException`; no ID or a blank one → `ArgumentException`), internal `IsClusterExposed`.
  `ApiClusters` treats a hidden cluster as unknown (lists, detail, components, and `DefaultClusterId`, so no request
  log goes to a hidden default). `MapJobMasterApi` → `EnsureListedClustersExist` fails on an unregistered ID.
  Tests: `ClusterExposureTests` (9). Scratch app with a hidden cluster: count 1, detail 404, Swagger list without it;
  an unknown ID stops startup.
- **Checked:** OpenAPI JSON of a scratch app (one Postgres cluster, Swagger on) before and after: identical apart from
  the new `ApiClusterModel` / `ClusterMode` schemas and the `clusters` responses. Unit tests 1137/1137 on `net10.0`
  and `net8.0`, 1076/1076 NetStandard. New tests: `ApiEnumsTests` (Api / record / public enums match),
  `ApiJobModelTests` and `ApiRecurringScheduleModelTests` (same values as the engine's read), `JobMasterClustersTests`.

#### Execution engine: due staged jobs skip the flush, shorter priority delay (2026-12-20)
The BackWave benchmark showed two waits in `JobsExecutionEngine`: paced runs were capped by the flush timer (a job
staged in `jobsToFlush` reaches `OnBoardingControl` only at the next `FlushToOnBoardingControlAsync`, every 5 to 15 s,
p50 9.3 s), and drain runs by the slot hold after each job (`GetPriorityDelay`, 76 jobs/s, 189 without it).
- **Shortcut:** `PulseInternalAsync` calls the new `EnqueueDueStagedJobsAsync` after `EnqueueJobsAsync`, for an
  `Active` bucket only. It takes the staged jobs that are due (`GetSafeNextPlanExecutionAt() <= now`), earliest
  first, up to `TaskQueueControl.CountAvailability()`, and enqueues them directly. No `Onboarded` bulk save:
  `Onboard()` only sets the status, and `PreEnqueue` saves `Queued` with a versioned update. So one write per job
  instead of two. A rejected `Enqueue` goes through the same version check as `EnqueueJobsAsync`: back to staging if
  the version still matches (queue full or stopping), dropped otherwise (cancelled or taken elsewhere). The job's
  `flushRequeueAttemptCounts` entry is removed when it leaves staging. Jobs not due stay for the flush, whose random
  interval (anti-deadlock) is unchanged.
- The `TaskQueueItem` creation moved into `CreateTaskQueueItem(job)`, shared by both paths.
- `GetPriorityDelay`: 250 / 190 / 125 / 65 / 25 ms (VeryLow → Critical), down from 1 s / 750 / 500 / 250 / 100;
  the unused `factor` parameter removed.
- Tests: 7 new in `JobsExecutionEngineTests` (shortcut, not-due job stays staged, queue room limit, no shortcut on a
  `Completing` / `Lost` bucket, conflict drops the job, full run Queued → Processing → Succeeded with no bulk save).
  Unit tests 1111/1111 on `net10.0` and `net8.0`, 1074/1074 on the `netstandard2.0` build.
- Still to do: BackWave before/after (drain jobs/s, paced p50 / p95).

#### `JobMaster.Sdk`: the provider SDK, and every storage provider off `InternalsVisibleTo` (2026-12-11 – 2026-12-14)
Branch `0.0.14/sdk`. Before, the six storage providers built against `JobMaster`'s internals through
`InternalsVisibleTo` (about 140 engine types), so nobody outside the repo could write one, and any engine refactor
could break them. The new `src/JobMaster.Sdk` project holds the public contracts a provider implements. SqlBase,
Postgres, MySql, SqlServer, RavenDB and NatsJetStream now compile against the SDK plus `JobMaster`'s public API only.

- **Project layout:**
  - `JobMaster.Sdk` sits below the engine: `JobMaster.Sdk` ← `JobMaster` ← providers. The SDK has no reference to
    `JobMaster`.
  - Targets `net10.0;net8.0;netstandard2.0`, LangVersion 12. Its only package references are
    `Microsoft.Extensions.DependencyInjection.Abstractions`, `System.Text.Json`, `CryptoRandom` and Mapperly
    (build-time only).
  - `JobMaster` and every provider reference it with `PrivateAssets="compile"` (the usual `UseProjectRefs` pair of
    ItemGroups). The DLL ships at runtime, but app code can't see SDK types. So no public `JobMaster` type may
    expose an SDK type, and the public enums stay in `JobMaster`.
  - The engine uses the SDK types directly. There is no adapter layer, no copy per repository call and no
    exception translation.
- **`InternalsVisibleTo` on `JobMaster`** now lists only the unit and integration tests, `DynamicProxyGenAssembly2`
  and `JobMaster.Api`. Removed: SqlBase, Postgres, MySql, SqlServer, RavenDB, NatsJetStream and `Riok.Mapperly`.
  `JobMaster.Api` stays on IVT for now.
- **Records** (`JobMaster.Sdk.Models`): storage models are plain data with public setters, named `…Record`.
  - Renamed from the engine: `JobRawModel` → `JobRecord`, `JobExecution` → `JobExecutionRecord`
    (`JobExecutionOutcomeStatus` → `JobExecutionOutcome`), `RecurringScheduleRawModel` → `RecurringScheduleRecord`,
    `JobMasterRawMessage` → `RawMessageRecord`, `LogItem` → `LogRecord`.
  - New records for what the engine stored as models: `BucketRecord`, `HostRecord`, `AgentConnectionRecord`,
    `AgentWorkerRecord`, `ClusterConfigurationRecord`, `StaticRecurringScheduleDefinitionRecord`. Typed ids are
    `AgentConnectionIdRecord` / `HostIdRecord`.
  - Moved with their names: `JobQueryCriteria`, `BulkJobUpdateRequest` (columns named by the `JobRecordField` enum
    instead of expressions), `JobProbeResult`, `RecurringScheduleQueryCriteria`, `GenericRecord*`,
    `MasterBucketQueryCriteria`, `SortByCriteria`, `BulkInsertStatus` (typo fixed: `Unknow` → `Unknown`).
  - Mirror enums keep the public enums' values: `JobRecordStatus`, `JobRecordPriority`,
    `JobRecordTriggerSourceType`, `RecurringScheduleRecordStatus` / `Type`, `BucketRecordStatus` / `Type`,
    `AgentWorkerRecordMode`, `ClusterConfigurationRecordMode`. The engine converts with internal `ToRecord()` /
    `ToPublic()` and uses the record enums internally. Mapperly maps by name, with RMG037/RMG038 as errors, so the
    two sides can't drift.
  - Behaviour is split in two. Transitions a provider or replacement runner needs live in the SDK, as
    `SdkJobRecordTransitions`, `SdkRecurringScheduleRecordTransitions`, `SdkBucketRecords`, `SdkJobExecutionRecords`,
    `SdkAgentWorkerRecords`, `SdkAgentConnectionRecords`, `SdkHostRecords` and `SdkRecordEnumExtensions`.
    Transitions that need engine state (config lookups, typed ids, `ToJob`, bucket assignment) stay in the engine
    classes with the old names (`JobRecordTransitions`, `BucketRecords`, ...). `JobStatusUtil` delegates to the SDK.
  - Mapperly (`ExcludeAssets="runtime" PrivateAssets="all"`, strict mapping) replaces the hand-written
    `JobConvertUtil` / `RecurringScheduleConvertUtil` with `JobMapper` and `RecurringScheduleMapper`. Also added:
    `ClusterConfigurationMapper`, `StaticRecurringScheduleDefinitionMapper` and `BucketMapper`. The engine still
    stores `BucketModel` and `ClusterConfigurationModel`, so stored data doesn't change (`BucketModel` and the stored
    agent connection keep `RepositoryTypeId`).
  - `BucketColor` is removed (nothing used it). `ApiBucketModel.Color` goes with it.
- **Repositories and services:**
  - The 5 master repository interfaces and the 2 agent ones moved to `JobMaster.Sdk.Repositories`, and the engine
    copies are deleted. `IJobMasterClusterAwareMasterRepository` is deleted; repositories register through
    `AddMasterRepository<TService, TImpl>()`.
  - The service interfaces moved to `JobMaster.Sdk.Services` (public), and their implementations stay in the
    engine. These are jobs, intake (jobs and recurring schedules), recurring schedules, buckets, hosts, agent
    connections, agent workers, cluster configuration, heartbeat, changes sentinel, distributed locker, the
    recently-inserted queue and `IWorkerClusterOperations`.
  - The markers `IJobMasterClusterAwareComponent` (`IClusterConnectionConfig ClusterConnConfig`) and
    `IJobMasterClusterAwareService` are in the SDK, as are the base classes `JobMasterClusterAwareComponent` /
    `JobMasterClusterAwareRepository`.
  - `IClusterConnectionConfig` gained `GetAgentConnectionConfig(idOrName)` and
    `IsPriorityDisabled(JobRecordPriority)`. Where the engine needs its own config type it calls
    `CastToEngineConfig()`.
- **Provider plumbing (`JobMaster.Sdk`):**
  - `IMasterStorageProvider` / `IAgentStorageProvider` (both extend `IJobMasterStorageProvider { RepoType }`) are
    found by `TypeDiscovery`. Their builders cover the master repositories, the fingerprint resolver, the raw
    message dispatchers, throttling, cluster runners, bucket runners (`AddBucketRunner`,
    `UsePollingBucketRunners()`) and runner loaders.
  - They replace `[JobMasterIocRegistration]` and its static-method reflection, which are deleted.
    `<X>IocRegistration` became `<X>StorageProvider` in each provider.
  - Other provider contracts: `IProviderRuntimeSetup`, `IProviderOptionsBinder` (was `IConnectionOptionsBinder`),
    and `IProviderConfigTarget` + `ProviderConfiguration.From(selector)`. Provider `ConfigExtensions` call the last
    one instead of the internal `ClusterRepoType` / `AgentConnString` / `AppendAdditionalConnConfigValue`.
  - Errors: `StorageDuplicateException`, `StorageVersionConflictException` and `PublishOutcomeUnknownException`
    replace the engine's `JobMasterDuplicationException` / `JobMasterVersionConflictException`. Providers classify
    their own exceptions with `IStorageExceptionClassifier` → `StorageErrorKind` (Deadlock, VersionConflict,
    DuplicateKey, SchemaNotProvisioned). This replaces `IKnownExceptionIdentifierStrategy` /
    `JobMasterKnownExceptionId`. `IKnownExceptionIdentifier.Identify` is now
    `IClusterStorageExceptionClassifier.Classify`. `RetryDeadlockPolicy` takes a `Func<Exception, StorageErrorKind?>`.
  - Logging: providers inject `IJobMasterLogWriter`, which is write-only. The engine's `IJobMasterLogger` extends
    it with queries.
  - Batch sizes are provider constants (`SqlRepositoryConstants.MaxBatchSize`, `RavenDbRepositoryConstants.MaxBatchSize`),
    and SQL table names are `SqlTableNames` constants.
  - `RepositoryTypeId` is renamed `RepoType` throughout: the provider contracts, `AgentConnectionRecord`,
    `<X>RepositoryConstants.RepoType` and `IProviderConfigTarget.SetRepoType`. The agent-connection JSON key
    follows: `"RepositoryType"` → `"RepoType"`. The old key is still read, only to fail with a clear message.
    The Api models follow too: `RepositoryTypeId` → `RepoType`, with the dashboard updated.
- **Shared pieces moved to the SDK** instead of being copied into providers:
  - `JobMaster.Sdk`: `JobMasterConstants` (the whole class), `JobMasterConfigDictionary`,
    `JobMasterNamespaceUniqueKey`, `OperationThrottler` + `OperationThrottlerSettingsTemplate` and
    `IJobMasterRuntime`;
  - `JobMaster.Sdk.Cancellation`: `StopControl`, `HandlerStopControl` and `JobMasterStopControlFactory`;
  - `JobMaster.Sdk.Connections`: `AcquirableKeepAlive*`;
  - `JobMaster.Sdk.Keys`: the key managers;
  - `JobMaster.Sdk.Reflection`: `TypeDiscovery`;
  - `JobMaster.Sdk.Serialization`: `StorageJson` (was `InternalJobMasterSerializer`) and
    `AgentMessagePayloadMapper`. The queue JSON is unchanged, and `AgentMessagePayloadMapperTests` pins it;
  - `JobMaster.Sdk.Utils`: the clock, random, string, GUID, id, math, parallel, collection, date and
    `RunnerDelayUtil` helpers, `FullBucketAddressIdsUtil` and `RepoTypeAndFingerprintUtil`.
- **Runners: every runner is replaceable.**
  - The SDK has the runner contract. `IJobMasterRunner` has the hooks `OnStartAsync`, `OnTickAsync`,
    `OnTickFailureAsync` and `OnStopAsync`, plus intervals, `IsKeepAlive` and `UsesSemaphore`.
    `OnTickResult` / `TickResultStatus` (was `TicketResultStatus`) and the base classes `JobMasterRunner` /
    `BucketRunner` complete it. `JobMasterRunner` takes the worker and exposes `BackgroundAgentWorker` and `Logger`.
  - The loop also moved to the SDK: `RunnerLifeCycle` and `RunnerLifeCycleCollection` (was `RunnerRegistry`).
  - Deleted from the engine: `IBucketAwareRunner`, `BucketAwareRunner`, `EngineBucketRunner`, `EngineRunner` and
    `IEngineAgentWorker`. Cluster runners derive from the SDK's `JobMasterRunner`.
  - Roles: there is one interface per runner, for 23 cluster roles and 7 bucket roles. Bucket roles are marked
    `ITransportBucketRunner` or `IExecutionBucketRunner`, so a hybrid connection resolves each one by its own
    side's repo type. `IMarkBucketReadyToDeleteRunner` is one per cluster.
  - Registration:
    - `AddClusterRunner<TRole, TImpl>()`;
    - `AddBucketRunner<TRole, TImpl>(repoType)`, where the repo type is always required;
    - `AddRunnersLoader<TImpl>()`;
    - `UsePollingBucketRunners()`, which the SQL providers and RavenDB call.
    The last registration wins. Startup validation fails, naming the role and the repo type, when an agent
    connection's repo type is missing a bucket role.
  - Deleted: `BucketRunnersFactory` / `IBucketRunnersFactory`, `IDrainJobsRunner` and the `IsPollingBasedFor…`
    branching (the flags are still used for acks).
  - Loaders: `IRunnersLoader` can be registered any number of times and runs in registration order. The engine's
    `DefaultRunnersLoader` is first and holds the old cluster-mode × worker-mode orchestration, with the same
    runners, order and intervals. The worker's `StartAsync` does the following, in order:
    1. resolves the cluster mode;
    2. starts the heartbeats, before creating buckets, so a slow bucket creation can't make the worker look dead;
    3. creates its buckets;
    4. runs the loaders;
    5. marks itself initialized.
  - The worker loaders see is the SDK `IRunnerContainer`.
  - `IJobMasterBackgroundAgentWorker` (SDK) gives a replacement runner what it needs:
    - the cluster config;
    - engines (`GetEngine` / `GetOrCreateEngine`, which return `IJobsExecutionEngine` with
      `IOnBoardingControl<T>` / `ITaskQueueControl<T>` / `ITaskQueueItem<T>` / `OnBoardingResult`);
    - the save operations (`CreateJobSavePendingOperation(bucketId)` → `IJobSavePendingOperation`,
      `CreateRecurringScheduleSavePendingOperation()` → `IRecurringScheduleSavePendingOperation`);
    - the semaphores, `RunnerLifeCycles`, `Logger`, `Runtime` and `RegisterRuntimeBucket`;
    - stop control (`StartAsync` / `StopImmediatelyAsync` / `RequestGracefulStop`).
  - Extension libraries that aren't providers (e.g. pro) add or replace runners through
    `ClusterExtensions.From(selector)` → `IClusterExtensionBuilder` (`AddClusterRunner`, `AddBucketRunner`,
    `AddRunnersLoader`, `ConfigureServices`). `ClusterConfigBuilder` queues those calls and applies them after the
    engine defaults and the providers, so they win.
  - `PollingJobsExecutionRunner` builds its onboarding source in `DefineBucket`. `AgentConnectionAwareRunner` reads
    the connection from the worker.
- **NatsJetStream:** its six bucket runners derive from the SDK `BucketRunner` and register through
  `AddBucketRunner<…>(NatsJetStreamConstants.RepoType)`. `NatsJetStreamRunnerBase` resolves its leg config through
  `ClusterConnConfig.GetAgentConnectionConfig`. No NATS file references a `JobMaster.Engine` namespace.
- **Runtime lookup:** `JobMasterRuntimeSingleton.Instance` is now `_instance ??= new JobMasterRuntime()`, instead of
  taking the first `IJobMasterRuntime` found in loaded assemblies. That scan picked whichever runtime loaded first; in
  unit tests that was the test fake. The unit tests set the fake explicitly in a `[ModuleInitializer]`
  (`TestRuntimeSetup`).
- **Verified:**
  - The solution builds with 0 errors.
  - Unit tests: 1090/1090 on `net10.0` and `net8.0`, 1053/1053 on the `netstandard2.0` build.
  - RepoConformance, one process per provider as in CI: Postgres, MySql and SqlServer 163/166, RavenDB 169/172 (the 3
    skipped per provider are the `Measure_*_Latency` benchmarks), Hybrid 3/3, Nats 2/2.
  - Scenario units run locally: BasicMatrix (PostgresNats, PostgresPure, HybridNatsRavenDb), DrainModeTest
    (PostgresNats Crash, PostgresPure SigTerm). The full matrix runs on GitHub.
  - Not caused by this branch: in a single process the SQL conformance classes fail (492 tests) against RavenDB's
    disposed container. `master` (`aa84fd97`) fails identically. See `reminders.md`.
- **Still to do for the release:** step 10, packaging. That covers the packed-NuGet smoke test (`UseProjectRefs=false`,
  a consumer app with only `JobMaster` + `JobMaster.Postgres`), adding `JobMaster.Sdk` to the pack/publish scripts,
  its NuGet README, and the benchmark against the pre-SDK base. Also the fake no-IVT provider test.

#### Job enums renamed without the `JobMaster` prefix (2026-12-10)
- `JobMasterJobStatus` → `JobStatus`, `JobMasterPriority` → `JobPriority`, `JobMasterTriggerSourceType` →
  `JobTriggerSourceType` (files renamed too). Internal helpers follow: `JobMasterJobStatusUtil` → `JobStatusUtil`,
  `JobMasterTriggerSourceTypeExtensions` → `JobTriggerSourceTypeExtensions`, `JobUtil.GetJobMasterPriority` →
  `GetJobPriority` (and its tests' names).
- Naming rule agreed for the public API: no `JobMaster` prefix on enums and values passed into JobMaster calls; keep it
  on attributes and on the service interfaces apps implement or inject (`IJobMasterHandler`, `IJobMasterScheduler`,
  `IJobMasterRetryInterceptor`, `IJobMasterMessageJsonSerializer`), which sit next to other libraries' types. The
  coming SDK uses `Record` names for its storage copies (`JobRecordStatus`, …).
- `JobMasterPriorityAttribute` keeps its name; `[JobMasterPriority(JobPriority.X)]` resolves to the attribute because
  the enum isn't an attribute class.
- Dashboard: the generated `schema.d.ts`, `enums.ts` and the jobs page use the renamed OpenAPI schema names.
- Solution builds; unit tests 1028/1028 on `net10.0`, 991/991 on the `netstandard2.0` build.

#### Internal namespace `JobMaster.Sdk.*` renamed to `JobMaster.Engine.*` (2026-12-10)
Step 2 of the 0.0.14 plan: frees the `JobMaster.Sdk` name for the provider SDK package. No public type changes.
Solution builds with 0 errors; unit tests 1028/1028 on `net10.0`, 991/991 on the `netstandard2.0` build.
- `src/JobMaster/Sdk/*` moved to `src/JobMaster/Engine/` (next to the `Engine/` folders added by the API freeze). The
  unit tests' `Sdk/` folder moved to `Engine/` too (`JobMaster.UnitTests.Sdk.*` → `JobMaster.UnitTests.Engine.*`).
  `using` lines and fully qualified `cref`s updated in the providers, Api, Dashboard and tests.
- `ClusterConfigSelectorAdvancedFactory` now does `new ClusterConfigBuilder(...)`. It used to find the type by
  reflection under a wrong assembly name (`JobMaster.Sdk`), so only the fallback scan of loaded assemblies ever worked,
  and once a real `JobMaster.Sdk` assembly ships, `Type.GetType` would try to load it.
- Verified by IL comparison against `43e84378` (all 11 shipped assemblies plus the `netstandard2.0` build of
  `JobMaster`, every type with signatures and full IL, namespaces kept and `JobMaster.Sdk` → `JobMaster.Engine`
  applied to the old build). The only difference was the two reflection strings above, before that change.

#### `RecurrenceExprCompilers`: one class for registering and compiling (2026-12-10)
- `RecurrenceCompilerFactory` (a registry, not a factory) and `RecurrenceExprCompiler` (only forwarded to it) are merged
  into `RecurrenceExprCompilers` (`JobMaster.Extensibility`). Public: `Register(compiler, replaceIfExists = true)`,
  `Compile`. Internal: `TryGetCompiler`, `EnsureRegistered`. The static `TryCompile` had no callers and is removed. The
  built-ins are registered through `Register` in the static constructor. `Compile` had a dead `null` check after a
  lookup that already threw; it's now one lookup and one throw, with a message that says how to register.
- Built-ins (`NaturalCron`, `TimeSpanInterval`, `NeverRecurs`) are registered explicitly when the class is first used,
  instead of a reflection scan of `JobMaster.dll` on first lookup. One side effect: `Register(x,
  replaceIfExists: false)` for a built-in type ID now keeps the built-in (before, a registration made before the first
  lookup won).
- Fix: `JobMasterScheduler.NewRecurSchedule` (both overloads) and `RecurringScheduleDefinitionCollection.ValidateCompiled`
  call `RecurrenceExprCompilers.EnsureRegistered(typeId)`. A compiled expression from an unregistered compiler used to be
  saved, then failed when read back; it's now rejected up front, like string expressions already were.
- `RecurrenceExprCompilersTests` (6): built-ins without setup, `Register` replace / keep, unknown type, and the two
  `EnsureRegistered` paths (both confirmed to fail with the check disabled).

#### Public API freeze: namespace layout (2026-12-10)
Step 1 of the 0.0.14 plan (Abstractions cleanup + `JobMaster.Sdk`). 0.0.15 is the first beta, so every public namespace
change is done here in one pass (no `[Obsolete]`, as the old reminder asked). Solution builds with 0 errors; unit tests
1022/1022 on `net10.0`, 985/985 on the `netstandard2.0` build (`net8.0` runs used roll-forward to the .NET 10 runtime, the only one
installed locally).
- Placement rules for `JobMaster`'s public types:
  - `JobMaster`: everyday app API (handlers, scheduler, contexts, receipts, enums, all attributes, message
    data/metadata, static schedule profiles, defaults/limits, entry-point extensions).
  - `JobMaster.Configuration`: fluent selectors and the discovery builder.
  - `JobMaster.Extensibility`: recurrence compiler contracts and their registry.
  - `JobMaster.Serialization`: serializer contract and its public implementation.
  - `JobMaster.RecurrenceExpressions.<Kind>`: built-in expression kinds.
  - Each companion package uses its package name as its namespace, plus at most one sub-namespace (`JobMaster.Api.Models`, `JobMaster.Dashboard.Configuration`).
  - The namespace `JobMaster.Abstractions` no longer exists.
- Folders: root-namespace files are grouped under `Attributes/`, `Constants/` (`JobMasterDefaults`, `JobMasterLimits`),
  `Definitions/` (`JobDefinitionConfig`, `IStaticJobDefinitionConfig`, the static recurring schedule profile types),
  `Handlers/`, `Ioc/`, `Models/` and `Scheduling/`, marked as non-namespace folders in `JobMaster.csproj.DotSettings`.
  They hold public types only. `src/JobMaster/Abstractions/` is gone, and the internal `JobMasterScheduler` moved from
  the project root to `Engine/Scheduling` (`JobMaster.Engine.Scheduling`).
- Internals that lived under `Abstractions/` moved to the new `JobMaster.Engine.*` namespace (`Engine/Models`:
  `KeyValueBag`, `MessageData`, `Metadata`, `JobRetryDecisionKind`, `AgentWorkerModeExtensions`, `JobMasterJobStatusUtil`
  (split out of `JobMasterJobStatus.cs`); `Engine/Serialization`: `JobMasterMessageJson`; `Engine/RecurrenceExpressions`:
  `NeverRecurs*`, now internal). The rest of `JobMaster.Sdk.*` was renamed to `JobMaster.Engine.*` in a later PR (see
  "Internal namespace `JobMaster.Sdk.*` renamed" above).
- Made internal: `NeverRecursCompiledExpr`, `NeverRecursExprCompiler`, `JobExecutionOutcomeStatus` (it was public by
  mistake, under `JobMaster.Sdk.Abstractions.Models.Jobs`), and `SqlJobMasterRuntimeSetup`. `FallbackMessageJsonSerializer`
  stays public: the docs (`integration/custom-json-serializer.md`) use `new FallbackMessageJsonSerializer(...)`.
- Verified by IL comparison against `aa84fd97`: every type (public and internal) of the 11 shipped assemblies plus the
  `netstandard2.0` build of `JobMaster`, with signatures and full IL, namespaces stripped, the renames applied, and
  string literals left as they are. Apart from the visibility changes above, the only differences were the
  `[CallerFilePath]` / `[CallerLineNumber]` constants and compiler-generated names of explicit interface
  implementations, which embed the namespace.
- Renamed: `IWriteableMessageData` / `WriteableMessageData` → `IWritable…` / `Writable…`;
  `JobMasterTriggerSourceTypeExtension` → `…Extensions`; `JobMaster.SqlBase.ConfigExtensions` →
  `JobMaster.SqlConfigExtensions` (moved to the root namespace so Postgres / MySql / SqlServer users get
  `DisableAutoProvisionSqlSchema` without `using JobMaster.SqlBase`).
- Api / Dashboard: public types moved to `JobMaster.Api` / `JobMaster.Dashboard`. `ApiModels` and `Configurations.*`
  were renamed wholesale to `JobMaster.Api.Models` / `JobMaster.Dashboard.Configuration`, internals included. Elsewhere
  the internal types stay in their old namespaces (`JobMaster.Api.AspNetCore.*`, `JobMaster.Dashboard.Ioc.Selectors.*`, ...).
  Their files didn't move folders, so in those packages a few public files sit in folders that don't match their namespace.
- XML docs: fixed `cref`s broken by the move (checked with `-p:GenerateDocumentationFile=true`; the only unresolved
  ones left existed before: `AddOAuthProvider`, `IStaticRecurringSchedulesProfile.Config`, `CronExpression`, `CrontabSchedule`).

### JobMaster 0.0.12-alpha
> Every entry describes the change compared with `v0.0.11-alpha.3`. Test counts in the entries are snapshots from when each change landed. Current: solution builds with 0 errors, 1012/1012 unit tests pass on `net8.0` and `net10.0` (975/975 on the `netstandard2.0` build).

#### Standalone: RavenDB, worker lane + parallelism, `DisableAutoProvisionSqlSchema` (2026-11-22)
Found while writing the Getting Started docs.
- `JobMaster.RavenDB.ConfigExtensions.UseRavenDB(IClusterStandaloneConfigSelector, ...)`: the standalone overload was
  missing; the runtime already worked (standalone reuses the cluster's connection and repo type as its agent
  connection), only `ConfigFromJson` with `"standalone": true` reached it. Same options as the master overload.
- `IClusterStandaloneConfigSelector.AddWorker(workerName, workerLane, parallelismFactor, batchSize)` (breaking: the two
  new parameters come before `batchSize`). Before, a standalone worker had no lane, so a lane job matched no bucket
  (`MasterBucketService.FilterApplicableBuckets` compares lanes exactly) and only ran through the no-bucket fallback:
  measured 3 min 48 s on standalone Postgres, now about 5 s. The standalone `ConfigFromJson` branch passes
  `WorkerLane` / `ParallelismFactor` through (they were ignored).
- `JobMaster.SqlBase.ConfigExtensions.DisableAutoProvisionSqlSchema(IClusterStandaloneConfigSelector)`: the generic one
  is constrained to the regular selector. Both provisioning steps read the flag from the cluster config, so it covers
  master and agent tables; verified on an empty Postgres (no table created, startup fails on the first missing one).
- `ConfigFromJson` standalone branch now runs `ConnectionOptionsBinderFactory.Create(repoType).SetOptions(this, …)`,
  like the regular branch (it skipped them). The standalone builder shares `clusterDefinition`, and the standalone
  agent connection copies the cluster's `AdditionalConnConfig` in `Finish`, so the options reach both sides. Verified
  on Postgres with `"TablePrefix": "Custom_"`: master and agent tables all `custom_*`, the job ran.
- Scenario `WorkerLaneTest` (new), with a topology axis (`ScenarioTopology { Standalone, Distributed }`, crossed with
  the flavors in `Variants()`; Standalone excludes the NATS / Hybrid flavors like BasicExecution): two containers on one
  cluster, a worker without a lane and a `billing` one; 10 jobs each without a lane, with `workerLane:` on the call, and
  through `[JobMasterWorkerLane("billing")]` (`TestAppBillingLaneHandler`) run once each, within 120 s (under the
  fallback), on the right container. `ScenarioRunner` sets each container's hostname to its container name, so the
  tracker's `HostId` names the container. PostgresPure Standalone + Distributed passed locally; other flavors not run yet.
- Tests: `RavenDbConnectionOptionsTests.UseRavenDb_Standalone_SetsRepoTypeConnStringAndPrefix`,
  `SqlAutoProvisionSelectionTests.DisableAutoProvisionSqlSchema_Standalone_SetsFlag`, standalone
  `ConfigFromJsonTests` asserts lane + parallelism. 1014/1014 unit tests on `net8.0` and `net10.0`.

#### Archive cluster `AddWorker()` + runtime setups registered once (2026-11-23)
Found while rewriting the Archiving docs: the documented archive-cluster setup couldn't start.
- `DefaultRuntimeValidatorSetup`'s "workers without AgentConnectionName" check only exempted `Coordinator` mode, while
  `JobMasterRuntime.ValidateClusterDefinitions` (and the worker itself) treat a `Full` worker on an `Archived` cluster as
  a coordinator. Now one rule: `JobMasterRuntime.ActsAsCoordinator` (private → internal), used by the new testable
  `ValidateWorkersHaveAgentConnection(clusters)`. Message lists `'name' on cluster 'id'`, `(unnamed)` for no name.
- `ClusterConfigBuilder.Finish` registered every `IJobMasterRuntimeSetup` in the main container with `AddScoped` per
  cluster, so with N clusters each setup ran N times (validation errors listed N times, provisioning repeated, both
  idempotent). Now `TryAddEnumerable`: once per type. The per-cluster container registration is unchanged.
- Tests: `DefaultRuntimeValidatorSetupTests.ValidateWorkersHaveAgentConnection_*` (archived Full ok, Coordinator ok,
  active Full errors naming worker + cluster), `RuntimeRegistrationTests.RuntimeSetups_AreRegisteredOncePerType_NotOncePerCluster`.
  Verified on Postgres: standalone source + archive cluster with plain `AddWorker()` fails before, starts after.
- Standalone `Archive()` never started: `ClusterStandaloneConfigBuilder.AddWorker` binds every worker to
  `StandaloneAgentConnName`, and `ValidateClusterDefinitions` rejects a connection on a worker that `ActsAsCoordinator`.
  `ClusterConfigBuilder.Finish` now clears it on those workers and skips `AddStandaloneAgentConnectionString` when the
  standalone definition is `Archived`; `JobMasterRuntime` skips registering the standalone connection on master then
  (`TryGetAgentConnectionConfig(StandaloneAgentConnName)` creates it on demand, so the guard is needed there too; uses
  `clusterDefinition.ClusterMode ?? stored`, since `modelToSave.ClusterMode` is only updated later in that method).
  Only an archived mode set in code is handled (same as the worker checks). Test: `StandaloneArchiveTests`. Verified on
  Postgres: active standalone with a held job, restarted as `Archive("new-cluster")`, job moved within one sweep.

#### Logs: filter by `ReferenceIds`, a log per successful run, the overlap message (Hugo, 2026-11-22)
- **`ReferenceIds` replaces `ReferenceId` + `ReferenceGuid`** (breaking for the API input). Callers had to know Guid
  references are stored as `"N"` and pick `ReferenceGuid`; everything else exact via `ReferenceId`.
  - `ApiLogItemQueryCriteria.ReferenceIds` (`string[]`) passes the ids as given (empty ones dropped).
    `LogItemQueryCriteria.ReferenceIds` (`IList<string>`, empty = no filter).
  - `JobMasterLogger.QueryAsync` / `CountAsync` expand them once (`ToStoredReferenceIds`): each id as written plus
    every Guid form of it (`GuidBase64Util.ToGuidsForms`: `"D"`, `"N"`, base64), ordinal set. Matching both ways keeps
    a cluster id that happens to read as a Guid (22 base64url chars, 32 hex) matching as written.
    `GuidBase64Util.TryParseFlexible` returns `Guid?` without throwing (`Guid.TryParse`, then a 22-char base64url check
    before `FromBase64`), so non-Guid references cost nothing.
  - SQL: `sql.InClauseFor("reference_id", "@ReferenceIds")`; RavenDB: `e.ReferenceId in ($referenceIds)`.
  - Dashboard job / recurring schedule pages send `ReferenceIds: [id]`; `schema.d.ts` updated by hand. Scenario client
    sends `ReferenceIds`.
  - Tests: logger expansion (Guid in any format includes `"N"`; non-Guid and Guid-looking cluster ids kept as
    written), API pass-through, returned base64 id round trip; logs conformance: several ids match any of them (all 4
    providers). Checked in the sample app: job page `?ReferenceIds=<base64>` → 200 with its logs; the API matches a
    job reference given as base64, `"D"`, `"N"`, upper-case `"D"`.
- **A log per successful run:** the Debug `ExecuteJobAsync completed successfully` (never stored: Debug isn't written to
  master) is now Info, JobExecution category, reference = job id: `Job <definition id>: Succeeded after <n> ms.`
  (`JobExecutionMessages.Succeeded`, the handler's own time like a failure's). Definition id and duration only, never
  the job's message data or metadata. Shows on the job's dashboard page (which reads JobExecution logs).
- **Overlap message:** `JobExecutionMessages.RecurringOverlap(id, expressionTypeId, expression)` →
  `Not run: overlap with a run still in progress of recurring schedule <id> (<type> <expression>). Failed, not
  retried.` The engine reads the schedule only on that path to get its expression (left out if it can't be read).

#### SQL `BulkInsertIfNotExists`: the per-row fallback retries deadlocks (Hugo, 2026-11-22)
- Found by the conformance matrix on GitHub (first run where the SQL providers ran to completion): MySQL
  `BulkInsertIfNotExists_ConcurrentWritersOfTheSameRows_ShouldNotThrow_AndInsertEachRowOnce` (recurring schedules)
  threw `Deadlock found when trying to get lock`. The batch transaction falls back to one row per transaction on a
  conflict (duplicate key or deadlock), but the per-row step only caught a duplicate key: on MySQL a single row can
  still deadlock with another writer of it (locks on the unique index and the metadata tables).
- `SqlMasterJobsRepository` and `SqlMasterRecurringSchedulesRepository`: the per-row insert runs through a
  `RetryDeadlockPolicy` (50 ms, 3 retries). Each retry reads again, so it either finds
  the row saved by the other writer or inserts it; a duplicate key is still "not inserted by us".
- Timing-dependent: passed in the run before, and not reproduced locally (the two MySQL concurrent-writer tests
  pass 5 of 5 runs; MySQL / Postgres / SQL Server groups 163 of 166, 3 skipped).

#### One cancellation tree: `StopControl` (Hugo, 2026-11-22)
- Why: mapped 2026-11-20. Five unrelated roots (worker source, a source per bucket runner, `TaskQueueItem`'s source,
  the retry interceptor's, NATS fixed timeouts), the runtime had no token, and the stop waits didn't fit together
  (runtime 6 s vs the queue aborting at 1 + 5 s). Next version's write API ("abort job 123", stop signals) needs one
  place to stop or abort one job, runner or worker.
- `Sdk/Background/Cancellation`: `StopControl` = a stop token (take no new work; running work continues) and an
  abort token (cancel what runs), each linked to the parent's; abort also stops. `StopControl.None` (like
  `CancellationToken.None`) is every owner's value until it takes its own; linking to None throws.
  `JobMasterStopControlFactory` (owned by the runtime, no reference to it) is the one place that builds them:
  `ForRoot`, `ForWorker`, `ForRunner`, `ForTaskItem`, `ForHandler`, `ForRetryInterceptor`, `Cleanup(limit)` (not
  linked on purpose: work that must finish during a stop). Named `StopControl`, not "scope", to avoid IoC scopes.
- Tree: runtime (constructor, `ForRoot`) → worker (top of `StartAsync`) → runner (top of `StartAsync`, infra and
  bucket runners alike) → task item (`EnqueueJobsAsync`, child of the execution runner's control, passed to the
  engine through `GetOrCreateEngine(runnerStopControl, …)`). Owners take their own control (no setters). The worker's
  `CancellationTokenSource` and `TaskQueueItem`'s are gone; the item passes its abort token to the run delegate.
  Infra runners no longer share the worker's source: an infra runner ending still stops its worker through
  `StopImmediatelyAsync`, which now stops the worker's own control first, then each runner. The runtime stops its
  root first at shutdown.
- `HandlerStopControl` (`ForHandler`, right before the handler): cancelled on the job's abort, on its timeout, or
  `ImmediateGracefulStopPeriod` (5 s) after the job's stop. A stop alone never cancels a handler, or graceful stops
  would kill running jobs. The engine's interrupted path = job aborted or the 5 s ran out; the timeout path only
  handles the job's own timeout. Registration removed first in `Dispose`.
- Terms (glossary in the factory): graceful stop = `RequestGracefulStop(period?)` (signal; buckets Completing, no new
  jobs, `DefaultGracefulStopPeriod` 15 min, at least `MinGracefulStopPeriod` 1 min; renamed from `RequestStop`,
  `StopRequested(At)`, `StopGracePeriod`; lock key string unchanged), immediate stop = `StopImmediatelyAsync`,
  abort. Comments that called the immediate stop's flush "graceful" now say stop / flush.
- Budget, sized for Docker's 10 s before SIGKILL: `ImmediateGracefulStopPeriod` 5 s + `ImmediateStopCleanupPeriod`
  2 s = `ImmediateStopTimeout` 7 s: the runtime's wait per worker (was 6 s) and `TaskQueueControl.ShutdownAsync`'s
  wait before its last-resort abort (was 1 + 5 s). `ShutdownAsync` also disposes the waiting items it drops.
- Retry interceptor: its source is `ForRetryInterceptor` (linked to the job's abort, 10 s cap); cut short by an
  abort → Warn on the job, no cluster Error. NATS acks / progress / terminate and the 7 s consumer wait use
  `Cleanup`. `ForOperation(parent, limit)` (linked to the caller's token + cap): the NATS stream setup (10 s, now
  linked to the runner's / consumer setup's token; was unlinked), the consumer setup (10 s; had no cap at all when the
  caller passed a token), the heartbeat publish (5 s, now linked to the runner's token), the dispatcher publish (15 s,
  no caller token). Not converted: the NATS consumer and keep-alive linked sources. No token yet on the flush to
  master, the bucket hand-over and the HeldOnMaster write: the data layer takes none.
- Fixed in passing: `NatsJetStreamConnector.EnsureStreamInternalAsync` released the per-entry lock even when its
  10 s wait had timed out (`gotEntry` unchecked), freeing another caller's hold so two stream setups could run at
  once. The release is now guarded, as the consumer setup's already was.
- Open: a cached engine keeps the first runner's control; `Worker.Dispose` / `JobMasterRunner.DisposeAsync` still
  have no callers. No new unit tests (Hugo); scenario verification on GitHub.

#### Cancel and reschedule retry on a version conflict (Hugo, 2026-11-21)
- Found by the matrix `DataRetentionArchiveTest` on PostgresNats / HybridNatsRavenDb (AWS run; reproduced locally on
  Hybrid): `DELETE /recurring-schedule` right after the schedule reached master returned 500. App log:
  `JobMasterVersionConflictException` from `JobMasterSchedulerClusterAware.CancelRecurringAsync` →
  `MasterRecurringSchedulesService.UpdateAsync`. A cancel is read → `TryToCancel()` → versioned write; the other writer
  is most likely the planner's first-occurrence update (`RecurringSchedulePlanner.UpdateAndReleasePlanLockAsync`), fed
  by the save path's recently-inserted queue (also for AlreadyInserted). NATS saves on message arrival, so the window
  lines up with a cancel issued as soon as the schedule is visible. The internal exception escaped the public API.
- New `RetryVersionConflictPolicy` (`Sdk/Abstractions/Exceptions`, same shape as `RetryDeadlockPolicy`: retry
  interval + max retry count, `Exec` / `ExecAsync`, constant interval + up to 50% jitter, `Thread.Sleep` on the sync
  path). Re-runs the delegate on `JobMasterVersionConflictException` only; rethrows it after the retries, anything
  else at once. The delegate is the whole read-check-write, so each retry reads again and re-applies the rule.
- `JobMasterSchedulerClusterAware`: one policy (100 ms, 3 retries → up to 4 runs) around `CancelJobAsync`,
  `CancelJob`, `CancelRecurringAsync`, `CancelRecurring` (`TryToCancel()`), `RescheduleAsync`, `Reschedule`
  (`CanReschedule()`). Why retry rather than a status-guarded update by id (Hugo): a conflict can also mean another
  process cancelled or terminated the item, so the rule must decide again on the fresh copy. The internal
  `WorkerClusterOperations.CancelJob` / `MarkAsHeldOnMaster` have the same pattern; left as is (engine/runner paths,
  several already behind `ExecWithRetryAsync`). The service still logs each conflict as Error before rethrowing.
- Tests: `RetryVersionConflictPolicyTests` (retries the whole delegate, async and sync; rethrows after 3 retries;
  no retry on other exceptions); `JobMasterSchedulerClusterAwareTests` (8): conflict then success for the six
  methods, schedule final by the retry → `false`, every attempt conflicting → throws after 4 writes. With the policy
  never retrying, 11 of these fail.

#### Draining a bucket's processing queue: version-checked, never inserts (Hugo, 2026-11-20)
- A processing message's job is always on master already (save-pending dispatches only what it inserted, with the
  version the insert set; `AssignJobsToBucketsRunner` dispatches the models its `BulkUpdateAsync` returned, new
  versions set). But the message can be stale: the job's deadline takes it back and another bucket gets it.
- Before: the polling drain used `BulkUpdateAsync(HeldOnMaster(ids))`, by id with no version or bucket check
  (`Processing` not excluded), so a stale message moved back a job another bucket owned or was running: it could run
  twice, or that bucket's write hit a version conflict. The NATS drain used `Upsert` of the message's copy: the
  version check covered that case, but its `Add` branch re-inserted a job deleted since (e.g. cancelled, then purged)
  as HeldOnMaster.
- Now both use `JobSavePendingOperation.HoldDrainedJobsOnMasterAsync(jobs)` (replaces `HoldDrainedJobOnMasterAsync`):
  `MarkAsHeldOnMaster()` on the message copies, then the version-checked `BulkUpdateAsync(IList<JobRawModel>)`. A job
  that changed on master since isn't touched (logged Warn, per job); nothing is inserted. Partitioned inside by
  `GetMasterMaxBatchSize`, like `SaveAndAckAsync`: a failed partition is logged and the rest still run; returns false
  if one failed. Polling: one call, false → failed tick. NATS: always acked, no nak (the job is on master; the
  deadline check brings back one left in the bucket).
- Test: `JobSavePendingOperationTests.HoldDrainedJobsOnMasterAsync_OnlyMovesBackJobsUnchangedOnMaster` (fails with
  the by-id update back). Per-provider version check already covered by
  `BulkUpdate_Models_ShouldOnlyUpdate_RowsWithMatchingVersion`.

#### A save-pending tick with unconfirmed saves counts as failed (Hugo, 2026-11-20)
- `JobSavePendingOperation.SaveAndAckAsync` / `RecurringScheduleSavePendingOperation.SaveAndAckAsync` returned true
  when a partition had `Unknow` ids (not confirmed on master, so not acked and leased again). Now false, like a failed
  partition and like the single-item NATS saves, so the runner's tick is `Failed`. Already logged (Warn, ids) by the
  master services. One unknown can't stop the runner: its message stays leased ≥ 90 s and the ticks between succeed.
- Tests: the 4 runner "not confirmed on master" tests (jobs / recurring, normal / drain) now also assert `Failed`
  (the jobs ones fail with the partition returning true).

#### NATS stream MaxAge + replicas (Hugo, 2026-11-16)
- Found on a real NATS 2.10 server: the stream was created with only `Subjects` + `DuplicateWindow` (`Limits`
  retention, no limits), so acked and `AckTerm`'d messages stayed forever (3 acked → 3 stored, still readable).
- `NatsJetStreamConstants`: `MaxAge` (30 d), `DefaultNumReplicas` (1), `DuplicateWindow` (2 min, NATS default; only
  dedups `DoPublishAsync`'s own timeout retry, each publish has a new id).
- User settings `streamMaxAge` / `streamNumReplicas`: optional params on the 4 `UseNatsJetStream` overloads and
  `ConfigFromJson` connection options (binder keys ignore case whatever the caller's dictionary comparer), stored in
  `AdditionalConnConfig` (`NatsJetStreamConfigKey.StreamMaxAgeKey` / `StreamNumReplicasKey`). No JobMaster-side
  range checks (Hugo: let NATS reject, so a NATS change doesn't need ours). Checked on NATS 2.10 standalone: create
  with 3 replicas → `replicas > 1 not supported in non-clustered mode`; 6 → `must be <= 5`; but an update of an
  existing 1-replica stream to 3 is accepted and reports 3 (still one copy).
- `NatsJetStreamConnector.EnsureStreamInternalAsync`: creates with both values; an existing stream with other values is
  `UpdateStreamAsync`'d and logged (Info, Cluster). `EnsureStreamAsync` now takes the caller's logger.
- Not changed: `Limits` retention (`WorkQueue` noted in reminders), consumer settings.
- Tests: binder unit tests; `NatsJetStreamStreamSettingsTests` (new `Testcontainers.Nats` 4.4.0 +
  NatsJetStream reference in IntegrationTests): new stream gets the defaults, an old stream is updated (mutation-checked).

#### Save-pending messages that keep failing are moved aside (Hugo, 2026-11-16)
- `JobMasterConstants.MaxSavePendingLeaseCount = 1000`. `AgentJobsDispatcherRepository.LeaseSavePendingJobsAsync` /
  `LeaseSavePendingRecurAsync` don't return a message leased that many times: they log it Critical (lease count +
  `ToLogSummary()`: job id, message id, payload length; never the payload) and move it to
  `JMReserved-Terminated::<original full address>` (`FullBucketAddressIdsUtil.GetTerminatedBucketAddress`; `::` is
  invalid in ids, so no bucket collides). The save operation and the service layer are unchanged.
- The row is kept forever; `HasJobsAsync` / destroy only look at the real addresses, so the bucket can still be deleted.
- Raw repository: new `UpdateBucketAsync(fullBucketAddressId, messageIds, newFullBucketAddressId)` (unleases too) and
  `CreateBucketIfNotExistsAsync` (the terminated bucket row, needed by the foreign key). All polling providers; NATS
  (not polling) throws `NotSupportedException`, like its `PullMessagesAsync` (see "Lease / ack on every polling provider").
- Tests: `AgentJobsDispatcherRepositoryLeaseTests` (message at the limit moved, the rest returned), Postgres
  conformance `UpdateBucket_ShouldMoveOnlyTheGivenMessages_Unleased` (8/8).

#### A job attempt counts as failed only when the handler failed (Hugo, 2026-11-17)
- `ExecuteJobAsync`: `handlerStarted` / `handlerSucceeded` around `HandleAsync`. Catch order: version conflict (moved
  first, so a conflict on the success write keeps its handling) → `when (handlerSucceeded)`: Error log, no
  `RetryOrFailAsync` (it used to count a failure and re-run a job that had succeeded) → `when (!handlerStarted && e is
  OperationCanceledException or ObjectDisposedException)`: Warn + HeldOnMaster (stop, or the app's container gone, before
  the handler) → timeout → generic (handler threw; resolution failures for a real reason still count, so a missing
  handler ends `Failed` instead of bouncing forever).
- A stopping worker (`StopImmediatelyRequested`) doesn't start a job: HeldOnMaster before `ProcessingStarted()`.
- Found by `DrainModeTest.PostgresDist` at 25k jobs (`JM_DRAIN_JOBS_MULTIPLIER=5`): 62 jobs started after the host
  disposed the app's container (caught by the slot-lambda scope catch, so 0 counted); 5k showed 0.
- Tests: 3 engine tests (success write fails → no failure, no retry; worker stopping → not run, back on master; handler
  resolution throws `ObjectDisposedException` → back on master, no failure), all fail with their fix disabled.
- The timeout clock starts at the handler. It used to start with the slot (`TaskQueueItem.Start` → `CancelAfter(Timeout
  + 2.5 s)`), so pre-handler work (recurring lock + validation, the Processing write, handler resolution) ate into the
  handler's time, and a slow write meant a timeout counted against the job. Now `TaskQueueItem` has no timer (its token
  is the stop token, cancelled only by `Abort`); `ExecuteJobAsync` links a `handlerTimeout` to it with
  `CancelAfter(Timeout)` right before `HandleAsync`, disposed in `finally`. A `handlerStopwatch` gives the reported
  elapsed time. Catches: stop token cancelled → Warn "Interrupted: the worker is stopping" + HeldOnMaster (no failure);
  `handlerTimeout` cancelled → timeout + RetryOrFail. `TaskQueueItem.IsTimedOut()` (the queue's slot accounting) is
  unchanged.
- Tests: `Simulate_WhenTheWorkBeforeTheHandlerIsSlow_TheHandlerStillGetsItsFullTimeout` (Processing write 3.2 s,
  Timeout 400 ms, handler 250 ms → Succeeded, 0 failures; fails with the clock started before the write),
  `Simulate_WhenTheWorkerStopsDuringTheHandler_TheJobIsInterruptedNotFailed`; `TaskQueueControlTests` timeout test
  rewritten as `Simulate_TaskPastItsTimeout_ReportsTimedOut_ButOnlyAbortCancelsIt`.

#### The app's container stops the workers when disposed (Hugo, 2026-11-17)
- Why: nothing in JobMaster stopped the workers on shutdown (no `IHostedService`, the unused `JobMasterRuntime.Stop()`),
  so the process ended with runners mid-tick: no `OnStopAsync`, no execution flush, no bucket hand-over. At the
  container's disposal, not at `ProcessExit`: in a hosted app the host disposes the app's container (handlers' DI)
  before `ProcessExit`, so jobs still starting would hit a disposed container. No hosted service (Hugo).
- `JobMasterRuntime` is `IAsyncDisposable` + `IDisposable`: both run `StopWorkersAsync(ShutdownStopTimeout)` (6 s;
  every worker's `StopImmediatelyAsync` in parallel, Warn per worker not done in time).
  Registered in the main container once, by factory (`TryAddSingleton<IJobMasterRuntime>(_ => JobMasterRuntimeSingleton.Instance)`):
  the container disposes only what it created. `StartJobMasterRuntimeAsync` resolves it from the container
  (`GetService`; null → "No cluster configured"), so it's created, and later disposed, by the container.
  `IAsyncDisposable` on netstandard2.0 comes from `Microsoft.Bcl.AsyncInterfaces` (via the DI package).
- The container's disposal is the only stop. An app that never disposes its container gets no stop; nothing is lost
  (lease, heartbeat, deadline runner recover it), it's only slower. `JobMasterLogger` keeps its own `ProcessExit`
  final flush, which now runs after the workers stopped (at the disposal), so their shutdown logs are included.
- `ExecuteJobAsync` gets the job's DI scope from the slot (created in the `TaskQueueItem` lambda). If creating it
  throws `ObjectDisposedException` (container gone), the job never started: Warn on the job, back on master
  (HeldOnMaster), no failure counted.
- `DrainModeTest` (all 5 variants) writes a failure report (`DrainModeFailureReport`). PostgresDist: 0 failed attempts,
  0 not started, both with this setup and with the old one (stop at `ProcessExit`, runtime outside DI), against 52
  `ObjectDisposedException` on 2026-11-15, before the runner cleanup made the stop fast (no 30 s wait, parallel
  runners). SqlServerDist: 0 too. The other variants share fixed test identifiers in one Redis, so they only pass run
  one at a time (to fix).
- Tests: `RuntimeRegistrationTests` (one factory registration for two clusters; fails with an instance registration),
  `StartJobMasterRuntimeTests` (no cluster → the clear error; fails with `GetRequiredService`).

#### Lost bucket with no worker: Warn, then Critical, once per connection (Hugo, 2026-11-17)
- `AssignedLostBucketsRunner` collected buckets with no alive Full / Drain worker on their connection and logged
  Critical per bucket per tick, also during any restart or a test stopping every worker (DrainModeTest). It now logs
  one line per agent connection: Warning while the oldest such bucket has been Lost (`LastStatusChangeAt`, set by
  `MarkAsLost`, persisted with the bucket) for less than `JobMasterConstants.LostBucketNoWorkerGracePeriod`
  (10 min), Critical after. No bucket reference id on the grouped line.
- Tests: Warn at 2 min / Critical at 15 min, once for 2 buckets on one connection (mutation-checked).

#### Agent dispatcher names: Push / Lease / Ack on both layers (Hugo, 2026-11-16)
- `IAgentJobsDispatcherService` `Add*` → the repository's `Push*` verbs: `PushSavePendingJob(Async)`,
  `BulkPushSavePendingJobAsync`, `PushForProcessingAsync`, `BulkPushForProcessingAsync`, `PushSavePendingRecur(Async)`.
- `IAgentJobsDispatcherRepository` `PushForSaving(Async)` (recurring) → `PushSavePendingRecur(Async)`, like its
  `LeaseSavePendingRecurAsync` / `AckSavePendingRecurAsync`. Plain rename (all internal), no old names kept.
- `IJobMasterBackgroundAgentWorker.ServiceProvider` → `MainServiceProvider` (2026-11-17): it's the app's container
  (handlers, retry interceptors), disposed by the host before `ProcessExit`; JobMaster's own per-cluster containers
  (`GetClusterAwareService<T>()`) are separate and never disposed. Same "main" name as `mainServices` /
  `mainServiceProvider` elsewhere. Also removed the unused `IJobMasterRuntime.CountWorkersForCluster` / `Stop()`.
- `BootstrapBlueprintDefinitions.JobMasterScheduler` / `JobMasterJsonSerializer` / `JobMasterRuntime` removed: copies
  of `JobMasterScheduler.Instance` / `JobMasterMessageJson`'s own serializer / `JobMasterRuntimeSingleton.Instance`.
  Registrations use the singletons; `AddJobMasterCluster` sets the default serializer with
  `JobMasterMessageJson.SetMessageSerializerIfNotSet(...)` (a `DefineJobMasterMessageJsonSerializer` call before it
  still wins). Tests no longer set a separate `new JobMasterRuntime()`.
- Cluster containers no longer register `IJobMasterRuntime` / `IJobMasterScheduler` / `IJobMasterSchedulerAdvanced`
  (the scheduler pair was registered twice, and nothing there used it). `RecurringSchedulePlanner`, the only cluster
  component taking the runtime, reads `JobMasterRuntimeSingleton.Instance.StartingAt` like `JobsExecutionEngine`.

#### SQL bulk insert didn't set the model's version: saved jobs never ran (Hugo, 2026-11-16)
- `SqlMasterJobsRepository.BuildBulkInsertIfNotExistsSql` (and the recurring one) stored a new `Version` but never
  called `SetVersion` on the model, unlike the single insert. The bulk save-pending path dispatches the models it just
  inserted, so the engine's version-checked `BulkUpdateAsync` (→ `Onboarded`) matched 0 rows and dropped every job
  silently: they stayed `InBucket` until the deadline runner. Found by `ScheduleTest.PostgresNats` (0 of 225
  executions), reproduced as a local process against Postgres + NATS containers (5/5 stuck `InBucket`, 5/5
  `Succeeded` after the fix). Never released (bulk save-pending is new in this branch). RavenDB already set it.
- Tests: `BulkInsertIfNotExists_InsertedModels_CanBeBulkUpdatedRightAway` (jobs) and
  `BulkInsertIfNotExists_InsertedModel_CanBeUpdatedRightAway` (recurring), 8/8 on the 4 providers, both fail without
  the fix on Postgres.

#### Lease / ack on every polling provider (Hugo, 2026-11-16)
- `AckAsync` / `UpdateBucketAsync` moved to `SqlRawMessagesDispatcherRepositoryBase` (one `DELETE` / `UPDATE` with
  `sql.InClauseFor`, partitioned by the agent max batch size); Postgres' own copies removed.
- MySQL `LeaseMessagesAsync`: `SELECT … FOR UPDATE SKIP LOCKED` + `UPDATE` in one transaction, `UTC_TIMESTAMP(6)`
  clock; `CreateBucketIfNotExistsAsync` via `ON DUPLICATE KEY UPDATE`.
- SQL Server `LeaseMessagesAsync`: `UPDATE` through a `TOP` CTE `WITH (UPDLOCK, READPAST, ROWLOCK)` + `OUTPUT`,
  `SYSUTCDATETIME()` clock; `CreateBucketIfNotExistsAsync` via `IF NOT EXISTS … WITH (UPDLOCK, SERIALIZABLE)`.
- RavenDB: `LeasedUntil` / `LeaseCount` on `RavenDbMessageDocument`, `LeasedUntil` added to the
  `ByBucketAndReferenceTime` index map (redeployed at startup, so no migration). Lease = index query + load +
  in-memory re-check (stale index) + optimistic-concurrency `SaveChanges` (a conflict leases nothing this poll); this
  process's clock. Ack = delete by document id. `UpdateBucketAsync` = copy under the new bucket's document id + delete
  (the bucket is part of the id). `CreateBucketIfNotExistsAsync` no-op.
- Migration scripts: `agent-message-lease-migration-mysql.sql`, `…-sqlserver.sql` (next to the Postgres one).
- The 4 lease / ack / move conformance tests moved from the Postgres class to the shared base (all 4 providers).

#### Agent message `lease_count` (Hugo, 2026-11-16)
- New `lease_count` column on `message_dispatcher` (`int NOT NULL DEFAULT 0`), added like `leased_until`: in the create
  script, auto-added to existing tables by `SqlJobMasterRuntimeSetup`, and in the Postgres migration script.
- Postgres `LeaseMessagesAsync` increments it in the same `UPDATE … RETURNING` and returns it as
  `JobMasterRawMessage.LeaseCount` (this lease included; 0 for pulled messages). Not used yet: it is the base for
  handling a message that keeps failing.
- Verified: the `ALTER` on an existing table with rows (row starts at 0, increments) on real Postgres 16, MySQL 8.0
  and SQL Server 2022; create script via the SQL agent-message conformance tests (15/15). Conformance
  `Lease_AfterTheLeaseEnds_ShouldReturnTheMessagesAgain_CountingEachLease` checks 1, then 2.

#### Save-pending tick fails when a partition fails (Hugo, 2026-11-16)
- `JobSavePendingOperation.SaveAndAckAsync` / `RecurringScheduleSavePendingOperation.SaveAndAckAsync` return `bool`:
  false when a partition hit its catch (the other partitions are still saved and acked). The 4 polling save runners
  (normal + drain, jobs + recurring) return `OnTickResult.Failed` then instead of `Success`.
- Why: a tick that keeps failing (master down, broken worker) now counts toward the runner's consecutive-failure stop;
  for an Active/Completing bucket `BucketAwareRunner.OnStopAsync` marks it Lost and another worker takes it, a draining
  bucket's runner is restarted by `DrainRunnersCoordinator.RecoverDrainRunnersAsync`. One successful tick resets the
  count, so a single bad row (its lease keeps it out of the next ticks) doesn't stop a healthy runner.
- Test: `PollingSavePendingJobsRunnerTests` — insert throws → tick `Failed`, nothing acked, message stays leased;
  verified it fails with the runner always returning `Success`.

#### `BulkJobUpdateRequest.HeldOnMaster` skips final-status jobs (Hugo, 2026-11-16)
- Bug: it only skipped jobs already `OnMaster`, so a late caller (a stale drain-processing message, the publish-failure
  compensation in `BulkDispatchJobsToBucketAsync`, an engine flush racing a finished execution) could move a
  `Succeeded` / `Failed` / `Cancelled` job back to `OnMaster` and run it again.
- Fix: also excludes `JobMasterJobStatusUtil.GetFinalStatuses()` (as `Cancel` does); `Processing` stays allowed, deadline
  recovery relies on it. No caller moves a final job back on purpose (`HeldOnMasterDeadlineTimeoutJobsRunner` already
  filtered them out before the call).
- Tests: conformance `BulkUpdate_Request_HeldOnMaster_ShouldSkip_OnMasterAndFinalJobs` (4 providers) adds a `Succeeded`
  job that must stay `Succeeded`. Unit: `WorkerClusterOperationsTests` covers the cross-worker engine lookup in
  `BulkDispatchJobsToBucketAsync` (the bucket's engine on another worker of this process gets the job, nothing is
  published); verified it fails with the lookup removed.

#### `JobMasterParallelUtil.ForEachAsync` cancellation on netstandard2.0 (Hugo, 2026-11-16)
- Bug (netstandard2.0 only; net6+ calls `Parallel.ForEachAsync`): the hand-written `ForEachAsyncLegacy`, when
  cancelled while waiting for a free slot, threw at once with items still running (a caller acting on "what didn't
  run" saw them as not run while they were), disposed the semaphore under them (their `Release()` then threw
  `ObjectDisposedException`), and when the cancellation was seen at the loop top it `break`s and completed without
  throwing (caller thinks everything ran).
- Fix: same contract as `Parallel.ForEachAsync` -- on cancellation start no new item, wait for the running ones
  (propagating their exceptions), then throw `OperationCanceledException`.
- Tests: `JobMasterParallelUtilTests` (also compiled into the netstandard2.0 test project): cancelled mid-loop waits
  for the running items, starts no new one, then throws; uncancelled runs every item. Verified the cancellation test
  fails on the netstandard2.0 build with the old loop.

#### Worker stop cleanup (Hugo, 2026-11-15)
- `OnTerminateFailureAsync` removed (`IJobMasterRunner`, `JobMasterRunner`, overrides in `WorkerStopCoordinatorRunner`,
  `AssignJobsToBucketsRunner`, `NatsJetStreamRunnerBase`): a runner that hit the failure threshold always stops next
  (`StopAsync`, or `StopImmediatelyAsync` → every runner's `StopAsync`), so `OnStopAsync` always ran too and every
  override repeated its `OnStopAsync` (buckets marked Lost / fallback ready-to-delete / NATS consumer stopped twice).
  `lastFailureException` went with it (only read there).
- `JobMasterBackgroundAgentWorker.StopImmediatelyAsync`:
  - The flag is set first under `mutex` and repeat calls return (it was set after the runner loop, so every infra
    runner whose loop ended re-ran the whole stop).
  - Runners stop in parallel (`Task.WhenAll`, was one by one); a runner whose stop throws is logged and doesn't skip
    the rest.
  - One fresh pass over master marks Lost every bucket this worker owns except Lost / ReadyToDelete
    (`SelectBucketsToHandOver`), Draining / ReadyToDrain included so their drain restarts on another worker. Replaces
    the `BucketsCreatedOnRuntime` loop (wrote stale in-memory snapshots back) and the master loop (no ReadyToDelete
    exemption, so a drained bucket could go back to Lost), both run synchronously inside `mutex`.
  - Removed the 30 s wait and `DeleteWorkerAsync` (it threw "in use" whenever the worker was still `IsAlive()` after
    the wait, i.e. most of the time); `CleanupDeadWorkerRunner` removes the record later.
  - `WorkerStopCoordinatorRunner.OnStopAsync` / `MarkAllBucketAsLostAsync` removed (same pass, coordinator-capable
    workers only, skipped Draining); its 3 unused services too. `IWorkerClusterOperations.MarkBucketAsLost` (sync)
    removed, no caller left. `BucketAwareRunner.OnStopAsync` stays: single-runner stops (its Draining exemption is right
    there, the worker isn't going away).
- Graceful-stop record fields removed (never written in practice): `AgentWorkerModel.StopRequestedAt` /
  `StopGracePeriod` (the record's fields weren't even mapped in `ToModel`), `AgentWorkerModel.Status()` and the public
  `AgentWorkerStatus` enum (`Stopping` unreachable, so it equalled `IsAlive()`; callers use `IsAlive()`),
  `IMasterAgentWorkersService.StopGracefulWorkerAsync` (no caller), `ApiAgentWorker.Status` / `StopRequestedAt` /
  `StopGracePeriod`, `ApiAgentWorkerCriteria.Status`, dashboard `schema.d.ts` entries (pages use `isAlive`).
  `RequestStop()` now sets the in-memory deadline to now + `DefaultGracefulStopPeriod`. `CleanupDeadWorkerRunner`'s
  stop-deadline check went (`LastHeartbeat + 15 min`, always covered by the `LastHeartbeat + 30.5 min` check).
- Tests: `StopImmediatelyBucketHandOverTests` (all statuses: Draining / ReadyToDrain in, Lost / ReadyToDelete out;
  other workers' buckets out); `CleanupDeadWorkerRunnerTests` grace-period case removed.
- `JobMasterRunner` stop lifecycle:
  - Bug: a runner stopping from inside itself waited `StopTimeoutSeconds` (10 s) on its own task and logged "did not
    stop": bucket runners at loop end (`StopAsync()`), `NatsJetStreamRunnerBase` (unresponsive consumer →
    `this.StopAsync()` in its tick), `WorkerStopCoordinatorRunner` (tick → `StopImmediatelyAsync` → its own
    `StopAsync`). And when the stop landed during a delay (the usual case), `Task.Delay` threw and the loop-end step
    never ran, so cleanup only came from an outside `StopAsync`, which also ran `OnStopAsync` next to the loop's own.
  - Now the runner's task does its cleanup in `finally` (remove from `Runners`, `OnStopAsync` with errors logged, then
    `StopImmediatelyAsync` for infra runners as before): once, however the loop ended. `StopAsync` only cancels and
    waits (10 s, Warn if late); called from the runner's own flow (`AsyncLocal` current runner) it doesn't wait.
  - `StartAsync` adds to `Runners` before `Task.Run` (a quick end could remove before the add), and `Task.Run` gets no
    token (cancelled before starting, it skipped `RunAsync` and its cleanup).
  - Tests: `JobMasterRunnerLifecycleTests` (outside stop mid-delay: prompt, cleanup once, removed; stop from own tick:
    no 10 s self-wait, cleanup once). Verified the self-wait test fails with the guard removed.
- Worker `Runners`: was a plain `List` mutated from many runner tasks (each removes itself when it ends, and
  `StopImmediatelyAsync` now stops them in parallel) while stops and `DrainRunnersCoordinator` enumerated it, so a
  concurrent `Remove` could throw "Collection was modified" mid-enumeration or corrupt the list. Now a locked
  `RunnerRegistry` (`Add` / `Remove` / `Snapshot()`); readers work on the snapshot.
- Execution flush at stop: `TaskQueueControl.ShutdownAsync` disposed jobs still running after its 5 s wait, and
  `TaskQueueItem.Dispose` called `Task.Dispose()` on them, which throws on a task not completed. The throw aborted
  `ShutdownAsync`, so `JobsExecutionEngine.FlushToMasterAsync` never wrote the onboarded and waiting jobs (already
  taken out of their queues) back as HeldOnMaster; they came back only by deadline. Now `TaskQueueItem.Dispose` no
  longer disposes the task (nothing uses its wait handle), and `ShutdownAsync` aborts those jobs before disposing them
  (they never got the cancellation before). Cancel-then-dispose is safe for the job still holding the token: checked
  on net8.0 / net10.0 that a cancelled token whose source is disposed still reports cancelled, throws
  `OperationCanceledException`, and works with `Register`, `SemaphoreSlim.WaitAsync`, `Task.Delay` (only `WaitHandle`
  throws, unused here).
  - Test: `TaskQueueItemTests` (running job aborted + disposed: no throw, the job sees the cancellation). Verified it
    fails with `Task.Dispose()` back.

#### `JobMasterLimits` for fixed values (Hugo, 2026-11-14)
- `JobMasterDefaults` read as "can be changed", but `MinDataRetentionTtl` (released), `MinRetryDelay` and
  `RetryInterceptorTimeout` (both new) are fixed. Moved to a new public static `JobMasterLimits` (same namespace).
  Public, not internal, so selector / interceptor XML docs keep their `cref`s and users can read the values. Plain move,
  no `[Obsolete]` forwarder (alpha); one breaking line for `MinDataRetentionTtl`. Older-release ChangeLog entries keep
  the old name. `Worker.MaxParallelismFactor` stays: it caps the default parallelism, so it is a default.

#### `IanaTimeZoneId` startup check inverted (Hugo, 2026-11-14)
- Bug: `ValidateClusterDefinitions` errored when `clusterDefinition.IanaTimeZoneId != null` and the stored zone ≠ the
  machine's local zone. First start passed (nothing stored → falls back to local) and saved the explicit zone; every
  restart then failed, though the value matched what's stored. A process that did *not* set it on a machine in another
  zone passed silently, the case the message is about. Unnoticed since most run in UTC containers.
- Fix: condition is now `== null`, in `internal static ValidateOmittedTimeZone(clusterId, defined, existing, local)`
  (returns the error or null). The message names the local and the stored zone instead of the (null) defined one.
- API-only exemption: with the fix, an API process on a machine in another zone would fail startup, and the API selector
  (`IBaseClusterConfigSelector`) has no `IanaTimeZoneId`. `AddJobMasterClusterForApi` now calls the new internal
  `AllowOmittedTimeZone()` (sets the internal `ClusterDefinition.AllowOmittedTimeZone`), which
  skips the check. Safe: a process that doesn't set the zone plans with the stored one. Not unit-tested (plumbing).
- Not done: a Warning when an explicit zone overwrites a different stored one. `GetFresh()` returns a default model
  (zone = local) when nothing is stored, so first start can't be told apart from a change without another read.
- Tests: `TimeZoneStartupCheckTests` (explicit zone ≠ local on restart passes, not set + differs asks to set it, not set
  + matches passes).

#### Failed-execution messages unified (Hugo, 2026-11-14)
- Before: handler error / timeout wrote the same text to `JobExecution.OutcomeMessage` and the JobExecution log, but
  only the log had the exception, so the attempt in the dashboard never said why it failed. The overlap path worded the
  log and the execution differently and put a dashed GUID in the execution (against item 17's base64 rule);
  "recurring schedule not found" had no log; the conflict path had its own long text.
- New `JobExecutionMessages` (static, one method per path): `HandlerFailed(elapsedMs, exception, nextStep)`,
  `TimedOut(elapsedMs, timeout, nextStep)`, `RecurringOverlap(id)`, `RecurringScheduleNotFound(id)`,
  `ConcurrentChange(status)`. Shape: what happened → what's next (the retry `*Log` text) → "See the job's logs for the
  full error." only when the log has a stack (handler error, conflict). Exception message on one line, capped at 500
  chars (`outcome_message` is max-length; the cap keeps it a summary). Each path builds it once for both the execution
  and the log; the log line is prefixed `Job <definition id>: ` (`ForLog`) since the log list mixes jobs. The timeout
  path's `TimeoutException` (for the retry interceptor) gets its own short text.
- The `JobExecution` log category means "kept with the job" (job id as reference, archived / purged with it), not
  "about one attempt"; left as is (stored by name), to document.
- Tests: `JobExecutionMessagesTests` (full handler-failed text, long multi-line exception kept to one short line,
  empty message → type name, timeout without pointer, base64 ids, conflict status + pointer).

#### `JobContext.CancellationToken` (Hugo, 2026-11-14)
- Finding: the job timeout never stopped a running handler. `TaskQueueItem.Start()` does `CancelAfter(Timeout + 2.5 s)`
  and passes the token to `ExecuteJobAsync`, which only checks it before the handler; `HandleAsync(JobContext)` had no
  way to see it, and `TaskQueueControl` frees a slot only when the task completes. Verified with a throwaway
  `TaskQueueItem` probe (token cancelled at 100 ms, work still running at 600 ms, ran to the end). Consequences: a
  stuck handler holds its slot forever; the "timed out" catch was only reachable before the handler started; a
  recurring run longer than `Timeout + 1 min` outlives its overlap lock.
- Fix (Hugo picked option B over abandoning the task, which would let the retry overlap the still-running handler):
  `JobContext.CancellationToken` (non-nullable, `None` outside a run: receipt context, retry interceptor context), set by
  the engine to the attempt's timeout token right before `HandleAsync`. A handler that honours it throws
  `OperationCanceledException`, which the existing timeout catch turns into a retry (`TimeoutException` for the
  retry interceptor). `HandleAsync`'s signature is unchanged.
- `JobConvertUtilTests` property-parity guard ignores it, like `RecurringSchedule` (set at run time, not on `Job`).
- Test: `JobsExecutionEngineTests.Simulate_WhenHandlerHonoursTheCancellationToken_TimeoutStopsItAndRetries` (200 ms
  timeout, handler waits on the token → retried, `NumberOfFailures` 1). Verified: with `CancellationToken.None` set
  instead, it fails (the handler never returns).

#### Retry delays and retry interceptors (Hugo, 2026-11-14)
- Before: `JobRawModel.TryRetry()` hardcoded `30 s × 2^(failures−1)` plus `JobProcessDeadlineDefaultDuration` (10 min) on
  every retry (in since the initial commit, no recorded reason), and `JobMasterConstants.MaxAllowedRetries = 10` capped
  retries. Checked before dropping the 10 min: the retry is only computed after the handler's `await` returns (catch in
  `ExecuteJobAsync`, `HandleErrorAsync`) and `ScheduleRetry` clears `ProcessDeadline`, so a short delay can't overlap
  the attempt or be picked by `HeldOnMasterDeadlineTimeoutJobsRunner`.
- Public: `IJobMasterRetryInterceptor.DecideAsync(JobRetryContext, CancellationToken)` → `Task<JobRetryDecision>`
  (`JobMaster.Abstractions`); `JobRetryContext { Job, NumberOfFailures, Exception }` and readonly struct
  `JobRetryDecision` (`RetryAfter` / `UseRetryDelays` / `StopEarly(reason)`, `default` = `UseRetryDelays`) in
  `Abstractions.Models`; selectors `RetryDelays(params TimeSpan[])`, `InterceptRetry(Func<...>)`, `InterceptRetry<T>()`
  on both cluster builders; `JobMasterDefaults.RetryDelays` (30 s, 2 m, 10 m, 30 m, 1 h), `MinRetryDelay` (30 s),
  `RetryInterceptorTimeout` (10 s). Decisions (Hugo): per cluster only (branch on `Job.JobDefinitionId` / `WorkerLane`
  in the interceptor); one method returning a decision rather than separate delay / stop-early methods;
  "interceptor", not "policy" (first name): a policy reads as owning the retry count (as in Polly), an interceptor
  hooks into a retry JobMaster owns and can adjust or cancel it, never add attempts; `InterceptRetry` over `OnRetry`
  (Polly's `OnRetry` is a notification, and it runs before the retry is decided); `UseRetryDelays`
  named after the config method so `RetryDelays` + an interceptor read as they work; `NumberOfFailures` aligned with the
  internal name, counted (1 on the first failure); `Task` like `IJobMasterHandler`; no reason enum, a timeout passes
  a `TimeoutException`; `StopEarly` rather than `Stop`, so it reads as "before `MaxNumberOfRetries`".
- `ClusterDefinition.SetRetryDelays` (non-empty, each ≥ 30 s) / `SetRetryInterceptor` / `SetRetryInterceptorType`
  (one interceptor, else `InvalidOperationException`) → `Finish()` copies `JobMasterRetrySettings` to
  `JobMasterClusterConnectionConfig` and `TryAddScoped`s the interceptor type. `ConfigFromJson`: `RetryDelays` string
  array only.
- `JobRetryDecider` (per engine): no interceptor → `DelayFor(n)` (last repeats); delegate → called directly; DI
  interceptor → new async scope, `CancellationTokenSource(RetryInterceptorTimeout)` covering the resolve, `Task.WhenAny`
  so an interceptor ignoring the token still can't hold the slot. Throw / timeout → `UseRetryDelays` + two logs
  (Hugo): Warn in `JobExecution` (job id), no exception, pointing to the cluster's logs (the attempt's own failure is
  the Error there, and the job still retries); Error in `Cluster` (cluster id) with the exception (the interceptor is
  per cluster, so it's broken for every job on it). `RetryAfter` clamped to
  `MinRetryDelay`. The context's `Job` is built after counting the failure.
- `JobRawModel.TryRetry()` → `HasRetriesLeft()` + `ScheduleRetry(delay)`; the engine's `RetryOrFailAsync` (both call
  sites) fails without calling the interceptor once retries are used up, and `StopEarly` fails with "Stopped early by
  retry interceptor: reason" in the execution message.
- Versioning (Hugo's concern): retries are decided on the executing worker, but the stored settings came from
  whichever process started last, publishers and coordinators included, so the cluster view could show a rule no
  job runs under. Fixed two ways (Hugo picked both): (2) only a process with a Full or Execution worker writes them
  (`workerDefinitions.Any(w => w.Mode.IsFullOr(Execution))`); mixed versions during a deploy stay last-writer-wins,
  accepted. (3) Every failed execution's message ends with what was applied, from methods on the settings:
  `RetryingLog(delay, resolution)`, `StoppedEarlyLog(reason)`, `MaxRetriesReachedLog(max)`; `JobRetryOutcome` carries a
  `JobRetryResolution` (RetryDelays / InterceptorUsedRetryDelays / InterceptorCustomDelay / InterceptorBelowMinimum /
  InterceptorFailed / InterceptorStoppedEarly; `IsStopEarly` reads it, so a stop never carries a meaningless
  `default` resolution). Not job
  metadata: that's the user's space (shown, filtered, size-limited). Checked the other stored cluster settings: they
  only overwrite when set (`?? modelToSave.X`) and are shared configuration read from master, so they don't have this
  problem. The writer condition has no test (it's inside `StartAsync`); the texts and sources do.
- Unlike the shared settings (sticky: `?? stored`), retry settings are overwritten by every executing worker at
  startup, so removing `RetryDelays(...)` goes back to the built-in delays. Logged when it happens (Hugo):
  `ReplacedStoredSettingsLog(storedDelays, storedInterceptor)` returns the Info text only when they differ (null otherwise,
  so restarts with the same config stay quiet); `StartAsync` logs it in the Cluster category before overwriting.
- Stored for information (Hugo): `ClusterConfigurationModel.RetryDelays` / `RetryInterceptor` (from
  `JobMasterRetrySettings.InterceptorDescription`: `None` / `Delegate` / type full name), written in `StartAsync` from
  the process's effective settings and never read back; no schema change (JSON generic record). `ApiClusterModel`
  exposes both. Dashboard display left for later (reminder). Tests: `RetryConfigTests` (`InterceptorDescription` None /
  Delegate / type name; delays + interceptor round-trip through the record; a record saved before these fields reads the built-in
  defaults) and generic-record RepoConformance `Upsert_ShouldRoundTrip_ClusterConfigurationRetrySettings` (all four
  providers, own entry id so the fixture's cluster configuration isn't overwritten). The unit tests drop
  `AdditionalConfig` from the in-memory record: a `JobMasterConfigDictionary` stays a dictionary object until a
  provider serializes the values, and `ToObject` calls `ToString()` on it (fine on every provider, not in memory).
- Cap removed: `MaxAllowedRetries` deleted; attribute, scheduler (jobs and recurring) and static definitions now only
  reject negative values.
- Found by the context test: `JobConvertUtil.ToJobContext(Job)` never copied `NumberOfFailures`, so handlers always saw
  0. Fixed.
- Tests: `JobRetryDeciderTests` (built-in and cluster delays incl. repeat, floor, `StopEarly` + reason, `UseRetryDelays`,
  throwing interceptor, counted context + exception, DI interceptor with a new scope per call, slow interceptor
  cancelled + fallback), `RetryConfigTests` (under 30 s / empty throw, delays + interceptor allowed, two interceptors
  throw incl. standalone,
  `ConfigFromJson`, `ScheduleRetry` waits exactly the delay). Verified: without the floor or the throw / timeout
  fallback, those tests fail. 947/947.

#### Repository types ignore case (Hugo, 2026-11-14)
- Same rule as cluster ids (`ToConfiguredClusterId`): matched ignoring case at the input, stored and used as a key in
  one casing, so DI keys, throttler templates, `SqlGeneratorFactory` and the runtime-setup filters keep comparing
  exactly. New `ProviderAssemblies.ToKnownRepositoryType`: the built-in casing from `AssemblyNameByRepositoryType`
  when it matches ignoring case, else unchanged (third-party providers keep their exact name).
- Applied where a repo type string comes in: `ClusterConfigBuilder.ClusterRepoType` (both builders),
  `AddAgentConnectionConfig`, `AgentConnectionProviderSelector` / `AgentConnectionConfigSelector.AgentRepoType`,
  `ConnectionOptionsBinderFactory.Create` (`ConfigFromJson` calls it with the raw JSON value) and
  `JobMasterIocRegistrationAttribute.RegisterProviderExtensions`. `FormatHybridRepoType` formats both legs with it,
  so a hybrid id always reads `hybrid:NatsJetStream&&RavenDB` (Hugo).
- `MissingProviderHint` no longer says "case-sensitive".
- Tests: `ProviderAssembliesTests` (every built-in in lower / upper / own casing, unknown unchanged, hybrid format;
  the no-provider test now uses an unknown name), `ConfigFromJsonTests.ConfigFromJson_RepoTypesInAnyCasing_UseTheBuiltInCasing`
  (cluster, single agent, both hybrid legs, `ConnectionOptions` for the binder lookup). Verified: with an ordinal
  match the 7 new cases fail.

#### SQL `BulkInsertIfNotExistsAsync`: per-row fallback on a race (Hugo, 2026-11-14)
- Check-then-insert under READ COMMITTED: another writer committing the same id between the pre-read and the insert
  (agent's save vs `ConfirmOnMasterAsync`, two confirms of the same receipts) hit the primary key, rolled back the whole
  transaction and threw. Deadlocks between the same writers likewise.
- Same shape as RavenDB's fallback: the old body is now `InsertIfNotExistsInOneTransactionAsync`; on `DuplicateKey` or
  `Deadlock` (`IsBatchConflict`) the public method retries one row per transaction (`InsertIfNotExistsPerRowAsync`),
  a duplicate there meaning "already saved, not inserted by us". Differences from RavenDB: no partition step (callers
  already partition to the master batch size), sequential, and other errors still throw (the repos have no logger;
  callers verify with `QueryExistingIdsAsync` or retry on the next tick).
- `SqlMasterRecurringSchedulesRepository` now takes `IKnownExceptionIdentifier` (constructor of the base + the three
  providers), like the jobs repository already did.
- Tests: `BulkInsertIfNotExists_ConcurrentWritersOfTheSameRows_ShouldNotThrow_AndInsertEachRowOnce` (jobs and
  recurring RepoConformance, all providers): 5 rounds of 6 writers inserting the same 30 rows in shuffled order; no
  throw, each row reported inserted by exactly one writer, all on master. Rows carry metadata, since without entries
  the guarded insert can skip silently and the pre-read still reports the row (the reminder's pre-read gap).
  Verified with the fallback disabled: all 6 SQL variants fail, with duplicate keys (MySQL, SQL Server, on the row and
  on the metadata entries) and deadlocks (Postgres, MySQL), so deadlocks belong in the fallback too.

#### `JobMasterLogger` flushes on process exit (Hugo, 2026-11-14)
- `Dispose()` (with its final flush) never ran: the per-cluster containers are registered in the main container as
  instances, which MS DI never disposes, and there's no stop entry point (no `StopJobMasterRuntimeAsync`, no
  `IHostedService`, `JobMasterRuntime.Stop()` has no caller; the old reminder assumed item 7 added one, it didn't).
- The logger now subscribes to `AppDomain.CurrentDomain.ProcessExit` (raised on a normal exit, hosted apps included)
  and runs `Dispose()` from it; `Interlocked` guard since it can be reached twice, unsubscribes in `Dispose`.
- The final flush drained only one batch (`FlushCoreAsync` takes `MaxBatchSize` = 100) while up to `MaxQueueLimit`
  (10,000) can be queued. It now loops until empty, capped at `FinalFlushTimeout` (5 s) so a down database can't
  hang exit; a failed insert still dequeues its batch, so the loop always ends.
- Test: `JobMasterLoggerTests.Dispose_WhenMoreThanOneBatchIsBuffered_ShouldWriteAllOfThem` (slow insert keeps the
  background flush on the lock so 250 pile up). Verified by putting back the single-batch flush: it fails.
- A real stop path (graceful worker stop, then flush) stays a separate item (`reminders.md`, "No stop entry point").

#### Archive / migrate delete only what the target confirmed (Hugo, 2026-11-14)
- `DeleteOldFinalJobsRunner`, `DeleteOldInactiveRecurringSchedulesRunner`, `MigrateJobsRunner` and
  `MigrateRecurringSchedulesRunner` copied rows to another cluster, then deleted every source row without looking at
  the result. `RavenDbMasterJobsRepository.BulkInsertFallbackPerRowAsync` logs and swallows non-`ConcurrencyException`
  errors (on purpose: parallel rows, throwing would drop the ids that succeeded), so such a job was deleted and never
  saved. The migrate pair was missing from the old reminder and is the worse case (unrun jobs).
- `IMasterJobIntakeService` / `IMasterRecurringScheduleIntakeService.BulkInsertIfNotExistsAsync` now return the ids
  confirmed on the target: inserted + `QueryExistingIdsAsync` of the rest (same rule as `ConfirmOnMasterAsync`; both
  providers scope that query to the target cluster). The runners delete only those (for jobs, only their
  JobExecution logs) and log an Error with the count kept; the rest is retried next tick (migrate: after the lock
  expires). RavenDB's per-row swallow stays: the return value is the contract on every provider.
- Same four runners now partition by `GetMasterMaxBatchSize(target cluster)` before the intake call (the standard;
  they passed up to `TransferBatchSize` at once). The existing per-batch body became a private `ArchivePartitionAsync`
  / `MigratePartitionAsync` called per partition, so executions and logs are queried per partition (no split needed)
  and each partition is confirmed and deleted before the next.
- Two more unpartitioned master bulk calls: `CancelJobsFromRecurScheduleInactiveOrCanceledRunner`'s cancel (up to
  `TransferBatchSize` ids in one `BulkUpdateAsync`), and `WorkerClusterOperations.BulkDispatchJobsToBucketAsync`'s
  held-on-master fallback (caller partitions by the agent's batch size, master's can be smaller, e.g. NATS). Both now
  loop by `GetMasterMaxBatchSize(this cluster)`. Repositories chunk internally, but inside one transaction (SQL) or one
  `SaveChanges` (RavenDB), so only caller partitioning keeps each transaction small.
- Tests: `MasterJobIntakeServiceTests` (missing job not confirmed, only non-inserted ids checked),
  `DeleteOldFinalJobsRunnerTests` / `DeleteOldInactiveRecurringSchedulesRunnerTests` (unconfirmed row + its logs kept).
  Verified by breaking the intake check and the runner delete: the new tests fail.
- Not covered (reminder kept): SQL's pre-insert read `BuildQueryExistingIdsSql` has no `cluster_id` filter, so a
  same-DB, same-prefix migrate skips copying metadata / executions / logs for the job.

#### Agent messages: no payload in logs, one bad message per batch (Hugo, 2026-11-13)
- Payload in logs (finding from item 17's "checked" claim, which missed these): `AgentJobsDispatcherRepository`'s three
  deserialize-failure Criticals logged the whole `message.Payload`; NATS `NatsJetStreamRunnerBase` logged
  `LogPreview(payload, 128)` on delivery-count exceeded, signature mismatch, malformed JSON and exhausted retries.
  Now `ToLogSummary()` extensions on `JobMasterRawMessage` (core `Sdk.Abstractions.Extensions`) and `INatsJSMsg<byte[]>`
  (`NatsJetStreamMsgExtensions`), both via `JobMasterRawMessageExtensions.FormatLogSummary`: `Id` (CorrelationId →
  base64), `MessageId`, `PayloadLength`. `LogPreview` deleted; a debug line's `{payload}` dropped.
- `AgentJobsDispatcherRepository` pull loops catch `Exception`, not `JsonException`: SQL / RavenDB delete on pull, so a
  non-JSON exception lost the whole batch (already-parsed ones included). Now only that message is skipped.
- NATS deserialize: any exception, `JsonException` included (Hugo) → `TryNakFailAsync`, terminated after the same
  limit as processing failures via new `GetMaxFailureRetries()`. Retrying may help: transient (e.g. memory), or a newer
  worker can read it during a rolling upgrade; bad JSON otherwise only comes from data written directly to the store.
  Before, `JsonException` terminated at once and any other exception faulted the consumer and looped until
  `MaxDeliver` (10000).
- `MaxMsgRetriesForLostRisk` 30 → 50, `MaxMsgRetriesForNoLostRisk` 3 → 5 (Hugo). With the 1/5/15/30/60s backoff:
  about 47 min on transport runners, about 2 min on execution runners.

#### SQL auto-provision: one opted-out cluster skipped the rest (Plan0.0.12Alpha item 24)
- `SqlJobMasterRuntimeSetup.ConfigClustersAsync` / `ConfigAgentsAsync` did `return` instead of `continue` on a cluster
  with `DisableAutoProvisionSqlSchema()`. `GetAllConfigs()` is a `HashSet` (randomized string hash per process), so
  which clusters were skipped could change between restarts. Affected Postgres too (its tables come from the base).
- Fixed by moving the filter into `GetClustersToProvision()` / `GetAgentConfigsToProvision()`; the loops have no skip
  left. `SqlAutoProvisionSelectionTests` (no DB; order-independent since the result is a filtered set).

#### Hybrid agent connection (Plan0.0.12Alpha item 8 / PlanHybridAgentConnection.md)
- Format (Hugo): `hybrid:<transport>&&<execution>` for both `RepositoryTypeId` and fingerprint, in
  `Sdk.Utils.RepoTypeAndFingerprintUtil` (`FormatHybridRepoType` / `FormatHybridFingerprint`, `IsHybrid`,
  `TryParseHybridRepoType` / `TryParseHybridFingerprint` returning `(Transport, Execution)?`, null when not hybrid or a
  leg is invalid). Same-provider hybrids (e.g. `hybrid:Postgres&&Postgres`, even the same connection string) are allowed
  (Hugo).
- Validation (Hugo: explicit throws):
  - Provider repo type: `a-z A-Z 0-9 - _`, max 50 chars, never `hybrid:...` (`IsValidSingleRepoTypeId`, one shared
    message `InvalidSingleRepoTypeIdMessage`). Checked at provider registration (`JobMasterIocRegistrationAttribute`,
    `ClusterIocRegistration.Add*`, `InvalidOperationException`) and for every agent connection in
    `ClusterConfigBuilder.Finish` via `AgentConnectionDefinition.Validate()` (`ArgumentException`, same "must be defined"
    messages as 0.0.11; a hybrid leg's message names the leg). `JobMasterRuntime.ValidateClusterDefinitions` re-runs
    `IsValid()` as a safety net and checks each stored repo type / fingerprint pair (`RepoTypeAndFingerprintUtil.IsValid`).
  - Provider fingerprint: no `:` or `&&`, max 100 chars. New ones come from `GenerateSingleFingerprint()` (Guid `"N"`; the
    SQL resolver used `"D"`); stored 0.0.11 fingerprints still validate and are kept.
- Public selectors: new `IAgentConnectionProviderSelector` (internal provider setters only; 0.0.11 declared them on
  `IAgentConnectionConfigSelector`, now only on the base) is the base of `IAgentConnectionConfigSelector` and the argument of `IHybridAgentConnectionConfigSelector.Transport(...)` /
  `.Execution(...)`. `IAgentConnectionConfigSelector.UseHybrid()` returns the hybrid selector; `AgentConnName` and
  `ProtectConnectionChanges` stay on the connection selectors only (Hugo). The agent-side provider methods took
  `IAgentConnectionConfigSelector` in 0.0.11 and are now generic over `IAgentConnectionProviderSelector`, returning the
  caller's selector type (`UsePostgresForAgent<T>`, `UseMySqlForAgent<T>`, `UseSqlServerForAgent<T>`,
  `UseNatsJetStream<T>`, agent `UseRavenDB<T>`); `IConnectionOptionsBinder.SetOptions` takes
  `IAgentConnectionProviderSelector` too. JSON: `AgentConnectionJsonConfig.Transport` / `Execution`
  (`AgentProviderJsonConfig`) with per-leg `ConnectionOptions`; mixing them with top-level
  `RepositoryType` / `ConnectionString` / `ConnectionOptions` throws.
- `AgentConnectionDefinition`: `Transport` / `Execution` (`AgentProviderDefinition`) replace the 0.0.11
  `AgentRepoType` / `AgentConnString` / `AgentAdditionalConnConfig` setters. A single connection has one provider in both
  (same instance), so `IsHybrid` is `!ReferenceEquals(Transport, Execution)` and those three are now read-only, computed
  (hybrid: formatted repo type once both legs are valid, null connection string / config). `UseHybrid()` switches to two
  providers and throws if a single-provider repo type, connection string or additional config is already set; the
  single-provider selector setters throw after `UseHybrid()`.
- `JobMasterAgentConnectionConfig`: `ConnectionString` / `AdditionalConnConfig` moved to two `JobMasterAgentProviderConfig`
  legs, `TransportConfig` and `ExecutionConfig` (the same instance for a single connection); `IsHybrid` added. Built
  only through `NewSingle(...)` / `NewHybrid(...)` (constructors are private); `NewHybrid` throws when both legs are the
  same instance.
  `JobMasterClusterConnectionConfig.GetAllAgentProviderConfigs()` returns the reference-distinct legs for
  schema/collation/index provisioning (`SqlJobMasterRuntimeSetup`, `PostgresJobMasterRuntimeSetup`,
  `RavenDbJobMasterRuntimeSetup`) and `MarkAsReady` locking. New internal `IHasAdditionalConnConfig`, implemented by
  `JobMasterClusterConnectionConfig` and `JobMasterAgentProviderConfig`, so RavenDB's option readers (`GetCertificate`,
  `GetCollectionPrefix`, timeouts) exist once instead of once per config type. The RavenDB cluster and agent
  `UseRavenDB<T>` share one private `AppendConnectionOptions`.
- IoC: `ClusterConfigBuilder.Finish` registers the provider extensions for every leg
  (`AgentConnectionDefinition.GetProviderRepoTypes()`). `BucketRunnersFactory` uses `TransportConfig.RepositoryTypeId` for
  the save-pending / drain-save-pending runners and `ExecutionConfig.RepositoryTypeId` for the execution /
  drain-processing runners.
- Dispatcher (Hugo): `AgentJobsDispatcherRepository<TSavePending, TProcessing>` became a non-generic abstract base with two
  sealed subclasses, `SingleAgentJobsDispatcherRepository` (one raw repo for both roles) and
  `HybridJobsDispatcherRepository`, built with `new` by `JobMasterClusterAwareComponentFactory.GetRepositoryDispatcher`
  from the keyed raw `SavingPending:` / `Processing:` repos (`ClusterServiceProviderExtensions`). Removed: the 5 provider
  `<P>JobsDispatcherRepository` classes, `IAgentJobsDispatcherRepository<TSavePending, TProcessing>`, the keyed dispatcher
  registration, and the `AddRepositoryDispatcher<TDispatcher, ...>` / `AddRepositoryDispatcher<TDispatcher>` overloads;
  providers call `AddRepositoryDispatcher<TSavePending, TProcessing>(repoType)`, which registers only the raw repos. The
  base's unused `AgentConnConfig` field is gone.
- Fingerprint resolver, same shape (Hugo): provider classes `<P>AgentFingerprintResolver` (which implemented
  `IAgentFingerprintResolver`) became `<P>AgentRawFingerprintResolver` implementing the new internal
  `IAgentRawFingerprintResolver` (SQL base, Postgres, MySql, SqlServer, NatsJetStream, RavenDB). New abstract
  `AgentFingerprintResolver` with sealed `SingleAgentFingerprintResolver` (returns the raw fingerprint unchanged, so
  stored ones still match) and `HybridAgentFingerprintResolver` (`hybrid:<t>&&<e>`); the factory builds either with
  `new`. `AddFingerprintResolver<T>` takes an `IAgentRawFingerprintResolver`.
- Single initialization: `IAgentRawMessagesDispatcherRepository` and `IAgentRawFingerprintResolver` expose
  `IsInitialized`, and every raw implementation throws `InvalidOperationException` on a second `Initialize`. The two
  bases skip legs that are already initialized (so Single's shared instance is initialized once) and throw on their own
  second call. Each check-initialize-set runs under a private `object` lock (netstandard2.0, no `System.Threading.Lock`);
  the bases lock before calling the raw ones, never the reverse.
- NATS specifics (Hugo): `NatsJetStreamJobMasterRuntimeSetup.ValidateAsync` enforces `TransientThreshold <= 5 minutes`
  only when `a.ExecutionConfig.RepositoryTypeId == NatsJetStreamConstants.RepositoryTypeId`. `NatsJetStreamRunnerBase`
  resolves `TransportConfig` vs `ExecutionConfig` based on `LostRisk()` (`High` = saving/transport, `Medium` =
  processing/execution) and caps `transientThreshold` passed to `CreateOrUpdateConsumerAsync` at
  `NatsJetStreamConstants.MaxThreshold` (5 min). `NatsJetStreamConnector.entries` is keyed by
  `$"{config.Id}::{config.ConnectionString}"` so two NATS legs on different servers don't collide on `config.Id`.
- Throttlers & batch sizes: `OperationThrottlerSettingsFactory` provides role-specific `GetInternalAgentTransportThrottler`,
  `GetInternalAgentExecutionThrottler`, `GetAgentTransportMaxBatchSize`, and `GetAgentExecutionMaxBatchSize`, used by
  `AgentJobsDispatcherService`, `JobMasterSchedulerClusterAware`, and `AssignJobsToBucketsRunner`.
  `HasJobsAsync` / `CreateBucketAsync` / `DestroyBucketAsync` touch both legs, so instead of a transport slot (0.0.11)
  they run one at a time per agent connection (new `GetBucketLifecycleThrottler`, capacity 1) and, inside it, wait
  while either leg's throttler is full (new `OperationThrottler.WaitForCapacityAsync`, take-and-release, never
  nested, so a single connection's shared throttler is safe) (Hugo). Rare calls (bucket create/destroy, drain checks),
  so waiting is fine. Their unused `throttler` parameter was removed from `IAgentJobsDispatcherService`.
- Tests: `HybridAgentConnectionTests` (36 tests, some theories: format / parse, repo type and fingerprint validation,
  `AgentConnectionDefinition` validation and computed fields, fluent & JSON config incl. `UseRavenDB` on a single
  connection and on a leg, NATS `TransientThreshold` on transport vs execution, Single / Hybrid dispatcher and resolver,
  double `Initialize`, `BucketRunnersFactory`, throttler batch sizes). 885/885 unit tests; RavenDB RepoConformance
  160 passed / 3 skipped.

#### Message data JSON / byte[] reads (Hugo, 2026-11-13)
- `KeyValueBag.TryGetJson<T>(key, ignoreDeserializationErrors = false)` (also `IReadableMessageData`, `MessageData`):
  null only for a missing / null value; a failed deserialize or a non-string value throws `InvalidOperationException`
  with key + `typeof(T).Name` + exception type name. A missing serializer setup is checked before the `try`
  (`JobMasterMessageJson.EnsureSerializerInitialized`), so it throws even with `ignoreDeserializationErrors: true`. The inner exception is not attached, since a custom serializer may
  echo the payload in its message. `GetJson<T>` keeps `KeyNotFoundException` for missing only.
- `KeyValueBag.TryGetEnumValue<TEnum>(key, ignoreInvalidValues = false)` (same rule as JSON, Hugo): parse, then
  `Enum.IsDefined`; `[Flags]` enums accept any value whose bits all belong to defined members. A comma string on a
  non-`[Flags]` enum is rejected before `Enum.TryParse`, which would OR it into a possibly defined value. Numbers
  must be integral (`sbyte`…`ulong`): the old `Convert.ToInt64` rounded `1.6` (in memory, or `decimal` after
  storage) to 2 and turned `true` / `char` into numbers. A number that doesn't fit the underlying type is rejected
  instead of truncated (`Enum.ToObject` turns 300 into 44 on a `byte` enum). Invalid →
  `InvalidOperationException` (key + enum name, no value).
- `SetJson(key, null)` now returns after setting null. It used to fall through and overwrite the key with the string
  `"null"`, which the stricter `TryGetJson` would have rejected. 0.0.11 shipped that bug, so jobs and schedules stored
  by it can hold `"null"`: `TryGetJson` treats a stored JSON `null` literal, or an empty / whitespace value, as
  missing, so they still run on 0.0.12 workers during a rolling upgrade.
- `TryGetByteArrayValue` decodes a string value from base64 (`Convert.FromBase64String`, since `TryFromBase64String`
  isn't on `netstandard2.0`): STJ writes `byte[]` as base64, and `InternalJobMasterSerializer`'s dictionary
  normalization hands it back as a string. Test with 20,000 seeded random arrays (0–47 bytes, empty included) checks that the DateTime /
  Guid string normalization never claims a base64 value.
- `JobMasterMessageJson` made internal. `IJobMasterMessageJsonSerializer` / `DefineJobMasterMessageJsonSerializer` stay
  public, with XML docs on process-wide scope, same config on every node, no conversion of stored values, and a
  `TypeNameHandling` / `SerializationBinder` security warning (message data is writable by anyone with schedule or
  storage access and deserialized on workers).
- Both `TryDeserialize` overloads removed from `IJobMasterMessageJsonSerializer`, its implementations and the internal
  facade (Hugo): never called, and `TryGetJson` / the fallback rely on `Deserialize` throwing. Both `Deserialize`
  overloads stay; their docs now require throwing instead of returning `null` / `default`.
- 0.0.11's internal `DefaultJobMasterMessageJsonSerializer` (`JobMaster` root) became the public sealed
  `SystemTextJsonMessageSerializer` in `JobMaster.Serialization` (Hugo: not `Abstractions`, it isn't an extension
  point; no `JobMaster` prefix, the namespace scopes it, even though MassTransit has a class of the same name in
  `MassTransit.Serialization`). Documented as
  fixed-format (STJ default options) so it's safe as a fallback. New ctor flag `rejectUnknownProperties` (reads use
  `UnmappedMemberHandling.Disallow`; writes unchanged): as the first reader of the step-1 fallback, the lenient
  default reads new-format (camelCase) JSON as an empty object without throwing, so the chain would never reach the
  new serializer. Narrow flag instead of `JsonSerializerOptions`, so the write format can't drift. The
  interface stays in `JobMaster.Abstractions.Serialization`.
- New `FallbackMessageJsonSerializer` (`JobMaster.Serialization`, `public sealed`):
  `(primary, params fallbacks)`, nulls rejected. `Serialize` → primary. Reads call each reader's `Deserialize` in
  order and return the first success. All failed → `InvalidOperationException` listing reader + exception type names, no inner
  exception (payload). Documented limits: fallback only on throw, so every reader but the last must be strict; and the
  two-step rolling deploy (strict old, new) then (strict new, old).
  `FallbackMessageJsonSerializerTests` (fakes) and `SystemTextJsonMessageSerializerTests` (real STJ, including
  the step-1-node-reads-camelCase scenario).

#### `UseSqlTablePrefixForMaster` / `UseSqlTablePrefixForAgent` removed
- Deleted from `JobMaster.SqlBase/ConfigExtensions.cs` (obsolete since 0.0.11; replaced by each provider's `tablePrefix`
  parameter).

#### Startup: validate everything before anything starts (Plan0.0.12Alpha item 19)
- New `DoStartAsync` order, a `ThrowIfFailed` after each validation step:
  1. `ValidateClusterDefinitions` + every `IJobMasterRuntimeSetup.ValidateAsync` + static-schedule build (one list);
  2. `ValidateArchivedStorageAsync`;
  3. `OnBeforeStartAsync` (provisioning);
  4. `ValidateFingerprintAsync`;
  5. save loop → workers → `SaveStaticRecurringSchedules`.
- `StartAsync` wraps `DoStartAsync` and clears a private `StartupState` instance (validation messages, built static
  schedules, resolved agent fingerprints keyed by agent connection id) in a `finally`, so a retry after a failed start
  starts clean (Hugo: one bag instead of values passed between steps).
- `PreValidation()` → `ValidateClusterDefinitions(errors)`, now first: every throw is `errors.Add` with the same message
  (Hugo: collect). A missing definition / conn string / repo type skips the rest of that cluster; the two
  target-cluster pairs (`== null` then `.ClusterMode`) became `else if`.
- Default-cluster handling stays in `ValidateClusterDefinitions`, which now runs before the `ValidateAsync` validators:
  single cluster → set as default; none configured → new error (the cluster loops ran zero times and startup used to
  crash later with a `NullReferenceException` on `Default!`); several without a default → the existing error. Before,
  the default was only set after `ValidateAsync`, so with one cluster not marked default `ValidateDisabledPriorities`
  got a null default and skipped attribute-less handlers (false negative, found while planning).
- New `StaticRecurringScheduleDefinitionsBuilder` (moved from `BootstrapStaticRecurringSchedules`): each error is
  collected per profile / handler (reflection `Config` exceptions unwrapped); disabled-priority check per definition.
  New: cross-profile duplicate `(ClusterId, Id)` check (two profiles sharing a `ProfileId` collided and the second
  `UpsertStatic` replaced the first; inside one collection a repeated `defId` already gets a `-1` suffix, so the
  collection's own "Duplicate static schedule Id" throw is effectively unreachable). Bootstrap only upserts now.
- `ValidateArchivedStorageAsync` prevents lost jobs (an archived cluster without a target runs nothing and moves
  nothing). Read-only, runs **before** provisioning, after the configuration checks passed (Hugo: no fingerprint
  created until everything else is valid). A not-yet-provisioned schema counts as empty, like `GetFreshClusterConfig`
  (`SchemaNotProvisioned`: Postgres 42P01, SQL Server 208, MySQL 1146; RavenDB's collection query just returns
  nothing), via `AnyUnlessSchemaNotProvisionedAsync`. Queries in the private `CheckArchivedHoldsOnlyFinalDataAsync`.
- `ValidateFingerprintAsync` runs after provisioning (needs the agent tables, and the resolvers are get-or-create), so
  the only writes before validation completes are schema DDL and each agent's own fingerprint. The protected-change
  check is an inline `if` (Hugo). It keeps the master's and the agent's fingerprint in `StartupState` so the save loop
  doesn't call the resolvers again; the unprotected "fingerprint changed, updating" Warn stays in the save loop.
- The two "not found" throws were unreachable (`ClusterConfigBuilder.Finish` registers a config per cluster and per
  agent definition): the save loop uses `GetAgentConnectionConfig`, the worker's `Cluster not found` stays as an assert.
- Known limitation, unchanged: `[...Schedule]` on a nested handler class fails (synthesized ProfileId is `attr:` +
  FullName, `+` invalid); now reported at startup like any other error.
- `reminders.md` "validation is still split" removed. Tests: none at helper level (Hugo: test the whole `StartAsync`);
  whole-startup tests planned in a separate `JobMaster.StartupTests` project.

#### Base64 ids in log text and API `ReferenceId` (Plan0.0.12Alpha item 17)
- Rule (Hugo): what users read is base64url, pointers/references stay as they are.
- `GuidBase64Extensions` (`ToBase64`, `ParseFlexible`) moved from `JobMaster.Api` to core as `GuidBase64Util`
  (`JobMaster.Sdk.Utils`, next to the other `*Util` classes; Hugo), extension methods kept, still internal; the Api
  uses it via `InternalsVisibleTo`. Meant as the one place for base64 Guid parsing and generation (Hugo). Its tests
  moved to `UnitTests/Sdk/Utils`, so they now also run against the `netstandard2.0` build. The scenario tests keep
  their own `GuidBase64` copy: that project references no JobMaster project.
- Log message text: job / recurring-schedule / execution Guids via `.ToBase64()` (core runners, engine,
  `WorkerClusterOperations`, `JobSavePendingOperation`, NATS execution runner, RavenDB jobs repo), incl. both
  `ToLogSummary()`. Exception messages a user reads too: Confirm's "could not be saved on master",
  `JobMasterDuplicationException`, `JobMasterVersionConflictException` (their `Id` property stays a Guid),
  `JobExecution` "no outcome". Bucket / worker / agent-connection ids are strings and untouched.
- Unchanged on purpose: stored log `ReferenceId` (`"N"`, `JobMasterLoggerExtensions`), the runners' `"N"` lookups,
  lock keys, document ids, SQL. No migration.
- `ApiLogItem.FromDomain`: `ReferenceId` parsed with `Guid.TryParseExact(..., "N")` → base64, anything else as-is.
  The raw `ReferenceId` filter stays an exact match (guessing "is this base64?" could hit 22-char non-Guid ids);
  `ReferenceGuid` already accepts base64. Revisit storing base64 only if that turns out to be a problem (Hugo).
- Skipped (Hugo): keyword search matching all three Guid forms for logs written before the change.
- Security (Hugo): `JobRawModel` / `RecurringScheduleRawModel.ToLogSummary()` no longer include `MsgData` / `Metadata`
  content (first 500 chars before), only `MsgDataLength` / `MetadataLength`. Callers: the Critical "failed to add to
  queue" logs in `PollingSavePendingJobsRunner` / `PollingSaveRecurringScheduleRunner` and the drain-safeguard log in
  `JobSavePendingOperation`. Size kept because those failures can be caused by an oversized message. (The "no other log
  line" check missed the raw agent message logs; fixed 2026-11-13, see above.) Tests: `JobRawModelTests.ToLogSummary_*`.
- `ParseFlexible` is a plain static call, not a `string` extension (Hugo): `GuidBase64Util.ParseFlexible(value)`;
  `ToBase64()` stays a `Guid` extension.
- Tests: `ApiLogItemTests` (Guid → base64, non-Guid unchanged, returned id → `ReferenceGuid` → stored value);
  `ParseFlexible` accepts `"N"`; Confirm tests assert the base64 id. 812/812 + 771/771 (netstandard) unit tests pass.

#### Archived safety net: late-job sweep to a target cluster (Plan0.0.12Alpha item 18)
- Why: the scheduler's `GetFresh()` Archived check isn't atomic with the write, so a job/schedule can land on a cluster
  right after it became Archived. Archived clusters only ran heartbeat + cleanup, so it was stuck forever (reminder
  "The archived check before a master write can't close the archived race").
- `JobMasterRuntime`: the unfinished-data check (non-final jobs / schedules → throw) now runs only for an Archived
  cluster without a target (`modelToSave.TargetActiveClusterId`, configured or stored); with one, the migrate runners
  move what's left. `TargetActiveClusterId` is never cleared, only replaced (it already was `configured ?? stored`);
  only the migrate runners read it, on Migrating/Archived. PreValidation now allows `TargetActiveClusterId` on Archived
  too. After save, on Archived with a target: Warn when this app has no worker for it (all allowed workers act as
  Coordinator), else Warn when the target isn't configured here.
- No mode-transition rule (Hugo): Active → Archived is allowed directly; a target means no check, no target means the
  unfinished-data check. Simpler, and not startup-order dependent (an app without `Mode`, e.g. Api/Dashboard, saves a
  new cluster as Active first). Note: `MasterClusterConfigurationService.GetFresh()` never returns null (falls back to
  a default Active model); use `IsSaved()` to tell a new cluster from a saved Active one.
- New `Archive(string? targetActiveClusterId = null)` (`IClusterConfigSelector`) / `Archive(...)` (standalone, `IClusterStandaloneConfigSelector`; no `Cluster` prefix). Same pass: the
  standalone selector's other public `Cluster…` methods got unprefixed names, old ones `[Obsolete]` forwarders, same
  pattern as `IClusterConfigSelector` (Hugo). `ClusterId` and the internal `ClusterConnString` / `ClusterRepoType` /
  `ClusterAdditionalConfig` unchanged.
  → `ClusterDefinition.Archive`: sets Archived, and the target only when given (never cleared). `MigrateTo` stays
  Migrating-only (Hugo).
- `JobMasterBackgroundAgentWorker.LoadArchivedRunnersAsync` also starts `MigrateJobsRunner` and
  `MigrateRecurringSchedulesRunner`, plus `MarkBucketAsLostRunner` and `HeldOnMasterDeadlineTimeoutJobsRunner`: jobs
  already in buckets of dead workers go back to `OnMaster` once their deadline passes and are moved too (Hugo; replaces
  a "drain through Migrating first" doc note). The deadline runner skips Active/Completing buckets, hence the Lost
  marking. `AssignedLostBucketsRunner` stays out: no Drain/Full worker on Archived, it would only log Critical.
- Both runners: count first (`ProbeForAcquireAsync` / `ProbeCountForAcquireAsync`) before acquiring, `Skipped` when 0
  (also on Migrating). On Archived: no target → Critical; target not configured in this process → Critical (Error on
  Migrating, unchanged). `SucceedInterval` 2.5 min on Archived, 30 s otherwise.
- Decisions (Hugo): Archived → Active/Migrating stay allowed; startup Warn + per-sweep Critical rather than a startup
  throw for an unregistered target or a missing worker.
- Tests: `ClusterDefinitionArchiveTests`, `MigrateRunnersTests` (count first, Critical vs Error, interval);
  `RunnerFixture` now exposes the logger mock. Scenario `ArchivedModeTest/PostgresPure` phases 2–3: stray-old
  Active → Migrating (no Coordinator, 20 jobs + 1 schedule held), stored mode flipped to Archived via SQL (the race),
  restart as Archived with `MigrateTo` stray-new → moved and run, same ids.

#### Case-insensitive metadata / message-data keys and worker lanes (Plan0.0.12Alpha item 12)
- Measured first with new RepoConformance tests (`Query_MetadataFilter_KeyIgnoresCase`,
  `Query_WorkerLane_Filter_IgnoresCase`, jobs + recurring schedules): Postgres (ICU nondeterministic collation
  `und-u-ks-level2`), MySQL and SQL Server already ignored case for keys and lanes through their column collation.
  RavenDB ignored case for lane values but not for metadata keys (a key is a field path, case-sensitive in RQL).
- `KeyValueBag`: `OrdinalIgnoreCase` (Hugo); the `IDictionary` constructor and `ToDictionary()` go through
  `JobMasterDictionaryUtils.ToCaseInsensitive()` (always a copy; the constructor used to wrap the caller's
  dictionary). `Merge` and `JobUtil.GetHandlerMetadata` ignore case too.
- Collision rule (Hugo): plain indexer, so the last value wins and the key keeps its first spelling and position.
  Remove-then-add was rejected because it can reorder the keys.
- `Job.FromRecurringSchedule`: `Merge(handler, schedule)`, the schedule wins (Hugo); the old test asserted the
  opposite on purpose and was flipped.
- `WriteableMessageData.FromDictionary` added for symmetry (Hugo). The `Writeable` vs `Writable` naming mismatch is
  left as is for now (Hugo).
- Lanes: `GET /workers` used `Ordinal` (`/count` used `OrdinalIgnoreCase`); the duplicated filter is now one
  `WorkersEndpoints.FilterWorkers`. Also `MasterBucketService` lane filter, the bucket-assignment fallback-timer
  dictionary, the standalone drainer `Distinct`. `PreValidation`'s exact check (rejects two spellings of one lane)
  stays.
- RavenDB: the jobs / recurring-schedule metadata projections (`MetadataValues` + 3 typed buckets) store lowercased
  keys and the filter lowercases its key (`RavenDbFilterClauseBuilder`, opt-in `lowercaseKey`). `MetadataJson`
  (what's returned) stays verbatim. Generic records unchanged: their `Values` are the stored data, not a projection.
  Existing documents keep mixed-case projection keys until re-saved; accepted with a ChangeLog note, no migration.
  Done by hand rather than a Newtonsoft converter: the query side needs lowercasing anyway, and a converter would
  silently stop working if the client's serializer changed.

#### `EndBefore` exclusive + flaky planner test (Hugo, 2026-10-31)
- Flaky `RecurringSchedulePlannerTests.PlanNextDates_WithEndBefore_ShouldRespectEndBound` (~1 in 5 full-suite runs,
  never alone): it took `DateTime.UtcNow` twice; when both calls returned the same tick, `endBefore = base + 2min`
  exactly, the 12th 10-second occurrence landed on `endBefore`, and the planner kept it (`at > stopAt` only).
- That exposed the semantics: docs said "after which no jobs fire" (inclusive), the name says "before". Decided
  (Hugo): exclusive, like the name; `StartAfter` is effectively exclusive too (first run = next occurrence after it).
  - `PlanNextDates`: with an explicit end, an occurrence equal to it stops the loop (the plain horizon stays inclusive).
  - Ended check at the top of the planner: `EndBefore <= UtcNow` (was `<`). `RecurringScheduleRawModel`'s status was
    already exclusive (`EndBefore > now` = active).
  - Repository `EndBeforeFrom`/`EndBeforeTo` filters are ranges on the stored value, unchanged.
- Test made deterministic (fixed past dates, no clock reads): exactly 11 dates, the last 10 s before `endBefore`.
- XML docs (7 `endBefore` params, 3 `EndBefore` properties) and jobmaster-doc `recurring-schedule.md` (new
  "Start and end dates" section with the 31 Oct example).

#### Unit tests against the `netstandard2.0` builds (Hugo, 2026-10-31)
- Before: no test ever ran a `netstandard2.0` build (a .NET 8/10 test project always loads the `net8.0`/`net10.0`
  builds), so the `#if NETSTANDARD2_0` / `!NET6_0_OR_GREATER` paths were compiled but never executed.
- New `tests/JobMaster.UnitTests.NetStandard` (`net8.0`): compiles the `JobMaster.UnitTests` files (no copies;
  `Api/` and `Dashboard/` excluded, those packages have no `netstandard2.0` build) and references the 9 libraries with
  `SetTargetFramework="TargetFramework=netstandard2.0"`. Verified the output's `JobMaster.dll` is the
  `.NETStandard,Version=v2.0` build. 738/738 pass (782 minus the 44 Api/Dashboard tests). A switch on the existing
  project was rejected: its Api/Dashboard references would put the `net8.0` `JobMaster.dll` in the same output.
- `InternalsVisibleTo("JobMaster.UnitTests.NetStandard")` added next to the `JobMaster.UnitTests` grant in the 7
  libraries that have one. Needs `Microsoft.Extensions.Configuration` (the original gets it through the ASP.NET Core
  framework reference).
- Scope: our `netstandard2.0` code on the .NET 8 runtime, not .NET Framework runtime behaviour. The package graph is
  restored for `net8.0`, so transitive dependencies resolve to their `net8.0` assets (e.g. MSB3277 on
  `Microsoft.Bcl.AsyncInterfaces` 8 vs 10, harmless on .NET 8 where those types are built in).
- CI: `unit-tests.yml` runs it as a second test step. Scenario target apps on `netstandard2.0` builds: deferred (Hugo).

#### SqlServer: patched `System.Security.Cryptography.Pkcs` pinned (2026-10-31)
- `Microsoft.Data.SqlClient` pulls a vulnerable `Pkcs` (8.0.1 on `netstandard2.0` / `net8.0`, 9.0.18 on `net10.0`;
  GHSA-846f-f764-76mx high, GHSA-2fmv-rv2c-59x7 moderate), reported since the SDK 10 move (transitive audit).
- Fix: direct `PackageReference` to the latest patch of the same major, per target (8.0.2 / 9.0.22), in
  `JobMaster.SqlServer.csproj` with a comment to drop it once SqlClient depends on a fixed version. NuGet picks the
  highest requested version, so the pin wins; `dotnet list package --vulnerable` is clean.
- SqlClient stays 6.1.4 (Hugo). 7.1.1 isn't a fix on its own: it still supports `netstandard2.0` but pulls the same
  vulnerable `Pkcs`.
- Verified: unit tests 782/782 on `net8.0` and `net10.0`; SqlServer RepoConformance 150 passed (3 measurement tests
  skipped as always).
- NATS done the same way, see below.

#### NatsJetStream: patched `Microsoft.Bcl.Memory` pinned (2026-10-31)
- `NATS.Client.*` 2.7.2 pulls `Microsoft.Bcl.Memory` 9.0.0 (GHSA-73j8-2gch-69rq, high) on `netstandard2.0` only (a
  polyfill the modern targets don't need). Pinned 9.0.22 (latest patch of the same major) under a
  `netstandard2.0` condition, with a comment to drop it once the NATS client depends on a fixed version. NATS client
  stays 2.7.2 (no NATS 3 move). The solution now builds with no NU190x warnings.
- Tests run on `net8.0` / `net10.0`, so they don't execute the `netstandard2.0` build where the pin applies; it's a
  patch release of a package the client already uses, so the risk is low.

#### SDK 10, `.slnx`, `net10.0` target (Hugo, 2026-10-30)
- `global.json`: SDK `10.0.100`, `rollForward: latestFeature` (was `8.0.0` / `major`, which resolved to SDK 8 and
  can't read `.slnx`). Builds still target `net8.0` / `netstandard2.0`; only the tooling moved.
- `JobMaster.sln` → `JobMaster.slnx` (`dotnet sln migrate`); `.sln` deleted, not kept alongside (two files drift).
  Both `RepoRootLocator`s (scenario tests, benchmarks) now look for `global.json` instead of `JobMaster.sln`.
- Targets: the 9 libraries `net10.0;net8.0;netstandard2.0`; Api / Dashboard `net10.0;net8.0`; UnitTests
  `net8.0;net10.0` (the suite runs on both). Test apps, integration / scenario tests, benchmarks, sample stay
  `net8.0`. All `#if`s are `NETx_OR_GREATER` / `NETSTANDARD2_0`, so `net10.0` takes the `net8.0` paths unchanged.
- Package conditions `'$(TargetFramework)' == 'net8.0'` → `!= 'netstandard2.0'` (`CryptoRandom` in `JobMaster`,
  `Npgsql` 10 in Postgres): with an exact match the `net10.0` build lost them (CS0246).
- Api keeps `Microsoft.AspNetCore.OpenApi` 8.0.14 + `Swashbuckle.AspNetCore` 7.3.1 on both targets (Hugo). Possible
  follow-up: OpenApi 10.x on `net10.0`, which needs `Microsoft.OpenApi` 2.x and therefore Swashbuckle 10 + conditional
  code.
- CI: every `setup-dotnet` installs the SDK from `global-json-file` plus `8.0.x` (runtime for the `net8.0` tests);
  `unit-tests.yml` builds `JobMaster.slnx`.
- Dockerfiles: build stage `sdk:8.0` → `sdk:10.0` (restoring a project that references `net10.0` libraries needs SDK
  10: NETSDK1045, and `COPY . .` brings `global.json` in). Runtime stages stay `aspnet:8.0`; verified with a real
  `TargetTestScheduleApp` image build + `--list-runtimes`.
- New build warnings compared with SDK 8 (an SDK-8 build of the pre-migration commit was the baseline):
  NU1903 `Microsoft.Bcl.Memory` 9.0.0 (via NatsJetStream) and NU1902/NU1903 `System.Security.Cryptography.Pkcs`
  8.0.1 / 9.0.11 (via SqlServer): SDK 10 audits transitive packages by default, the dependencies were always there.
  SYSLIB0057 in `RavenDbConnectionOptionsBinder` (the `X509Certificate2(path, password)` ctor, obsolete from .NET 9;
  only the `net10.0` build reports it): fixed with `X509CertificateLoader.LoadPkcs12FromFile` under
  `#if NET9_0_OR_GREATER` (not available on `net8.0` / `netstandard2.0`, which keep the ctor). A RavenDB client
  certificate is a PFX; a non-PKCS#12 file now fails at load on `net10.0` instead of at the TLS handshake. Covered by
  the existing `RavenDbConnectionOptionsTests` certificate tests (password-protected PFX), which run on both test
  targets. Already there before: NU1902 `MySqlConnector` 2.5.0, CS8887 in
  `NatsJetStreamRunnerBase`.
- `MySqlConnector` 2.5.0 → 2.6.2 (minor) in all 6 projects that reference it (MySql provider, ScenarioTests, 4
  benchmarks), so versions don't diverge; `dotnet list package --vulnerable` is clean for the provider.
- The transitive `System.Security.Cryptography.Pkcs` and `Microsoft.Bcl.Memory` warnings are fixed by pins, see the
  SqlServer and NatsJetStream entries above.

#### Provider folders split + `JobMaster.RavenDb` → `JobMaster.RavenDB` (Hugo, 2026-10-30)
- `src/Providers` split into `src/StorageProviders` (SqlBase, Postgres, MySql, SqlServer, RavenDB, NatsJetStream; NATS
  isn't a DB, hence "storage") and `src/RecurrenceProviders` (Cronos, NCrontab). Same split for the solution folders
  (`Providers` folder renamed to `StorageProviders`, keeping its GUID; new `RecurrenceProviders`). Namespaces of the
  moved projects are unchanged.
- RavenDB project / assembly / package / namespace renamed to `JobMaster.RavenDB` (matches the RavenDB client).
  Class names (`RavenDb*`) unchanged. `RavenDbConfigKeys.NamespaceUniqueKey` keeps `"JobMaster.RavenDb"` on purpose:
  it's the identity of the provider's config values in `JobMasterConfigDictionary`, not a display name.
- The public `UseRavenDb` extension methods (cluster `UseRavenDb<T>`, standalone `UseRavenDb`, agent `UseRavenDb<T>`)
  renamed to `UseRavenDB`, plain rename with no `[Obsolete]` forwarders (alpha). Internal `RavenDb*` class names and
  test method names stay. Done 2026-11-23, before publishing 0.0.12-alpha.
- Done with per-file `git mv` (156 renames): whole-folder renames were refused because the C# extension's language
  server held handles in `obj/`. Case-only renames need `git mv` on Windows (`core.ignorecase`), or Linux checkouts
  keep the old casing. The old `src/Providers/*/obj|bin` folders (gitignored) are left behind until nothing holds them.
- Updated: the solution, test / sample / benchmark csproj references, 5 Dockerfiles (Linux paths are
  case-sensitive; verified with a real `TargetTestScheduleApp` image build), `pack-local.sh/.ps1`,
  `InternalsVisibleTo("JobMaster.RavenDB")`, the `Assembly.LoadFrom("JobMaster.RavenDB.dll")` calls, and the provider
  map in `ProviderAssemblies`.

#### Provider assembly loaded by repository type (Plan0.0.12Alpha item 21, bug fix)
- Root cause: with `ConfigFromJson` the provider is only a string, so nothing names a type from e.g.
  `JobMaster.Postgres`, .NET never loads it, and `JobMasterIocRegistrationAttribute.RegisterProviderExtensionsFor*`
  found no `[JobMasterIocRegistration]` and returned silently. Verified with a two-run repro (scratchpad copy of
  `HEAD` vs working tree): `HEAD` leaves the assembly unloaded and registers nothing, even for a typo.
- New internal `Sdk.Reflection.ProviderAssemblies`: repo type id → first-party assembly name map, `EnsureLoaded`
  (`Assembly.Load`, then `TypeDiscovery.AddAssembly` like `JobMasterAssemblyDiscovery()`, so every assembly JobMaster
  loads on purpose goes through one entry point; `FileNotFoundException` = package not installed, left to the error
  below) and the error hint.
  Hardcoded because core can't reference the providers' constants; `ProviderAssembliesTests` guards it against each
  provider's `RepositoryType`.
- `RegisterProviderExtensionsForMaster/Agent` share one `RegisterProviderExtensions` (were copies): loads first,
  then throws when nothing registered. Two messages: no provider for the type (install hint, or the list of built-in
  types) vs a provider without that role (`NatsJetStream` has no `RegisterForMaster`). Repo types were kept
  case-sensitive here because they're also DI keys; since 2026-11-14 they're normalized at the input instead (see
  "Repository types ignore case").
- `ConnectionOptionsBinderFactory.Create` loads the provider before its rescan (`connectionOptions` in JSON is bound
  before `Finish`).

#### `JobMasterAssemblyDiscovery()` for unreferenced libraries (Plan0.0.12Alpha item 20)
- Root cause: .NET loads an assembly only when code uses one of its types, and every scan only sees loaded assemblies.
  Verified with a two-project repro (worker referencing a handler library it never names): the library stays
  unloaded and `GetJobHandlerTypeFromId("billing")` is null; after `AddAssemblyContaining<BillingHandler>()` it
  resolves.
- Public `IJobMasterAssemblyDiscoveryBuilder` (`JobMaster.Abstractions.Ioc`) returned by
  `services.JobMasterAssemblyDiscovery()` (`JobMaster.Ioc.Extensions.JobMasterAssemblyDiscoveryExtensions`); builder
  shape chosen by Hugo over an `Action<>` callback. Internal `JobMasterAssemblyDiscoveryBuilder`: rejects null and
  dynamic assemblies, adds to `TypeDiscovery.AddedAssemblies` (unioned into `GetLoadedAssemblies()`), and
  `TryAddScoped`s the assembly's handlers.
- Order independence: the builder registers the assembly's handlers in DI itself (`TryAddScoped`), so it works before
  or after `AddJobMasterCluster`, and handlers stay container-managed (scoped, disposed with the job's scope).
  `ClusterConfigBuilder` now uses `TryAddScoped` too: once per handler across clusters, and an app's own registration
  wins instead of being overridden.
- `JobDefinitionIdResolver.AssemblyDiscoveryHint` appended to the "not found" / "not registered" errors and the
  recurring planner's Critical log.
- Tests: `Ioc/JobMasterAssemblyDiscoveryTests` (6). They use the test assembly itself, not a fake one: the added set is
  process-wide, and a fake would show its types twice to every other test's scans.

#### One type scan per assembly: `TypeDiscovery` (Plan0.0.12Alpha items 14 and 4)
- New `JobMaster.Sdk.Reflection.TypeDiscovery` (internal static): `ConcurrentDictionary<Assembly, Type[]>`, filled once per
  assembly; the assembly list is re-read on every call, so a later-loaded assembly is picked up. Typed shortcuts
  (Hugo): `typeof(T).GetCachedConcreteTypesOf()` extension (cached per assembly + base type) and
  `StaticRecurringSchedulesProfileTypes()`.
  - Safe load: `ReflectionTypeLoadException` → the loadable types; any other exception → the assembly is skipped.
    No logging (Hugo).
  - One filter: `!IsDynamic`. The empty-`Location` filter some scans had is dropped, so single-file / in-memory
    assemblies are scanned too (before, the validator, `ClusterConfigBuilder` and `ConnectionOptionsBinderFactory`
    skipped them while `JobMasterRuntime` / `GetJobHandlerTypeFromId` didn't).
  - An extension on `Type` rather than a generic, so it also works for interfaces with `static abstract` members
    (`IStaticJobDefinitionConfig`), which can't be generic arguments.
  - `GetJobHandlerTypeFromId` maps every handler on a miss (no per-assembly index or lock); the handler types are
    cached, so a repeated miss is only dictionary lookups.
  - `GetJobHandlerTypeFromId` / `GetJobDefinitionId` and the id map moved off the attribute into internal
    `JobMaster.Sdk.Reflection.JobDefinitionIdResolver` (Hugo); `JobMasterDefinitionIdAttribute` is just the attribute now.
    `type.GetJobDefinitionId()` is an extension, and `serviceProvider.GetJobHandler(jobDefinitionId)` holds the
    engine's lookup + DI resolve + checks (same exceptions/messages as before).
    Tests moved to `Sdk/Reflection/JobDefinitionIdResolverTests`. Dead `JobUtil.JobHandlerTypeMap` removed.
  - `TypeDiscovery` and `JobDefinitionIdResolver` live in `JobMaster.Sdk.Reflection` (Hugo), not `Sdk.Utils`.
- Moved onto it: the validator's four scans, `JobMasterRuntime`'s two (profiles, `[RecurringSchedule]`; the
  disabled-priority one was removed in item 13), `ClusterConfigBuilder` (runtime setups, handlers),
  `JobMasterIocRegistrationAttribute`, `ConnectionOptionsBinderFactory`, `JobMasterRuntimeSingleton`, `SqlGenerator`.
  Left: `RecurrenceCompilerFactory` (reads only JobMaster's own assembly).
- **Item 4:** a `GetJobHandlerTypeFromId` miss maps every handler at once (id from `GetJobDefinitionId`: config →
  `[JobMasterDefinitionId]` → full name, first wins on a duplicate id, which startup validation rejects). The handler
  types come from `TypeDiscovery`'s per-assembly cache, so a repeated miss (e.g. item 13's `GetHandlerPriority` on a
  publisher-only app) is dictionary lookups, not a rescan. Now `internal` (Hugo), and so is `GetJobDefinitionId`: only
  JobMaster itself and the unit tests called them.
- Tests: `TypeDiscoveryTests` (fake `Assembly`: one `GetTypes()` per assembly across calls, later assembly picked up,
  partial load keeps loadable types, failing assembly skipped, concrete filter), `GetJobHandlerTypeFromId` by
  `[JobMasterDefinitionId]`, by full name, unknown id twice. 765/765 unit tests; one RepoConformance test on all four
  providers (starts real runtimes).

#### Disabled-priority validation scoped per cluster (Plan0.0.12Alpha item 13)
- **Startup:** `JobMasterRuntime.PreValidation`'s `DisabledPriorities` loop is gone. It checked every handler in the
  AppDomain against every cluster with disabled priorities (false positive across clusters) and read only
  `[JobMasterPriority]` (missed `JobDefinitionConfig.Priority`). Replaced by
  `DefaultRuntimeValidatorSetup.ValidateDisabledPriorities` (aggregated with the other startup errors):
  - handlers: `JobUtil.GetClusterId(t, null) ?? default` × `JobUtil.GetJobMasterPriority(t, null)`;
  - definition-only `IStaticJobDefinitionConfig` (Hugo): `config.ClusterId ?? default` × `config.Priority ?? Medium`
    (what `Job.New(config)` stores);
  - unknown cluster ids are skipped (`ValidateClusterIds` reports them).
- **Dynamic recurring (Hugo: fail at registration):** `JobMasterScheduler.EnsureCanSave(RecurringScheduleRawModel)`
  checks `Priority ?? JobUtil.GetHandlerPriority(JobDefinitionId)`, the same resolution as each run
  (`Job.FromRecurringSchedule`). Checked only, not stored. `GetHandlerPriority` returns `null` when the handler isn't
  in the process (publisher-only config path), so that case keeps the old explicit-only check.
- **Static recurring bootstrap:** the same `Priority ?? GetHandlerPriority` against each definition's cluster (the
  schedule's cluster can differ from the handler's own, which startup checks). Reported with the other startup errors,
  before any worker starts (`StaticRecurringScheduleDefinitionsBuilder`, item 19).
- `GetHandlerPriority` goes through `GetJobHandlerTypeFromId`, so a miss rescans the assemblies (item 4).
- Tests: 7 `ValidateDisabledPriorities` unit tests (other-cluster OK, own cluster, default cluster, config priority,
  inherited attribute, definition-only, unknown cluster), 4 scheduler tests (`Recurring`/`RecurringAsync` throw on a
  handler-resolved disabled priority without saving; explicit allowed priority wins; resolved priority isn't stored).
  757/757 unit tests.

#### Cancel from a receipt (Plan0.0.12Alpha item 16)
- `IJobMasterScheduler.CancelJobAsync(JobScheduleReceipt)` / `CancelRecurringAsync(RecurringScheduleReceipt)`, and
  `receipt.CancelAsync()` calling them. Cancel by id only finds rows on master, so it returned `false` for an item
  still on the agent transport, which then ran.
  - `AcceptedOnTransport`: `IJobMasterSchedulerClusterAware.InsertCancelledJobAsync` /
    `InsertCancelledRecurringScheduleAsync` insert the receipt's model already cancelled
    (`BulkInsertIfNotExistsAsync`; no archived check, unlike confirm: a final row is allowed on an archived cluster).
    Inserted → `true`: every agent save inserts
    first and treats a duplicate as handled, so the agent's copy never runs. Not inserted (already on master) → the
    existing cancel by id.
  - `StoredOnMaster`: the existing cancel by id, on the receipt's `ClusterId`.
  - New `JobRawModel.MarkAsCancelledBeforeSave()` (final `Cancelled`, bucket/agent/deadline/plan fields cleared):
    `TryToCancel` only accepts `OnMaster` / `InBucket`. Schedules reuse `TryToCancel` (works from `PendingSave`).
  - The cancel-by-id fallback keeps `TryToCancel`'s window: it refuses jobs due within ~50s (15s clock-skew padding +
    30s `OnBoardingWindow` + 5s). Not relaxed here: needs its own check of every unversioned update path.
  - A late cancel after data retention purged a finished job inserts a `Cancelled` row: final, so it's archived /
    purged like any other.
  - Tests: unit (insert-cancelled, routing per receipt status, `JobSavePendingOperation` duplicate → `AlreadyExists`
    without dispatch), a `Cancelled` job in the RepoConformance finalized-insert test, and `ConfirmOnMasterTest/PostgresPure`
    extended with a cancel-from-receipt step and a cancel-by-id step (passed, 9m24s): nothing whose cancel returned
    `true` ran, and master kept it cancelled after the agent's late save.

#### Schedule receipts + ConfirmOnMaster (Plan0.0.12Alpha items 6 and 7)
- **Receipts (item 6, breaking).** `JobScheduleReceipt` / `RecurringScheduleReceipt` are returned by every
  `Once*`/`Recurring*` method and extension.
  - Built from the raw model (`internal readonly model`): fields captured in the constructor, `Context` built on
    first read and cached. `JobContext` is read-only for users, so sharing the cached instance is safe.
  - `IJobMasterSchedulerClusterAware.Schedule*` returns `BucketModel?`: the bucket it was handed to, `null` when it
    went to master (no bucket, Migrating mode). `JobMasterScheduler.ToReceipt` maps that to `StoredOnMaster` /
    `AcceptedOnTransport`. Hot-path cost: one receipt per call.
- **ConfirmOnMaster (item 7).** Explicit and on demand only. No automatic confirm (in-memory buffer flushed on a
  timer + shutdown drain): too complex and not free on the hot path (Hugo).
  - `JobScheduleReceipt.ConfirmOnMasterAsync()` → `Advanced.ConfirmOnMasterAsync(receipts)`: skips
    `StoredOnMaster`, groups by cluster (`OrdinalIgnoreCase`), calls
    `JobMasterSchedulerClusterAware.ConfirmJobsOnMasterAsync` / `ConfirmRecurringSchedulesOnMasterAsync`.
  - Those throw for an `Archived` cluster (`GetFresh()`), mark jobs `MarkAsHeldOnMaster()` / schedules `Active()`,
    then partition by `GetMasterMaxBatchSize` and call `BulkInsertIfNotExistsAsync` per partition (new
    `IMasterJobsService` / `IMasterRecurringSchedulesService` methods over the existing repository methods).
  - **Why held on master / Active:** every agent save inserts first and treats a duplicate as already handled. If
    the confirm wins, the agent drops its message, so the row must be one master's runners pick up
    (`AssignJobsToBucketsRunner` only takes `OnMaster`); a `PendingSave` row would never run.
  - **Verification:** the repositories' `BulkInsertIfNotExistsAsync` now both return the inserted ids (recurring used
    to return nothing). Ids not inserted are checked with a new bulk, cluster-scoped `QueryExistingIdsAsync`; any id
    neither inserted nor existing throws. This covers RavenDB jobs' per-row fallback, which logs and continues on
    non-concurrency errors.
  - No late-confirm guard: JobMaster is at-least-once; a confirm after data retention purged a finished job
    re-inserts it and it runs again. Documented.
- **Fixed:** `RecurringScheduleSavePendingOperation` rethrew `JobMasterDuplicationException`, so the runner re-queued
  an already-saved schedule forever. Now logged as a warning and treated as saved, like the job path, and still
  enqueued on `IRecentlyInsertedRecurringScheduleQueue` so a schedule confirmed before the agent's save keeps the
  ~1s fast planning path instead of waiting for `ScheduleRecurringJobsRunner`.
- **Deferred to [reminders.md](reminders.md):** SQL check-then-insert race in `BulkInsertIfNotExistsAsync`
  (duplicate key / deadlock → rollback; needs a Deadlock + DuplicateKey retry policy), the unscoped
  `BuildQueryExistingIdsSql`, partitioning in the migrate/archive runners, and RavenDB's swallowed per-row errors in
  archive-then-delete.
- **Tests:**
  - Unit (729/729): receipt status and fields for jobs + recurring; confirm skips `StoredOnMaster`, groups by
    cluster ignoring case, marks held/Active, partitions, only checks existence for not-inserted ids, throws for
    missing ids and for an archived cluster; recurring duplicate still enqueued.
  - RepoConformance (all 4 providers): `BulkInsertIfNotExistsAsync` with non-final rows returns only inserted ids;
    `QueryExistingIdsAsync`, including `QueryExistingIds_ShouldIgnore_OtherClusterIds`. For that, each fixture now has
    a second, never-started cluster on the same database/tables (`RT-<Provider>-2`, exposed as
    `OtherClusterMasterJobs` / `OtherClusterMasterRecurringSchedules`). Mutation-checked: dropping the SQL
    `cluster_id` filter fails it on all 3 SQL providers. Full suites: SQL 450 passed / 9 skipped, RavenDB 156 / 3.
  - Scenario `ConfirmOnMasterTest/PostgresPure` (distributed cluster, 2 agent connections): 300 confirmed jobs on
    master as soon as the request returns and each runs once; a confirmed recurring schedule is on master straight
    away and keeps firing (no duplicates). Passed (about 7 minutes including image builds).

#### NaturalCron 1.1.0 + prefixed cron string methods (Plan0.0.12Alpha items 2 and 3)
- **NaturalCron `1.0.1` → `1.1.0`** in `JobMaster.csproj`. It builds with no code change: `TryParse`, `Parse` and `TryGetNextOccurrenceInTz` keep their signatures and the "base time is wall-clock in that tz" semantics.
  - **PR #8 (shipped in 1.0.2)** makes the *UTC* occurrence methods return `DateTimeKind.Utc`. JobMaster never called those: `NaturalCronCompiledExpr` uses `TryGetNextOccurrenceInTz`, and the planner converts with `TimeZoneUtils.ConvertDateTimeTzToUtc`, which ignores the incoming `Kind`. So the fix doesn't change JobMaster's results. `NaturalCronExprCompilerTests.GetNextOccurrence_NoTzRule_ConvertsToExpectedUtcInstant` pins the equivalent guarantee on JobMaster's own path.
  - **1.1.0's occurrence fixes do change JobMaster's results** (user-facing note in `ChangeLog.md`). `GetNextOccurrence_EveryWeekdayAtTime_ReturnsThatWeekday` is the regression test. Verified: it fails on 1.0.1 (Tuesday) and passes on 1.1.0.
    - **No replanning on upgrade, by design.** The planner is watermark-based (`LastPlanCoverageUntil`), so it never plans the same instant twice. Each schedule keeps its already-materialized occurrence on the old date, and the new version plans the next one from there. In a mixed-version cluster, whichever version takes the per-schedule plan lock picks the next date. The `ChangeLog.md` note tells users to upgrade every worker together.
  - **Not adopted:** custom keywords (`NaturalCronCustomKeywords`) are process-global, so each process that compiles an expression needs them configured. That includes the publisher, at `RecurringAsync`, the static bootstrap and the planner's workers. No JobMaster-side wiring was added.
- **New `NaturalCronExprExtensions` string overloads:** `NaturalCronRecurringAsync<T>`/`NaturalCronRecurring<T>` compile through `RecurrenceExprCompiler.Compile(NaturalCronExprCompiler.TypeId, ...)`. `NaturalCronAdd<Th>` goes through the collection's `(TypeId, string)` overload, the same path as the existing `NaturalCronExpr` `Add<Th>`. The existing `NaturalCronExpr` overloads keep their names: they don't collide.
- **`CronosExprExtensions`/`NCrontabExprExtensions`:** new `Cronos*`/`NCrontab*`-prefixed `RecurringAsync`/`Recurring`/`Add`.
  - **Convention (Hugo):** a method that takes a raw expression string carries its provider's name, since a plain string doesn't say which syntax it is. The NaturalCron string overloads follow the same rule.
  - **Docs and messages:** don't present the prefixes as a fix for using Cronos and NCrontab together, because nobody is expected to reference both.
  - The old names are `[Obsolete]` and forward to the prefixed ones in the same class. As decided, the two classes' identical bodies are deduped only once the obsoletes are removed.
  - **Updated callers:** `TargetTestRecurringApp`'s `StaticCronosProfile`/`StaticNCrontabProfile`, and both packages' NuGet READMEs. Samples and benchmarks didn't use them.
  - The core `IJobMasterScheduler.Recurring<T>(string expressionTypeId, string expression, ...)` instance methods still win over the obsolete extensions, so `TargetTestRecurringApp/Program.cs`, which imports both namespaces, was unaffected.
- **Tests:**
  - `NaturalCronExprCompilerTests` (5), including a `tz Asia/Tokyo` expression evaluated in `America/New_York`: the expression's zone wins, unlike Cronos/NCrontab, which ignore time zones.
  - `StringExprExtensionsTests` (5): the file imports both cron namespaces, so the prefixed methods are proven to resolve without ambiguity. It also checks that each prefixed method forwards its own provider's compiled expression to the scheduler and collection, that an invalid NaturalCron string throws before reaching the scheduler, and that the obsolete `Add` still forwards.
  - 709/709 unit tests pass and the full solution builds with 0 errors. Scenario tests were not rerun.

#### Breaking (attribute inheritance)
- **What changed (Hugo's call):** the classic single-value handler attributes are now read with `inherit: true` in the five `JobUtil.Get*` lookups. Before, `GetCustomAttributes(false)` ignored a base class's `[JobMasterClusterId]`/`[JobMasterPriority]`/`[JobMasterWorkerLane]`/`[JobMasterTimeout]`/`[JobMasterMaxNumberOfRetries]`.
- **Why:** the old behavior was inconsistent.
  - `JobDefinitionConfigAttribute` (`TryGetAppliedConfig`) and `[JobMasterDefinitionId]` (`GetJobDefinitionId`) were already inherited.
  - The validator's "don't mix families" check already read with `GetCustomAttribute` (inherited), while its cluster-id check went through `JobUtil` (not inherited).
  - None of these attributes set `Inherited = false`, so their declarations already advertised inheritance.
- **Override semantics:** `AllowMultiple = false` means a derived class's own attribute shadows the base one; reflection returns only the nearest.
- **Also aligned:** the startup disabled-priority check (item 13) reads the priority through `JobUtil.GetJobMasterPriority`, so an inherited disabled priority fails startup instead of only failing when scheduling.
- **`[JobMasterMetadata]` is inherited too** (Hugo). It's `AllowMultiple = true`, so `inherit: true` returns base and derived entries together, and the old `.ToDictionary` would have thrown on a shared key.
  - New `JobUtil.GetHandlerMetadata` walks from the top-most base down to the handler, reading each class's own attributes (cached, `inherit: false`), and overwrites per level. So derived-wins is explicit, not dependent on reflection's unspecified inherited-attribute order (observed derived-first).
  - The same key twice on a single class still throws, as before.
  - `Job.New` uses it; recurring occurrences get it through `Job.FromRecurringSchedule` → `Job.New`.
- **Recurring schedules:** the schedule's own metadata wins over the handler's `[JobMasterMetadata]`, like call metadata for one-off jobs (see item 12, `Job.FromRecurringSchedule`).
- **Tests:**
  - `JobUtilTests`: inheritance of all five attributes, derived-overrides-base, metadata inherited, derived metadata key overrides base and unique keys merge, call metadata overrides attribute.
  - Classic-attribute inheritance mutation-checked in both directions.
  - 695/695 pass.
- **Docs:** `jobmaster-doc` `job-configuration.md` "Attributes" section.

#### Fixed (case-insensitive cluster ids)
- **The mismatch** (found in review): `JobMasterClusterConnectionConfig.TryGet`/`Equals`/`GetHashCode` and the new startup validators all matched cluster ids with `OrdinalIgnoreCase`, and `PreValidation` already rejects ids that differ only in case. But `JobMasterClusterAwareComponentFactories`' dictionary was case-sensitive. So `[JobMasterClusterId("Billing")]` against `"billing"` passed validation, then `OnceNow<T>()` threw `KeyNotFoundException`. For a static profile, `BootstrapStaticRecurringSchedules` threw after `worker.StartAsync()`, the exact failure the new check was meant to prevent.
- **Decision (Hugo):** make everything case-insensitive rather than tightening the check to `Ordinal`.
  - The factories dictionary now uses `StringComparer.OrdinalIgnoreCase`. This matters for raw-id callers like the API routes.
  - The bootstrap `GroupBy` gets the same comparer.
- **Stored ids must use the configured casing,** not whatever the caller or attribute wrote. Otherwise a job would land in master with `ClusterId = "Billing"`, splitting lock keys (`JobMasterLockKeys`) and static-schedule ids (`{clusterId}:{profile}:{def}`), and missing case-sensitive DB filters (Postgres).
  - New `internal JobMasterClusterConnectionConfig.ToConfiguredClusterId(id)`: the configured `ClusterId` for a case-insensitive match, else the input unchanged.
  - It's applied at the two resolution points: `JobMasterScheduler.ResolveClusterId` (all scheduling plus Cancel/Reschedule) and `RecurringScheduleDefinitionCollection.Add` (static schedules).
- **Tests:** 5 new `JobMasterSchedulerTests` cover attribute, explicit, cancel and static-profile casing, plus a raw factory lookup. Mutation-checked: removing the normalization fails 3 of them, and making the factories case-sensitive fails the factory test. 690/690 pass.

#### Performance
- **Handler attribute lookups are cached per type** (Hugo's idea), via the new internal `Sdk\Utils\TypeAttributeCacheExtensions`: `GetCachedAttribute<T>(inherit)` and `GetCachedAttributes<T>(inherit)`.
  - **Hot-path callers** (the reason for it): `JobUtil.GetTimeout/GetWorkerLane/GetClusterId/GetMaxNumberOfRetries/GetJobMasterPriority/GetHandlerMetadata`, `JobDefinitionConfigAttribute.TryGetAppliedConfig` and `JobMasterDefinitionIdAttribute.GetJobDefinitionId`. Startup uses it too; see "Cache scope" below.
  - **`TryGetConfig`'s static-`Config` reflection** is cached per definition type as well.
  - **Cache scope:**
    - **Hugo's call:** every type-attribute lookup goes through the helpers, startup included. That covers the validator (`TryGetConfig`, `GetJobDefinitionId`, `ValidateClusterIds`, the mixing and multiple-definition checks), `RecurringScheduleAttribute` discovery, `RecurringScheduleDefinitionCollection`'s id generation, `GetJobHandlerTypeFromId` and `JobMasterIocRegistrationAttribute` discovery.
    - Assembly-level lookups (`JobMasterApiAssemblyInfo`) aren't type attributes and are unchanged.
    - **Why:** the validator and runtime must resolve through the same code to stay in agreement. A plain-reflection copy is how they drift, as with the cluster-id case mismatch.
    - **Cost:** the AppDomain-wide scans add one entry per scanned type for the process lifetime. A no-match result now shares `Array.Empty<Attribute>()`, so each such entry is just its dictionary slot.
    - **Semantics:** the single-attribute call sites switched from `GetCustomAttribute<T>()` use attributes with `AllowMultiple = false` or a `!= null` check, so "first match" equals the old result.
  - **Measured on the real `Job.New(clusterId, handlerType)`** (Release, 200k calls, scratch benchmark against HEAD vs. the working tree):

    | Handler | before | cached |
    |:---|:---|:---|
    | classic attributes | 31.5 µs / 9.5 KB | 1.7 µs / 1.3 KB |
    | `JobDefinitionConfigAttribute` | 7.9 µs / 2.5 KB | 0.95 µs / 0.95 KB |
    | none | 2.2 µs / 1.5 KB | 0.9 µs / 0.95 KB |

    The remainder is the `Job` allocation itself.
  - **Semantics:**
    - The cache is keyed by (type, attribute type, inherit) and filled with the type-filtered `Attribute.GetCustomAttributes(type, attrType, inherit)`.
    - `JobUtil` reads with `inherit: true` (see "Breaking (attribute inheritance)") and takes the first match.
    - **Deliberate difference (Hugo's call):** `GetCachedAttribute` returns the first match instead of throwing `AmbiguousMatchException` like `GetCustomAttribute<T>()` did. The old throw ran on the per-job path and inside `GetJobHandlerTypeFromId`'s scan of every handler, so one handler with two `JobDefinitionConfigAttribute` subclasses would break lookup for all jobs. It also crashed `DefaultRuntimeValidatorSetup` mid-scan, through `GetJobDefinitionId` and the mixing check.
    - The "one definition attribute per handler" rule is now a startup validation error instead: `ValidateSingleDefinitionAttribute`. The mixing check also switched to the non-throwing `GetCachedAttributes<JobDefinitionConfigAttribute>().Any()`.
  - **Why keyed per attribute type,** not "all attributes per type": `GetCustomAttributes(inherit)` instantiates unrelated attributes.
    - `GetJobHandlerTypeFromId` scans every handler type, so one handler with a throwing attribute constructor anywhere in the AppDomain (e.g. a test handler's `[JobMasterMaxNumberOfRetries(11)]`) would break handler lookup for every job.
    - Guarded by `TypeAttributeCacheExtensionsTests.GetCachedAttribute_DoesNotInstantiateUnrelatedAttributes`.
  - **Sharing caveat:** cached attribute instances are shared, so they must never be mutated after reading. `JobMasterMetadataAttribute` has setters, but only for named attribute arguments, and nothing writes to them outside constructors.
  - 685/685 unit tests pass.

#### Fixed
- **Hardcoded defaults replaced with `JobMasterDefaults`** in `JobUtil.GetTimeout`/`GetMaxNumberOfRetries` and `Job.New(clusterId, JobDefinitionConfig, ...)`.
  - **Timeout:** the last-resort fallback was `TimeSpan.FromMinutes(5)`, while `JobMasterDefaults.DefaultJobTimeout` (which also initializes `ClusterConfigurationModel.DefaultJobTimeout`) is 1 minute. So a null `masterConfig` behaved differently from a freshly defaulted one. It only hits that path when `IMasterClusterConfigurationService.Get()` returns null; in normal scheduling the config is loaded and its `DefaultJobTimeout` wins.
  - **Retries:** the literal `3` became `JobMasterDefaults.MaxRetryCount`, which has the same value, so nothing changes.
  - **Tests:** the assertions that pinned 5 min / 3 in `JobUtilTests` and `JobTests` now reference `JobMasterDefaults`, and the two `JobUtilTests` methods were renamed `..._UsesJobMasterDefault`.
  - Spotted by Hugo.

#### Breaking
- **`clusterId` moved from last to right after the payload** (Hugo's call; it's an alpha, so documented instead of shimmed). Applies to:
  - every `Once*`/`Recurring*` overload in `IJobMasterScheduler` and the `TDefinition` overloads of `IJobMasterSchedulerAdvanced`, plus their explicit and implicit implementations in `JobMasterScheduler`;
  - the config `Recurring`/`RecurringAsync` overloads, which become `(config, expr, data, clusterId, startAfter, endBefore)`;
  - the `Recurring`/`RecurringAsync` extensions in `NaturalCronExprExtensions`, `TimeSpanIntervalCompiledExprExtensions`, `CronosExprExtensions` and `NCrontabExprExtensions`, including their forwarding calls.

  One canonical order for optional parameters everywhere (Hugo): `clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata`, with `startAfter`/`endBefore` after them where present. As a result:
  - `JobDefinitionConfig` becomes `(jobDefinitionId, clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata)`, with the property order matching.
  - `RecurringScheduleDefinitionCollection.Add` (4 overloads) and the 4 extension `Add<Th>` methods move `metadata` before `startAfter`/`endBefore`, including forwarding calls, crefs and `<param>` order.
  - The scheduler methods already matched.
  - Internal constructors and factories (`Job.New`, `StaticRecurringScheduleDefinition`, the private `NewJob`/`NewRecurSchedule`) were left alone.

  Every moved option swapped places with one of a different type, so a non-null positional option gets a compile error. **Exception (found in review, accepted by Hugo):**
  - **What breaks:** both date parameters moved one slot right, because `clusterId` was inserted before them (scheduler `Recurring*`, extensions, Advanced) or `metadata` moved ahead of them (collection `Add`/`Add<Th>`). An old positional call that passes `null` for `startAfter` and a date for `endBefore`, e.g. `Recurring(config, expr, data, null, end)` or `Add<H>(expr, null, null, null, null, null, end)`, still compiles, but binds `startAfter = end`, `endBefore = null`. The schedule stays idle until the intended end, then runs forever.
  - **The rejected fix:** putting the dates before `metadata` would have restored their old positions everywhere except the config `Recurring` overload.
  - **Hugo's call:** keep the canonical order. There are no known external users yet, so the risk is accepted and documented in `ChangeLog.md`. No call site in this repo or the doc examples passes the dates positionally.
  - **A `startAfter >= endBefore` check wouldn't catch it,** because the swapped call leaves `endBefore` null.
  - **Not moved:** the config `Once*` overloads already ended in `(msgData, clusterId)`. `Cancel*`/`Reschedule*` take `clusterId` as their only optional parameter.
  - **Placement:** after the payload, not before it (Hugo's choice between the two), so the common positional `OnceNowAsync<T>(msg)` keeps compiling.
  - **Misbinding:** the slot `clusterId` took was previously `JobMasterPriority?`, so a non-null positional option now fails to compile. The exception is the date pair: a `null` start plus a positional end date shifts into `startAfter` (see the exception note above).
  - **Docs:** XML `<param>` order and every `cref` signature were updated to match.
  - **Verification:** solution plus all target apps build with 0 errors, and nothing in the repo needed a call-site change (every caller uses named arguments). 676/676 unit tests pass.
  - `tests/TargetTestClusterIdApp` is in `JobMaster.slnx` under `tests`, alongside the other target apps.

#### Added
- **Cluster id via attribute / `JobDefinitionConfig`** (Plan0.0.12Alpha item 1). The resolution order matches the other job settings: explicit → applied config → individual attribute → default.
  - **New public API:** `JobMasterClusterIdAttribute` (`Abstractions\Models\Attributes\`), and `JobDefinitionConfig.ClusterId`, as the **first** optional constructor parameter: `(jobDefinitionId, clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata)`. This is breaking for positional callers; see "Breaking" above.
  - **`JobUtil.GetClusterId(Type, string?)`:** explicit → `JobDefinitionConfigAttribute.TryGetAppliedConfig(t)?.ClusterId` → `[JobMasterClusterId]`. It returns `null` instead of the default cluster, like `GetWorkerLane`, because each caller has its own default. The scheduler uses `JobMasterClusterConnectionConfig.Default`, while the static-recurring collection uses the `defaultClusterId` it was constructed with.
  - **`JobMasterScheduler`:**
    - The cluster is resolved once, in `NewJob`/`NewJob<T>`/`NewRecurSchedule`/`NewRecurSchedule<T>`. The `<T>` overloads use `GetClusterId(typeof(T), clusterId)`; the config overloads use `clusterId ?? config.ClusterId`.
    - `EnsureCanSave(...)` lost its `string? clusterId` parameter and now reads the resolved `ClusterId` from the raw model.
    - Bug this avoids: the old signature re-resolved the raw argument, so with an attribute cluster it would have checked disabled priorities and the scheduler component against the **default** cluster while saving to the attribute cluster. `JobMasterSchedulerTests.OnceNow_WhenAttributeClusterHasPriorityDisabled_ValidatesAgainstAttributeCluster` guards it.
    - `ApplyOverrides` now carries `config.ClusterId` through when it rebuilds the config for per-call overrides.
  - **Static recurring:** the cluster has to be resolved at registration, because the schedule itself is stored on that cluster. (The static worker lane is resolved at registration too; see "Static worker lane resolved at registration" below.)
    - `StaticRecurringSchedulesProfileInfo.ClusterId` is now `string?`, with blank normalized to `null`. `null` means "the profile declared none". `IsValid` only checks the format when a value is set. Hugo chose this over a separate `HasExplicitClusterId` flag.
    - `RecurringScheduleDefinitionCollection.Add(Type, ...)` resolves `ToConfiguredClusterId(JobUtil.GetClusterId(handlerType, profile.ClusterId) ?? defaultClusterId)`, giving profile → handler → default, normalized to the configured casing. That value is passed into `GenerateUniqueId`, which is prefixed with the cluster id, and into `EnsureUnique`. Neither re-derives it from the profile any more.
    - `JobMasterRuntime.BootstrapStaticRecurringSchedules` now passes the raw profile `ClusterId`, plus the global default, to the collection. The synthesized `[...Schedule]`-attribute profiles pass `clusterId: null`, so handler attributes are respected there too; before, they were hard-wired to the default cluster.
    - One profile can now span several clusters, so the disabled-priority check and the upsert loop iterate over all definitions grouped by `def.ClusterId` instead of by `cfg.info.ClusterId`.
  - **`DefaultRuntimeValidatorSetup`:**
    - `JobMasterClusterIdAttribute` was added to the "don't mix with `JobDefinitionConfigAttribute`" check.
    - New `internal static ValidateClusterIds(handlerTypes, staticJobDefinitionConfigTypes, configuredClusterIds)` (case-insensitive) covers handler-resolved cluster ids and every `IStaticJobDefinitionConfig` type's `Config.ClusterId`, including publisher-only definitions (Hugo's call).
    - It is a static helper so it can be unit-tested, because `ValidateAsync` scans every loaded assembly, and the unit-test assembly deliberately contains rule-breaking handlers.
    - `GetConfig` can't throw there, because a type missing `Config` already returns early further up.
    - New `internal static ValidateStaticProfileClusterIds(profileTypes, configuredClusterIds)` checks each `IStaticRecurringSchedulesProfile`'s static `ClusterId`. Profiles are discovered the same way as `BootstrapStaticRecurringSchedules`; a blank or unset `ClusterId` is valid.
      - The gap predates this PR (Hugo spotted it). An unknown profile `ClusterId` passed `info.IsValid`, which only checks the format, and the disabled-priority check skipped it via `SingleOrDefault` → `null`.
      - It then threw `KeyNotFoundException` from `JobMasterClusterAwareComponentFactories.GetFactory` in the upsert loop. That loop runs in `StartAsync` **after** `worker.StartAsync()`, so the workers kept running, `Started` stayed `false`, and the profile's schedules were never registered.
      - The tests use plain types with the same static members rather than real profile implementations, so the runtime's assembly-wide profile discovery never picks them up.
  - **Not changed (decided):** `CancelJob`/`Reschedule`/`CancelRecurring` still fall back to the default cluster. They only receive an id, so there is no handler type to look up. This is documented in the `IJobMasterScheduler` XML docs. The `clusterId` param docs on the scheduling methods, on `IJobMasterSchedulerAdvanced`, and on `IStaticRecurringSchedulesProfile.ClusterId` were updated to the new precedence.
  - **Static worker lane resolved at registration** (Hugo's change, for consistency with cluster id). `RecurringScheduleDefinitionCollection.Add` now stores `JobUtil.GetWorkerLane(handlerType, profile.WorkerLane)` (profile → handler config/attribute → none) instead of `profile.WorkerLane` alone.
    - **End result unchanged:** occurrences used to resolve the handler lane per occurrence through `Job.FromRecurringSchedule` → `GetWorkerLane(handler, schedule.WorkerLane)` and now just get the stored lane.
    - **But the stored static schedule now shows its real lane** in the API and dashboard.
    - **Nothing is lost:** static schedules are upserted every startup (`RecurringScheduleRawModel.UpdateStaticFromDefinition` sets `WorkerLane`), so a changed handler attribute still takes effect on the next deploy.
    - **Dynamic `RecurringAsync` schedules are unchanged** and still resolve the lane per occurrence.
    - Covered by 4 new `RecurringScheduleDefinitionCollectionTests`.
  - **Tests:**
    - `JobUtilTests`: `GetClusterId` for each precedence case.
    - `JobMasterSchedulerTests`: jobs sync/async, dynamic recurring, Advanced `TDefinition` and config-object overloads, override preservation, and resolved-cluster validation.
    - `RecurringScheduleDefinitionCollectionTests`: profile wins, handler attribute, definition config, default, and one profile spanning clusters.
    - New `DefaultRuntimeValidatorSetupTests`.
    - 676/676 unit tests pass.
    - New scenario test `ClusterIdTest/PostgresPure` with its own `tests/TargetTestClusterIdApp`. A separate app is needed because a cluster id on a handler, definition or profile that isn't configured fails startup validation, so these handlers can't live in the shared schedule or recurring apps.
      - One container runs a default and a target standalone cluster. These paths pass no `clusterId` and must reach the target cluster: one-off via `[JobMasterClusterId]`, one-off via an Advanced definition's `Config.ClusterId`, static recurring via `[JobMasterClusterId]` + `[TimeSpanIntervalSchedule]`, and static recurring via a profile's `ClusterId`. A plain handler is the control and must reach the default cluster.
      - Each path is checked two ways: the `JobContext.ClusterId` the handler recorded (`ExecutionRecord` gained an optional `ClusterId`), and the API (jobs and schedules on the expected cluster, none on the other).
      - Passes. It also fails as expected when `JobUtil.GetClusterId` is mutated to ignore the attribute and definition.

### JobMaster 0.0.11-alpha.3
#### Added
- **`IsAlive` query filter on Hosts** (`JobMaster.Api`) — `ApiHostCriteria.cs` gained `public bool? IsAlive { get; set; }`; `HostsEndpoints.cs`'s `ListHostsAsync`/`CountHostsAsync` both gained `if (criteria.IsAlive.HasValue) hosts = hosts.Where(h => h.IsAlive() == criteria.IsAlive.Value).ToList();` right after `service.QueryAllAsync()`, mirroring `WorkersEndpoints.cs`'s existing `IsAlive` handling on `/workers`/`/workers/count` exactly (same in-memory-filter-after-fetch shape, since `IsAlive()` is a computed property derived from heartbeat data merged at read time — not a persisted column any repository could push a `WHERE` filter down to). Added purely to let `JobMaster.Dashboard`'s Overview page fetch a real offline count instead of a hardcoded `0` (see below).

#### Fixed
- **`CleanupDeadHostsRunner` was fully implemented and unit-tested but never started** (`JobMaster.Sdk.Background.JobMasterBackgroundAgentWorker`) — its class file (`Sdk\Background\Runners\CleanupDeadHostsRunner.cs`) correctly deletes hosts whose `LastHeartbeat` is older than a 5-minute threshold, and `Tests\JobMaster.UnitTests\Background\Runners\CleanupDeadHostsRunnerTests.cs` (5 tests) passes exercising it directly — but nothing in `JobMasterBackgroundAgentWorker.cs` ever called `new CleanupDeadHostsRunner(this)`, unlike its siblings `CleanupDeadWorkerRunner`/`CleanupDeadAgentConnectionsRunner`, both of which are `new`'d and started inside `LoadCoordinatorRunnersAsync`. Found while investigating a live sandbox dashboard reporting most hosts as permanently offline with no corresponding cleanup ever happening. Fixed by adding the same `new CleanupDeadHostsRunner(this); await cleanupDeadHostsRunner.StartAsync();` pair into `LoadCoordinatorRunnersAsync`, right after `cleanupDeadAgentConnectionsRunner`. Considered also adding it to `LoadArchivedRunnersAsync` (which still runs `StartCommonHeartbeatRunnersAsync`, registering a host for whatever process performs archived-cluster maintenance) but reverted that half after Hugo pointed out an archived cluster's maintenance process being host-tracked at all wasn't what the reported bug was about — left as a separate, unresolved question for later, not folded into this fix.

- ⚠️ **`GenericRecordSqlUtil.LinearListToDomain` (`JobMaster.SqlBase`): a `DateTime` value read back from a `timestamp without time zone` / `datetime` column drifted further into the future on every read-modify-write cycle, eventually making a host look permanently "alive" no matter how long its process had been dead** — root cause: Postgres's (and MySQL's/SQL Server's) "no time zone" column types don't store a UTC offset, so ADO.NET providers (confirmed directly against Npgsql 10.0.1) hand a value back with `DateTime.Kind == Unspecified`, even though everything is written through `MapToSqlEntry`'s `DateTime.SpecifyKind(dt, DateTimeKind.Utc)` as UTC. `GenericRecordEntry.FromStorageObject`'s existing DateTime branch, `dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime()`, took the second branch on every SQL-sourced read — and `DateTime.ToUniversalTime()`'s documented behavior for `Unspecified` is to treat the value as **local time** and convert it by subtracting the local UTC offset, silently reinterpreting an already-UTC value as if it were local. A single misread would just be a constant, harmless-looking offset; what actually happened was worse, because `MasterHostService.UpdateStatsAsync` (called every 5s by `KeepAliveHostRunner`) reads a host's full record back, updates a few unrelated stats fields, and re-serializes and upserts the **entire object including the now-shifted `CreatedAt` unchanged** — so each cycle read the previous cycle's already-wrong value and shifted it again, compounding indefinitely for as long as the process lived. Over the ~5 days a local sandbox instance had been running on and off, this produced host records with `CreatedAt`/`LastHeartbeat` drifted 4 to 49 days into the future (varying per record, by however many update cycles each one had accumulated before its process died) — and since `HostModel.IsAlive()` (`LastHeartbeat > Now - threshold`) and `CleanupDeadHostsRunner`'s own dead-check (`LastHeartbeat < Now - 5min`) both compare against "now," a timestamp stuck in the future satisfies neither condition, ever, making the affected host immortal to any cleanup mechanism until real time eventually catches up to the fake date.
  - **Isolated repro chain used to pin this down** (all against a real local Postgres via docker-compose, not mocked): (1) a from-scratch Dapper+Npgsql insert/read of a UTC-kind `DateTime` into a `timestamp without time zone` column round-tripped cleanly (`Kind` becomes `Unspecified` on read, value unchanged) — ruled out raw ADO.NET/Npgsql behavior; (2) `GenericRecordEntry.Create`/`ToObject<T>()` round-tripped cleanly in-memory — ruled out the reflection-based storage-object conversion in isolation; (3) `DeepCloneViaGenericEntry` on a `List<T>` (the code path `JobMasterInMemoryCache` runs on every cache read/write) also round-tripped cleanly — ruled out the cache-cloning path. What finally caught it live: temporary `Console.WriteLine` instrumentation at every step of `RegisterNewHostAsync`/`UpdateStatsAsync`/the Postgres provider's insert and upsert SQL (all removed before this fix shipped) showed the write path was correct at every single step, including a re-`SELECT` of the just-written value inside the same transaction — but the **next** `UpdateStatsAsync` tick's read-back of that exact same value showed it exactly +3 hours later (a delta matching this machine's local UTC offset), repeating every ~5s tick thereafter with the date eventually rolling forward past midnight.
  - **Fix location, deliberately not in `GenericRecordEntry.FromStorageObject`**: the fix was first written there (`dt.Kind == DateTimeKind.Utc ? dt : DateTime.SpecifyKind(dt, DateTimeKind.Utc)`, replacing `.ToUniversalTime()`) and verified working end-to-end, but reverted at Hugo's request — that method is fully generic (de)serialization code shared by every storage backend and by the in-memory cache-clone path above, none of which know or care that this specific quirk is a SQL-column-type artifact; baking the assumption in there risks masking a genuinely different Kind-handling bug in some future non-SQL caller. Moved instead into `GenericRecordSqlUtil.LinearListToDomain` (`JobMaster.SqlBase\Scripts\GenericRecordSqlUtil.cs`) — the single choke point all four SQL read methods (`Get`/`GetAsync`/`Query`/`QueryAsync` in `SqlMasterGenericRecordRepository.cs`) funnel through, shared by the Postgres/MySQL/SQL Server providers alike, and the exact place where "this data just came off a `timestamp`/`datetime` column with no offset" is actually known. Before grouping the raw linear rows by `RecordUniqueId`, each row's `CreatedAt`/`ExpiresAt`/`ValueDateTime` is re-labeled `DateTime.SpecifyKind(..., DateTimeKind.Utc)` — by the time a value reaches `FromStorageObject` downstream, it already carries `Kind.Utc`, so that method's original, untouched `dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime()` takes its first branch and needs no change at all. Verified against the exact same live-instrumented scenario after relocating the fix: `createdAt` held perfectly stable across multiple heartbeat ticks, both immediately and 15s+ later.
  - Existing host rows already corrupted by this (in the live sandbox and presumably any long-running real deployment) are not self-healing from this fix alone — their `LastHeartbeat` is stuck in the future and no runner will ever consider them dead. Cleaned up locally with a one-off SQL delete (`jm_generic_record_entry_topology`/`_value_topology` rows for `group_id = 'Host'`, excluding the currently-alive host's `record_unique_id`); the same class of cleanup will be needed against any real database that ran an affected version, called out in the user-facing `ChangeLog.md` entry.
  - Full 643/643 unit test suite passing both before and after the fix relocation.

### JobMaster.Dashboard 0.0.6-alpha.2
#### Added
- **"Coordinator Mode" row on the Overview's Workers Online card** (`src\dashboard\src\routes\[[base]]\[cluster]\dashboard\+page.svelte`) — `metrics.workers` gained a `coordinatorMode` field, computed the same way as the existing `executionMode`/`drainingMode`/`fullMode` fields (`workerModes.filter((m) => m === WorkerMode.Coordinator).length`), with a matching row added to the card's breakdown list linking to `/workers?modes=Coordinator`. The total (`onlineTotal`) already counted Coordinator-mode workers via `onlineWorkers.length`; only the breakdown row was missing, so the total could legitimately exceed the sum of the visible rows whenever a Coordinator worker was online.
- **Failed Jobs card is now a link** — wrapped the count in an `<a>` to `/jobs?statuses={Failed}&scheduledAt=rel:hour:-{lastHours}:`, matching the click-through pattern already used by every other Overview card. The `scheduledAt` value deliberately leaves the upper bound empty (`rel:hour:-N:` rather than `rel:hour:-N:0`) to match the underlying count query, which only applies a `ScheduledFrom` lower bound with no `ScheduledTo` ceiling.
- **Upcoming Execution status links now carry `scheduledAt=rel:min:0:{settings.nextMinutes}`** (new `upcomingJobsHref(status)` helper) instead of leaving `scheduledAt` unset — previously, since the links did include a `statuses` param, the Jobs page's own `hasUrlParams` check (`$page.url.search.length > 0`) saw a non-empty query string and skipped applying its own `DEFAULT_SCHEDULED_PARAM` (`rel:min:-60:60`) fallback, so the destination page ended up with `filterValues = {}` (no time filter at all) rather than either "no filter" or "the same window shown on the card" — neither of which matched what the KPI number represented. Now the link explicitly requests the same "next N minutes" window the card is labeled with.
- **Browser tab title** — previously no page ever set a `<title>` anywhere (`app.html` had no `<title>` tag at all, and no route used `<svelte:head>`), so the tab fell back to showing the raw URL. `src\routes\+layout.svelte` (the shared root layout every route renders through) gained a `pageTitle()` function and a top-level `<svelte:head><title>{pageTitle()}</title></svelte:head>`, computing `JobMaster | {RouteName}` (`routeTitles` lookup keyed by the first path segment after the cluster ID, from the existing `getPathAfterCluster()` helper — falls back to a capitalized raw segment for any unlisted route) once `config`/`isLoggedIn`/`currentCluster` are resolved, with distinct titles for the loading/sign-in/select-cluster states in between. `app.html` also gained a static `<title>JobMaster</title>` fallback (deliberately generic, not route-specific) for the brief pre-hydration window — this SPA has `export const ssr = false` (`routes\+layout.ts`), so `<svelte:head>` content only takes effect after JS hydrates; a route-specific fallback there risked flashing the wrong page name before the real route was known.

#### Fixed
- **Overview's "Offline" host count was hardcoded to `0`** (`src\dashboard\src\routes\[[base]]\[cluster]\dashboard\+page.svelte`) — the Hosts card's `refreshNow()` fetched only `/hosts/count` (the total) and set `hosts: { total: hostsCount, offline: 0 }` directly in the `Metrics` object, with no query for the offline subset at all — contrasted with the dedicated Hosts page (`hosts\+page.svelte`), which correctly derives `offlineCount` by fetching the full host list and filtering `host.isAlive === false` client-side. Fixed by adding a second `/hosts/count?IsAlive=false` call (using the new `IsAlive` filter added to `JobMaster.Api` above) and using its result instead of the literal `0`.

### JobMaster.Dashboard 0.0.6-alpha
#### Added
- **Inline consent link (markdown-lite bracket syntax)** — `Login.svelte`: `checkboxLabel` may now contain one `[bracketed]` word/phrase, e.g. `"I agree to how sign-in data is used. [Details]"`. New derived values (`consentLinkMatch = auth.oAuthConsentCheckboxLabel?.match(/\[([^\]]+)\]/)`, `consentLabelBefore`/`consentLabelLinkText`/`consentLabelAfter` split around the match, `hasInlineConsentLink = !!(consentLabelLinkText && auth.oAuthConsentDetailsText)`) drive a conditional render: when a match exists and `detailsText` is set, the checkbox's `<span class="label-text">` renders `{before}<button onclick={openConsentDetails}>{linkText}</button>{after}` styled `link link-primary link-hover` (colored like a real hyperlink, matching feedback that the original muted-gray trigger didn't read as clickable); otherwise it falls back to the plain label text plus the original separate trailing "View details" line. `openConsentDetails` calls `e.preventDefault(); e.stopPropagation();` before `showModal()` — necessary because the inline button sits inside the checkbox's own `<label>`, and a native `<label>` forwards any click within it to toggle the associated `<input>` unless prevented. Only the first bracket pair is honored (no nested/multiple link support). New `consentLabelPlainText` derived value strips the brackets (keeping the wrapped text) for contexts that show the label as inert text rather than re-parsing it — used for the details dialog's own `<h3>` title, which previously rendered the raw `[Details]` markup literally when this wasn't accounted for.
  - No backend/config changes — purely a frontend parsing convention on top of the existing `checkboxLabel` string already passed through `PublicAuthConfig.OAuthConsentCheckboxLabel`.
- **`OAuthUserIdentity.ConsentClaimKey` (const) and `IsConsent()` (method)** (`Configurations\Auth\OAuthUserIdentity.cs`) — `ConsentClaimKey = "jobmaster_consent"`, deliberately namespaced rather than a plain `"consent"` key since `Claims` is seeded from the IdP's own token/userinfo response first (`DashboardOAuthEndpoints.IdentityFromIdToken`/`IdentityFromUserInfo`) and an unprefixed key could collide with and silently overwrite a real claim the provider happens to return under that name. `IsConsent()` is a method, not a property (`public bool IsConsent() => Claims.TryGetValue(ConsentClaimKey, out var consent) && consent == "1";`) — Hugo's own edit, made directly in this file rather than by request, discovered mid-session when `jobmaster-sandbox`'s call site (`identity.IsConsent`, property syntax) failed to compile against the freshly repacked local build with `CS0023: Operator '!' cannot be applied to operand of type 'method group'`.
  - Where the claim is actually written: `DashboardOAuthEndpoints.cs`'s confirm handler (`POST {basePath}/oauth/confirm`) sets `identity.Claims[OAuthUserIdentity.ConsentClaimKey] = flowState.Consent ? "1" : "0";` after identity is resolved but before `identity.HttpContext = ctx;` — `flowState.Consent` (new `bool` field on `OAuthFlow\OAuthFlowState.cs`) is set at the *initiate* step (see enforcement entry below) and survives the redirect round-trip to the IdP and back via the existing flow-state storage, since the confirm request itself has no other way to know what the checkbox looked like at initiation time.
  - `jobmaster-sandbox`'s `OAuthUserRepository.RecordLoginAsync` (`src\JobMaster.SandboxWeb\Visitor\OAuthUserRepository.cs`) now opens with `if (!identity.IsConsent()) return;` — belt-and-suspenders alongside the server-side enforcement below, since a repository writing visitor data shouldn't trust an upstream guard it can't see. Simplified `consentedAt` to unconditionally `DateTime.UtcNow` as a result (every code path past the guard has confirmed consent). Separately fixed at Hugo's request: the upsert's `consent_at = COALESCE(...)` argument order was backwards for "first consent" semantics — it was preferring the *new* login's timestamp over the stored one, so `consent_at` tracked "most recent consented login" instead of "first ever consent"; flipped to `COALESCE(sandbox.oauth_user.consent_at, EXCLUDED.consent_at)` so the existing value always wins once set.
- **Server-side consent enforcement** (`DashboardOAuthEndpoints.cs`, `GET {basePath}/oauth/{id}`) — added `if (!string.IsNullOrEmpty(oauthConfig.ConsentCheckboxLabel) && !isConsent) return Results.BadRequest(new { error = "consent_required" });` before the flow starts. The frontend already disables the sign-in button until checked, but that's a UI courtesy, not a security boundary — a request that skips the frontend entirely (stale cached page, direct call, modified client) must not be able to start a login without consent when a gate is configured.

#### Fixed
- **Consent-gated login failed with "consent_required" even immediately after checking the box** — root cause: the endpoint bound the incoming flag as `[FromQuery] bool consent`, but `Login.svelte`'s `startOAuthLogin` sends it as `?consent=1`/`?consent=0` (matching the wire-format convention Hugo asked for), and ASP.NET Core's default model binder for `bool` only recognizes the literal strings `"true"`/`"false"` (`bool.TryParse("1")` returns `false`/fails) — so the parameter silently bound to its default `false` regardless of what was actually sent, and the brand-new enforcement check above then rejected every login unconditionally. Fixed by rebinding as `[FromQuery] string? consent` and comparing `consent == "1"` directly (`var isConsent = ...`), used both for the enforcement check and for `OAuthFlowState.Consent`. Found via live testing against the local sandbox (not a unit test) — Hugo reported "Failed to start login (400)" after the enforcement change shipped.

### JobMaster.Dashboard 0.0.5-alpha
#### Added
- **OAuth login consent gate** — `IJobMasterDashboardOAuthSelector.WithConsentText(string checkboxLabel, string? detailsText = null)` (`Ioc\Selectors\Auth\JobMasterDashboardOAuthSelector.cs`) sets `OAuthAuthConfig.ConsentCheckboxLabel`/`ConsentDetailsText`, mapped through `DashboardPublicConfigConvertUtil.ToPublicAuth` onto `PublicAuthConfig.OAuthConsentCheckboxLabel`/`OAuthConsentDetailsText` (`Configurations\Public\`). Frontend (`src\dashboard\src\lib\components\Login.svelte`): every OAuth provider button's `disabled` binds to `auth.oAuthConsentCheckboxLabel ? !consentChecked : false`; an optional `detailsText` renders a "View details" button opening a `<dialog>`. Consent persistence: `djb2Hash(checkboxLabel + (detailsText ?? ""))` (change-detection only, not a security hash — see the function's own comment) forms a `localStorage` key `jobmaster_oauth_consent_{hash}`, read once at mount (`consentRemembered`) so a returning visitor with a matching stored value never sees the gate at all; editing either string changes the hash and silently invalidates every prior consent, avoiding a separate version number to remember to bump. `hasStoredConsent` fails safe (re-shows the gate) if `localStorage` throws (private browsing / blocked storage).
  - Superseded an existing but never-shipped `WithNoticeText(string text)` (passive, non-blocking notice) — removed from the selector/interface, `OAuthAuthConfig.NoticeText`, `PublicAuthConfig.OAuthNoticeText`, the `DashboardPublicConfigConvertUtil` mapping, the frontend's `job-master-config-util.ts` type, and `Login.svelte`'s notice-only `{:else if}` branch, all in the same change — confirmed with Hugo there was no reason to keep both once the checkbox gate existed, since the gate is strictly the safer default (a passive notice is easy to miss/ignore) and nothing outside this alpha had shipped against `WithNoticeText` yet.
  - Consumed by `jobmaster-sandbox` (`src\JobMaster.SandboxWeb\Program.cs`, `dashboard.ConfigOAuth()...WithConsentText(...)`) ahead of a real `0.0.5-alpha` publish — see that repo's `nuget.config` for the local-feed pointer this relies on (`C:\Users\hugo8\RiderProjects\jobmaster-net\artifacts\nupkg`, packed via `misc\scripts-utils\pack-local.sh`/`pack-local.ps1` or a direct `dotnet pack ... -o artifacts/nupkg` — the NuGet global-packages cache entry for the exact version must be cleared, e.g. `rm -rf ~/.nuget/packages/jobmaster.dashboard`, since restore won't otherwise pick up a repack at an already-cached version).
  - Docs: `jobmaster-doc\docs\monitoring\dashboard\configuration.md`, new "Consent gate" subsection under "OAuth / SSO", plus a row in the existing group-level options table.

#### Fixed
- **Job/recurring-schedule "Log Detail" modal showed a message truncated to ~100 characters instead of the full exception** — root cause was on the frontend, not the API: `src\dashboard\src\routes\[[base]]\[cluster]\jobs\[id]\+page.svelte` and the `recurring-schedules\[id]` equivalent set `selectedLogDetail = log` directly from the row already fetched by the page's list call (`GET {basePath}/logs`), and that list endpoint deliberately truncates (`LogsEndpoints.cs`: `apiLogItem.CutMessage()`, `ApiLogItem.CutMessage()` — `Message = Message.Substring(0, 100) + "..."` when over 100 chars) to reduce payload size under high-volume logging. The single-item endpoint (`GET {basePath}/logs/{id}` → `LogsEndpoints.GetLogAsync`) already returned the untruncated `Message` (built in `JobMasterLogger.Log`, `item.Message += $"{Environment.NewLine}Exception:{Environment.NewLine}{exception}"`) — it just wasn't being called from the modal.
  - Fix: both pages gained an `openLogDetail(log: LogEntry)` function — opens the modal immediately with the (possibly truncated) row for instant feedback, then fetches `GET {basePath}/logs/{id}` and replaces `selectedLogDetail` with the full result on success, silently keeping the truncated fallback on any error (network failure, missing `log.id`, etc.). Two TypeScript narrowing issues surfaced while wiring this up, both fixed by capturing values into local `const`s before the `await` points that were invalidating TS's control-flow narrowing: `const logId = log.id; if (!logId) return;` (narrowing an object property across an `await` isn't trusted by TS) and `const cid = clusterId(); if (!cid) return;` (the existing `refreshNow()` function guards this the same way with `if (!cid || !jid) return;`, which this new function had initially omitted).
  - Verified end-to-end against a real failure (not just `svelte-check`): rebuilt the dashboard (`npm run build`), repacked `JobMaster.Dashboard` to the local feed, restarted `jobmaster-sandbox`'s `JobMaster.SandboxWeb` against it, found the real `ChargebackDisputeInvestigation` failure log from `jm_log` (payment-processor-cluster Postgres) that originally surfaced this bug, and drove the actual dashboard UI with Playwright (reusing an already-cached Chromium binary at `%LOCALAPPDATA%\ms-playwright\chromium-1228`, since the installed `playwright` npm version expected a newer revision) — signed in via the dashboard's own server-side credential-retention endpoints (`POST {basePath}/credentials/open-session` + `POST {basePath}/credentials/jm_credentials`) with a locally-minted JWT (HS256, signed with an explicit `JWT_SIGNING_KEY` env var so the signature could be reproduced with `openssl dgst -mac HMAC`) rather than a real GitHub OAuth round-trip. Confirmed the modal's `<pre>` content grew from the list endpoint's 103-character truncated string to the single-item endpoint's full 926-character message with stack trace.
  - Small related UI polish in the same pass: the consent gate's "View details" link (`Login.svelte`) was left-aligned (`pl-1`) under the checkbox row; changed to `mx-auto block w-fit` so it renders centered.

### JobMaster.Cronos / JobMaster.NCrontab 0.0.1-alpha
#### Added
- **Two new satellite recurrence-provider packages: `JobMaster.Cronos` (`src\Providers\JobMaster.Cronos`) and `JobMaster.NCrontab` (`src\Providers\JobMaster.NCrontab`)** — standard cron syntax (5-field, or 6-field with seconds) for recurring schedules, as an alternative to `NaturalCron`'s DSL. Each package follows the same shape: `<Name>ExprCompiler : IRecurrenceExprCompiler` (`TypeId = "Cronos"`/`"NCrontab"`), `<Name>CompiledExpr : IRecurrenceCompiledExpr`, `<Name>ScheduleAttribute : RecurringScheduleAttribute`, `<Name>ExprExtensions` (string-based `RecurringAsync`/`Recurring`/`Add<Th>` convenience overloads), and an `AddJobMaster<Name>()` `IServiceCollection` extension. Namespace matches each package's `PackageId` (`JobMaster.Cronos`/`JobMaster.NCrontab`), consistent with every other satellite Provider package (`JobMaster.SqlServer`, etc.), not the core's nested `JobMaster.RecurrenceExpressions.X` convention used by the in-core `NaturalCron`/`TimeSpanInterval` compilers.
  - **Deliberately satellite packages, not folded into core `JobMaster`**: unlike `NaturalCron`/`TimeSpanInterval`, which live inside `src\JobMaster\RecurrenceExpressions\` and get free reflection-based auto-registration via `RecurrenceCompilerFactory.AutoRegister()` (which only scans `typeof(IRecurrenceExprCompiler).Assembly`, i.e. `JobMaster.dll` itself). Since Cronos/NCrontab ship as separate assemblies, they are **not** auto-discovered — each package's `AddJobMasterCronos()`/`AddJobMasterNCrontab()` extension calls `RecurrenceCompilerFactory.RegisterCompiler(new XExprCompiler())` explicitly, and must run before `AddJobMasterCluster`, matching the pre-existing "Custom Recurrence Engines" pattern already documented in `jobmaster-doc` (these are effectively first-party examples of that same mechanism, not a special case).
  - **Versioned independently from core JobMaster**: both packages start at their own `0.0.1-alpha` (`VersionPrefix`/`VersionSuffix` overridden per-csproj, shadowing the repo-wide `Directory.Build.props` value every other package currently shares) rather than inheriting JobMaster's `0.0.11-alpha.2` release number — a brand-new package's first release shouldn't jump to an unrelated package's version history. Their own `PackageReference` to core `JobMaster` still correctly resolves via `$(JobMasterPackageVersion)` (computed once in `Directory.Build.props`, before the per-project override takes effect), so the dependency version is unaffected by the override.
  - **`GetNextOccurrence(DateTime dateTime, string ianaTimeZoneId)` contract, traced from its only caller** (`RecurringSchedulePlanner.PlanNextDates`, `src\JobMaster\Sdk\Services\RecurringSchedulePlanner.cs:241-247`): the caller already converts UTC → wall-clock (`DateTimeKind.Unspecified`) in the target IANA tz before calling, and converts the wall-clock result back to UTC after — so an implementation must ignore `ianaTimeZoneId` and treat `dateTime` as plain wall-clock field-matching input, exactly like `TimeSpanIntervalCompiledExpr` already does.
    - **Cronos-specific**: both public `GetNextOccurrence` overloads on `Cronos.CronExpression` assert `Kind == DateTimeKind.Utc` and throw otherwise, but the planner hands us `Unspecified` — `CronosCompiledExpr.GetNextOccurrence` relabels (`DateTime.SpecifyKind`, not a real conversion) the wall-clock value to `Utc` before calling Cronos's simple `GetNextOccurrence(DateTime)` overload (deliberately not the `TimeZoneInfo` overload, which would double-apply tz math since the planner already localized it), then relabels the result back to `Unspecified`.
    - **NCrontab-specific**: `CrontabSchedule.GetNextOccurrence(DateTime)` has no `Kind` requirement and is internally already bounded/safe — verified it's implemented as `GetNextOccurrence(baseTime, DateTime.MaxValue)`, which returns `DateTime.MaxValue` itself (not an exception) when no occurrence is found before that bound. `NCrontabCompiledExpr.GetNextOccurrence` calls the 1-arg overload directly and maps `result == DateTime.MaxValue` to `null`.
  - **Format auto-detection**: `IRecurrenceExprCompiler.TryCompile(string)`/`Compile(string)` have no room for an explicit format/options parameter (shared interface with the generic `expressionTypeId + string` scheduling path), so both compilers detect 5-field vs. 6-field(seconds) by counting whitespace-separated tokens in the expression (6 → seconds precision: `CronFormat.IncludeSeconds` for Cronos, `ParseOptions.IncludingSeconds = true` for NCrontab).
  - **Standard cron is wall-clock grid-aligned, unlike `NaturalCron`'s `every N minutes`/`TimeSpanInterval`, both of which are cursor-relative (`next = base + interval`)** — `*/6 * * * *` fires at the next `:00/:06/:12/.../:54` mark strictly after the base time, not `base + 6min`. Caught this first via a failing unit test (`PlanNextDates_WithCronos_BaseDateTimeBeyondHorizon_...` initially asserted `baseDateTime + interval`, off by up to the full interval against the real grid-aligned result) before it could also make the scenario-test extension below flaky.
  - **Package versions**: `Cronos` `0.13.0`, `NCrontab` `3.4.0` (both verified via the NuGet API to support `net8.0` and `netstandard2.0`, matching the solution-wide `TargetFrameworks` convention).
- **Unit test coverage** (`Tests\JobMaster.UnitTests`): `CronosScheduleAttribute_ExposesExpressionAndTypeId`/`NCrontabScheduleAttribute_ExposesExpressionAndTypeId` (added to the existing `RecurringScheduleAttributeTests.cs`); new `RecurrenceExpressions\CronosExprCompilerTests.cs`/`NCrontabExprCompilerTests.cs` (`TryCompile`/`Compile` validity, format auto-detection, `GetNextOccurrence` correctness, confirming `ianaTimeZoneId` is ignored); and 8 new `PlanNextDates_With{Cronos,NCrontab}_*` cases in `RecurringSchedulePlannerTests.cs` mirroring the existing `NaturalCron`/`TimeSpanInterval` groups — these are the ones that actually exercise the UTC↔wall-clock conversion through the real planner, including the Cronos `DateTimeKind` relabeling. 24 new tests total; full suite (642/642) passing.
- **Scenario test coverage**: `TargetTestRecurringApp` gained `StaticCronosProfile.cs`/`StaticNCrontabProfile.cs` (mirroring `StaticNaturalCronProfile.cs`) and 2 new `ProjectReference`s, plus `AddJobMasterCronos()`/`AddJobMasterNCrontab()` calls in `Program.cs` before its `AddJobMasterCluster` loop. `RecurringScheduleTestPhase1EmulatorBase.cs` (the shared base already run against 5 provider/transport variants) gained 2 new static-only combos.
  - **New `Combo.ChecksFirstFiringTiming` flag (default `true`)**: the existing per-combo assertions ("nothing fired within `ImmediateCheckDelay`=20s of creation", "first execution lands within ±1min of `CreatedAt + Interval`") assume cursor-relative cadence, which doesn't hold for grid-aligned cron — a grid-aligned schedule's first firing can land anywhere in `(CreatedAt, CreatedAt+Interval]`, occasionally even within the 20s immediate-check window by chance. The 2 new Cronos/NCrontab combos set `ChecksFirstFiringTiming: false` to skip just those two assertions, keeping the ones that remain valid for grid-aligned cron regardless (fires ≥2 times, no duplicate job IDs, consecutive firings spaced ~`Interval` apart once started).
  - **Deliberately no dynamic-registration combo added for either package** — the generic `expressionTypeId + string` dynamic path is already proven by the existing `TimeSpanInterval`/`NaturalCron` dynamic combos; a dynamic Cronos/NCrontab combo would just duplicate already-proven registration mechanics without adding real coverage.
  - Verified end-to-end: `RecurringScheduleTest.PostgresPure.PostgresPureTests.RunAllPhases` passes with the full 8-combo matrix (19m42s test time, 26.1min incl. container/image build). Not yet run against the other 4 provider/transport variants (`MySqlPure`, `PostgresNats`, `RavenDbPure`, `SqlServerPure`) — same shared base class, so expected to behave identically, but not independently confirmed.
- **Docs**: `jobmaster-doc\docs\scheduling\recurring-schedule.md` updated — new "Cronos & NCrontab" section, `## Providers` list entries, and a cross-reference from the "Custom Recurrence Engines" info box. Presents both packages as equally-valid options without recommending one over the other, per explicit request.

### JobMaster.Dashboard 0.0.4-alpha.3
#### Fixed
- **`DashboardAuthRetentionType.Custom` resolved to `"none"` instead of `"server"` in the public config** (`Configurations\Public\DashboardPublicConfigConvertUtil.cs`): the auth-retention `switch` handled `ServerSideInMemory`/`ServerSideDistributed` explicitly (`=> "server"`) but had no arm for `Custom`, so it fell through to the `_ => "none"` default — the frontend then treated the session as client-only (no server round-trip) even when `dashboard.ConfigureAuthRetention().UseCustom<T>()` had wired up a real `IJobMasterAuthRetentionStorage`. Found while building a demo app (jobmaster-sandbox) with a Postgres-backed `IJobMasterAuthRetentionStorage`. Fixed by adding `DashboardAuthRetentionType.Custom => "server"` alongside the two existing server-side arms. Packed and consumed locally (`0.0.4-alpha.3-local1`) against jobmaster-sandbox to confirm the fix before bumping to this published version.

### 0.0.11-alpha
#### Added
- **`JobDefinitionConfig`/`JobDefinitionConfigAttribute`/`IJobMasterSchedulerAdvanced` — publisher/consumer separation for scheduling** (`JobMaster.Abstractions`): lets a publisher schedule a job by referencing only a small shared definition — a `JobDefinitionConfig` (id + config) or a `JobDefinitionConfigAttribute` subclass that carries one — without ever referencing the handler's own assembly. Covers one-time jobs (`OnceNow`/`OnceAt`/`OnceAfter` + `*Async`) and dynamic recurring jobs (`Recurring`/`RecurringAsync`, both expression styles); static schedules got their own, separate attribute-based path instead (see the `RecurringScheduleAttribute` entry below) rather than extending `RecurringScheduleDefinitionCollection.Add<Th>()`'s config-object surface directly.
  - `IJobMasterSchedulerAdvanced` is also now registered directly in DI (`JobMaster\Sdk\ClusterIocRegistration.cs`, `JobMaster\Sdk\Ioc\Setup\ClusterConfigBuilder.cs` — all 4 existing `IJobMasterScheduler` registration sites, main + per-cluster service collections) via `BootstrapBlueprintDefinitions.JobMasterScheduler!.Advanced` (not a cast to the concrete `JobMasterScheduler` type, so it stays correct regardless of the `IJobMasterScheduler` implementation) — a consumer that only needs the `Advanced` surface can inject `IJobMasterSchedulerAdvanced` directly instead of going through `IJobMasterScheduler.Advanced`.
  - ⚠️ **Breaking change, confirmed acceptable**: `Advanced` was added as a non-defaulted member directly on the public `IJobMasterScheduler` interface (`JobMaster\Abstractions\IJobMasterScheduler.cs`), not just on `JobMasterScheduler`/`JobMasterSchedulerClusterAware`. Any external hand-written class implementing `IJobMasterScheduler` directly (not a `Mock<IJobMasterScheduler>` or similar dynamic proxy, which needs no changes) fails to compile (`CS0535`) until it adds an `Advanced` implementation. Documented in `ChangeLog.md`; accepted as low-blast-radius since the interface is designed to be consumed via DI, not hand-implemented.
  - **`JobDefinitionConfig`** (`JobMaster\Abstractions\JobDefinitionConfig.cs`): not sealed (deliberately — lets a user derive their own subclass carrying extra fields, e.g. a `PaymentJobDefinitionConfig` with a `CardType` property). `JobDefinitionId` is a required constructor parameter (throws `ArgumentException` if null/whitespace, no `Type.FullName` fallback like the classic attribute has, since a definition meant for cross-assembly separation shouldn't depend on a type name only the consumer sees); `Priority`/`Timeout`/`MaxNumberOfRetries`/`WorkerLane`/`Metadata` are optional, get-only, set only via constructor. Deliberately not `init`/`required`-property based — the project targets `net8.0;netstandard2.0` with no `IsExternalInit`/`RequiredMemberAttribute` polyfill in the repo, so those C# 9/11 features aren't usable there without one.
  - **`JobDefinitionConfigAttribute`** (`JobMaster\Abstractions\JobDefinitionConfigAttribute.cs`): abstract `Attribute` marker base — no members of its own. `Config` is deliberately **static**, not an instance property: the whole point of `TDefinition`-style scheduling is that publisher and consumer agree on `TDefinition` (the type) as a shared, fixed identity — an instance-derived `Config` would let a subclass with a second constructor produce a different config per application site for the exact same type, silently breaking that contract. A concrete subclass declares its own `public static JobDefinitionConfig Config { get; }` and implements the new **`IStaticJobDefinitionConfig`** (`JobMaster\Abstractions\IStaticJobDefinitionConfig.cs`, mirrors `IStaticRecurringSchedulesProfile`'s shape exactly — `static abstract JobDefinitionConfig Config { get; }` gated `#if NET7_0_OR_GREATER`, empty marker interface on `netstandard2.0`) to have this enforced at compile time on `net8.0`. Tried first having `JobDefinitionConfigAttribute` itself implement `IStaticJobDefinitionConfig` and leave `Config` unimplemented (so subclasses wouldn't need to redeclare the interface) — doesn't compile (`CS0535`): unlike ordinary instance `abstract` members, C# gives no way for a class, even an abstract one, to defer a `static abstract` interface member to its subclasses: it must be implemented directly by any class that declares it implements the interface. So each concrete subclass declares `IStaticJobDefinitionConfig` itself.
    - **Reading `Config`**: since `IStaticRecurringSchedulesProfile`'s own `static abstract` members (`ProfileId`, `Config(...)`) are *never* consumed via compile-time generic dispatch anywhere in the codebase (`JobMasterRuntime.BootstrapStaticRecurringSchedules` always reads them via `Type.GetProperty(..., BindingFlags.Public | BindingFlags.Static)`, since discovery only ever has a `Type` in hand), the same reflection-based approach was used here too, uniformly for both consumption paths — framework-internal discovery from a handler `Type` *and* the scheduler's `TDefinition`-generic methods (where `TDefinition` actually is known at compile time) — rather than adding a second, `#if`-gated code path just for the latter. Two new internal statics on `JobDefinitionConfigAttribute`: `GetConfig(Type definitionType)` (throws `InvalidOperationException` if the type has no static `Config`) and `TryGetAppliedConfig(Type handlerType)` (finds the applied `JobDefinitionConfigAttribute`, if any, and reads its `Config` via `GetConfig`; returns `null` if none applied). `IStaticJobDefinitionConfig`'s only job is forcing the *implementer* to provide `Config` on `net8.0` — the framework itself always uses reflection, exactly like the profile.
  - **`IJobMasterSchedulerAdvanced`** (`JobMaster\Abstractions\IJobMasterSchedulerAdvanced.cs`), exposed via a new `IJobMasterScheduler.Advanced` property: each classic method gets two Advanced siblings — `X<TDefinition>(...)` (generic over the attribute type, keeps the same per-call override params as the classic method — `priority`/`workerLane`/`timeout`/`maxNumberOfRetries`/`metadata` — since `TDefinition`'s config is one fixed value shared by every call site) and `X(JobDefinitionConfig config, ...)` (no override params — the config object is already the caller's to build with whatever values it wants). `TDefinition` is constrained `where TDefinition : JobDefinitionConfigAttribute, IStaticJobDefinitionConfig` (no longer `new()` — dropped along with the instance-based design, since nothing needs to construct a `TDefinition` anymore). `JobMasterScheduler`'s `TDefinition`-generic methods are **explicit interface implementations** (e.g. `JobContext IJobMasterSchedulerAdvanced.OnceNow<TDefinition>(...)`): a single class can't implicitly implement both `IJobMasterScheduler.OnceNow<T>()` (`where T : IJobMasterHandler`) and `IJobMasterSchedulerAdvanced.OnceNow<TDefinition>()` under the same public member name — C# requires matching constraints for implicit implementations (CS0425), and two methods with the same name/arity/parameter-types but different constraints collide outright (CS0111) even across two different implemented interfaces. Explicit implementation sidesteps this since these methods are only reachable through `.Advanced` anyway. A private static `JobMasterScheduler.ApplyOverrides(config, priority, workerLane, timeout, maxNumberOfRetries, metadata)` merges per-call overrides onto a `JobDefinitionConfig` (returns the same instance unchanged if nothing was overridden) before every `TDefinition`-generic method (`ApplyOverrides(JobDefinitionConfigAttribute.GetConfig(typeof(TDefinition)), ...)`) delegates to its config-object sibling.
  - **One-time jobs resolve eagerly, recurring jobs stay deferred — architectural asymmetry preserved deliberately**: `Job.New(clusterId, JobDefinitionConfig config, ...)` (new overload, `JobMaster\Sdk\Abstractions\Jobs\Job.cs`) resolves Priority/Timeout/MaxNumberOfRetries/WorkerLane/Metadata directly from `config` (`?? masterConfig`-default fallback) at schedule time, matching the existing `Job.New<T>()` eager-resolution behavior for one-time jobs. Recurring schedules do not get the equivalent treatment: `RecurringSchedule.New(clusterId, JobDefinitionConfig config, ...)` (new overload, `RecurringSchedule.cs`) passes `config`'s values straight through to the existing non-generic `RecurringSchedule.New(clusterId, jobDefinitionId, ...)` with **no** eager cluster-default resolution, exactly like `RecurringSchedule.New<T>()` already does today — because recurring schedules defer all Priority/Timeout/MaxNumberOfRetries/WorkerLane resolution to replan time (`RecurringSchedulePlanner.ScheduleNextJobsAsync` → `Job.FromRecurringSchedule` → `Job.New(Type-based)` → `JobUtil.Get*`), by design, so a long-lived schedule picks up config/attribute/cluster-default changes on its next occurrence rather than freezing them in at creation. Making this fix correct at replan time required extending `JobUtil.GetTimeout`/`GetWorkerLane`/`GetMaxNumberOfRetries`/`GetJobMasterPriority` (`JobMaster\Sdk\Abstractions\Jobs\JobUtil.cs`) to check for a `JobDefinitionConfigAttribute` on the handler type first (via `JobDefinitionConfigAttribute.TryGetAppliedConfig`), before the classic individual attributes (`[JobMasterTimeout]` etc.) — otherwise a recurring schedule targeting a definition-mode handler would silently fall back to cluster defaults on every occurrence, since its config lives in the attribute's static `Config`, not as individual attributes on the handler class.
  - **ID resolution consolidated onto one method, attribute-family-aware**: `JobMasterDefinitionIdAttribute.GetJobDefinitionId(Type)`/`GetJobHandlerTypeFromId(string)` (`JobMaster\Abstractions\Models\Attributes\JobMasterDefinitionIdAttribute.cs`) now check for a `JobDefinitionConfigAttribute` first (via `JobDefinitionConfigAttribute.TryGetAppliedConfig(type)?.JobDefinitionId`), then fall back to the classic `[JobMasterDefinitionId]`/`Type.FullName`. `JobUtil.GetJobDefinitionId` and `RecurringSchedule.New<T>()` (previously each had their own near-duplicate inlined copy of the classic-attribute-or-FullName logic) now delegate to this one method instead, so the classic generic paths (`OnceNow<THandler>()`, `Recurring<THandler>()`) also correctly resolve a `JobDefinitionConfigAttribute` if a handler happens to carry one instead of `[JobMasterDefinitionId]`.
  - **Startup validation against mixing the two attribute families on one handler** (`DefaultRuntimeValidatorSetup.ValidateAsync`, see Fixed below for why this can now actually stop startup): a handler carrying both a `JobDefinitionConfigAttribute` and any classic individual attribute (`JobMasterDefinitionId`/`JobMasterTimeout`/`JobMasterPriority`/`JobMasterWorkerLane`/`JobMasterMaxNumberOfRetries`) reports a validation error — mixing almost always means a stale attribute left over from switching modes, and silently picking a winner (config was winning, since it's checked first in every resolver above) would hide that mistake rather than surface it.
  - **Startup validation against a missing static `Config`** (`DefaultRuntimeValidatorSetup.ValidateAsync`), added after Hugo asked for it explicitly ("especially good for netstandard"): scans every loaded assembly for non-abstract types implementing `IStaticJobDefinitionConfig` and checks each one via the new `JobDefinitionConfigAttribute.TryGetConfig(Type, out JobDefinitionConfig?)` (non-throwing sibling of `GetConfig`, which now delegates to it). Any violators are reported as one aggregated message naming every offending type, **and the method returns early** before computing `handlerTypes` below — that block resolves `JobDefinitionId` via `JobMasterDefinitionIdAttribute.GetJobDefinitionId` → `JobDefinitionConfigAttribute.TryGetAppliedConfig` → `GetConfig`, which would otherwise throw uncaught partway through discovery (crashing startup with a raw, non-aggregated exception) instead of reporting cleanly like every other check in this method. This is the only thing that catches a missing `Config` on `netstandard2.0`, where `IStaticJobDefinitionConfig.Config` isn't compiler-enforced. Not unit tested directly (no check in this class ever has been — it scans process-wide `AppDomain`/static state, which doesn't isolate cleanly per test; a first attempt at testing it directly, by decorating an `IJobMasterHandler` test fixture with a broken definition attribute, broke 4 unrelated tests in `JobsExecutionEngineTests` for exactly this reason — `JobMasterDefinitionIdAttribute.GetJobHandlerTypeFromId`'s own `AppDomain`-wide scan evaluated the broken fixture unconditionally). Covered instead by direct `TryGetConfig` unit tests (`Tests\JobMaster.UnitTests\Abstractions\JobDefinitionConfigAttributeTests.cs`) plus the two live scenario tests exercising real startup end-to-end.

- **`RecurringScheduleAttribute`/`NaturalCronScheduleAttribute`/`TimeSpanIntervalScheduleAttribute` — attribute-based static recurring schedules** (`JobMaster\Abstractions\StaticRecurringSchedules\`): a lighter alternative to `IStaticRecurringSchedulesProfile` for the common case of one handler with one (or a few) fixed schedules — decorate the handler class directly, e.g. `[NaturalCronSchedule("every 6 minutes")]` on an `IJobMasterHandler`, no profile class needed. Purely an additional registration path feeding the exact same static-schedule machinery profiles already use (same upsert, reconciliation, keep-alive) — not a new scheduling feature.
  - **`RecurringScheduleAttribute`** is abstract (`[AttributeUsage(AttributeTargets.Class, AllowMultiple = true)]`), carrying `Expression` (ctor param, get-only) and an `abstract string ExpressionTypeId { get; }` — an ordinary instance property, unlike `JobDefinitionConfigAttribute.Config` (see above), since a `RecurringScheduleAttribute` instance is only ever discovered by scanning a handler class for applied attributes, never referenced via a `TDefinition`-style generic type parameter — so there's no publisher/consumer identity contract for a per-instance value to silently violate, and an ordinary instance abstract member (which *can* be deferred through an abstract base class, unlike `static abstract`) is simpler. `AllowMultiple = true` so one handler can carry more than one schedule; `GenerateUniqueId`'s existing collision-numbering (`-1`, `-2`, ...) already disambiguates the resulting static-schedule IDs for free, no extra work needed. `NaturalCronScheduleAttribute`/`TimeSpanIntervalScheduleAttribute` are the two built-in subclasses, each just wiring `ExpressionTypeId` to the matching compiler's own public `TypeId` const (`NaturalCronExprCompiler.TypeId`/`TimeSpanIntervalExprCompiler.TypeId`) rather than re-hardcoding the string — a third party's own `IRecurrenceExprCompiler` (registered via `RecurrenceCompilerFactory.RegisterCompiler`) can supply its own `RecurringScheduleAttribute` subclass the same way.
  - **v1 scope, confirmed with Hugo**: no per-attribute `ClusterId`/`WorkerLane` (registers to the default cluster only); `WorkerLane`/`Priority`/`Timeout`/`MaxNumberOfRetries` are left `null` on the resulting `StaticRecurringScheduleDefinition` and resolved from the handler's own `[JobMasterWorkerLane]`/`[JobMasterPriority]`/etc. (or `JobDefinitionConfigAttribute`) at replan time via `JobUtil.Get*` — the exact same deferred-resolution behavior the dynamic `Advanced.Recurring<TDefinition>` path already relies on, and for the same reason (a long-lived schedule should pick up config changes on its next occurrence, not freeze them in at registration).
  - **`RecurringScheduleDefinitionCollection` (`JobMaster\Abstractions\StaticRecurringSchedules\RecurringScheduleDefinitionCollection.cs`) gained `Type`-based `Add(Type handlerType, ...)` overloads** (both the text-expression and pre-compiled-expression shapes) alongside the existing generic `Add<Th>()` ones, which now just delegate (`Add<Th>(...) => Add(typeof(Th), ...)`) — needed because the new attribute scan only has a runtime `Type`, not a compile-time `Th`. The `Type`-based `Add` validates `typeof(IJobMasterHandler).IsAssignableFrom(handlerType)` itself (the generic overload got this for free from its `where Th : class, IJobMasterHandler` constraint). Fixed a related pre-existing bug while touching this method: `JobDefinitionId` resolution used a narrow inline check (`typeof(Th).GetCustomAttribute<JobMasterDefinitionIdAttribute>()?.JobDefinitionId ?? typeof(Th).FullName!`) instead of the shared `JobMasterDefinitionIdAttribute.GetJobDefinitionId(Type)` helper every other path already uses — meaning a handler using `JobDefinitionConfigAttribute` got a different (wrong) `JobDefinitionId` when registered via a static profile than when scheduled dynamically. Now routes through the shared helper, matching every other path. (`GenerateUniqueId`'s own `defId` fallback, which uses `handler.Name` rather than `FullName`, is a separate, smaller inconsistency — left as-is, out of scope.)
  - **`JobMasterRuntime.BootstrapStaticRecurringSchedules`** (`JobMaster\Sdk\Background\JobMasterRuntime.cs:645-754`) gained a second discovery loop, appending to the exact same `profileInfos` list the profile-discovery loop already builds: scans `AppDomain.CurrentDomain.GetAssemblies()` for non-abstract types carrying a `RecurringScheduleAttribute` (mirroring `JobMasterIocRegistrationAttribute`'s existing attribute-scan pattern, rather than the profile loop's interface-name-string match), throws `InvalidOperationException` if a decorated type doesn't implement `IJobMasterHandler`, and synthesizes one `StaticRecurringSchedulesProfileInfo`/`RecurringScheduleDefinitionCollection` pair per handler with `ProfileId = "attr:{JobMasterDefinitionIdAttribute.GetJobDefinitionId(handlerType)}"` — deterministic across restarts (required, since it feeds `GenerateUniqueId`'s composite `"{clusterId}:{profileId}:{defId}"` static-schedule ID, and a changing ID would orphan the old row on every restart). Everything downstream (disabled-priority validation, per-cluster upsert, distributed locking, `StaticRecurringDefinitionIdsKeeper` registration, the 1-minute keep-alive runner) is reused completely unchanged, since both loops just populate the same list.
  - Verified end-to-end against a real cluster: extended `Tests\JobMaster.ScenarioTests\Scenarios\RecurringScheduleTest\RecurringScheduleTestPhase1EmulatorBase.cs` with a 5th combo (`AttributeStaticTickHandler` in `TargetTestRecurringApp`, `[TimeSpanIntervalSchedule("00:06:00")]`, no profile, no `/recurring-schedule` endpoint call needed at all) — `RecurringScheduleTest.PostgresPure` passes with all 5 combos (2 profile-based static, 1 attribute-based static, 2 dynamic) firing correctly.

#### Fixed
- **`DefaultRuntimeValidatorSetup.ValidateAsync`'s "workers without `AgentConnectionName`" check didn't exempt Coordinator-mode workers** (`JobMaster\Sdk\Background\DefaultRuntimeValidatorSetup.cs`): a `Coordinator`-mode worker is *supposed* to have no `AgentConnectionName` (see the `AgentConnectionId` nullable-for-Coordinator entry above — configuring one now throws, the opposite problem) — but this check flagged the opposite case, any worker *lacking* one, without excluding `Coordinator`. Like the two entries above, this had no effect until the `JobMasterRuntime.StartAsync` discard-bug fix (below) made validation results actually throw for the first time — at which point *every* cluster with a Coordinator worker started failing startup. Root-caused live while adding scenario-test coverage for `Advanced` scheduling: `ScheduleTest.PostgresPure`'s Phase 2/3 containers (which introduce a Coordinator worker, `Tests\JobMaster.ScenarioTests\Scenarios\ScheduleTest\PostgresPure\Phase2\postgres-dist-one.json`) started failing their readiness check with exit code 139 (SIGSEGV) — traced to `StartJobMasterRuntimeAsync()` throwing an unhandled exception during container startup, before the HTTP port ever bound; the SIGSEGV itself is consistent with the known .NET-in-Docker pattern where the crash-dump generator (`createdump`) faults on an unhandled exception in a constrained container, rather than the exception's own exit code surfacing directly. Confirmed via `git stash`-based bisection (baseline without the throw-fix passed cleanly; with it, failed consistently at the same Phase 1→2 transition) before finding the actual root cause. Fixed by excluding `Mode == AgentWorkerMode.Coordinator` from the check.
- **`JobMasterRuntime.StartAsync` discarded every `IJobMasterRuntimeSetup.ValidateAsync` result — validation never actually stopped startup** (`JobMaster\Sdk\Background\JobMasterRuntime.cs`): the loop called `await runtimeSetup.ValidateAsync(scope.ServiceProvider)` for every registered setup but never captured or checked the returned `IList<string>` of error messages. This meant `DefaultRuntimeValidatorSetup`'s existing checks (duplicate `JobDefinitionId` across handlers, workers missing `AgentConnectionName`) and `NatsJetStreamJobMasterRuntimeSetup`'s checks (agent connection referencing a nonexistent cluster, `TransientThreshold` exceeding the NATS cap) had never been able to stop a misconfigured startup — they computed real messages, then those messages went nowhere. `StartAsync` now aggregates every setup's messages and throws `InvalidOperationException` (joining them, one per line) if any are non-empty, before `PreValidation()`/`OnBeforeStartAsync` run. Audited all 4 `IJobMasterRuntimeSetup.ValidateAsync` implementations in the repo (`DefaultRuntimeValidatorSetup`, `RavenDbJobMasterRuntimeSetup`, `NatsJetStreamJobMasterRuntimeSetup`, `SqlJobMasterRuntimeSetup`) before making this throw for real: RavenDb's and SqlBase's (and its Postgres/SqlServer/MySql subclasses, none of which override it) are hardcoded no-ops that can never return a non-empty list; the two with real logic only ever report genuine misconfigurations, never something that would legitimately occur on a healthy startup — so this is safe for existing working deployments and will only newly throw for configurations that already had a real, previously-silently-ignored problem.
- **`DefaultRuntimeValidatorSetup.ValidateAsync`: `TransientThreshold > 24h` check was permanently dead, and swallowed the other two checks whenever it would have fired** (`JobMaster\Sdk\Background\DefaultRuntimeValidatorSetup.cs`): the method computed `clustersWithTransientThresholdGreaterThan24Hours` then did `if (clustersWithTransientThresholdGreaterThan24Hours.Any()) return Task.FromResult<IList<string>>(new List<string>());` — i.e. when a real violation existed (`Any()` true), it returned an **empty** list immediately, discarding the real error and skipping the duplicate-`JobDefinitionId`/missing-`AgentConnectionName` checks entirely; when no violation existed (`Any()` false), the `foreach` below it iterated zero times by construction, so its `result.Add(...)` could never execute either way. Net effect: this specific check could never report anything, under any configuration, ever. Fixed by removing the inverted early return and materializing the query once (`.ToList()`) before the `foreach`.
- **`MasterJobsService.ValidateJobExecutionOutcome`: retrying a failed job with attempts remaining threw `ArgumentException`** (`JobMaster\Sdk\Services\Master\MasterJobsService.cs`): `JobRawModel.TryRetry()` sets `Status` back to `OnMaster` — not `Failed` — when `NumberOfFailures < MaxNumberOfRetries`, since the job is meant to be picked up fresh from the master queue for another attempt. But the validation guard only accepted a `Failed` `JobExecution.Outcome` when the job's own `Status` was also `Failed`, so calling `UpdateAsync`/`Update` with the failed attempt's execution record and the retried (now `OnMaster`) job always threw — meaning persisting a failed-but-retrying job through this path was broken.
  - First fix pass added `Status == OnMaster` as a second accepted status alongside `Status == Failed` for a non-`Succeeded` outcome, leaving every other status (`InBucket`, etc.) still rejected — this was the version originally documented here.
  - **Simplified further, after this changelog entry was first written** (Hugo, directly in `MasterJobsService.cs`): rather than enumerating every status a `Failed` outcome is allowed alongside, the guard now only cross-validates the two statuses where job status and execution outcome have a genuine 1:1 relationship — `Status == Succeeded` requires `Outcome == Succeeded`, and `Status == Failed` requires `Outcome == Failed`. Every other status (`OnMaster`, `InBucket`, etc.) now accepts any execution outcome unconditionally; there is no longer a case where a non-`Succeeded`/non-`Failed` status combined with a `Failed` outcome throws. This is the actual, final behavior — the two-status enumeration above is superseded.
  - Covered by tests in `Tests\JobMaster.UnitTests\Services\Master\MasterJobsServiceTests.cs` (first test file for this class): the `OnMaster`+`Failed` combination passes (fixing the original bug), and `UpdateAsync_WhenJobIsInBucketWithFailedExecution_ShouldThrowArgumentException` was renamed to `UpdateAsync_WhenJobIsInBucketWithFailedExecution_ShouldNotThrow` and its assertion flipped to match the simplified rule (confirmed with Hugo this is a deliberate, permanent loosening, not a regression to re-flag).
- **`MasterJobsService.AcquireAndFetchAsync`: a SQL deadlock during acquire now returns no jobs instead of retrying then throwing** (`JobMaster\Sdk\Services\Master\MasterJobsService.cs`): previously wrapped in `RetryDeadlockPolicy` (3 retries, jittered 250-375ms backoff) before letting a persistent deadlock propagate as an exception; the constructor's `IJobMasterRuntime runtime` dependency and that policy field were both removed as part of this (throttler now comes from `OperationThrottlerSettingsFactory.GetMasterThrottler`, see the throttler entry above). Now catches the deadlock directly (`exceptionIdentifier.Identify(ex) == JobMasterKnownExceptionId.Deadlock`) and returns `Array.Empty<JobRawModel>()` — a deadlocked claim transaction rolls back before committing any row locks, so no job was actually acquired under that `partitionLockId`, functionally identical to a tick that found nothing ready; the caller's normal poll-and-retry-next-tick behavior already handles that case, so there's no need to surface an exception for an outcome the system already treats as routine elsewhere. `MasterRecurringSchedulesService` was **not** changed the same way — it still uses `RetryDeadlockPolicy` as before; this fix is scoped to `MasterJobsService.AcquireAndFetchAsync` specifically. Covered by new tests in `Tests\JobMaster.UnitTests\Services\Master\MasterJobsServiceTests.cs` (deadlock → empty list; non-deadlock exception → still propagates, confirming the catch is scoped to the identified deadlock case only).
- **Repository-type-driven throttling and batch sizing** (new `JobMaster.Sdk.Abstractions.Repositories.OperationThrottlerSettingsTemplateFactory`, `OperationThrottlerSettingsTemplate`, `OperationThrottlerSettingsFactory`): replaces the previous per-connection `RuntimeDbOperationLimit` setting and the single global `JobMasterConstants.MaxBatchSizeForBulkOperation = 50` constant with settings scoped to *repository type* (`"Postgres"`, `"MySql"`, `"SqlServer"`, `"RavenDb"`, `"NatsJetStream"`), registered once per provider at startup instead of duplicated per connection or hardcoded globally.
  - **`OperationThrottlerSettingsTemplateFactory`** is the repository-type-level registry: `RegisterForMaster(repositoryTypeId, maxBatchSize, throttlerSettingsTemplate)` and `RegisterForAgent(repositoryTypeId, maxBatchSize, internalThrottlerSettingsTemplate, schedulingThrottlerSettingsTemplate)` store a `MasterEntry`/`AgentEntry` per repository type (private nested classes), each guarded by the same `JobMasterRuntimeSingleton.Instance.Started` check `RepositoryGuard`'s original scaffold used. `GetMasterMaxBatchSize(repositoryTypeId)`/`GetAgentMaxBatchSize(repositoryTypeId)` read the current entry directly (no caching beyond the dictionary itself, so a `Register*` call always takes effect immediately for `MaxBatchSize`, even for a repository type already queried earlier). `GetMasterThrottlerTemplate`/`GetInternalAgentThrottlerTemplate`/`GetSchedulingAgentThrottlerTemplate` are `internal` (not `public`) — exposed only for `OperationThrottlerSettingsFactory` to mint live throttlers from, never meant to be called directly. An unregistered repository type falls back to a generic default (`maxBatchSize: 50`, master capacity 50, internal-agent capacity 25, scheduling-agent capacity 10/500ms), cached on first miss so the default itself is stable too.
  - **`OperationThrottlerSettingsTemplate`** is a sealed value type holding just `capacity`/`acquireTimeoutMs` with a `Create()` method that always returns a brand-new `OperationThrottler`. Deliberately not the `OperationThrottler` instance itself (an earlier draft based on a strategy-interface `IOperationThrottlerFactory` was simplified away since there's only one implementation) — storing a live-but-never-executed `OperationThrottler` as a "template" would be one call away from being misused directly.
  - **`OperationThrottlerSettingsFactory`** is the facade every real consumer actually calls: `GetMasterThrottler(clusterId)`, `GetInternalAgentThrottler(agentConnectionId)`, `GetSchedulingAgentThrottler(agentConnectionId)`, `GetMasterMaxBatchSize(clusterId)`, `GetAgentMaxBatchSize(agentConnectionId)`. It resolves the caller's connection identity down to a repository type id internally (`JobMasterClusterConnectionConfig.Get(clusterId).RepositoryTypeId` for the master role; for the two agent-facing roles, `new AgentConnectionId(agentConnectionId)` splits the `"{clusterId}:{name}"` id back apart — the same parsing `AgentConnectionId.IsValid()` already relies on — then `.GetAgentConnectionConfig(name).RepositoryTypeId`) so callers never resolve or pass a repository type id themselves. Live `OperationThrottler` instances are cached per **connection identity** (`ConcurrentDictionary<string, OperationThrottler>`, one dictionary per role, keyed by `clusterId`/`agentConnectionId`), deliberately *not* per repository type — two independent connections of the same repository type (e.g. two separate NatsJetStream agent connections) each get their own throttler/semaphore, never sharing one, since sharing would silently halve (or worse) each connection's real concurrency budget.
  - **Pre-`Started` safety net**: providers register their real settings in `OnBeforeStartAsync`, which always completes before `JobMasterRuntimeSingleton.Instance.Started` flips true — but before that point, nothing guarantees a given repository type's real settings are registered yet. All five public methods on `OperationThrottlerSettingsFactory` check `Started` first: before it flips, `Get*Throttler` return a single shared `NotStartedThrottler = new OperationThrottler(3, 250)` (uncached, and identical across all three roles — deliberately tiny, since startup is a narrow, low-traffic window where a small shared concurrency budget is the safer default regardless of role or repository type) and `Get*MaxBatchSize` return a `NotStartedMaxBatchSize = 3` constant, without ever attempting to resolve a repository type id at all. This matters for two reasons: (1) caching a throttler under the real connection key before `Started` would permanently stick that connection with a possibly-generic-default capacity forever, since the per-connection cache is a `GetOrAdd` that never re-reads the template after first build; (2) resolving an agent connection's repository type id pre-`Started` could throw `KeyNotFoundException` if that specific connection hasn't been registered on `JobMasterClusterConnectionConfig` yet, which the shared not-started fallback sidesteps entirely by never attempting the lookup.
  - **Per-provider registered values** (all set in each provider's `*JobMasterRuntimeSetup.OnBeforeStartAsync`, first statement(s), before any other provisioning work): Postgres — master maxBatchSize 50/capacity 50, agent maxBatchSize 50/internal capacity 25/scheduling (10, 500ms). SqlServer — same as Postgres. MySql — master maxBatchSize 50/capacity 5, agent maxBatchSize 50/internal capacity 5/scheduling (5, 500ms). RavenDB — master maxBatchSize 500/capacity (10, 5000ms), agent maxBatchSize 500/internal (5, 2500ms)/scheduling (5, 250ms). NatsJetStream — agent-only (never registers master settings, since NATS is never a cluster/master repository type), maxBatchSize 50/internal (250, 1000ms)/scheduling (100, 125ms).

- **RavenDB connection options: `requestTimeout`, `pooledConnectionLifetime`, `pooledConnectionIdleTimeout`** (`JobMaster.RavenDb`): three new optional settings on `UseRavenDb` (both the master/cluster and agent fluent overloads, appended after every pre-existing parameter) and their `ConfigFromJson` counterparts on `RavenDbConnectionOptionsBinder` (`requestTimeoutMs`/`pooledConnectionLifetimeMs`/`pooledConnectionIdleTimeoutMs`, all integer milliseconds). Found and added while root-causing intermittent `SocketException (104): Connection reset by peer` failures during RavenDB benchmarking under sustained load.
  - **Parameter-order bug found and fixed during PR review, before release**: these 3 were originally inserted *before* the pre-existing `collectionPrefix`/`enableDocumentExpiration`/`documentExpirationFrequency` params instead of appended at the end (unlike the SQL providers' `tablePrefix`, which correctly appended). Since `UseRavenDb` overloads take everything but `connectionString` as optional positional parameters, this would have silently broken any existing caller passing `collectionPrefix` (or later params) positionally rather than by name — e.g. `UseRavenDb(connStr, cert, "jm_")` would compile against the *old* signature but fail to compile against the *broken new one* (type mismatch: `string` no longer matches the `TimeSpan?` now at that position). Caught before 0.0.11-alpha shipped, so fixed by reordering rather than documented as an accepted break — the 3 new params are now appended after `documentExpirationFrequency` (master) / `collectionPrefix` (agent), restoring positional compatibility with 0.0.10-alpha callers.
  - **`requestTimeout`** maps to `DocumentConventions.RequestTimeout`. Confirmed empirically (RavenDB.Client 7.2.5) that this defaults to `null` — RavenDB.Client's own fallback (`GlobalHttpClientTimeout`, 12 hours) applies when unset, not a meaningfully short timeout. Tested against the actual failures: raising it to 30s did not reduce them, consistent with the failure being a server-side socket reset (not a client-side timeout) — kept as a real option for parity with the other providers and because it's independently useful, but it does not address this specific failure mode.
  - **`pooledConnectionLifetime`/`pooledConnectionIdleTimeout`** map to `DocumentConventions.HttpPooledConnectionLifetime`/`HttpPooledConnectionIdleTimeout`, which proxy directly to `SocketsHttpHandler`'s identically-named properties. Both default to `null` (confirmed empirically) — meaning .NET's own `SocketsHttpHandler` default applies, which for `PooledConnectionLifetime` is `Timeout.InfiniteTimeSpan`: a pooled connection is never proactively recycled, so it can silently sit stale long enough for the server to have already closed its end, surfacing as a client-side "Connection reset by peer" on next reuse. This is a much closer mechanistic match for the observed failures than `requestTimeout`, though testing under repeated benchmark runs showed it reduces but does not fully eliminate the failure rate — the remaining cause (plausibly RavenDB Community Edition's resource cap under load, or a real MTU mismatch also found and fixed separately in the Docker/WSL environment during the same investigation) was not fully isolated.
  - **`netstandard2.0` incompatibility**: `HttpPooledConnectionLifetime`/`HttpPooledConnectionIdleTimeout` don't exist on RavenDB.Client's `netstandard2.0` build, since `SocketsHttpHandler` itself isn't available there (it must also support .NET Framework). `RavenDbDocumentStoreManager.GetOrCreateStore` guards both assignments in `#if !NETSTANDARD2_0`; on that TFM the two settings are silently no-ops (parsed and stored, just never applied to the store) rather than a compile error. `requestTimeout` has no such restriction and applies on both TFMs.
  - **Storage representation**: all three are stored as `long` milliseconds in `AdditionalConnConfig` (new `RavenDbConfigKeys.RequestTimeoutKey`/`PooledConnectionLifetimeKey`/`PooledConnectionIdleTimeoutKey`), not seconds like the existing `documentExpirationFrequency` — chosen deliberately so the fluent `TimeSpan?` API and the JSON `...Ms` keys share one exact representation with no floating-point rounding, and so a sub-second value (e.g. 1500ms) round-trips exactly through both entry points. `RavenDbDocumentStoreManager`'s document-store cache key was extended to include all three values (previously just connection string + certificate thumbprint), so two connections sharing a connection string but wanting different HTTP behavior never collide on one cached `IDocumentStore`.
  - **Threaded through all 10 `GetOrCreateStore` call sites** (`RavenDbJobMasterRuntimeSetup` x3, `RavenDbMasterDistributedLockerRepository`, `RavenDbMasterJobsRepository`, `RavenDbMasterLogsRepository`, `RavenDbMasterRecurringSchedulesRepository`, `RavenDbMasterGenericRecordRepository`, `RavenDbAgentFingerprintResolver`, `RavenDbRawMessagesDispatcherRepository`) — each repository resolves its `IDocumentStore` exactly once and reuses it for every `OpenSession`/`OpenAsyncSession` call after that, so no other call site needed changes.

- **Archiving a job never copied its `JobExecution` rows or `JobExecution`-category logs, and `DeleteOldLogsRunner` could race the archive of the ones it does now** (`JobMaster\Sdk\Background\Runners\CleanUpData\DeleteOldFinalJobsRunner.cs`, `DeleteOldLogsRunner.cs`, `JobMaster\Sdk\Background\Runners\Migration\MigrateJobsRunner.cs`, `JobMaster\Sdk\Services\Master\MasterJobIntakeService.cs`): `DeleteOldFinalJobsRunner` already archived a finalized job's own row via `IMasterJobIntakeService.BulkInsertIfNotExistsAsync` before deleting it locally (cascade-deleting its `JobExecution` rows in the process), but never copied those rows first, nor any `JobExecution`-category `LogItem`s referencing the job — both were silently destroyed on every archive.
  - **Repository layer**: `IMasterJobsRepository` gained `QueryJobExecutionsForJobsAsync(IList<Guid> jobIds)`; `BulkInsertIfNotExistsAsync` now takes `IList<JobExecution> jobExecutions` alongside `jobs` and returns `Task<IList<Guid>>` (the ids actually newly inserted, not a `Task`) so callers can filter dependent data — implemented in both `SqlMasterJobsRepository` (one multi-row `INSERT` per batch, no existence guard needed since it only targets ids the enclosing `newJobs` filter already proved didn't exist) and `RavenDbMasterJobsRepository` (execution documents stored in the same session as their parent job, once, inside `InternalBulkInsertIfNotExistsAsync` — the common bottom of the 3-tier `ConcurrencyException` fallback — so every tier gets atomic job+execution commits for free via an `ILookup<Guid, JobExecution>` threaded through each tier). `IMasterLogsRepository` gained `QueryForReferenceIdsAsync(JobMasterLogCategory, IList<string>)` and `DeleteByIdsAsync(IList<Guid>)` (SQL + RavenDB). `PurgeFinalizedAsync` changed `Task<int>` → `Task<IList<Guid>>` (purged ids, not just a count) so the non-archive path can target that batch's logs too.
  - **`JobExecution.ReassignToCluster(string)`** added (`JobMaster\Sdk\Abstractions\Models\Jobs\JobExecution.cs`) — mirrors `JobRawModel.ReassignToCluster`; needed since `ClusterId` has a `protected` setter and an un-reassigned execution would carry the source cluster's id, invisible to any query on the archive cluster (a quieter variant of the exact bug being fixed here).
  - **`MasterJobIntakeService.BulkInsertIfNotExistsAsync`** signature widened to `(IList<JobRawModel> jobs, IList<JobExecution> jobExecutions, IList<LogItem> jobExecutionLogs)`, now takes `IMasterLogsRepository` too. Reassigns `ClusterId` on jobs and executions, then filters `jobExecutionLogs` down to the jobs the repository just reported as *newly inserted* (`insertedJobIds`, matched against each log's `ReferenceId`) before inserting the survivors — mirrors the idempotency the repository layer already gives executions/jobs, rather than re-deriving "does this job already exist" a second, potentially racy way.
  - **`DeleteOldFinalJobsRunner`** restructured around a `purgedIds` variable computed either way (archive branch: `QueryFinalizedToPurgeAsync` → id list; non-archive branch: `PurgeFinalizedAsync`'s own returned ids) so that, unconditionally afterward, it queries and deletes that batch's `JobExecution`-category logs (`QueryForReferenceIdsAsync`/`DeleteByIdsAsync`) — this is now the sole owner of that category's entire lifecycle whenever archiving is in play, mirroring how it already owned `JobExecution` row cleanup via cascade-delete. `DeleteOldLogsRunner`'s own `DeleteByTimestampAsync(cutoff, limit, excludeCategory: ...)` call now passes `JobMasterLogCategory.JobExecution` **only when `cfg.TargetArchivedClusterId` is set** — that's the only case where its independent blanket timestamp purge (different lock, different tick, driven by log age alone rather than the parent job's own purge timing) racing `DeleteOldFinalJobsRunner` could cause permanent data loss (deleting a log before it's ever archived). With no archive target, `DeleteOldFinalJobsRunner` deletes that same log locally anyway once the parent job is purged, so an early deletion here is harmless — and excluding the category unconditionally would instead leave `JobExecution` logs uncleaned until their specific job happens to be purged (or never, for a job that keeps retrying indefinitely without ever finalizing). Raised and fixed during review, after the category was first wired up as an unconditional exclusion. Covered by two unit tests in `Tests\JobMaster.UnitTests\Background\Runners\DeleteOldLogsRunnerTests.cs`: `OnTickAsync_WhenArchivingConfigured_ShouldNeverDelete_JobExecutionCategoryLogs` and `OnTickAsync_WhenNoArchivingConfigured_ShouldDelete_JobExecutionCategoryLogsToo`.
  - **`MigrateJobsRunner`** (cluster migration, shares the same `BulkInsertIfNotExistsAsync` intake path) updated the same way — now queries and carries real `JobExecution`s and `JobExecution`-category logs for migrated jobs instead of passing empty lists, fixing the same silent-loss bug for a job's retry history on migration.
  - **Real bug found and fixed while wiring this up**: `DeleteOldFinalJobsRunner`/`MigrateJobsRunner`/`MasterJobIntakeService` all built the `ReferenceId` strings passed to `QueryForReferenceIdsAsync` via plain `Guid.ToString()` (dashed `"D"` format), but every `JobExecution`-category log's `ReferenceId` is actually stored via `JobMasterLoggerExtensions`' `Guid`-overload calls (`Debug`/`Info`/`Warn`/`Error`/`Critical`), which all do `referenceId.ToString("N")` (no dashes) — meaning the query would never have matched a single real log in production, silently. Fixed all three call sites to use `"N"` format, matching the storage format exactly.
  - **Verification**: new unit tests (`Tests\JobMaster.UnitTests\Services\Master\MasterJobIntakeServiceTests.cs`, `Background\Runners\DeleteOldFinalJobsRunnerTests.cs`, `Background\Runners\DeleteOldLogsRunnerTests.cs`), new RepoConformance coverage for `IMasterJobsRepository`'s new methods across all 4 providers (`Tests\JobMaster.IntegrationTests\RepoConformance\Jobs\RepositoryJobsConformanceTests.cs`, shared by the Postgres/MySql/SqlServer/RavenDb subclasses), and `ArchivedModeTestPhase1EmulatorBase.cs` extended to schedule one job with an opt-in `InjectFailure` metadata flag + `maxNumberOfRetries: 0` (so it fails its one attempt and is immediately, permanently `Failed` rather than sitting in the framework's ~10-minute retry backoff floor) and assert its `Failed` execution and `JobExecution`-category log both survive archiving intact, alongside a sampled check that ordinary jobs' `Succeeded` executions do too.
  - **New shared `Logs` RepoConformance suite, closing a pre-existing cross-provider gap** (`Tests\JobMaster.IntegrationTests\RepoConformance\Logs\RepositoryLogsConformanceTests.cs`, new): until now, `IMasterLogsRepository` had no shared conformance base the way Jobs/RecurringSchedules/GenericRecords/DistributedLocker did — RavenDB's own `RavenDbLogsRepositoryConformanceTests` was a standalone class with no SQL-provider equivalent, so `SqlMasterLogsRepository`'s Postgres/MySql/SqlServer implementations (including the `excludeCategory`/`QueryForReferenceIdsAsync`/`DeleteByIdsAsync` methods this feature added) had never been conformance-tested for real. `RepositoryFixtureBase` gained a `MasterLogs` slot (promoted from a RavenDB-only bolt-on property), wired into all 4 fixtures; `RavenDbLogsRepositoryConformanceTests` slimmed down to a `SettleAsync` override on top of the new shared base; `PostgresLogsRepositoryConformanceTests`/`MySqlLogsRepositoryConformanceTests`/`SqlServerLogsRepositoryConformanceTests` added. Surfaced one real, pre-existing cross-test interaction while wiring this up: `DeleteByTimestampAsync` is an unscoped, cluster-wide blanket delete with no lower bound, so a permanent leftover row from one conformance test (deliberately never deleted, to prove a category exclusion) was reachable by another test's own blanket delete regardless of how far apart their seeded timestamps were chosen (xUnit doesn't guarantee method order within a class) — hit for real against Postgres/SqlServer the first time this ran. Fixed by having both tests explicitly clean up their own rows via `DeleteByIdsAsync` at the end, rather than relying on timestamp-window arithmetic to keep them apart.

#### Removed
- **`RuntimeDbOperationLimit` (per-connection throttle setting)**: removed end-to-end — `JobMasterClusterConnectionConfig.RuntimeDbOperationLimit`/`SetRuntimeDbOperationLimit`, `JobMasterAgentConnectionConfig.RuntimeDbOperationLimit`/`SetRuntimeDbOperationLimit`, the `runtimeDbOperationThrottleLimit` constructor/`Create`/`AddAgentConnectionString` parameters, `IBaseClusterConfigSelector<TSelector>.ClusterRuntimeDbOperationLimit`/`IAgentConnectionConfigSelector.RuntimeDbOperationLimit` and their `ClusterConfigBuilder`/`AgentConnectionConfigSelector` implementations, `ClusterDefinition.RuntimeDbOperationLimit`/`AgentConnectionDefinition.RuntimeDbOperationLimit`. Confirmed via exhaustive grep before removal: zero real call sites anywhere in the solution (only a no-op stub override in `NatsConnectionOptionsTests.FakeAgentSelector`, also removed) — every provider's `*JobMasterRuntimeSetup` only ever wrote its own hardcoded default onto every connection of its type at startup if unset, so the setting had no real per-connection override behavior in practice. Each provider's `DefaultDbOperationThrottleLimitForCluster`/`DefaultDbOperationThrottleLimitForAgent` (`SqlJobMasterRuntimeSetup` abstract properties, `RavenDbJobMasterRuntimeSetup`/`NatsJetStreamConstants` consts) were removed the same way, their values carried forward into the new `RegisterForMaster`/`RegisterForAgent` calls above.
- **`JobMasterConstants.MaxBatchSizeForBulkOperation`**: removed after migrating every call site (~15, across `JobsExecutionEngine`, `AssignJobsToBucketsRunner`, `HeldOnMasterDeadlineTimeoutJobsRunner`, `PollingDrainProcessingJobsRunner`, `SqlMasterJobsRepository`/`SqlMasterRecurringSchedulesRepository`/`SqlMasterGenericRecordRepository`, `SqlRawMessagesDispatcherRepositoryBase`, `RavenDbMasterJobsRepository`/`RavenDbMasterRecurringSchedulesRepository`, `NatsJetStreamRawMessagesDispatcherRepository`, `JobMasterSchedulerClusterAware`) to `OperationThrottlerSettingsFactory.GetMasterMaxBatchSize`/`GetAgentMaxBatchSize` (SDK-core call sites, which only have a connection identity in hand) or directly to `OperationThrottlerSettingsTemplateFactory.GetMasterMaxBatchSize`/`GetAgentMaxBatchSize` (provider-specific repository classes, which already hold their own `RepositoryTypeId`/`AgentRepoTypeId` and have no resolution boilerplate to eliminate). Each site was individually verified for whether it's a master-only write (cluster's own `RepositoryTypeId`) or per-bucket/agent-side dispatch (that specific `AgentConnectionId`'s own `RepositoryTypeId`) — not a single uniform rule. `NatsJetStreamRawMessagesDispatcherRepository.BulkPushMessageAsync` repurposes the value as `ParallelOptions.MaxDegreeOfParallelism` (concurrent-publish fan-out, since JetStream has no bulk-write wire primitive) rather than a partition size — migrated the same way to preserve current behavior, semantic mismatch flagged as a follow-up in `reminders.md` rather than fixed now.
- **`IJobMasterRuntime.GetOperationLimiterForCluster`/`GetOperationLimiterForAgent`**: removed from the interface, `JobMasterRuntime`, and `Tests/JobMaster.UnitTests/FakeRuntime.cs` (along with `FakeRuntime`'s already-present but never-wired `GetOperationLimiterForAgentScheduling`). `JobMasterRuntime`'s backing `OperationLimiterPerCluster`/`OperationLimiterPerAgent` `ConcurrentDictionary` caches and `!Started` hardcoded-fallback fields (`notStartedClusterOperationThrottler`/`notStartedAgentOperationLimiter`) went with them — superseded by `OperationThrottlerSettingsFactory`'s own per-connection caches and `NotStartedThrottler`, described above. Confirmed via repo-wide grep that these two methods had exactly three real call sites before removal (`MasterJobsService`, `MasterRecurringSchedulesService`, `AgentJobsDispatcherService.ResolveThrottler`) — each now calls `OperationThrottlerSettingsFactory` directly instead of routing through `IJobMasterRuntime`, since `IJobMasterRuntime` was injected into all three purely to reach these two methods and nothing else; removing the indirection also let `MasterJobsService`/`MasterRecurringSchedulesService`/`AgentJobsDispatcherService` drop their `IJobMasterRuntime` constructor dependency entirely.

#### Changed
- **`JobMasterSchedulerClusterAware`**: the hardcoded `static readonly OperationThrottler SchedulingThrottler = new(1000, 250)` (one instance shared by every cluster/connection regardless of repository type) is gone. Every call site (`ScheduleAsync`/`Schedule` for both jobs and recurring schedules, plus `BulkScheduleAsync`'s per-bucket-group partitioning) now resolves its throttler/batch size via a new private `SchedulingThrottlerFor(AgentConnectionId)` helper and `OperationThrottlerSettingsFactory.GetAgentMaxBatchSize(agentConnectionId)`, scoped to whichever bucket's agent connection is actually being dispatched to. No constructor/DI change was needed for this class — it already had everything it needs (`ClusterConnConfig`, the bucket's `AgentConnectionId`) to call the facade directly.

- **Unset `ParallelismFactor` now defaults to `Environment.ProcessorCount` (capped at `JobMasterDefaults.Worker.MaxParallelismFactor = 10`) instead of a fixed `1.0`** (`JobMaster\Sdk\Abstractions\Ioc\Definitions\WorkerDefinition.cs`, `JobMaster\Sdk\Background\JobMasterBackgroundAgentWorker.cs`): `WorkerDefinition.ParallelismFactor` changed from a non-nullable `double` defaulting to `JobMasterDefaults.Worker.ParallelismFactor` (the now-removed 1.0 constant) to `double?` defaulting to `null` — the JSON-config path (`WorkerJsonConfig.ParallelismFactor`/`ClusterConfigBuilder.cs:567`) was already nullable-aware and only calls `IAgentWorkerSelector.ParallelismFactor(...)` when a value is actually present, so no change was needed there. The nullable now survives all the way to `RegisterWorkerAsync`'s call site (`JobMasterBackgroundAgentWorker.cs`, ~line 434-438), where it's resolved as `workerDefinition.ParallelismFactor ?? Math.Min(Environment.ProcessorCount, JobMasterDefaults.Worker.MaxParallelismFactor)` — deliberately resolved there rather than at the `WorkerDefinition` declaration or in the selector, since that's the point closest to where `Environment.ProcessorCount` actually reflects the worker's own container. Everything downstream of that point (`MasterAgentWorkersService`, `AgentWorkerModel`, `AgentWorkerSnapshot`, `JobsExecutionEngine.TaskQueueControl.Create`'s `factor` param) already consumed a concrete `double` and needed no changes. An explicit `.ParallelismFactor(...)` call (fluent or JSON) always takes precedence and is unaffected. `IAgentWorkerSelector.ParallelismFactor`'s XML doc updated to describe the new dynamic default instead of the old fixed one.

- **`TaskQueueControl.Create`'s per-priority base run capacity switched from an arithmetic to a Fibonacci progression** (`JobMaster\Sdk\Background\Runners\JobsExecution\TaskQueueControl.cs:82-90`): `VeryLow=2, Low=3, Medium=4, High=5, Critical=6` → `VeryLow=2, Low=3, Medium=5, High=8, Critical=13`. The old values grew by a fixed +1 per tier, so the ratio between adjacent tiers shrank going up (6/5=1.2 at the top vs 3/2=1.5 at the bottom); Fibonacci keeps a roughly constant ~1.6x ratio at every step, so a job's priority keeps mattering proportionally at the high end instead of flattening out. Chosen deliberately alongside the `ParallelismFactor` default change above — the two compound multiplicatively (`RunCapacity = BasePriorityCapacity × Factor`), so a 10-CPU worker's default Critical-priority capacity is now 130 (13×10) rather than 60 (6×10), and its waiting-queue capacity (`RunCapacity × 5`) 650 rather than 300 — confirmed and accepted with Hugo as an intentional, larger jump for high-priority/high-CPU combinations. `IAgentWorkerSelector.ParallelismFactor`'s XML doc and `TaskQueueControl.Create`'s own XML doc updated to the new numbers. `Tests\JobMaster.UnitTests\Background\TaskQueueControlTests.cs`'s `Create_WhenDefaultFactor_ShouldSizeQueuesByPriority` theory data updated to match (`VeryLow`/`Low` unchanged since their base values didn't change; `Medium`/`High`/`Critical` updated) — the two factor-scaling tests (`Create_WhenFactorDoubles_ShouldDoubleCapacities`, `Create_WhenFactorRoundsToZero_ShouldClampRunSlotsToOne`) both use `VeryLow` and needed no changes.

- **SQL table prefix moved from the generic `UseSqlTablePrefixForMaster`/`UseSqlTablePrefixForAgent` onto a `tablePrefix` parameter on each provider's own connection method** (`Sql\JobMaster.Postgres\ConfigExtensions.cs`, `.MySql\ConfigExtensions.cs`, `.SqlServer\ConfigExtensions.cs`) — `UsePostgresForMaster`/`UsePostgresForAgent`/`UsePostgres` (standalone) and the MySql/SqlServer equivalents now take an optional `string? tablePrefix = null`, conditionally calling `AppendAdditionalConnConfigValue(SqlBaseConfigKeys.NamespaceUniqueKey, SqlBaseConfigKeys.TablePrefixKey, tablePrefix)` — same key/namespace the old generic methods wrote, so `SqlGenerator.GetTablePrefix` needed no changes. `DisableAutoProvisionSqlSchema`/`IsAutoProvisionSqlSchemaEnabled` (`Sql\JobMaster.SqlBase\ConfigExtensions.cs`) are untouched — confirmed with Hugo it's cluster-wide (`SqlJobMasterRuntimeSetup.ConfigAgentsAsync` reads the *cluster's own* flag even when provisioning *agent* tables), unlike `tablePrefix` which is genuinely per-connection, so there's no clean per-provider-parameter home for it yet; see the new note in `JobMaster\Reminders.md` (Repository / Persistence section).
  - **`UseSqlTablePrefixForMaster<T>`/`UseSqlTablePrefixForAgent`** (`Sql\JobMaster.SqlBase\ConfigExtensions.cs`) marked `[Obsolete]` (bodies unchanged, still compile and behave the same) — reachable regardless of which provider a cluster/agent connection actually uses, which made no sense (e.g. callable on a RavenDB-master cluster's Postgres agent connection).
  - **`IClusterStandaloneConfigSelector` gained `internal AppendAdditionalConnConfigValue(JobMasterNamespaceUniqueKey, string, object)`** (`JobMaster\Abstractions\Ioc\Selectors\IClusterStandaloneConfigSelector.cs`), implemented on `ClusterStandaloneConfigBuilder` (`JobMaster\Sdk\Ioc\Setup\ClusterConfigBuilder.cs`) — mirrors `IBaseClusterConfigSelector<TSelector>`'s method of the same name, writing to `ClusterDefinition.AdditionalConnConfig` (not the unrelated `AdditionalConfig` field `ClusterAdditionalConfig` already wrote to). Standalone clusters previously had no way to reach this storage at all — needed so `UsePostgres`/`UseMySql`/`UseSqlServer` (standalone, no `ForMaster`/`ForAgent` suffix) could accept `tablePrefix` too.
  - **3 new `IConnectionOptionsBinder` implementations** — `PostgresConnectionOptionsBinder`, `MySqlConnectionOptionsBinder`, `SqlServerConnectionOptionsBinder` (one per provider project, no shared base class, mirroring `RavenDbConnectionOptionsBinder`'s/`NatsJetStreamConnectionOptionsBinder`'s existing shape) — auto-discovered by `ConnectionOptionsBinderFactory.Discover()` the same way. Each only knows a single `tablePrefix` key, so `ConfigFromJson`'s `ConnectionOptions: {"tablePrefix": "jm_"}` now works for all 3 SQL providers, both cluster and agent. No SQL binder existed before this change. Standalone clusters remain unreachable through `ConfigFromJson`'s `ConnectionOptions` — that's a pre-existing, documented gap (`ClusterConfigBuilder.ApplyJsonConfig`'s standalone branch already skips `ConnectionOptions` entirely, `ClusterConfigBuilder.cs:519-523`), unrelated to this change and out of scope.
  - **`SqlBaseConfigKeys` stayed `internal`** — confirmed `JobMaster.SqlBase` already grants `InternalsVisibleTo` to `JobMaster.Postgres`/`.MySql`/`.SqlServer` (`Sql\JobMaster.SqlBase\InternalVisibilities.cs`), so no visibility change was needed there; briefly made it `public` during implementation, which failed to build (`CS0052`, since its `JobMasterNamespaceUniqueKey`-typed field can't be more accessible than the still-`internal` type itself) and was reverted. Added `InternalsVisibleTo("JobMaster.UnitTests")` to `JobMaster.SqlBase`/`.Postgres`/`.MySql`/`.SqlServer` (new unit tests need it) and added `JobMaster.UnitTests`' `.csproj` project references to those 4 SQL projects, which it didn't previously have.
  - Migrated the one real call site, `Tests\JobMaster.IntegrationTests\Fixtures\RepoConformance\RepoConformanceBootstrap.cs` (6 sites, all 3 providers × master/agent), to the `tablePrefix:` parameter style, and verified against real Testcontainers-backed Postgres/MySql/SqlServer containers (`PostgresGenericRecordsRepositoryConformanceTests`, 12/12 passing) that schema still provisions correctly under the custom prefix through the new code path.

- **SQL-only persistence DTOs and their conversion logic moved out of core `JobMaster` into `JobMaster.SqlBase`** — `JobPersistenceRecord`, `JobExecutionPersistenceRecord` (`JobMaster\Sdk\Abstractions\Models\Jobs\`), and `RecurringSchedulePersistenceRecord` (`JobMaster\Sdk\Abstractions\Models\RecurringSchedules\`) were only ever constructed or consumed by `Sql\*` projects (confirmed by repo-wide grep before moving) despite living in the provider-agnostic core assembly — `RavenDb` referenced `JobPersistenceRecord` only in a doc comment, never in code, since it already has its own document-based persistence model (`RavenDbJobDocument`). Renamed with a `Sql` prefix and relocated to `Sql\JobMaster.SqlBase\Models\Jobs\SqlJobPersistenceRecord.cs`/`SqlJobExecutionPersistenceRecord.cs` and `Sql\JobMaster.SqlBase\Models\RecurringSchedules\SqlRecurringSchedulePersistenceRecord.cs`, so each repository family can own its own persistence-shape transform instead of core dictating one shared shape only SQL ever used.
  - The `ToPersistence`/`FromPersistence` conversion logic moved with them, out of core's `JobConvertUtil`/`RecurringScheduleConvertUtil` (which now only convert among `Job`/`JobRawModel`/`JobContext` and `RecurringSchedule`/`RecurringScheduleRawModel`/`RecurringScheduleContext` — no persistence-record knowledge left) into two new SQL-owned static classes, `SqlJobPersistenceConvertUtil`/`SqlRecurringSchedulePersistenceConvertUtil` (same `Sql\JobMaster.SqlBase\Models\` folders) — core can't reference `JobMaster.SqlBase` back, so the conversion had to move wherever the DTO lived, not just the DTO itself.
  - `JobRawModel.RecoverFromDb`/`ToPersistence` and `RecurringScheduleRawModel.RecoverFromDb`/`ToPersistence` (thin static wrappers on the core raw models delegating into the old core conversion methods) were removed outright rather than kept as forwarding shims — every call site was already inside `Sql\*` projects, so they now call `SqlJobPersistenceConvertUtil`/`SqlRecurringSchedulePersistenceConvertUtil` directly. `JobExecution.RecoverFromDb` (an `internal static` factory method on `JobExecution` itself, using a `protected` parameterless constructor only that method called) moved the same way, as `SqlJobPersistenceConvertUtil.FromPersistence(SqlJobExecutionPersistenceRecord)` — rewritten to go through the existing `public JobExecution(string clusterId)` constructor instead, since `JobMasterBaseModel.ClusterId`'s setter is `protected` and no longer reachable from outside the class hierarchy once the recovery logic lived in a different assembly; the now-unused parameterless constructor was deleted rather than left dead.
  - Updated every real call site (`SqlMasterJobsRepository`/`SqlMasterRecurringSchedulesRepository`/`MasterTableCreatorScripts` in `JobMaster.SqlBase`, both `MySqlMaster*Repository` classes, `SqlServerMasterJobsRepository`, `PostgresMasterJobsRepository`) plus the two persistence round-trip tests (`Tests\JobMaster.UnitTests\Sdk\Contracts\JobConvertUtilTests.cs`/`RecurringScheduleConvertUtilTests.cs`, already able to see `JobMaster.SqlBase` internals via its existing `InternalsVisibleTo("JobMaster.UnitTests")`) — no new `InternalsVisibleTo` grants were needed anywhere. Nested `JobPersistenceRecordLinearDto`/`RecurringSchedulePersistenceRecordLinearDto` DTOs (subclasses used for the linear-projection read path) picked up the same `Sql` prefix for consistency. Verified with a full solution build and the full unit test suite (604/604 passing).

### 0.0.11-alpha.2
#### Added
- **RavenDB agent dispatch retry on transient connection reset** (`src\Providers\JobMaster.RavenDb\Agents\RavenDbRawMessagesDispatcherRepository.cs`): benchmarking a 20-worker/25k-job burst against `RavenDbPure` (`--shared-agent`, no NATS in front of it) surfaced a real, previously-unseen failure mode — every worker funneling schedule writes through one shared RavenDB agent connection, under enough concurrent load, causes RavenDB to reset the `bulk_docs` connection mid-write (`Raven.Client.Exceptions.RavenException` wrapping `HttpRequestException`/`IOException`/`SocketException(ConnectionReset)`, sometimes preceded by a `503 ServiceUnavailable`). Root-cause investigation ruled out CPU (workers and DB both stayed well under their caps), memory, disk I/O (confirmed via a provisioned-IOPS EC2 volume — throughput headroom made it *worse*, not better), and `ParallelismFactor` before landing here: the RavenDB container itself never crashed or restarted during any of this (`RestartCount=0, OOMKilled=false, Status=running` throughout, confirmed by polling `docker inspect` live during a failing run) — it stays healthy and simply resets the connection under contention, a transient condition, not a real error.
  - Every dispatcher method that talks to RavenDB (`PushMessage`/`PushMessageAsync`, `BulkPushMessageAsync`, `PullMessagesAsync`, `HasJobsAsync`, `DestroyBucketAsync` — `CreateBucketAsync` is a no-op, skipped) now routes through a shared `ExecuteWithRetry`/`ExecuteWithRetryAsync` helper: up to 6 total attempts (1 initial + 5 retries) on the specific connection-reset pattern (checked via walking the exception chain for `SocketException.SocketErrorCode == ConnectionReset`, not a blanket catch-all), with an escalating backoff of `retryNumber * 250ms` between attempts (250, 500, 750, 1000, 1250ms). Each retry attempt logs at `Debug` (`IJobMasterLogger`, category `AgentWorker`, newly injected into this repository's constructor); only the final exhausted attempt logs at `Error` before rethrowing — the exception is never swallowed. `PushMessage`/`PushMessageAsync` open a fresh session per attempt (a session shouldn't be reused after a failed `SaveChangesAsync`); `BulkPushMessageAsync` recreates its `BulkInsert` the same way; `PullMessagesAsync`/`DestroyBucketAsync` are safe to retry wholesale since RavenDB's `SaveChangesAsync` is transactional (an aborted write leaves no partial state) and query-based deletes are idempotent.
  - Validated empirically, not just built-and-assumed: reproduced the failure locally with `USE_PROJECT_REFS=true` (the benchmark harness normally builds worker images against the published NuGet package, not local source — temporarily overridden for this investigation only, reverted after), then confirmed the fix at both 5 and 20 workers, at 25k and 100k bursts, and across every scheduling-throttler capacity/timeout combination tried below — 100% clean (`Lost=0, Duplicated=0`) on every retry-enabled run, including one 100k run that needed 46,453 individual retries (0 exhausted) to get there.

#### Changed
- **RavenDB's default scheduling-throttler capacity/timeout retuned from `(30, 500)` to `(200, 2500)`** (`src\Providers\JobMaster.RavenDb\RavenDbJobMasterRuntimeSetup.cs`, `schedulingThrottlerSettingsTemplate` in `RegisterForAgent`): found while sweeping capacity/timeout combinations to see whether the throttler itself could reduce how often the connection-reset above occurs (independent of the retry fix, which handles it regardless). The throttler's acquire-timeout is short enough by default that under contention it frequently fails to acquire a slot within the window and **fails open** (lets the operation through anyway, rather than blocking — existing documented behavior, see `project_throttler_jitter_validated` in project memory) — so a low-capacity, short-timeout combination is the worst case: the cap is tight enough to be hit constantly, and the short timeout means it's bypassed constantly too, letting an uncontrolled burst of concurrent requests reach RavenDB at exactly the moments it's already most contended. Swept capacity 5/30/100/150/200/250 at both 500ms and 2500ms/5000ms timeouts against a 20-worker/25k-job burst, counting retries-needed as the comparison signal (all configs eventually reached `Lost=0` thanks to the retry fix above, so retry volume was the only differentiator left): `(5, 500)` was worst (4,362 retries), `(200, 2500)` was among the best (187-235 retries across two reps) with no straggler tail in raw-vs-trimmed execution throughput, unlike `(100, 2500)` which had fewer retries in one rep (235) but a severe straggler gap (22 jobs/sec raw vs 156 trimmed) in another. `internalThrottlerSettingsTemplate` (agent) and `throttlerSettingsTemplate` (master) were left unchanged at `(5, 2500)`/`(5, 5000)` respectively — only the scheduling-agent throttler was in scope for this investigation.

### JobMaster.Dashboard 0.0.4-alpha.2
#### Fixed (security)
- **`POST {basePath}/oauth/confirm` skipped `state` validation whenever the request omitted it** (`Endpoints\DashboardOAuthEndpoints.cs`): the check was `if (!string.IsNullOrEmpty(request.State) && request.State != flowState.State) return BadRequest(...)`, so a `null`/empty `state` bypassed the comparison entirely instead of failing it. The SPA callback page forwards whatever `state` query param it finds in the URL verbatim (`routes\[[base]]\oauth-callback\+page.svelte`), so a crafted callback URL with `state` omitted reached the server with the check disabled — leaving PKCE (`code_verifier`, bound to the victim's own flow cookie) as the only remaining anti-CSRF defense, which not every IdP enforces for confidential (client-secret) clients. Found during a security review of the OAuth flow; fixed by requiring `state` unconditionally: `if (string.IsNullOrEmpty(request.State) || request.State != flowState.State) return BadRequest(...)`. No behavioral change for any caller that already sends `state` (the SPA always does).

### JobMaster.Dashboard 0.0.4-alpha
#### Added
- **OAuth/SSO login, backend-driven Authorization Code + PKCE flow** (`JobMaster.Dashboard\Configurations\Auth\`, `Ioc\Selectors\Auth\`, `Endpoints\DashboardOAuthEndpoints.cs`, `OAuthFlow\`): `JobMaster.Dashboard`'s own backend is the OAuth client — it exchanges the authorization code and resolves identity itself, so the IdP's `access_token`/`id_token` never reaches the browser. Frontend orchestrates the two hops rather than the backend doing raw redirects: `GET {basePath}/oauth/{key}` returns `{ state, url }` (no redirect), the SPA navigates the browser to `url` itself, the shared `{basePath}/oauth-callback` page (`src\dashboard\src\routes\[[base]]\oauth-callback\+page.svelte`) posts `{ code, state }` to `POST {basePath}/oauth/confirm`, which does the actual code exchange, identity resolution, and JWT minting.
  - **Config shape**: unlike every other `Config*Auth()` builder (one config instance per `DashboardAuthType`), OAuth is a group — `OAuthAuthConfig : DashboardAuthTypeConfig` holds `IList<OAuthProviderConfig> Providers` plus group-level `TokenIssuer`/`OnLoginSucceeded`/`FlowStateStorage`/`CustomFlowStateStorageType`, preserving the one-config-per-type invariant `JobMasterDashboardExtensions` relies on elsewhere while still allowing N providers. `OAuthProviderConfig` deliberately does **not** derive from `DashboardAuthTypeConfig` (it has no `AuthType`/`Disabled` of its own — disabling happens at the `DashboardAuthType.OAuth` group level via `DisableAuth`, which now handles `OAuth` like every other type instead of throwing a guard).
  - **Fluent API — group vs. per-provider selector split** (`IJobMasterDashboardOAuthSelector`/`IJobMasterDashboardOAuthProviderSelector`): `IJobMasterDashboardOAuthProviderSelector` extends `IJobMasterDashboardOAuthSelector`, so `.AddOAuthProvider(...)` can flow directly back into another `.AddOAuthProvider(...)` or a group-level setter (`WithTokenIssuer`/`WithStorage`/`WithTabLabel`) without an explicit `.Done()`/`Build()` terminator — plain interface inheritance was sufficient since group-level and per-provider member names never collide (confirmed early in design: a per-provider `WithTokenIssuer` override was deliberately *not* added, since every provider under one `ConfigOAuth()` call must mint the same shape of JWT against the same `JobMaster.Api`, so there was never a real use case for one, and it would have forced explicit interface implementation to resolve the name clash with the group-level version).
  - **Identity resolution** (`DashboardOAuthEndpoints.IdentityFromIdToken`/`IdentityFromUserInfo`): decodes the token response's `id_token` claims directly if present (no signature verification — the token just came from a direct, TLS-authenticated POST to the provider's own token endpoint, so there's no networked attacker positioned to forge it); otherwise calls `UserInfoUrl` (bearer-authed with `access_token`) for providers with no OIDC `id_token` (e.g. classic GitHub OAuth Apps). Both build `OAuthUserIdentity.Subject = "{providerKey}:{id}"`, deliberately provider-prefixed and preferring a stable id (GitHub's numeric `id` claim) over a renameable one (`login`) — confirmed with Hugo this is correct identity-correctness behavior, not something to special-case for friendlier display (see `feedback_jwt_sub_display_not_framework_concern` in project memory).
  - **Flow-state storage** (`OAuthFlow\`): `IJobMasterOAuthFlowStateStorage.BeginAsync`/`ConsumeAsync`, three built-ins (`CookieOAuthFlowStateStorage` via `ITimeLimitedDataProtector`, `InMemoryOAuthFlowStateStorage`/`DistributedOAuthFlowStateStorage` reusing the same `IMemoryCache`/`IDistributedCache` wiring credential retention already uses) plus a `UseCustomStorage<T>()` escape hatch mirroring `RegisterJwtBearerAuthProvider<T>()`'s existing convention on the `JobMaster.Api` side. `CancellationToken` params were deliberately dropped from this interface and from `IJobMasterAuthRetentionStorage` (see below) — confirmed with Hugo it keeps the surface simpler for what are always short-lived, non-cancelable lookups.
  - **`IAuthRetentionService` renamed to `IJobMasterAuthRetentionStorage` and promoted `internal` → `public`** (`AuthRetention\`), its 3 built-in implementations renamed to match (`InMemoryAuthRetentionStorage`/`DistributedAuthRetentionStorage`/`NullAuthRetentionStorage`), `StoredAuth` renamed to `RetainedCredential`. Promoted because a real external implementation needs to see the interface and its return type; renamed for consistency with the new `IJobMasterOAuthFlowStateStorage` sibling and because a public interface's name should describe what it does (store/get/remove) rather than carry a legacy `...Service` suffix that would be awkward to change later once public. `IJobMasterDashboardAuthRetentionSelector` gained the matching `UseCustom<T>()` hatch.
  - **`GET {basePath}/whoami`** (`JobMaster.Api\Endpoints\WhoAmIEndpoints.cs`, `ApiModels\ApiWhoAmIModel.cs`) — the one genuine `JobMaster.Api` change this feature needed (everything else stayed API-untouched by design). Added to let the Dashboard show an API key's registered owner name after login, which it has no other way to learn (the dashboard only ever holds the raw secret, never the server-side name-to-secret mapping). Reuses the identity the existing `MapJobMasterApi` endpoint-filter already resolves per request — stashed into `HttpContext.Items` under a private key (`JobMasterApiEndpointRouteBuilderExtensions.GetResolvedIdentity`) instead of calling `IJobMasterIdentityProvider.GetIdentityAsync` a second time, avoiding a redundant lookup (and, for a custom `IJobMasterApiKeyAuthProvider`, a redundant possible I/O call). Dashboard's `ApiClientUtil.GetWhoAmI` (`src\dashboard\src\lib\api\api-client-util.ts`) wraps the call in try/catch and treats any non-2xx (including 404 against an older `JobMaster.Api` without this endpoint) as "no display name" rather than failing login — approved by Hugo via an explicit tradeoff discussion before writing the endpoint, since "no changes to `JobMaster.Api`" had been a running design pillar for the OAuth work specifically.
  - **Uniform "signed in as" display name across all login types** (`src\dashboard\src\lib\api\credentials.ts`, `lib\components\Login.svelte`, `routes\[[base]]\oauth-callback\+page.svelte`): USER_PASSWORD uses the typed username; JWT_SIMPLE/JWT_CUSTOM_FORM/OAUTH all decode the `sub` claim of the JWT the browser actually ends up holding (`decodeJwtSubject`, base64url decode + `JSON.parse`, no signature check — display-only); API_KEY calls the new `/whoami`. OAuth originally returned a `name`/`email`/`login`-preferring `displayName` field from `/oauth/confirm` (computed server-side via `TryGetClaim`) — removed in favor of the same client-side `sub`-decode every other JWT-bearing type uses, per Hugo's explicit request for uniformity once the inconsistency was pointed out.
  - **`PublicAuthProviderConfig.Id` renamed to `Key`**, **`PublicAuthConfig.OAuthTabLabel` added** (`Configurations\Public\`) — `DashboardPublicConfigConvertUtil.ToPublicAuth` now expands the single `OAuthAuthConfig` into N public entries via `ToPublicAuthProviders`, hardcoding `HeaderName="Authorization"`/`Scheme="Bearer"` on every one (all OAuth logins end up as the same shape of bearer JWT, so no per-provider disambiguation is needed client-side).
  - **`+layout.svelte` header**: the account indicator went through several rounds of live UI iteration with Hugo — inline "Signed in as X" text next to the cluster dropdown → its own stacked icon+name row above the dropdown → a second, separate dropdown to the cluster dropdown's right → finally merged back into the *same* single dropdown trigger, user icon+name on the left of the cluster info (divided by a `w-px` separator), with "Signed in as X" and the Logout button sharing one row inside the (single) opened menu. Logout intentionally stays visible on that row even when `signedInAs` is empty (e.g. `/whoami` 404s against an older Api), so a logged-in user is never left with no way to log out.

#### Fixed (found live-testing against mock IdPs and a real GitHub OAuth App)
- **`GET`/relative `TokenUrl`/`UserInfoUrl` failing** — `HttpClient` from `IHttpClientFactory.CreateClient()` has no `BaseAddress`; added `ResolveUrl(HttpContext, string)` in `DashboardOAuthEndpoints.cs` to prefix `{scheme}://{host}` when a configured URL isn't already absolute, needed for the sample's mock IdP endpoints (real IdPs always configure absolute URLs).
- **GitHub `userinfo_failed`** — GitHub's REST API rejects any request with no `User-Agent` header; added `client.DefaultRequestHeaders.UserAgent.ParseAdd("JobMaster.Dashboard")` in the confirm endpoint's shared `HttpClient`.
- **`IDictionary<K,V>` has no `GetValueOrDefault`** — only `Dictionary<K,V>` (concrete) and `IReadOnlyDictionary<K,V>` expose it; `OAuthUserIdentity.Claims` is typed as the plain `IDictionary` interface. Added a local `TryGetClaim` helper using `TryGetValue` (later removed along with the whole server-side claim-preference `displayName` computation, see Added above).
- **OAuth button label duplication** ("Sign in with Sign in with Mock Red") — the sample's `displayName` values already read "Sign in with X", and `Login.svelte`'s template unconditionally prepended "Sign in with {displayName}" on top. Fixed in the template (`{provider.displayName ?? \`Sign in with ${provider.key}\`}` — show `displayName` verbatim when set, only synthesize a fallback when absent) rather than changing the sample's config values, per Hugo's explicit correction.
- **Stale "Signed in as" persisting across login types** — `signedInAs` in `+layout.svelte` was only ever set in `onMount` (the OAuth full-page-reload path) and only cleared in `logout()`; `Login.svelte`'s `onLogin(...)` callback (used by every non-OAuth login type) never touched it, so a name from a prior OAuth login lingered after switching to API Key/Username-Password. Fixed by having `Login.svelte` explicitly pass back the just-used credential's `displayName` (or `null`) through `onLogin(...)`, and hardening `onMount`'s early-return branches to also reset `signedInAs = null`.
- **`OAuthTabLabel` serialization mismatch** — System.Text.Json's default camelCase naming policy only lowercases the *first* character of a PascalCase name, so `OAuthTabLabel` serializes as `oAuthTabLabel`, not the `oauthTabLabel` the frontend type first assumed. Fixed by matching the frontend field name to the verified runtime output rather than fighting the serializer.
- **`samples\JobMaster.SampleWeb\JobMaster.SampleWeb.csproj`** was missing `JobMaster.Dashboard` from its `UseProjectRefs`-conditional `ItemGroup`s — always built against the last-published NuGet package regardless of local Dashboard edits, silently masking every fix above during earlier test iterations. Added to both the `PackageReference` and `ProjectReference` groups, matching every sibling package.

### 0.0.10-alpha
#### Added

- **`DisablePriority` feature** (`IClusterConfigSelector`, `IClusterStandaloneConfigSelector`, `ClusterDefinition`, `ClusterConfigBuilder`, `JobMasterRuntime`, `JobMasterScheduler`, `ClusterJsonConfig`): `ClusterDefinition.DisabledPriorities: HashSet<JobMasterPriority>` stores the set of disabled priorities. `ClusterConfigBuilder.DisablePriority` appends to it and is also wired via `ConfigFromJson` (`disabledPriorities` JSON array). `JobMasterRuntime.PreValidation` iterates registered handler types and their `[JobMasterPriority]` attributes (falling back to `Medium` for undecorated handlers) — any match against `DisabledPriorities` throws with the handler name and priority in the message. Static recurring schedule priorities are validated in the same pre-start phase. `JobMasterScheduler.Schedule`/`ScheduleAsync`/`OnceNow`/`OnceNowAsync` each resolve the effective priority (call-site → attribute → Medium default) and throw `InvalidOperationException` immediately if it's disabled, before any transport write. Bucket creation (`ClusterConfigBuilder.Finish`) forces `BucketQty[disabledPriority] = 0` so no bucket slots are ever allocated for a disabled level even if `BucketQtyConfig` wasn't called for it.

- **`IBaseClusterConfigSelector<TSelector>` — CRTP base interface** (`JobMaster.Abstractions.Ioc.Selectors`): new generic interface using the Curiously Recurring Template Pattern (`where TSelector : IBaseClusterConfigSelector<TSelector>`) that exposes only connection and identity methods (`SetAsDefault`, `ClusterId`, and all internal provider-connection methods). `IClusterConfigSelector` now extends `IBaseClusterConfigSelector<IClusterConfigSelector>` — because `ClusterConfigBuilder`'s existing methods already return `IClusterConfigSelector`, no explicit interface implementations are needed in the builder. The constraint on provider extension methods is `where T : IBaseClusterConfigSelector<IClusterConfigSelector>` (hardcoded `IClusterConfigSelector` as the type arg, NOT `T`) so the methods work for both `T = IClusterConfigSelector` and `T = IBaseClusterConfigSelector<IClusterConfigSelector>` without ambiguity. `ConfigFromJson` overloads and `EnableMirrorLog` remain only on `IClusterConfigSelector`.

- **`ConfigFromJson` — JSON DTOs and connection-options plugin mechanism** (`JobMaster.Sdk.Ioc.Setup.Json`, `JobMaster.Sdk.Abstractions.Ioc`): three internal binding DTOs — `ClusterJsonConfig`, `AgentConnectionJsonConfig`, `WorkerJsonConfig` — mirror the fluent selector surface (cluster settings, `DisabledPriorities`, `AgentConnections`, `Workers`, each with an optional `ConnectionOptions: Dictionary<string, object>`). `ClusterConfigBuilder.ConfigFromJson(IConfiguration)`/`(string jsonOrFilePath)`/`(Stream)` bind/deserialize into `ClusterJsonConfig` and hand off to `ApplyJsonConfig`. Provider-specific `ConnectionOptions` (e.g. NATS auth/TLS keys) are applied through a new plugin interface, `IConnectionOptionsStrategy` (`SetOptions` for both `IClusterConfigSelector` and `IAgentConnectionConfigSelector`), keyed by `RepoType`. `ConnectionOptionsStrategyFactory.Discover()` reflects over all loaded, non-dynamic assemblies at static-init time for concrete parameterless-constructible `IConnectionOptionsStrategy` implementations and indexes them by `RepoType`; `Create(repoType)` throws `InvalidOperationException` if no strategy is registered for the given repo type (e.g. provider assembly not referenced). `NatsJetStreamConnectionOptionsStrategy` is the first implementation: validates every options key against a known-key allowlist (throws `ArgumentException` on an unrecognized key), builds `NatsAuthOpts` from `username`/`password`/`token`/`credentialsFile`/`nkey`/`jwt`, and `NatsTlsOpts` from `tlsCertBundleFile`/`tlsCertBundleFilePassword`/`tlsCaFile`/`tlsInsecureSkipVerify`/`tlsMode` (parsed as `TlsMode`, throws `ArgumentException` on an invalid value) — both appended via `AppendAdditionalConnConfigValue`. Its `SetOptions(IClusterConfigSelector, ...)` overload always throws, since NATS JetStream isn't supported as a cluster master repository.

- **`AddJobMasterClusterForApi` — two overloads** (`JobMaster.Api`, `JobMasterClusterApiExtensions`): wraps the existing `AddJobMasterCluster` overloads and restricts the callback to `Action<IBaseClusterConfigSelector<IClusterConfigSelector>>`, preventing accidental worker/handler registration in API-only deployments. After calling `configure(selector)`, `EnsureApiDefaultSet` checks `BootstrapBlueprintDefinitions.Clusters.Any(c => c.IsDefault)` — if nothing has claimed default yet, the current selector calls `SetAsDefault()`. This means the first `AddJobMasterClusterForApi` call silently becomes the default, and all subsequent ones skip the check. The comment on `EnsureApiDefaultSet` documents the rationale: API routing is always cluster-ID-explicit, so the "default" is never consulted in practice, but the runtime's `PreValidation` still requires one cluster to be marked default when multiple are registered.

- **Reserved `master-fallback-agent-conn` agent connection** (`JobMasterConstants`, `JobMasterClusterConnectionConfig`): new `AddMasterFallbackAgentConnectionString()` lazily registers a connection that reuses the cluster's own connection string/repository type, the same pattern already used for the standalone connection (`AddStandaloneAgentConnectionString`). Resolved automatically via `TryGetAgentConnectionConfig` and reserved against use by real agents in `JobMasterRuntime.PreValidation`. This is the connection the "fallback bucket" mechanism now uses instead of the Coordinator's own connection — see below.
- **`AgentWorkerModeExtensions.Is(AgentWorkerMode)`** (`JobMaster.Abstractions.Models`): `Full` satisfies checks for `Coordinator` (and any other mode) since it also runs those runners. Replaces the ad-hoc `mode == Coordinator || mode == Full` comparisons in `WorkerClusterOperations.CountActiveCoordinatorWorkersAsync` and the new bootstrap-time fallback-connection registration in `JobMasterRuntime`.
- **`IClusterConfigSelector.DataRetentionTtl(TimeSpan)` / `RetainDataForever()` / `IClusterStandaloneConfigSelector.ClusterDataRetentionTtl(TimeSpan)` / `ClusterRetainDataForever()`**: the cluster-wide data retention TTL can now be set at bootstrap time via the fluent selector and `ConfigFromJson`. `RetainDataForever()` sets `TimeSpan.Zero` explicitly and is an alias for `DataRetentionTtl(TimeSpan.Zero)`. `DataRetentionTtl(TimeSpan)` validates: if `value > Zero && value < JobMasterDefaults.MinDataRetentionTtl` (10 minutes) it throws `ArgumentException`; zero or negative is normalized to `TimeSpan.Zero`. `ClusterDefinition.DataRetentionTtl` stays `TimeSpan?` (null = not configured by user code) and merges via the usual `??` in `JobMasterRuntime.StartAsync`: `modelToSave.DataRetentionTtl = clusterDefinition.DataRetentionTtl ?? modelToSave.DataRetentionTtl`. `ClusterConfigurationModel.DataRetentionTtl` is now non-nullable `TimeSpan` (was `TimeSpan?`); `TimeSpan.Zero` is the "infinite / no purge" sentinel — this is backward-safe because normal code always initialized the field before persisting. `JobMasterDefaults.DataRetentionTtl` changed from 30 days to `TimeSpan.Zero` (infinite), preparatory for a future archive-cluster feature where archive clusters must not auto-delete data by default. `JobMasterDefaults.MinDataRetentionTtl = TimeSpan.FromMinutes(10)` added as the lower bound on positive TTLs.
- **Adaptive `SucceedInterval` on cleanup runners** (`DeleteOldFinalJobsRunner`, `DeleteOldLogsRunner`, `DeleteOldInactiveRecurringSchedulesRunner`): all three runners now compute `SucceedInterval` dynamically from `clusterConfigService.Get()` (cached, cheap) each time the property is accessed — using `Clamp(TTL/2, 5 min, 1 hr)` via `Math.Max`/`Math.Min` (netstandard2.0 has no `Math.Clamp(long)`). When TTL ≤ zero (infinite), the interval falls back to 1 hour (the runner will skip its tick anyway). `burstNext` standardized to 1 minute on all three runners. Rationale: a fixed interval (e.g. 5 min) under a short TTL (e.g. 10 min) ran cleanup at TTL/1 — half the window — producing unnecessary load; `TTL/2` keeps pace with how fast the backlog accumulates while staying within the retention guarantee.

- **Auto-archive feature** — finalized jobs/terminated recurring schedules are moved to a separate `ClusterMode.Archived` cluster before being purged, instead of hard-deleted. Builds directly on the `DataRetentionTtl`/`ClusterMode.Archived` groundwork above.
  - **Config surface** (`ClusterDefinition`, `IClusterConfigSelector`, `IClusterStandaloneConfigSelector`, `ClusterConfigBuilder`, `ClusterJsonConfig`, `ClusterConfigurationModel`): `DataRetentionTtl`/`ClusterDataRetentionTtl` gained an optional `string? targetArchivedClusterId = null` param (default keeps every existing call site compiling). `ClusterDefinition.SetDataRetentionTtl` (the method both selectors already shared) now also assigns the new `ClusterDefinition.TargetArchivedClusterId` / `ClusterJsonConfig.TargetArchivedClusterId` / `ClusterConfigurationModel.TargetArchivedClusterId` (persisted, merged in `JobMasterRuntime.StartAsync` the same `??` way as every other cluster setting). Named `TargetArchivedClusterId` (not `ArchivedClusterId`) specifically to read as "where this cluster archives *to*", not "this cluster's own archive state".
  - **Startup validation, synchronous** (`JobMasterRuntime.PreValidation`): added next to the existing "Passive and Archived clusters can not have buckets defined" check — an `Archived` cluster can't have agent connections defined, can't have non-Coordinator workers, can't reference itself as `TargetArchivedClusterId`, and if `TargetArchivedClusterId` is set it must resolve (via `BootstrapBlueprintDefinitions.Clusters`, not just a bare id match against connection configs) to a cluster definition whose own `ClusterMode == ClusterMode.Archived` — pointing at a non-archive cluster is rejected at boot, not just a nonexistent one.
  - **Startup validation, async** (`JobMasterRuntime.StartAsync`, per-cluster loop, right after `masterConfigService.Save(modelToSave)`): if the cluster resolves to `ClusterMode.Archived`, queries its own `IMasterJobsRepository`/`IMasterRecurringSchedulesRepository` for any row in a non-final status (`Enum.GetValues(typeof(JobMasterJobStatus)).Cast<JobMasterJobStatus>().Where(!IsFinalStatus)` for jobs; loops the non-final `RecurringScheduleStatus` values individually since `RecurringScheduleQueryCriteria` only supports a single `Status`) and throws if it finds one — guards against an archive cluster being fed live data by anything other than the archive path below.
  - **Repository layer** (`IMasterJobsRepository`/`SqlMasterJobsRepository`, `IMasterRecurringSchedulesRepository`/`SqlMasterRecurringSchedulesRepository`): each gained `BulkInsertIfNotExistsAsync`, `QueryFinalizedToPurgeAsync`/`QueryTerminatedToPurgeAsync`, and `DeleteByIdsAsync`. `PurgeFinalizedAsync`/`PurgeTerminatedAsync` were refactored from one combined select+delete transaction into `select ids → DeleteByIdsAsync(ids)`, with no change to external behavior or performance for clusters with no archive target. `QueryFinalizedToPurgeAsync`/`QueryTerminatedToPurgeAsync` mirror the same candidate WHERE/ORDER-BY as the purge methods but hydrate full rows (same `jobs_page`/`schedules_page` CTE-then-join-metadata shape already used by `BuildQuerySql`) instead of just ids, for the archive path. `BulkInsertIfNotExistsAsync` is `virtual` and ANSI-portable: batches at `JobMasterConstants.MaxBatchSizeForBulkOperation` (50), building one `INSERT INTO t (cols) SELECT ... WHERE NOT EXISTS (SELECT 1 FROM t WHERE cluster_id=@ClusterId_i AND id=@Id_i) UNION ALL SELECT ...` per batch (per-row-suffixed `DynamicParameters`, same pattern as `SqlMasterLogsRepository.BuildBulkInsertSql`), giving every row a fresh `Version`. Deliberately left as the portable base implementation only — provider-specific `ON CONFLICT DO NOTHING` (Postgres)/`INSERT IGNORE` (MySql)/`MERGE` (SqlServer) overrides are an intentional follow-up, not part of this change.
  - **Cross-cluster resolution** (`JobMasterClusterAwareComponentFactories`): added `TryGetFactory(string clusterId)` returning `IJobMasterClusterAwareComponentFactory?` (null if not registered) alongside the existing throwing `GetFactory` — matches the nullable-return `TryGet` convention already used by `JobMasterClusterConnectionConfig.TryGet`/`SqlGenerator.TryGet` (an initial `bool TryGetFactory(id, out factory)` draft was rejected in review for not matching this).
  - **Archive services** (new `IMasterJobArchiveService`/`MasterJobArchiveService`, `IMasterRecurringScheduleArchiveService`/`MasterRecurringScheduleArchiveService`, registered in `ClusterConfigBuilder` alongside the other `AddJobMasterComponent<...>()` calls): every cluster gets its own instance (ordinary per-cluster component), but only the *archive* cluster's instance is ever invoked, resolved cross-cluster via `JobMasterClusterAwareComponentFactories.TryGetFactory(targetArchivedClusterId)?.GetComponent<IMasterJobArchiveService>()`. The service doesn't need to know `TargetArchivedClusterId` itself — that lookup is the caller's job; the service just validates every incoming row is `IsFinalStatus()` (throws otherwise — defense in depth), reassigns each to its own cluster (new `JobRawModel.ReassignToArchiveCluster`/`RecurringScheduleRawModel.ReassignToArchiveCluster`, mirroring the existing `SetVersion` pattern, since `ClusterId` has a `protected` setter), and calls its own injected repository's `BulkInsertIfNotExistsAsync` — same-cluster DI throughout, no repository is ever touched across a cluster boundary directly.
  - **Runner wiring** (`DeleteOldFinalJobsRunner`, `DeleteOldInactiveRecurringSchedulesRunner`): when `cfg.TargetArchivedClusterId` is set and its factory resolves, the tick does `QueryFinalizedToPurgeAsync`/`QueryTerminatedToPurgeAsync` → `archiveService.BulkInsertIfNotExistsAsync(candidates)` → `DeleteByIdsAsync(ids)`; otherwise it's the unchanged `PurgeFinalizedAsync`/`PurgeTerminatedAsync` fast path. Archive-then-delete as two independent transactions (not delete-first-with-rollback-on-archive-failure) was a deliberate choice over holding a source-cluster DB transaction open across the cross-cluster network call to the archive service (long-held-lock/connection-pool risk); safety instead comes from `BulkInsertIfNotExistsAsync`'s idempotency — a crash between archive-commit and delete just means the next tick re-archives a no-op and retries the delete, so nothing is duplicated or lost. When a `TargetArchivedClusterId` is configured but its factory can't be resolved (the process this cluster is running in doesn't have that cluster registered/reachable), the runner logs `logger.Critical(..., JobMasterLogCategory.Cluster, BackgroundAgentWorker.ClusterConnConfig.ClusterId)` every tick before falling back to a plain delete — this is an explicit "you are losing data" signal rather than a silent fallback, since the whole point of configuring archiving is that nothing should be deleted unarchived.
  - **Trimmed runner set for archive-mode coordinators** (`JobMasterBackgroundAgentWorker.StartCoordinatorAsync`/new `LoadArchiveRunnersAsync`): a Coordinator worker on a `ClusterMode.Archived` cluster (checked via `GetClusterAwareService<IMasterClusterConfigurationService>()`) now starts only heartbeat + `DeleteExpiredGenericRecordsRunner`/`DeleteOldFinalJobsRunner`/`DeleteOldInactiveRecurringSchedulesRunner`/`DeleteOldLogsRunner`, instead of the full `LoadCoordinatorRunnersAsync` set — the bucket-assignment/scheduling runners (`AssignJobsToBucketsRunner`, `ScheduleRecurringJobsRunner`, `WorkerStopCoordinatorRunner`, etc.) would be permanent no-ops on a cluster that can never have buckets or live scheduling (`ClusterMode.Archived` already blocks `JobMasterSchedulerClusterAware.ScheduleAsync`/bucket creation). `Full`-mode coordinators are unaffected — `LoadFullRunnersAsync` still calls the original `LoadCoordinatorRunnersAsync`.

#### Changed
- **`WorkerDefinition.BucketQty` is now a sparse dictionary** (`WorkerDefinition`, `ClusterConfigBuilder`): previously `BucketQty` was always pre-seeded with all five priorities at qty 1. It is now an empty `Dictionary<JobMasterPriority, int>` at construction; `BucketQtyConfig(priority, qty)` only writes the explicitly configured entry. `ClusterConfigBuilder.Finish()` fills in the missing entries: unset priorities default to 1, disabled priorities (from `ClusterDefinition.DisabledPriorities`) are forced to 0. Validation in `Finish()` throws if any disabled priority has an explicit non-zero entry that the user explicitly set via `BucketQtyConfig`.

- **Provider extension methods genericized** (`JobMaster.Postgres`, `JobMaster.MySql`, `JobMaster.SqlServer`, `JobMaster.SqlBase`): `UsePostgresForMaster<T>`, `UseMySqlForMaster<T>`, `UseSqlServerForMaster<T>`, `UseSqlTablePrefixForMaster<T>`, and `DisableAutoProvisionSqlSchema<T>` are now generic with constraint `where T : IBaseClusterConfigSelector<IClusterConfigSelector>`. All call sites keep compiling unchanged — the constraint is satisfied by both `IClusterConfigSelector` and `IBaseClusterConfigSelector<IClusterConfigSelector>`.

- **Fallback bucket now backed by the master DB, not an in-memory queue** (`AssignJobsToBucketsRunner`): previously, when no real bucket was available past `NoBucketFallbackThreshold`, a "fallback bucket" was created using the Coordinator's own `AgentConnectionId`, but its jobs were pushed into a private in-process list (`FallbackBucketJobsOnboardingSource`) — the agent-side `CreateBucketAsync`/`HasJobsAsync`/`DestroyBucketAsync` calls that bucket creation/destruction triggered were therefore dead work against a repository nothing ever read from. Fallback buckets are now created against the reserved `master-fallback-agent-conn` connection and dispatched through the exact same path as regular buckets (`StandardBucketJobsOnboardingSource`, `DispatchJobToBucketAsync`), making fallback jobs durable across a Coordinator restart. `FallbackBucketJobsOnboardingSource` is deleted.
- **Fallback connection heartbeat tied to fallback bucket lifetime** (`AssignJobsToBucketsRunner.OnTickAsync`): heartbeats the reserved connection only while `fallbackBucket` is non-null. It's expected to show "dead" in the dashboard whenever no fallback bucket is active — a good sign the fallback path isn't being used.
- **Reserved connections exempt from dead-connection cleanup** (`CleanupDeadAgentConnectionsRunner`): `standalone-agent-conn` and `master-fallback-agent-conn` are now excluded from the deletion sweep regardless of heartbeat status, since both are expected to sit dead for long stretches by design.

#### Fixed
- **Orphaned fallback buckets when the owning Coordinator dies** (`AssignedLostBucketsRunner`, `MasterBucketsService`, `DestroyReadyToDeleteBucketsRunner`): if the Coordinator (or Full worker) that created a fallback bucket died, `MarkBucketAsLostRunner` correctly flagged the bucket `Lost`, but `AssignedLostBucketsRunner` could never find a live worker to reassign it to — no real worker can ever own the reserved `master-fallback-agent-conn` connection (see `JobMasterRuntime.PreValidation`) — so the bucket stayed `Lost` forever, along with its agent-side `message_dispatcher`/`bucket_dispatcher` rows, which are only ever cleaned up via the `Draining`/`ReadyToDelete`/`DestroyBucketAsync` path. The affected *jobs* weren't lost (`HeldOnMasterDeadlineTimeoutJobsRunner` reclaims them independently once their deadline passes, regardless of bucket status), but the rows themselves leaked permanently in the master DB. Same bug also reachable via a graceful stop if jobs were still present when `DestroyReadyToDeleteBucketsRunner` next swept the bucket (it would revert it to `Lost` instead of destroying it). Fixed: `AssignedLostBucketsRunner` now sends a `Lost` Fallback bucket straight to `ReadyToDelete` instead of searching for an assignable worker; `MasterBucketsService.DestroyAsync` and `DestroyReadyToDeleteBucketsRunner` now skip the "has jobs" guard for Fallback buckets and force-destroy them regardless — safe because fallback buckets never carry save-pending jobs, only jobs reserved for execution, which recover independently via the deadline runner. Also closed a related gap where a `WorkerDefinition.AgentConnectionName` could be set to the literal reserved string, bypassing the existing `AgentConnections`-only reservation check — `JobMasterRuntime.PreValidation` now rejects that too.

- **Worker could be assigned the reserved standalone connection in a non-standalone cluster** (`JobMasterRuntime.PreValidation`): `JobMasterClusterConnectionConfig.TryGetAgentConnectionConfig`'s lazy resolution for `standalone-agent-conn` has no `IsStandalone` guard — it purely pattern-matches on name and reuses the cluster's own connection string/repo type. A non-standalone cluster's `AddWorker(name, agentConnectionName)` accepts an arbitrary string, and `PreValidation` only checked `AgentConnections` (registered connections) against the reserved name, not `Workers`, so a worker could be pointed at `standalone-agent-conn` by mistake and silently resolve. Fixed with the same pattern already used for `master-fallback-agent-conn`: `PreValidation` now rejects any non-standalone worker whose `AgentConnectionName` equals `standalone-agent-conn`. (The reverse — a standalone-cluster worker pointing elsewhere — was already structurally impossible: `ClusterStandaloneConfigBuilder.AddWorker` has no connection-name parameter at all.)

#### Changed
- **`AgentConnectionId` is nullable for Coordinator workers** (`AgentWorkerModel`, `JobMasterBackgroundAgentWorker`, `IJobMasterBackgroundAgentWorker`): a Coordinator never creates/owns a bucket under its own connection (the fallback bucket it may create uses the separate reserved `master-fallback-agent-conn`, not its own) and is never eligible to claim a bucket for draining (`AssignedLostBucketsRunner` only selects `Drain`/`Full` workers) — so it has no functional need for an agent connection of its own, and now isn't *allowed* to have one. `JobMasterBackgroundAgentWorker.CreateAsync` enforces this as a hard rule: `Mode == Coordinator` with an `AgentConnectionName` configured throws; any other mode without one resolving throws (existing behavior, unchanged). `MasterAgentWorkersService.RegisterWorkerAsync`/`CreateValidatedWorkerAsync`/`StopGracefulWorkerAsync` and the private `AgentWorkerRecord.ToModel` now treat an empty persisted connection id as `null` instead of throwing via the single-string `AgentConnectionId` constructor. `KeepAliveAgentConnectionRunner` is no longer started for Coordinator workers in `JobMasterBackgroundAgentWorker.StartAsync` (previously started unconditionally for every mode). All Full/Execution/Drain-only call sites that read `AgentConnectionId` (bucket runner factories, drain runners, save-pending runners) are guaranteed non-null by the mode split and use `!` accordingly; `AssignedLostBucketsRunner`'s worker-connection match was reordered to filter by `Mode` (Drain/Full) before comparing `AgentConnectionId`, since a Coordinator can now appear in the alive-workers list with a null connection. API surface (`ApiAgentWorker.AgentConnectionId`/`AgentConnectionName`, `WorkersEndpoints` filtering) updated to match.
- **Coordinator connection-name validation moved to `JobMasterRuntime.PreValidation`**: rejecting a Coordinator with an `AgentConnectionName`, and rejecting a non-Coordinator worker whose `AgentConnectionName` doesn't resolve to a registered connection, now both fail fast at bootstrap (before any worker is created) instead of only surfacing per-worker inside `JobMasterBackgroundAgentWorker.CreateAsync`. The non-Coordinator check reports every offending worker by name in one message. `CreateAsync` itself was simplified accordingly — it now just resolves the connection, trusting `PreValidation`'s guarantees, instead of re-validating.
- **`IJobHandler` renamed to `IJobMasterHandler`** (`JobMaster.Abstractions`): brings the primary consumer-implemented extension point in line with the rest of the public surface (`IJobMasterScheduler`, `IJobMasterLogger`, etc.) and reduces collision risk with a very generic name in consuming code. `IJobHandler` is kept as `[Obsolete] interface IJobHandler : IJobMasterHandler` so existing implementations keep compiling without changes; `ClusterConfigBuilder`'s handler auto-registration and `JobsExecutionEngine`'s dispatch both check against `IJobMasterHandler`, so both old- and new-style handlers are picked up identically. Plan to drop the obsolete alias in a later release.

- **Reserved agent connection names renamed to a shared `JMReserved-` prefix** (`JobMasterConstants`): `StandaloneAgentConnName` (`standalone-agent-conn` → `JMReserved-standalone`) and `MasterFallbackAgentConnName` (`master-fallback-agent-conn` → `JMReserved-fallback`) now both derive from a new `ReservedAgentConnectionNamePrefix = "JMReserved-"` constant. `IsReservedAgentConnectionName(name)` was simplified from an `ISet<string>` membership check to `name.StartsWith(ReservedAgentConnectionNamePrefix, OrdinalIgnoreCase)`, so any future reserved connection using this prefix is automatically caught without touching this method — and any user-chosen connection name using the prefix is now itself rejected as reserved, closing off future collisions. Breaking on purpose (alpha, no production users yet): the old names are persisted as the connection identifier, so an existing standalone/fallback-bucket deployment must fully drain on the prior version before upgrading. `JobMasterRuntime.PreValidation`'s two separate `agentDefinitions` reserved-name checks (previously one per name, each with its own message) were consolidated into a single `agentDefinitions.FirstOrDefault(x => IsReservedAgentConnectionName(x.AgentConnectionName))` check with one standardized message (`'{name}' is a reserved agent connection name and cannot be used for other agents.`) — the two worker-side checks below it were deliberately left separate since they have different applicability conditions (`MasterFallbackAgentConnName` is always invalid for a worker's `AgentConnectionName`, `StandaloneAgentConnName` is only invalid for non-standalone clusters), so they aren't true duplicates of each other. Test literals in `AssignedLostBucketsRunnerTests`, `DestroyReadyToDeleteBucketsRunnerTests`, and `MasterBucketsServiceTests` that hardcoded the old raw string were updated to reference the constant.

- **`DisablePriority`/`RetainDataForever`/`DataRetentionTtl` validation deduplicated onto `ClusterDefinition`** (`ClusterDefinition`, `ClusterConfigBuilder`): `ClusterConfigBuilder.DisablePriority` and `ClusterStandaloneConfigBuilder.DisablePriority` were byte-for-byte identical (same Medium-priority guard, same `DisabledPriorities.Add`), as were their `DataRetentionTtl`/`ClusterDataRetentionTtl` validation bodies. Both are now `ClusterDefinition.DisablePriority(JobMasterPriority)` and `ClusterDefinition.SetDataRetentionTtl(TimeSpan)` instance methods — the two builder classes just delegate to the shared `ClusterDefinition` instance they both already mutate. No behavior change.

- **Fallback-bucket-destroy guard extracted to `BucketDestroyPolicy.CanBeSafelyDestroyedAsync`** (`BucketModel.cs`): `DestroyReadyToDeleteBucketsRunner` and `MasterBucketService.DestroyAsync` each independently duplicated the same condition (`bucketType != BucketType.Fallback && await dispatcher.HasJobsAsync(...)`) plus the same explanatory comment. Both now call the shared `BucketDestroyPolicy.CanBeSafelyDestroyedAsync(IAgentJobsDispatcherService, BucketModel)`. Deliberately keyed on `BucketType.Fallback`, not "does this bucket use a reserved connection" — standalone buckets also use a reserved connection (`JMReserved-standalone`) but are ordinary buckets that must still wait for their jobs to drain before destruction; only the fallback-bucket mechanism is exempt from the guard. No behavior change.

#### Changed
- **Fallback bucket priority selection now respects `DisablePriority`** (`AssignJobsToBucketsRunner.EnsureFallbackBucketAsync`): both `DisablePriority` and the fallback bucket's initial hardcoded `JobMasterPriority.Critical` were introduced in this same release, so this isn't a regression fix — it's the fallback path needing to account for the new `ClusterDefinition.DisabledPriorities`/`JobMasterClusterConnectionConfig.IsPriorityDisabled` check once both landed. Bucket creation for the fallback path bypasses normal `BucketQty` sizing entirely, so nothing downstream would otherwise reject an assignment to a disabled priority. Implemented with a `FallbackPriorityPreference` array (`Critical`, `High`, `Medium`) and a new `ResolveFallbackPriority()` that returns the first non-disabled entry; `Medium` can never be disabled (enforced in `ClusterDefinition.DisablePriority`), so this is guaranteed to resolve. Both the bucket's `CreateAsync` call and `fallBackRunner.DefineBucketId` use the resolved priority instead of a hardcoded literal. Covered by two new tests in `AssignJobsToBucketsRunnerTests` (`WhenCriticalIsDisabled_FallsBackToHighPriority`, `WhenCriticalAndHighAreDisabled_FallsBackToMediumPriority`).

- **`ConnectionOptionsStrategyFactory.Discover()` unguarded reflection scan** (`ConnectionOptionsStrategyFactory`): unlike the near-identical handler-type scan added in `JobMasterRuntime.PreValidation` in this same release, `Discover()`'s `a.GetTypes()` call had no try/catch. Since `Strategies` is a `static readonly` field, a `ReflectionTypeLoadException` thrown by any unrelated loaded assembly on first use (i.e. the first `ConfigFromJson` call with a `connectionOptions` dictionary) would permanently poison the type — every subsequent `Create(...)` call for the rest of the process's lifetime immediately rethrows `TypeInitializationException` without ever retrying `Discover()`, per normal CLR static-initialization semantics. Fixed by wrapping the `GetTypes()` call the same way `JobMasterRuntime.cs` already does (`try { return a.GetTypes(); } catch { return Array.Empty<Type>(); } }`).
- **`ProtectConnectionChanges` was never persisted** (`MasterAgentConnectionService.SaveConnectionAsync`): the `protectChanges` parameter — correctly passed in from `JobMasterRuntime` as `agentDefinition.ProtectConnectionChanges` — was never assigned to the persisted `AgentConnectionRecord`, on creation or update. So no connection could ever actually become "protected" in the database regardless of configuration; `ProtectConnectionChanges` was always `false`. Fixed: it's now written on every save, so protection can also be toggled by changing config and restarting.
- **Protected connections could never be cleaned up, even once truly abandoned** (`CleanupDeadAgentConnectionsRunner`): previously `ProtectConnectionChanges == true` connections were unconditionally excluded from the deletion sweep forever. `ProtectConnectionChanges` is about detecting a silently-changed underlying connection at bootstrap (the fingerprint check in `JobMasterRuntime`) — it's unrelated to deletion timing, so protected and unprotected connections now share the same dead threshold (`DeleteAgentConnectionThreshold`, 30 minutes — renamed from `DeadAgentConnectionThreshold` since it isn't about detecting "dead," `IsAlive()`'s 45s window already does that, it's specifically how long a dead connection is left alone before being deleted); `SafeDeleteConnectionAsync` still only deletes once the connection has no buckets left, so a connection is never removed out from under work that still needs to drain. The existing early-warning critical log (dead + protected + still has buckets) is unchanged. `CleanupDeadAgentConnectionsRunner` was also fully dead code until now — nothing instantiated it in any `Load*RunnersAsync` method — so it's now started in `LoadCoordinatorRunnersAsync`.
- **Agent connection save/delete race condition**: `MasterAgentConnectionService.SaveConnectionAsync` (fingerprint creation/update) and `SafeDeleteConnectionAsync` now both acquire the same per-connection distributed lock (`JobMasterLockKeys.AgentConnectionLock`) before touching a connection's record, so a concurrent save and delete for the same connection can no longer race. `SaveConnectionAsync` retries briefly (up to ~2s) to ride out concurrent bootstrap from multiple processes registering the same shared connection; `SafeDeleteConnectionAsync` just skips this cycle if the lock is held, since the cleanup runner retries every 5 minutes anyway.
- **`(LastHeartbeatAt ?? FingerprintCreatedAt)` assumed the heartbeat, when present, is always more recent than the fingerprint-creation time** (`AgentConnectionModel`, `CleanupDeadAgentConnectionsRunner`): not true after a connection is deleted and later recreated — the heartbeat log entry from the previous incarnation is never cleared, so a stale old heartbeat could outlive a brand-new `AgentConnectionRecord` and make a just-recreated connection look immediately dead/eligible for deletion. Fixed by resolving `AgentConnectionModel.LastHeartbeatAt` once, at fetch time (`MasterAgentConnectionService.ToModel`), as whichever of the raw heartbeat and `FingerprintCreatedAt` is more recent — the property is now non-nullable `DateTime`, and `IsAlive()`/`CleanupDeadAgentConnectionsRunner`'s dead-threshold check both just read it directly instead of each re-deriving the same fallback.
- **`IsAlive` standardized across `AgentConnectionModel`, `AgentWorkerModel`, and `HostModel`**: `AgentWorkerModel.IsAlive` was a settable `bool` property (populated by `MasterAgentWorkersService.ToModel` from a separately-computed `isAlive` bool) instead of a computed method like the other two models — and, same as the connection bug above, its `LastHeartbeat` could go stale-relative-to-recreation if a worker/host record was deleted and recreated without a matching heartbeat-log cleanup. Fixed by applying the exact same pattern used for `AgentConnectionModel`: `AgentWorkerModel.IsAlive`/`HostModel.IsAlive` are threshold comparisons over a non-nullable `LastHeartbeat`, resolved once at fetch time as `Max(rawHeartbeat, CreatedAt)` (`MasterAgentWorkersService.ToModel`, `MasterHostService.ToHostModel`). All three models' thresholds are also unified into one new constant, `JobMasterConstants.ResourceAliveThreshold` (30s heartbeat threshold + `ClockSkewPadding` = 45s), replacing three previously-inconsistent inline windows: `AgentConnectionModel` (90s), `AgentWorkerModel` (30s, no clock-skew padding), `HostModel` (45s, already correct but hardcoded). Every call site of the now-removed `AgentWorkerModel.IsAlive` property (`WorkersEndpoints`, `ApiAgentWorker.FromDomain`, `CleanupDeadWorkerRunner`, `MarkBucketAsLostRunner`) updated to call `IsAlive()`.
- **Agent-side fingerprint generation wasn't atomic under concurrent bootstrap** (`SqlAgentFingerprintResolver`): when a brand-new agent connection is bootstrapped by two processes at the same time (the exact scenario `MasterAgentConnectionService.SaveConnectionAsync`'s lock-retry loop was built to tolerate), each process independently generated its own random fingerprint GUID; the insert path was `INSERT ... WHERE NOT EXISTS (...)` followed by an *unconditional* `UPDATE` that always overwrote the row with the caller's own locally-generated value — regardless of whether that caller's `INSERT` actually won the race. So the "loser" process could return a fingerprint value that no longer matched what was actually persisted in the agent-side table, which would then surface as a false-positive "connection fingerprint has changed" failure on the next restart (fatal for any connection with `ProtectConnectionChanges = true`). Fixed: the resolver now does a plain `INSERT` relying on the existing `(cluster_id, agent_connection_id)` primary key for atomicity, catches the provider-specific duplicate-key exception, and on conflict re-reads and returns whatever the actual winner persisted instead of trusting its own local value. Matches the atomicity the NATS JetStream resolver already had (`CreateAsync` + re-read-on-conflict).
- **`IKnownExceptionIdentifier` silently assumed the cluster's own (master) repo type, breaking agent-side exception classification** (`JobMaster.Sdk.Abstractions.Exceptions`): the original `IKnownExceptionIdentifier.Identify(Exception ex)` resolved its provider strategy from `ClusterConnConfig.RepositoryTypeId` — i.e. the *cluster's own master* repo type — which is correct for every existing master-side caller (`MasterJobsService`, `MasterAgentConnectionService`, `SqlMasterJobsRepository` family, etc.) but silently wrong for the new `SqlAgentFingerprintResolver` fix above: an agent connection's repo type can differ from the cluster's master repo type, so an agent-side duplicate-key exception could be handed to the *wrong* provider's strategy and misclassified as unrecognized, propagating uncaught instead of being handled. The same master-repo-type assumption also affected `JobMasterRunner`'s generic tick-failure weighting (`CalcFailureWeight`), which can classify exceptions from any agent connection a runner happens to touch. Compounding both, `IKnownExceptionIdentifierStrategy` implementations were only ever registered in each provider's `RegisterForMaster` — never `RegisterForAgent` — so even a correct repo-type lookup could find nothing registered for an agent-only repo type. Fixed by giving `IKnownExceptionIdentifier` (impl: `KnownExceptionIdentifier`) two methods instead of introducing a second interface: `Identify(string repoType, Exception ex)` for callers that know exactly which repo type threw (`SqlAgentFingerprintResolver` with its own `AgentRepoTypeId`, `SqlMasterJobsRepository.IsDupeViolation` with `ClusterConnConfig.RepositoryTypeId`), and an `Identify(Exception ex)` overload for callers with no single connection in scope (`JobMasterRunner`, `RetryDeadlockPolicy`) that tries every strategy registered for the cluster and returns the first match — safe because the raw provider exception types each strategy pattern-matches on are mutually exclusive CLR types, so there's no real ambiguity to resolve by repo type, and cheap since a cluster only ever registers a handful of strategies. `IKnownExceptionIdentifierStrategy` is now also registered in `RegisterForAgent` for SqlServer/Postgres/MySql, so an agent-only repo type has its strategy available; `KnownExceptionIdentifier`'s strategy dictionary construction was made dedupe-safe (`GroupBy` + take first) since a repo type used for both the master and an agent connection now legitimately registers its strategy twice.
- **`ClusterDefinition.IsStandalone` changed from `bool` to `bool?`** (`ClusterDefinition`, `ClusterConfigBuilder`, `JobMasterRuntime`): when `IsStandalone` was a non-nullable `bool`, its default value of `false` was indistinguishable from a user explicitly setting `IsStandalone = false`. This meant that for clusters configured via `ConfigFromJson` (which never calls `ClusterStandaloneConfigBuilder`, so `ClusterDefinition.IsStandalone` was never set to `true` in code), the runtime merged the code-level `false` over the database-stored `true`, effectively stripping standalone mode on every restart. Now nullable; `JobMasterRuntime.StartAsync` resolves `var isStandalone = clusterDefinition.IsStandalone ?? modelToSave.IsStandalone` and uses `isStandalone` throughout. All boolean-guard comparisons updated to `clusterDefinition.IsStandalone == true` / `clusterDefinition.IsStandalone != true` pattern to handle the nullable correctly.

- **`NotifyChanges` called after the write instead of before, in 5 places** (`MasterAgentConnectionService.SaveConnectionAsync`/`SafeDeleteConnectionAsync`, `MasterHostService.RegisterNewHostAsync`/`UpdateStatsAsync`/`DeleteHostsAsync`): `IMasterChangesSentinelService.NotifyChanges` bumps a sentinel's `LastUpdate` timestamp (to `UtcNow + SentinelNotifyPadding`) so `SentinelCachedReader`-backed caches on other processes know to invalidate and re-fetch. Calling it *after* the DB write means any failure between the write and the notify call (an exception thrown by a later step, the process dying, etc.) leaves the write durably committed but the sentinel never bumped — every cached reader keeps serving pre-write data until its entry's own TTL naturally expires (`durationToExpire`, typically minutes), not just until the next poll. Calling it *before* the write is safe by construction: a failure between notify and write just costs a wasted re-fetch of still-unchanged data, never a permanently stale cache; and `SentinelNotifyPadding`'s forward padding exists specifically to cover the case where a concurrent reader's fetch races into the gap and reads pre-write data — that reader's freshly-cached entry still has `CreatedAt` earlier than the padded `LastUpdate`, so it's correctly re-invalidated on the next check instead of being trusted for the full TTL. `MasterAgentWorkersService` and `MasterBucketService` already notified before writing in every method; `MasterClusterConfigurationService.Save` was already correct too — only the 5 sites above were reordered.

#### Fixed
- **Message-size enforcement consolidated onto a single, correct checkpoint** (`JobMasterSchedulerClusterAware`, `AgentJobsDispatcherRepository`, `JobMasterRawMessage`): the size guard was previously duplicated and, on one path, missing entirely. `EnforceMasterStoreSizeLimit` (now `EnforceSizeLimit`) was called only inside the "held on master" branch of each scheduling method — the bypass branch (a bucket is available at schedule time) called `agentJobsDispatcherService.AddSavePendingJobAsync`/`AddSavePendingRecur(Async)` with no size check of its own in the scheduler at all, relying entirely on `AgentJobsDispatcherRepository`'s `EnforceDispatchSizeLimit`, called from inside `PushSavePendingJob(Async)`/`PushForProcessing(Async)`/`PushForSaving(Async)`/`BulkPushSavePendingJobAsync`. For a job that started out `HeldOnMaster` and was later picked up by the Coordinator and dispatched into a bucket, this meant the same job got checked twice, at two different points in its lifecycle, against data (`MsgData`/`Metadata`) that never changes between those two points. Consolidated: `EnforceSizeLimit` now runs once, unconditionally, at the top of every scheduling method (`ScheduleAsync(JobRawModel)`, `BulkScheduleAsync`, `Schedule(RecurringScheduleRawModel)`, `Schedule(JobRawModel)`, `ScheduleAsync(RecurringScheduleRawModel)`) — before the master-vs-bypass branch, so both paths are covered by one check. `EnforceDispatchSizeLimit` and all 6 of its call sites were removed from `AgentJobsDispatcherRepository` entirely.
- **`CalcEstimateByteSize` fully re-serialized the whole record just to measure it, and silently dropped `Metadata`'s size when fixed naively** (`JobMasterRawMessage`, `JobMasterSchedulerClusterAware`): the two `EnforceMasterStoreSizeLimit` overloads called `JobMasterRawMessage.CalcEstimateByteSize<T>(job, ...)` / `(recur, ...)` — the generic overload, which called `InternalJobMasterSerializer.Serialize<T>(payload)` to fully JSON-serialize the entire `JobRawModel`/`RecurringScheduleRawModel` object graph purely to call `.GetByteCount()` on the result and discard it; the serialized string was never otherwise used. Fixed by calling the string-based overload directly with `job.MsgData`/`recur.MsgData` — no serialization at all, just `UTF8.GetByteCount` on strings that already exist on the model. Because the old generic-overload path serialized the *whole* object, it had been accidentally capturing `Metadata`'s byte contribution as a side effect; switching to `MsgData` alone would have silently under-counted the estimate and weakened the size guard. `CalcEstimateByteSize` was given a `metadata` parameter (appended as the last parameter, default `null`, specifically so the generic overload's existing positional call didn't need to change) so `Metadata`'s size is now measured explicitly via a second `UTF8.GetByteCount` call, only when non-empty.
- **`IMasterClusterConfigurationService` was a dependency of the repository layer** (`AgentJobsDispatcherRepository` and its four concrete subclasses — `SqlServerJobsDispatcherRepository`, `PostgresJobsDispatcherRepository`, `MySqlJobsDispatcherRepository`, `NatsJetStreamJobsDispatcherRepository`): the only consumer of this dependency was `EnforceDispatchSizeLimit`, removed above — a repository reaching into a service-layer interface for `MaxMessageByteSize` was a layering inversion in its own right, independent of the duplicate-check bug. Removed the field and constructor parameter from the base class and all four subclasses; DI resolves these types by type through `AddKeyedTransient`/`GetRequiredKeyedService`, so no registration/factory changes were needed. `Tests/JobMaster.UnitTests/Repositories/AgentJobsDispatcherRepositoryTests.cs` was deleted — its two tests existed solely to exercise `EnforceDispatchSizeLimit` via reflection, which no longer exists.
- **`BulkScheduleAsync` could partially commit a batch before failing size validation** (`JobMasterSchedulerClusterAware.BulkScheduleAsync`): `EnforceSizeLimit` was called inside the same loop that also called `masterJobsService.AddAsync` for jobs held on master. An oversized job partway through a batch threw only after every preceding job in that same batch had already been durably written — the caller's exception gave no indication that part of the batch had committed, so a naive "catch and retry the whole list" pattern would duplicate the jobs that already succeeded. Fixed by validating every job's size in its own pass, with no side effects, before the bucket-assignment/persistence loop runs — one oversized job anywhere in the batch now fails the entire call before anything is written or dispatched.

#### Changed
- **`Manual*` background runners renamed to `Polling*`; `IsAutoDequeue*` renamed to `IsPollingBased*`** (`ManualJobsExecutionRunner` → `PollingJobsExecutionRunner`, `ManualSavePendingJobsRunner` → `PollingSavePendingJobsRunner`, `ManualSaveRecurringScheduleRunner` → `PollingSaveRecurringScheduleRunner`, `ManualDrainSavePendingRecurringScheduleRunner` → `PollingDrainSavePendingRecurringScheduleRunner`, `ManualDrainProcessingJobsRunner` → `PollingDrainProcessingJobsRunner`; `ManualDrainJobsRunner` in `ManualDrainSavePendingJobsRunner.cs` → `PollingDrainSavePendingJobsRunner`, file renamed to match; `IAgentRawMessagesDispatcherRepository.IsAutoDequeue` → `IsPollingBased`, `IAgentJobsDispatcherRepository.IsAutoDequeueForSaving`/`IsAutoDequeueForProcessing` → `IsPollingBasedForSaving`/`IsPollingBasedForProcessing`): "Manual" implied human intervention, when the runners are fully automated background loops on a fixed `SucceedInterval` — the actual distinction is push (transport delivers automatically, e.g. NATS) vs. poll (the SDK actively fetches on a schedule, e.g. SQL). `IsPollingBased` inverts `IsAutoDequeue`'s polarity (`true` for SQL/`false` for NATS, every call site's condition flipped to match) but names the mechanism neutrally rather than framing either side as a deficiency — a needs-based name (e.g. "requires polling") would misleadingly imply push is inherently the better option, which isn't true in practice: a polling-based agent connection tuned with a higher `TransientThreshold` can have *lower* Master DB overhead than constant push traffic. The four conformance test files under `Tests/JobMaster.IntegrationTests/RepoConformance/AgentMessages/` (`RepositoryAgentRawMessagesDispatcherManualDequeueConformanceTests` and its MySql/Postgres/SqlServer subclasses) were renamed to `...PollingConformanceTests` to match, including their `"manual-dequeue-*"` bucket-name string literals; the 3 matching runner unit test files were renamed and updated the same way, and `ManualDrainJobsRunnerTests` — which actually tested `ManualDrainSavePendingRecurringScheduleRunner`, a pre-existing name mismatch — became `PollingDrainSavePendingRecurringScheduleRunnerTests`. Purely internal (`internal` types, no public API surface) with no behavior change — not listed in `ChangeLog.md`.

#### Added
- **`JobMasterDocUrls`** (`JobMaster.Sdk.Utils`): new internal utility for building documentation links to embed in exception/validation messages. `Page(pagePath, reference?)` concatenates a fixed `BaseUrl` (`https://docs.jobmaster.hugoj0s3.dev/docs/`) with a page path and optional `#anchor`; page paths are centralized in a nested `Pages` class (currently just `NatsProvider`) so a doc move/rename is a one-line fix instead of a string hunt across call sites. First consumer: `NatsJetStreamJobMasterRuntimeSetup`'s `TransientThreshold` validation error, below.

#### Changed
- **NATS JetStream `TransientThreshold` cap raised from 2 to 5 minutes, and `MaxAckPending` now scales with it** (`NatsJetStreamConstants`, `NatsJetStreamConnector`, `NatsJetStreamRunnerBase`): jobs onboarded ahead of their execution time sit in the NATS stream as `Nak`'d, unacknowledged messages until they're due (the `TooEarly` path in `NatsJetStreamJobsExecutionRunner`), occupying the consumer's `MaxAckPending` budget for the entire parked duration, not just while being processed — so a `MaxAckPending` fixed relative to `bucketBufferSize` alone becomes an increasingly tight throughput ceiling as `TransientThreshold` (which gates how long jobs get parked) grows. `CalcMaxAckPending` now takes `TimeSpan transientThreshold` and computes `bucketBufferSize * max(transientThreshold.TotalSeconds / 30, 2)`, floored again at `MinMaxAckPending` (100) for small `bucketBufferSize` configs — this keeps the sustained-throughput ceiling (`MaxAckPending / hold-duration`) roughly constant across the whole allowed threshold range instead of degrading as `TransientThreshold` increases. `CreateOrUpdateConsumerAsync`/`CreateOrUpdateConsumerInternalAsync` gained a `transientThreshold` parameter (default: `NatsJetStreamConstants.MaxThreshold`); `NatsJetStreamRunnerBase` now injects `IMasterClusterConfigurationService` and reads the cluster's actual `TransientThreshold` once, at consumer-creation time (`!hasInitialized`), passing it through. `MaxThreshold` itself raised from `TimeSpan.FromMinutes(2)` to `TimeSpan.FromMinutes(5)`.

- **`MaxMsgs` (NATS consumer prefetch batch) decoupled from `MaxAckPending`, extracted to `CalcMaxMsgs`** (`NatsJetStreamConstants`, `NatsJetStreamRunnerBase.ListenMsgsAsync`): previously computed inline as `0.75 * CalcMaxAckPending(bufferSize)`, which meant the prefetch batch size implicitly shifted whenever `TransientThreshold` changed — not the intent, since prefetch size is about active-processing capacity, while `MaxAckPending` (per the change above) is about how much parked-message backlog is tolerated. `CalcMaxMsgs(bucketBufferSize) => (int)(Math.Max(MinMaxAckPending, bucketBufferSize) * 0.5)` is now a flat function of `bucketBufferSize` alone, reusing `MinMaxAckPending` as its floor so small buffer configs (e.g. test fixtures) don't end up with a near-empty fetch batch.

- **`NatsJetStreamConstants.MinConsumerAckWait` renamed to `AckWaitSafetyMargin`**: the old name implied it was itself a lower bound on `AckWait`, but `CalcAckWait` always adds it to `bucketBufferLeadTime` — it's the fixed component of that sum (clock-skew tolerance + a flat processing margin), not a minimum in its own right. No behavior change.

#### Fixed
- **NATS `TransientThreshold` validation error message was self-contradictory and didn't report the offending value** (`NatsJetStreamJobMasterRuntimeSetup`): the previous two-sentence message said "less or equal than" in one line and "less than" in the next, and never included the cluster's actual configured `TransientThreshold` — only the limit. Reworded to a single sentence reporting both the configured value and the limit, and appended a link to the NATS provider docs via `JobMasterDocUrls.Page(JobMasterDocUrls.Pages.NatsProvider, "transientthreshold-and-nats-capacity")`. The comparison itself (`clusterTransientThreshold > MaxThreshold` — a value exactly equal to the cap is valid) was unchanged, only the message text.

#### Fixed
- **`MarkBucketAsLostIfNotDrainingAsync` TOCTOU race could mark a bucket `Lost` after it had already moved past the exempt window** (`WorkerClusterOperations`): the status check read `masterBucketsService.Get(bucketId, BucketFastAllowDiscrepancy)` — a cached, possibly-stale snapshot — and, if the cached status wasn't `Draining`/`ReadyToDrain`/`Lost`, called `MarkBucketAsLostAsync` unconditionally with no lock and no re-check. A bucket that transitioned into an exempt status (picked up for draining, or already progressed to `ReadyToDelete`) between the stale read and the write could still be marked `Lost`, discovered live while diagnosing why the scenario-test drain-then-retire lifecycle never completed. Fixed: the method now takes the existing per-bucket distributed lock (`lockKeys.BucketLock(bucketId)`) before acting, re-reads the bucket via an uncached `QueryAsync(new MasterBucketQueryCriteria { BucketIds = [...] })`, and re-checks exemption under the lock via a new `IsExemptFromLostMarking(BucketStatus)` helper — which also now exempts `ReadyToDelete` for the first time (previously not exempted at all, so a bucket already on its way to deletion could be marked `Lost` out from under that path).
- **`MarkBucketReadyToDeleteRunner` self-deadlocked on stop** (`MarkBucketReadyToDeleteRunner`): after updating the bucket to `ReadyToDelete`, the runner called `await StopAsync()` on itself from inside its own tick execution — `StopAsync` awaits the runner's own background `Task`, which can never complete while it's the one doing the awaiting, hanging that tick forever and blocking the runner from ever being cleaned up. Removed; `DrainRunnersCoordinator.CleanupDrainRunnersAsync` already stops runners for buckets no longer in a draining status from outside the runner's own execution, so the self-stop was both redundant and the actual deadlock.
- **`MarkBucketAsLostRunner` treated a `ReadyToDelete` bucket's cleared `AgentWorkerId` as orphaned** (`MarkBucketAsLostRunner`): its sweep for buckets belonging to a dead worker only excluded `Lost` buckets from `bucketsToEvaluate`, not `ReadyToDelete` — a bucket that had already progressed to `ReadyToDelete` (with a null `AgentWorkerId`, expected at that stage) could be swept up and re-marked `Lost`, undoing forward progress in the drain-then-retire procedure and, combined with the two bugs above, could keep a bucket cycling instead of ever reaching actual deletion. Fixed by also excluding `BucketStatus.ReadyToDelete` from `bucketsToEvaluate`.
- **`NaturalCronExprExtensions.Add<Th>(NaturalCronExpr, ...)` registered every static NaturalCron schedule under the wrong compiler** (`NaturalCronExprExtensions`): the fluent-builder overload for registering a static recurring schedule from a `NaturalCronExpr` passed `TimeSpanIntervalExprCompiler.TypeId` instead of `NaturalCronExprCompiler.TypeId` to `collection.Add<Th>`, so any static schedule built via `NaturalCronBuilder...Build()` had its NaturalCron expression string handed to the TimeSpanInterval compiler at startup, failing to parse. No existing caller used this overload (confirmed via search), so the bug was latent until exercised. Fixed as part of building `RecurringScheduleTest`'s static-NaturalCron-profile scenario coverage, which exercises this exact path for the first time.

All four found and fixed while building the `ScheduleTest`/`RecurringScheduleTest` Docker-based scenario-test suites (`Tests/JobMaster.ScenarioTests`) — the first three surfaced as the drain-then-retire connection lifecycle (`PostgresPure`/`MySqlPure`/`SqlServerPure`/`PostgresNats`, Phase2/Phase3) never completing under real container timing; the fourth surfaced building the static NaturalCron recurring-schedule variant. Not independently unit-tested beyond the scenario suites themselves.

#### Fixed
- **`MarkBucketAsLostRunner`'s periodic sweep silently failed to mark orphaned buckets `Lost` via a stale cached read** (`WorkerClusterOperations.MarkBucketAsLostAsync(string bucketId)`): this overload re-fetched the bucket via `masterBucketsService.Get(bucketId, BucketFastAllowDiscrepancy)` — a cached read — before mutating and writing it back, instead of a fresh uncached read like its sibling `MarkBucketAsLostIfNotDrainingAsync` (fixed earlier this same release, see above). `MarkBucketAsLostRunner` calls this overload once per bucket it's already determined needs marking `Lost` (via its own fresh `QueryAllNoCacheAsync()` scan), so the redundant cached re-fetch served no purpose beyond risking a stale/inconsistent read on the write path. Found live building `DrainModeTest` (`Tests/JobMaster.ScenarioTests/Scenarios/DrainModeTest/PostgresDist`), a new scenario that isolates each `AgentWorkerMode` into its own container and forces a drain under real in-flight load (5000 jobs) — a shape none of the existing `ScheduleTest` drain coverage exercises, since that suite only ever drains an already-idle cluster. Fixed by having `MarkBucketAsLostRunner` pass the already-fresh `BucketModel` it already holds directly to `MarkBucketAsLostAsync(BucketModel)` (no re-fetch at all — matches the pattern `WorkerStopCoordinatorRunner` already used), and by fixing the `string bucketId` overload itself (still needed by `NatsJetStreamRunnerBase`, which only has a bucket ID on hand) to use a new dedicated primitive, `IMasterBucketsService.GetNoCacheAsync(string bucketId)`, instead of an awkward single-item `QueryAsync(new MasterBucketQueryCriteria { BucketIds = [...] })` workaround.
- **`DrainRunnersCoordinator` contended a cluster-wide lock it never needed at all** (`JobMasterLockKeys.BucketRunnerLock()`): not a correctness bug — no bucket was ever left permanently stuck — but `MarkBucketAsLostRunner`, `AssignedLostBucketsRunner`, `DrainRunnersCoordinator`, and `DestroyReadyToDeleteBucketsRunner` all serialized against each other through one global lock key, and `DrainRunnersCoordinator` runs every 10 seconds *per worker* — by far the highest-frequency contender (3 drainers × 6/min = 18 lock attempts/min from this runner alone, before counting the other three). Its own bucket queries (`CreateDrainRunners`/`RecoverDrainRunnersAsync`) are already filtered to `AgentWorkerId == BackgroundAgentWorker.AgentWorkerId`, so two different drainers' ticks never touch overlapping state, and actual mutations already go through a separate per-bucket lock (`BucketLock(bucket.Id)`) — the global lock added contention with no correctness benefit for this specific runner. Under `DrainModeTest`'s 3-drainer topology at load this made the drain-to-destroy timeline for a given connection noticeably slow and uneven (one connection could finish in minutes while another took most of the observed window), and pushed one run past a 40-minute test timeout. Investigated further: every `JobMasterRunner` subclass with `useSemaphore: true` (which `DrainRunnersCoordinator` already is) already serializes against every other such runner *on the same worker process* via `BackgroundAgentWorker.MainSemaphoreSlim` — so no cross-runner distributed lock was needed here at all, not even a worker-scoped one. Fixed by removing `DrainRunnersCoordinator.OnTickAsync`'s lock acquisition entirely (not narrowing its scope) — different workers' coordinator ticks now run fully in parallel, with within-worker serialization still guaranteed by the existing semaphore. `AssignedLostBucketsRunner` and `MarkBucketAsLostRunner` were left on the shared global lock (both genuinely scan cluster-wide, not per-worker, so de-contending them isn't the same obviously-safe change) — worth a follow-up look if drain throughput under multi-worker load is still a concern.

#### Fixed
- **`AssignJobsToBucketsRunner`'s dispatch-batch parallelism was a fixed constant regardless of cluster size** (`AssignJobsToBucketsRunner.OnTickAsync`): the `ParallelOptions.MaxDegreeOfParallelism` passed to `JobMasterParallelUtil.ForEachAsync` for dispatching an assigned batch was hardcoded to `5`, so the Coordinator's per-tick dispatch throughput was capped at that value no matter how many distinct buckets/workers the batch actually targeted — adding execution workers to a cluster did nothing to raise the ceiling. Found live while benchmarking JobMaster against Quartz.NET/Hangfire under sustained load (`Benchmarks/`): worker CPU sat at single digits with a large `WAITING`-bucket backlog visibly building, ruling out a resource limit. Fixed: `maxParallelism` is now `bucketAssignments.Values.Select(b => b.Id).Distinct().Count()`, floored at the old fixed value (`5`, so small batches/clusters aren't regressed) and capped at `JobMasterConstants.MaxBatchSizeForBulkOperation` (`50`, the same constant already used for the bulk-update batch size immediately above it in the same method) so parallelism doesn't grow unbounded with an unusually wide batch.
- **`AgentComponentFactory`'s per-connection repository/fingerprint-resolver cache was a plain, non-thread-safe `Dictionary`** (`AgentComponentFactory.repositoriesByAgentConnectionId`/`fingerprintResolversByAgentConnectionId`): both lazy-init caches used `Dictionary<string, T>` with a check-then-add pattern (`TryGetValue` miss → construct → assign) with no synchronization at all. Harmless as long as a process only ever resolves one agent connection at a time, which is why this was latent — it only surfaces once a process genuinely reaches multiple agent connections concurrently (a Coordinator dispatching to several executors' connections at once is the common real case). Found live in the same benchmark session as the dispatch-parallelism fix above, once that fix let the Coordinator's dispatch rate actually scale with worker count and hit true concurrent multi-connection resolution for the first time in this codebase's history. Fixed: both fields are now `ConcurrentDictionary<string, T>`, populated via `GetOrAdd` with the same construction lambda, giving the standard exactly-once-construction guarantee under concurrent first use.
- **`RecurringSchedulePlanner` drifted a schedule's effective anchor whenever its interval exceeded the cluster's `TransientThreshold`** (`RecurringSchedulePlanner.ScheduleNextJobsAsync`/`PlanNextDates`): `ScheduleNextJobsAsync`'s empty-`nextDates` branch set `scheduleRawModel.LastPlanCoverageUntil = checkTime`, where `checkTime` fell back to `planningHorizonUsed` (`DateTime.UtcNow + horizon` at that specific tick) whenever `PlanNextDates` found no occurrence within the horizon. `LastPlanCoverageUntil` doubles as the `baseDateTime` cursor fed into `PlanNextDates`/`GetNextOccurrence` on the *next* attempt, so this planning-window boundary — an arbitrary tick-time with no relationship to the recurrence's actual cadence — silently replaced the schedule's true anchor (`StartAfter ?? CreatedAt`) as the reference point every future occurrence was computed from. Only reachable when a schedule's own interval exceeds the cluster's horizon, which under normal `TransientThreshold` configuration never happens — but `NatsJetStreamConstants.MaxThreshold` unconditionally caps `TransientThreshold` at 5 minutes for any NATS JetStream cluster, so any recurring schedule with an interval longer than 5 minutes on such a cluster hit this every time. Found live investigating an intermittent `Tests/JobMaster.ScenarioTests` `RecurringScheduleTest.PostgresNats` timing failure (a 6-minute-interval schedule against NATS's 5-minute cap) — confirmed via direct queries against the running scenario's own Postgres master DB mid-test, correlating `jm_recurring_schedule.last_plan_coverage_until`/`jm_job.scheduled_at` timestamps against the actual `jm_log` `WARN` entries the empty-branch path emits.

  Two intermediate fixes were tried and superseded before landing on the final design, each surfacing a real problem with the previous one: (1) simply not advancing `LastPlanCoverageUntil` on an empty pass fixed the drift but reintroduced unbounded re-probing — `ScheduleRecurringJobsRunner`'s own `ScanPlanner.ComputeScanPlanHalfWindow` interval only backs off when it sees zero backlog, so a schedule whose interval genuinely exceeds the horizon (e.g. "every year") would look due on literally every tick, forever, since the watermark never moved; (2) having `PlanNextDates` report the true next occurrence separately for throttling purposes (advancing the watermark to `nextOccurrence - horizon` without materializing/dispatching the job early) fixed that too, but added a second return value and caller-side "materialize vs. throttle" branching whose only reason to exist was avoiding early dispatch to transports with bounded pending-message capacity (NATS JetStream's `MaxAckPending`).

  Final design, per explicit call to always dispatch a recurring job as soon as its next occurrence is known regardless of how far out it is (a cancelled schedule just cancels its already-materialized job along with it, same as any other): `PlanNextDates` now applies one rule — always return at least one occurrence, even when it's beyond the horizon, *unless* the horizon was clamped by the schedule's own explicit `EndBefore` rather than by the cluster horizon (tracked via a new `stopAtIsExplicitEnd` local; materializing a job past a declared `EndBefore` would be wrong, so that case correctly stays empty and lets the existing `HasEnded` check mark the schedule `Completed`). The generation loop's `for` condition no longer gates on `cursor <= stopAt` — needed so at least one `GetNextOccurrence` call always happens even when `baseDateTime` itself already starts beyond the horizon, not just when the recurrence's interval exceeds it; termination is now entirely up to the loop body's own breaks (occurrence exhausted, occurrence beyond `stopAt`, progress guard), still bounded by `MaxOccurrencesPerRun`. `PlanNextDates`' return signature is unchanged (3-tuple) — the two-return-value design from the intermediate fix was fully reverted. `ScheduleNextJobsAsync`'s empty-`nextDates` branch (now reachable only for a genuinely-exhausted recurrence or an `EndBefore` that clamps the horizon while still itself being in the future) unconditionally sets `LastPlanCoverageUntil = checkTime` before checking `HasEnded`, instead of only in the "ended" sub-branch — simpler, and stable in the `EndBefore`-clamped case (pins the watermark at `EndBefore` itself, since `GetNextOccurrence(EndBefore)` keeps landing beyond the still-clamped horizon on every subsequent attempt, until `EndBefore` actually passes and the unconditional check already at the top of `ScheduleNextJobsAsync` converts the schedule to `Completed`).

  `Tests/JobMaster.UnitTests/Services/RecurringSchedulePlannerTests.cs`: the two existing "beyond horizon" tests (`PlanNextDates_WithBaseDateTimeBeyondHorizon_...`, `PlanNextDates_WithNaturalCron_BaseDateTimeBeyondHorizon_...`) renamed from `...ShouldReturnEmpty` to `...ShouldReturnSingleOccurrenceAnyway` and their assertions inverted to match; added `PlanNextDates_WithIntervalExceedingHorizon_ShouldReturnSingleOccurrenceAnyway` (a 365-day `TimeSpanInterval` against a 5-minute horizon, directly modeling the motivating scenario) and `PlanNextDates_WithIntervalExceedingHorizon_AndExplicitEndBefore_ShouldReturnEmpty` (locks in the one case that must still return empty).

  `Tests/JobMaster.ScenarioTests/Scenarios/RecurringScheduleTest/RecurringScheduleTestPhase1EmulatorBase.cs`: separately, `expectedFirstUtc` for the `NaturalCron` combos was corrected from a wall-clock-grid assumption (`NextSixMinuteMarkAtOrAfter`, now deleted along with the now-dead `Combo.IsNaturalCron` field) to `CreatedAt + Interval`, matching `TimeSpanInterval`'s already-correct model — confirmed empirically that NaturalCron's "every N minutes" is cursor-relative, not grid-aligned, so the two compilers' first-firing timing is identical. This had been inflating every NaturalCron variant's apparent first-firing delay by several minutes independent of the anchor-drift bug above, which is why `FirstFiringEarlyTolerance`/`FirstFiringLateTolerance` could be tightened from 1.5min/5min to a uniform 1 minute, and why `Scenarios/RecurringScheduleTest/PostgresNats/PostgresNatsPhase1Emulator.cs`'s `WaitForTwoFiringsTimeout`/`FirstFiringLateTolerance` overrides (24min/9min) could be removed entirely — `PostgresNats` now behaves identically to the SQL-only Pure variants on this test.

- **`JobMasterRuntime` startup failed against a brand-new, unprovisioned database** (`JobMasterRuntime.StartAsync`, new `GetFreshClusterConfig` helper): `PreValidation` (checking cross-run consistency — timezone, `IsStandalone`, etc. — against the previously-saved cluster config) runs before schema auto-provisioning, so on a cluster's very first startup against a fresh database the config table doesn't exist yet and `masterConfigService.GetFresh()` threw a raw provider-specific "table doesn't exist" SQL exception, aborting startup before provisioning ever got a chance to run. Found migrating `Tests/JobMaster.IntegrationTests/RepoConformance` to Testcontainers, where every conformance suite now genuinely starts against a fresh, empty database rather than a pre-provisioned shared one. Fixed: new `JobMasterKnownExceptionId.SchemaNotProvisioned` classification (`JobMaster.Sdk.Abstractions.Exceptions`), detected per-provider (`PostgresKnownExceptionIdentifierStrategy`: SQLSTATE `42P01`; `SqlServerKnownExceptionIdentifierStrategy`: error `208`; `MySqlKnownExceptionIdentifierStrategy`: error `1146`/`MySqlErrorCode.NoSuchTable`) — `GetFreshClusterConfig` catches this specific classification and returns `null`, treated identically to "no config saved yet," instead of letting the raw exception abort startup.
- **RepoConformance suite's three provider fixtures each tried to start `JobMasterRuntime` independently** (`Tests/JobMaster.IntegrationTests/Fixtures/RepoConformance/RepoConformanceBootstrap.cs`, new): `JobMasterRuntime` is a genuine process-wide singleton — `StartJobMasterRuntimeAsync()` is only meant to be called once per process — but `PostgresRepositoryFixture`/`MySqlRepositoryFixture`/`SqlServerRepositoryFixture` each called it independently, throwing `"JobMasterRuntime is already started"` for every fixture after the first. Fixed with a new shared `RepoConformanceBootstrap : IAsyncLifetime` collection fixture owning all three Testcontainers databases and a single `ServiceCollection`, making exactly one `StartJobMasterRuntimeAsync()` call for all three clusters (idempotent via a double-checked flag + `SemaphoreSlim`); since xUnit v2 collection fixtures can't take other collection fixtures as constructor parameters, a `TaskCompletionSource<RepoConformanceBootstrap>` is used as the cross-fixture handoff (`GetInstanceAsync()`), relying on xUnit constructing every `ICollectionFixture<T>` before calling `InitializeAsync` on any of them. Test-infrastructure only, no SDK behavior change — not listed in `ChangeLog.md`.
- **Postgres `LIKE` queries could throw against a nondeterministic collation** (`ISqlGenerator.LikeClauseFor`, new virtual member on `SqlGenerator`, overridden in `PostgresSqlGenerator`): Postgres rejects `LIKE`/`ILIKE` outright when the compared column has a nondeterministic collation (confirmed `ILIKE` alone still throws). MySql/SqlServer are unaffected and keep the base `{column} LIKE {pattern}` behavior. Fixed for Postgres by overriding `LikeClauseFor` to emit `{column} COLLATE "C" ILIKE {pattern}` — `COLLATE "C"` makes the one comparison deterministic, `ILIKE` keeps it case-insensitive, matching the case-insensitive `LIKE` semantics the other two providers already have by default.
- **A cluster once persisted as standalone could never be reconfigured back to distributed mode** (`ClusterConfigBuilder.ApplyJsonConfig`): the non-standalone JSON-config branch left `ClusterDefinition.IsStandalone` unset (`null`) instead of explicitly `false`. `IsStandalone` is nullable specifically so `JobMasterRuntime` can distinguish "this config didn't mention it" (defer to whatever was already persisted) from "this config explicitly says non-standalone" — leaving it `null` meant a non-standalone config could never override a previously-persisted `true`, so a cluster that had ever run standalone stayed standalone forever regardless of later configuration. Fixed by explicitly setting `IsStandalone = false` in that branch. Covered by new `ClusterConfigBuilderStandaloneTests` and exercised end-to-end by the new `StandaloneToDistributedTest/Postgres` scenario test. Distinct from the `IsStandalone` bool→bool? fix above (that one was about an *unset* code-level `false` incorrectly overwriting a persisted `true` on every restart; this one is about the builder never producing an explicit `false` at all on the migration path).
- **Migrating a recurring schedule with `StaticDefinitionLastEnsured` set could fail on Postgres with a `DateTimeKind` error** (`RecurringScheduleConvertUtil.FromPersistence`): every other `DateTime`/`DateTime?` field read back from persistence in this method is normalized to `DateTimeKind.Utc`, but `StaticDefinitionLastEnsured` was assigned directly from the raw persisted value, leaving it `DateTimeKind.Unspecified`. Invisible under normal use since the field is null except for Static recurring schedules, until `MigrateRecurringSchedulesRunner` fetched a locked row with a real value and tried to re-insert it cross-cluster — Npgsql threw `ArgumentException: Cannot write DateTime with Kind=Unspecified to PostgreSQL type 'timestamp with time zone'` inside `BulkInsertIfNotExistsAsync`, logged to `jm_log` but never surfaced as a test failure, so the symptom was just "this recurring schedule never leaves the source cluster," silently retried every 30s forever. Found investigating `MigratingModeTest` by querying the source cluster's own `jm_log` mid-run instead of trusting the scenario's outer timeout. Fixed by wrapping the field the same way every other timestamp field in this method already is (`DateTime.SpecifyKind(dt, DateTimeKind.Utc)`).

  Two other things found in the same `MigratingModeTest`/`ArchivedModeTest` session turned out to be confirmed, expected framework behavior rather than bugs, and were worked around on the test side instead: (1) `RecurringSchedulePlanner.ScheduleNextJobsAsync` resolves a schedule's job handler type via reflection scoped to whichever process is doing the planning — a schedule created against one container's handler registrations but planned by a different container's Coordinator resolves `null` silently (logged `Critical`, not thrown) and never fires while still looking `Active`; fixed by having the scenario schedule against the same app that does the planning instead of a separate one. (2) `JobMasterSchedulerClusterAware.ScheduleAsync(RecurringScheduleRawModel)` persists asynchronously (via the agent dispatcher) whenever a real bucket is available, so the 200 OK with a valid Id can return before the row actually exists in `jm_recurring_schedule` — `ArchivedModeTest`'s original create-then-immediately-cancel flow raced this and got a spurious 404; fixed by polling for the row to become visible before cancelling. Neither required an SDK change.

#### Changed
- **Jobs/RecurringSchedules ordinary reads no longer `LEFT JOIN` the generic-record metadata tables** (`JobPersistenceRecord`/`RecurringSchedulePersistenceRecord`, `SqlMasterJobsRepository`/`SqlMasterRecurringSchedulesRepository` and provider overrides, `MasterTableCreatorScripts`): a new nullable `MetadataJson` column stores the already-serialized metadata directly on the `job`/`recurring_schedule` row (populated via `KeyValueBagUtil.Serialize`, below), so `Get`/acquire/`Query` select it directly with no join. The generic-record entry/value tables remain the source of truth and are still written on every save, and are still joined for `MetadataFilters`-based querying specifically (`needsMetadataJoin`) — this only removes the join from reads that don't filter by metadata. Purely an internal read-path optimization, no behavior change for callers; not listed in `ChangeLog.md`.

- **`KeyValueBagUtil`** (new, `JobMaster.Sdk.Abstractions.Jobs`): Metadata and MsgData are both backed by the same underlying `KeyValueBag`, so `JobConvertUtil`/`RecurringScheduleConvertUtil` each independently inlined the same null-check-then-deserialize boilerplate for both, four times over. Consolidated into `Serialize(IWritableMetadata?)`, `Serialize(IWriteableMessageData?)`, `DeserializeMetadata(string?) → IWritableMetadata`, `DeserializeMessageData(string?) → IWriteableMessageData`; both converters now call through this instead of touching `InternalJobMasterSerializer`/`Metadata`/`MessageData` directly. New `DateTimeExtensions.AsUtc()` (`DateTime`/`DateTime?` overloads) similarly replaces near-identical local `Utc`/`UtcN` helper functions that were duplicated inside both converters' `FromPersistence` methods. Covered by new `KeyValueBagUtilTests.cs`, round-tripping every supported primitive type for both Metadata and MsgData, plus a documented non-roundtrip case for `byte[]` on MsgData (see below).

- **`byte[]` and enum support removed from `IReadableMetadata`/`IWritableMetadata`/`Metadata`** (`GetByteArrayValue`/`TryGetByteArrayValue`/`SetByteArrayValue`, `GetEnumValue<TEnum>`/`TryGetEnumValue<TEnum>`/`SetEnumValue<TEnum>` all deleted): both round-trip ambiguously through the JSON-based heuristic deserializer Metadata now shares with MsgData via `KeyValueBagUtil` — a `byte[]` comes back as an indistinguishable base64 string, and an enum comes back as a plain number with nothing to reconstruct the original type against, confirmed via a `KeyValueBagUtilTests` case that documents the failure rather than hiding it. Both remain supported on `MessageData`/`IWriteableMessageData`/`IReadableMessageData` and the underlying `KeyValueBag` unchanged — removed from Metadata specifically since it's the type most exposed to querying/filtering, where a silently-wrong round trip is more likely to bite than on MsgData's typical write-once/read-once usage.

- **`KeyValueBag.SetUtcDateTimeValue` renamed to `SetDateTimeValue`** (`IWritableMetadata` too): previously forced the incoming value to UTC (`.ToUniversalTime()`) before storing; now stores whatever `DateTime.Kind` the caller passed in, unchanged. This was papering over the serializer Kind bug fixed below — forcing UTC at the write API masked what should have been fixed at the read/deserialize layer.

- **`IsReady` removed from the generic-record system entirely** (`SqlGenericRecordEntry`/`SqlGenericRecordEntryLinearDto`, `GenericRecordSqlUtil`, `MasterTableCreatorScripts`): the flag existed to stop a reader from seeing an "entry" row before its "value" rows committed, which was only reachable under the old dirty/uncommitted-read `ReadIsolationLevel` concept already removed earlier this release (see "All database reads now use READ COMMITTED" above). Under READ COMMITTED, with entry+value writes inside one transaction, no reader can observe a partial write regardless of this flag, making it dead weight. Removed the `is_ready` column (and its default/index-list inclusion — index names keep their existing `_ready` substring for continuity even though the column itself is gone), the `WHERE IsReady = true` filter previously appended to every generic-record read, and `GenericRecordSqlUtil.BuildSetReadySql`/`BuildSetReadyMultipleSql` — the latter's removal collapses `SqlMasterGenericRecordRepository.BulkInsertAsync` from two round trips (insert, then a follow-up "set ready" pass) down to one. Purely internal/DB-schema-only, not listed in `ChangeLog.md`.

- **`AssignJobsToBucketsRunner.OnTickAsync` split into five named step methods** (`ProbeDiagnosticAsync` → `AcquireJobsAsync` → `AssignJobsToBucketsInMemoryAsync` → `BulkUpdateJobsOnMasterAsync` → `DispatchJobsToBucketsAsync`, ordered above the runner's other private methods): previously one long method covering the whole tick. Each step has its own `Stopwatch`, feeding one combined debug log line (`acquireMs=... assignMs=... bulkUpdateMs=... dispatchMs=...`) for tick-level observability. Readability/structure only, no behavior change, not listed in `ChangeLog.md`.

- **Fallback bucket assignment folded into the normal per-tick dispatch flow** (`AssignJobsToBucketsRunner`, `IWorkerClusterOperations`, `WorkerClusterOperations`): `HandleJobFallbackAssignmentAsync` now just assigns the resolved fallback `BucketModel` to the job in-memory (`job.AssignToBucket(bucket)`) once `NoBucketFallbackThreshold` elapses — the same as an ordinary bucket assignment — instead of dispatching it through a separate dedicated call, so it now rides through the same bulk-update-then-dispatch steps as every other job in the tick. This made the single-job `IWorkerClusterOperations.DispatchJobToBucketAsync` fully redundant with `BulkDispatchJobsToBucketAsync` (confirmed zero remaining callers), so it was removed from the interface and `WorkerClusterOperations` entirely. `HandleJobBucketAssignmentResult` (internal enum) simplified from `{Success, FallbackAssignment, Failed, Canceled}` to `{Success, Failed, Canceled}` to match. `BulkJobUpdateRequest.ReleasePartitionLock(IList<Guid>)` (bulk, clearing only `PartitionLockId`/`PartitionLockExpiresAt`) replaces the deleted single-row `IMasterJobsRepository.ReleasePartitionLock(Guid)`. Internal restructuring only — dispatch behavior for fallback jobs is unchanged from the caller's perspective, not listed in `ChangeLog.md`.

- **New bulk "for processing" dispatch path, mirroring the existing bulk save-pending one** (`IAgentJobsDispatcherRepository.BulkPushForProcessingAsync`/`AgentJobsDispatcherRepository`, `IAgentJobsDispatcherService.BulkAddForProcessingAsync`/`AgentJobsDispatcherService`): previously only single-job `PushForProcessing(Async)` existed for handing an already-assigned job straight to its bucket's execution transport, so `WorkerClusterOperations.BulkDispatchJobsToBucketAsync` issued one agent-side write per job even though the bulk save-pending path already had a batched equivalent. `BulkPushForProcessingAsync` builds one `(payload, referenceTime, correlationId)` tuple per job and hands the whole batch to `processingRepository.BulkPushMessageAsync` in one call; `WorkerClusterOperations` now collects everything that isn't handled by the same-worker in-memory short-circuit and sends it through a single `BulkAddForProcessingAsync` call per bucket instead of N individual dispatch writes. Also cleaned up in the same pass: `BulkAddSavePendingJobAsync`'s per-bucket grouping/partitioning logic moved out of `AgentJobsDispatcherService` and into its callers (`JobMasterSchedulerClusterAware.BulkScheduleAsync` now groups by `BucketId` and partitions before calling), so the method itself just takes an already-grouped `(agentConnectionId, bucketId, jobs)` and no longer needs to infer them from the first job in the list.

- **`BulkUpdateAsync` gained a `useAcquireThrottler` option to serialize it against the acquire pipeline** (`IMasterJobsService.BulkUpdateAsync` — both overloads, `MasterJobsService`): the Coordinator's OnMaster→InBucket bulk update (`AssignJobsToBucketsRunner`'s bulk-update step) previously ran through the same general-purpose `operationThrottler` as every other write, which has much higher concurrency than the dedicated `acquireOperationThrottler` (1 op / 5000ms per cluster) that already serializes `AcquireAndFetchAsync` across every coordinator instance in the cluster. That let one coordinator's bulk update run fully concurrently against another coordinator's acquire, confirmed via benchmark to matter for throughput. `AssignJobsToBucketsRunner` now passes `useAcquireThrottler: true` on this specific call (and on the `HeldOnMaster` dispatch-failure recovery path, above) to route it through the same per-cluster throttler as acquire instead; other callers (e.g. execution workers persisting completion status) default to `false` and stay on the general throttler, since they have no reason to be serialized with the acquire pipeline.

- **Dispatch parallelism now scales per agent connection as well as per bucket** (`AssignJobsToBucketsRunner.DispatchJobsToBucketsAsync`, new `JobMasterConstants.MaxParallelAgentConnectionDispatch` = 10 / `MaxParallelBucketDispatchPerAgentConnection` = 5): dispatch now groups the tick's assigned jobs by bucket, then by the bucket's `AgentConnectionId`, fanning out with two nested parallelism levels instead of the single flat cap from the earlier dispatch-parallelism fix this release. A partition that fails to dispatch is now recovered via `masterJobsService.BulkUpdateAsync(BulkJobUpdateRequest.HeldOnMaster(...), useAcquireThrottler: true)` instead of aborting the tick's remaining dispatch work.

- **`ClusterJsonConfig.DebugJsonlFilePath`**: when set, mirrors every log entry — including Debug-level entries that are never persisted to the database — to a JSONL file (`ClusterConfigBuilder.Build`). Added to support tick-level performance diagnostics (the per-step timing log lines above, and the benchmark runner's own `--debug-jsonl` flag).

#### Fixed
- **`InternalJobMasterSerializer` relabeled every deserialized `DateTime` to UTC, discarding whatever Kind `RoundtripKind` had actually parsed**: deserialization forced `new DateTime(dto.Ticks, DateTimeKind.Utc)` unconditionally, silently shifting the represented instant for any value that had round-tripped as `Local`/`Unspecified`. Fixed to return the parsed value's Kind as-is. `GenericRecordEntry`'s typed `DateTime` getter had the same relabel-instead-of-convert bug (`DateTime.SpecifyKind(dt, DateTimeKind.Utc)` regardless of the stored value's actual Kind) — fixed to convert (`dt.ToUniversalTime()`) only when the Kind isn't already UTC. Paired with the `SetDateTimeValue` rename above, which stopped forcing UTC at write time now that read time preserves Kind correctly. Covered by new `InternalJobMasterSerializerTests.cs`.

- **`BulkUpdateAsync(IList<JobRawModel>)` had no optimistic-concurrency check at all, across all four SQL implementations**: unlike every other write path on the repository (`Update`/`UpdateAsync`, the single-row `BulkUpdateAsync(BulkJobUpdateRequest)`), the multi-row `BulkUpdateAsync(IList<JobRawModel>)` — used by `AssignJobsToBucketsRunner`'s bulk-update step to flip claimed jobs from `OnMaster` to `InBucket` — unconditionally overwrote each row's `Version` with no `WHERE Version = @ExpectedVersion` guard, so two writers racing on the same job (e.g. a stale in-memory copy reprocessed after a partial-tick abort) could both "succeed," with the second write silently clobbering the first instead of being rejected. Traced directly to a real duplicate-execution incident during benchmark testing (the same job dispatched to two different buckets 23 minutes apart) before being fixed and verified with a purpose-built test across all three providers. Fixed: the pre-update `Version` is now captured as `expectedVersion` before being replaced, and every provider's multi-row UPDATE (base ANSI, Postgres `UPDATE...FROM (VALUES...)`, SQL Server `UPDATE...FROM...JOIN`, MySQL `UPDATE...JOIN`) now matches on `Id AND ClusterId AND Version = @ExpectedVersion`, silently dropping any row whose version doesn't match from the returned updated set rather than throwing — matching this method's existing "returns only what actually updated" contract. The base method signature changed `public` → `public virtual` so providers can share one parameter-binding helper (`AddBulkUpdateRowParams`). Covered by new conformance tests (`BulkUpdate_Models_ShouldOnlyUpdate_RowsWithMatchingVersion`, 3 matching + 3 version-mismatched rows) across all three providers.

- **`MySqlMasterDistributedLockerRepository.TryLock` could grant a lock that was still legitimately held by someone else**: unlike the Postgres/SqlServer siblings of this method, which read back the row after the upsert and compare the stored token to the one they tried to write (`RETURNING`/`OUTPUT`, `acquiredToken == token ? token : null`), the MySQL implementation decided success from `rowsAffected > 0` on an `INSERT ... ON DUPLICATE KEY UPDATE` whose `SET` clauses are guarded by `IF(expires_at < NOW(), new_value, current_value)` — intended to be a true no-op when the existing lock hasn't expired. Confirmed live against a real MySQL container (not assumed from docs): MySqlConnector reports `rowsAffected=1` for this no-op case, not 0, so `TryLock` returned a fresh token and silently granted the lock even while the previous holder's lease was still active. This was flagged as a known gap during this session's RepoConformance/Testcontainers migration but not root-caused or fixed at the time (see the `RepositoryDistributedLockerConformanceTests` entry from that migration) — it resurfaced as a `MySqlDistributedLockerRepositoryConformanceTests.TryLock_ShouldBeMutuallyExclusive_UntilReleased` failure while re-running the suite this session, and was fully root-caused this time. Fixed by bringing MySQL onto the same read-back-and-compare pattern the other two providers already use: the `INSERT ... ON DUPLICATE KEY UPDATE` is now followed by a `SELECT` of the row's current token in the same round trip, and `TryLock` only returns success if that token matches what it just tried to write — no longer depends on MySQL/MySqlConnector's affected-vs-found-rows semantics at all. This lock underpins every distributed lock in the framework (bucket locks, agent-connection locks, etc. via `JobMasterLockKeys`), so on MySQL clusters this was a real (if narrow-window) correctness gap, not just a test artifact.

- **`BulkDispatchJobsToBucketAsync` could revert an already-executing job's status back to `OnMaster`, risking duplicate execution** (`WorkerClusterOperations`, `AssignJobsToBucketsRunner`): dispatching a partition mixes two paths per job — some are short-circuited directly into the local `JobsExecutionEngine` when the bucket's engine happens to live in this same worker process (in-memory, no DB write, left `InBucket` and now actively executing), the rest go through one batched `BulkAddForProcessingAsync` call. If that batched call threw, `WorkerClusterOperations` itself correctly held only the batched subset on master — but the caller, `AssignJobsToBucketsRunner.DispatchJobsToBucketsAsync`, had its own catch around the same call that re-derived the "failed" set as the *entire original partition* (`partition.Select(x => x.Id)`) and bulk-updated all of them to `HeldOnMaster`, including any job that had already been short-circuited into the engine and was mid-execution. The next tick could then re-acquire and re-dispatch that job to a different bucket while the original execution was still running — the same class of incident as the `BulkUpdateAsync` version-check bug above, via a different path. Found by a second review pass over this release's diff, not live. Fixed on both sides: `WorkerClusterOperations.BulkDispatchJobsToBucketAsync`'s per-job short-circuit attempt is now wrapped in its own try/catch, holding only that one job on master if it fails (matching the existing per-job pattern already used for an unexpected `OnBoardingResult`) instead of letting an exception from one job abort the rest of the partition's short-circuit attempts and propagate out unattributed; the batched-dispatch failure path now uses `masterJobsService.BulkUpdateAsync(BulkJobUpdateRequest.HeldOnMaster(...), useAcquireThrottler: true)` in one call instead of a per-job update loop, matching the pattern the caller used to have. `AssignJobsToBucketsRunner`'s catch around the dispatch call no longer does any recovery of its own — `BulkDispatchJobsToBucketAsync` is now the sole, complete authority on which jobs actually need to go back to `OnMaster`, so the caller just logs.

- **NATS `connectionOptions` with only a `password` set silently produced no auth at all** (`NatsJetStreamConnectionOptionsStrategy.BuildAuthOpts`): the "was anything configured" guard checked `username`/`token`/`credentialsFile`/`nkey`/`jwt` but not `password`, so a `connectionOptions` dictionary containing only `{"password": ...}` — e.g. a username already embedded in the base connection string with the password injected separately to keep it out of a checked-in config — was read as "nothing configured," returned `null`, and the connection silently fell back to whatever auth (or none) the base connection string alone provided. Found by the same review pass. Fixed by adding `password` to the guard; no additional combination validation was added on top (an incomplete/invalid combination is left to surface as a normal connection failure rather than being pre-validated here).

- **`JobMaster.Dashboard` theme-builder parameters incorrectly typed as non-nullable**: `DashboardThemeBuilder` and its `IJobMasterDashboardThemeColorSelector`/`IJobMasterDashboardFontFamilySelector` interfaces declared several genuinely-optional parameters (e.g. `Logo`'s `content`, `BaseColors`' four color args, `SetFontSans`'s `fontUrl`) as `string` instead of `string?`, producing inaccurate nullable-reference-type warnings for callers passing `null`. No compiled/runtime dependency exists between `JobMaster.Dashboard` and the core `JobMaster` package (confirmed via `JobMaster.Dashboard.csproj` — no `PackageReference`/`ProjectReference` to it), so this ships as its own `JobMaster.Dashboard 0.0.3-alpha`, independent of the `JobMaster 0.0.10-alpha` bump. No behavior change.

---

### 0.0.9-alpha / Dashboard 0.0.2-alpha
#### Fixed

- **`x-jobmaster-doc` extension value** (`JobMaster.Api`, `JobMaster.Dashboard`): The Swagger document filter wrote `"jobmaster"` (the doc name) as the `x-jobmaster-doc` value, but the dashboard seeder validated against `JobMasterApiNamespaceKey.Key.ToString()` (`"JobMaster.Api.627b34633149493c9f293298ab209809"`). The two values never matched, so the seeder's identity guard always threw and no auth schemes or cluster IDs were ever applied. Fixed by writing `JobMasterApiNamespaceKey.Key.ToString()` in `JobMasterApiSwaggerSupport.ConfigureServices`.

- **`x-jobmaster-clusters` location** (`JobMaster.Api`, `JobMaster.Dashboard`): Cluster IDs were written to `swaggerDoc.Info.Extensions` but the seeder read them from `root["x-jobmaster-clusters"]` (document root). As a result the cluster list was never populated. Fixed by writing to `swaggerDoc.Extensions` (root) in `JobMasterApiSecurityDocumentFilter.ApplyClusterIds`.

- **`x-jobmaster-clusters` format** (`JobMaster.Dashboard`): The seeder assumed each array item was a JSON object with an `"id"` property, but the API writes plain string items. Fixed in `OpenApiJsonConfigSeeder.ApplyClusters` to handle both `JsonValueKind.String` and object items with an `"id"` property.

- **Dashboard seeder startup timing** (`JobMaster.Dashboard`): On first request the OpenAPI endpoint could still be initializing, causing `SeedAsync` to fail immediately. Fixed with a two-pass retry: immediate attempt, then a 1.5 s delay before the second attempt across the candidate URL list.

- **Worker mode counters swapped** (`dashboard`): In the dashboard metrics page, the `executionMode` counter filtered on value `1` (which is `Full`, not `Execution`) and `fullMode` filtered on value `2` (which is `Execution`, not `Full`). The counters displayed the wrong worker counts. Fixed by importing the `WorkerMode` enum and replacing magic numbers with `WorkerMode.Execution`, `WorkerMode.Full`, and `WorkerMode.Drain` constants.

- **`jobmaster-config.json` returns 500 instead of 404** (`JobMaster.Dashboard`): When the seeder's `SeedAsync` threw (e.g. the OpenAPI endpoint returned 404), the exception propagated as an unhandled 500. Fixed in `DashboardConfigEndpoints`: the endpoint now catches `HttpRequestException` with `StatusCode == NotFound` and returns `Results.NotFound()`; all other exceptions still propagate to produce a 500.

---

### 0.0.7-alpha
#### Added
- **Swagger & Sdk XML Documentation on API & Core Abstractions**: Added extensive XML `<summary>` comments to all public models, properties, authentication interfaces (such as `IJobMasterUserPwdAuthProvider`, `IJobMasterJwtBearerAuthProvider`, and configuration selectors), and core Sdk interfaces (like `IJobMasterScheduler`, `IJobHandler`, and DI configuration builders) across the entire framework to enable a rich developer/IntelliSense experience and auto-generated OpenAPI documentation.

- **Standardized Pagination & Sorting on API DTOs**: Standardized pagination (`CountLimit`, `Offset`) and sorting (`SortBy` of type `ApiSortByCriteria`) properties across all API query criteria models (`ApiAgentConnectionCriteria`, `ApiAgentWorkerCriteria`, `ApiLogItemQueryCriteria`, etc.).

- **`Onboarded` job status** (`= 10`, between `InBucket` and `Queued`): marks a job that
  has been accepted into a bucket's onboarding buffer and had its `ProcessDeadline` set to
  `UtcNow` as an instant recovery signal — if the bucket goes Lost, the deadline runner
  picks it up immediately without waiting for a natural expiry.

- **Type-Safe `BulkJobUpdateRequest` Pattern**: Introduced the `BulkJobUpdateRequest` and `BulkJobUpdateProperty` models, enabling type-safe LINQ-expression-driven property updates for batch database modifications (e.g. `Cancel` and `HeldOnMaster`), guaranteeing compile-time safety and safe refactoring.

- **Expanded Repository Conformance Test Suites**: Significantly expanded database integration and conformance testing (specifically `RepositoryJobsConformanceTests.cs`), introducing multi-case testing across 17 distinct query criteria filters (resolving a query visibility regression where locked jobs were incorrectly omitted) and verifying that the `ProbeForAcquireAsync` lookup counts only genuinely acquirable candidates.

- **Industrial-Grade Background Runtime Unit Test Harness**: Introduced a comprehensive unit test suite inside `Tests/JobMaster.UnitTests` covering all background operational layers. Includes rigorous validation of `OnBoardingControl` (deduplication, chronological sorting, and shutdown locks), `TaskQueueControl` (bounded capacities, promotional slots, and CPU backpressure), and dedicated mock-fixture testing (`RunnerFixture` and `RunnerFakes`) of all 20+ individual background runners (e.g. `AssignJobsToBucketsRunner`, `MarkBucketAsLostRunner`, etc.) to guarantee functional correctness.

- **`BulkJobUpdateRequest.HeldOnMaster(ids)` factory**: single-call shorthand for the
  standard HeldOnMaster bulk update (clears `Status`, `AgentConnectionId`, `AgentWorkerId`,
  `BucketId`, `ProcessDeadline`, `PartitionLockId`, `PartitionLockExpiresAt`). Adopted
  across all drain and deadline paths.

- **`JobMasterConstants.DefaultCacheEntryExpiry` (`8h`)**: single source of truth for
  sentinel-backed cache TTLs. Sentinel invalidation handles freshness; this is the
  safety-net expiry in case a notification is missed. Applied to `MasterBucketService`,
  `MasterAgentWorkersService`, `MasterClusterConfigurationService`, and
  `JobMasterInMemoryCache` default.

- **`ExcludeBucketIds` SQL support**: `SqlMasterJobsRepository.BuildWhere` now generates a
  `NOT IN` clause for `ExcludeBucketIds`, allowing runners to exclude jobs by bucket at the
  DB level.

- **NATS JetStream busy-retry**: when onboarding is full the runner NAKs with increasing
  delays (30s → 75s → 3 min) tracked via an in-memory counter (avoids `NumDelivered` noise
  from TooEarly redeliveries). After 3 retries the job is redirected to master.

- **`JobMasterDefaults` static class**: centralises all default configuration values that
  were previously scattered as magic numbers — `DefaultJobTimeout` (1 min),
  `TransientThreshold` (10 min), `MaxRetryCount` (3), `MaxMessageByteSize` (128 KB),
  `DataRetentionTtl` (30 days), and nested `Worker` defaults: `TransferBatchSize` (1000),
  `BucketBufferSize` (250), `BucketBufferLeadTime` (15 s), `ParallelismFactor` (1.0),
  `BucketQtyPerPriority` (1), `DefaultMode` (Full).

- **`MsgAckGuard.TryAckProgressAsync()`**: new method that sends a NATS `AckProgress`
  to reset `AckWait` without committing a final outcome — used by the per-message
  keep-alive loop in `NatsJetStreamRunnerBase`.

- **`MsgAckGuard` hourly cleanup timer**: background timer evicts entries older than 2 h
  from `FailureAttempts`, `BusyRetryCount`, and `LastUpdatedAt` dictionaries, preventing
  unbounded memory growth in long-running agents.

- **`IJobMasterSchedulerClusterAware.Schedule`/`ScheduleAsync` `notifyAgent` parameter**:
  new optional `bool notifyAgent = true` flag lets callers suppress the agent notification
  (useful for bulk/batch scheduling paths).

- **`JobMasterJobStatus` helpers**: new `GetPreExecutionBucketStatuses()` (InBucket,
  Onboarded, Queued) and `IsPreExecutionBucketStatus()` extension method.
  `JobMasterJobStatusUtil` changed from `public` to `internal`.

- **`UseNatsJetStream` multi-server overloads**: two new `ConfigExtensions` overloads accept
  a `string[]` of pre-built connection strings or a `(url, userName, password)[]` tuple array,
  joining them into a single cluster connection string. URL normalisation (`nats://` prefix,
  credentials embedding) is handled internally so callers pass plain host:port values.

- **`ApiJobExecution` enriched response**: three new fields — `AgentConnectionName`
  (display name of the agent connection), `HostId`, and `HostDisplayName` — are now
  included in every job execution record returned by the API.

- **`ApiJobQueryCriteria` new filters**: `HostId`, `BucketId`, `WorkerLane`,
  `AgentConnectionId`, and `WorkerId` filter parameters added to the jobs query endpoint.

- **`ApiRecurringScheduleModel.IsStaticIdle`**: new boolean field indicating the schedule
  is static (startup-defined) but not currently Active.

### Changes
- **`ApiLogItem` message truncation**: Added a `CutMessage()` utility to `ApiLogItem` as a payload-reduction strategy, truncating the log message to the first 100 characters when requested to reduce serialization overhead under high-volume logging.

- **Worker auto-name simplified**
  Auto-generated names are now `{hostname}-{timestampId}` (e.g. `myserver-3c1a8b2`).
  Explicit names follow the same pattern: `{workerName}-{timestampId}` (e.g. `payroll-01-3c1a8b2`).
  The `workerId` for explicit names is now derived from `workerName` instead of `hostId`, making it stable and predictable.
  See [WorkersConfiguration](docs/WorkersConfiguration.md) for naming guidance.

- **Deadline runner is now a safety net only**: `HeldOnMasterDeadlineTimeoutJobsRunner`
  excludes jobs whose bucket is Active or Completing via `ExcludeBucketIds`. The drain
  path inside the engine is the primary mechanism; the deadline runner only intervenes when
  a bucket is lost or the drain fails.

- **Unified `AllBuckets` cache**: `MasterBucketService` now uses a single sentinel-backed
  `AllBuckets` cache for both `Query`/`QueryAsync` (when `allowedDiscrepancy` is provided)
  and `SelectBucketForJob`. `NotifyChanges` is always called before the DB operation, and
  both `AllBuckets()` and `Bucket(id)` sentinel keys are notified on every mutation.
  `IMasterBucketsService.Query`/`QueryAsync` now accept an optional `allowedDiscrepancy`
  parameter.

- **`MasterAgentWorkersService`**: `NotifyChanges` moved before DB operations in all
  mutating methods; missing notifications added to both `Delete` variants.

- **`JobsExecutionEngine` refactor**: extracted `FlushAuthorizedJobsAsync`,
  `EnqueueJobsAsync`, and `PullPendingJobsAsync` from `PulseAsync`; moved `shouldSkip`
  check after the Completing drain block; removed stale `ExceedProcessDeadline` guard
  inside `ExecuteJobAsync` (with `ProcessDeadline = UtcNow` set by `Onboard()` it would
  drop every job); `FlushToMasterAsync` uses `BulkJobUpdateRequest.HeldOnMaster`.

- **`ManualDrainProcessingJobsRunner`**: uses `BulkJobUpdateRequest.HeldOnMaster`.

- **`IOnBoardingControl` cleanup**: removed unused `Contains`, `Push`, `Count`,
  `PruneDeadlinedItems`, and `GetNextDepartureTime`; renamed `PruneOldDepartureItems` →
  `PullPending`.

- **`ITaskQueueControl` cleanup**: removed `AbortTimeoutTasks()` — superseded by
  `CancelAfter(Timeout)` in `TaskQueueItem.Start()`.

- **`JobRawModel`**: added `Onboard()` method; renamed `Enqueued()` → `Enqueue()`.

- **`MsgAckGuard` thread-safety overhaul**: all ack/nak methods now acquire a
  `SemaphoreSlim(1,1)` before checking `Outcome`, preventing double-ack/nak races when two
  concurrent threads handle the same message. `messageId` is now stored as an instance field
  (was passed as a parameter to every call). `MsgAckGuard` now implements `IDisposable`.

- **`NatsJetStreamRunnerBase` per-message AckProgress keep-alive**: a background task
  started in `ProcessMessageAsync` periodically calls `TryAckProgressAsync()` at
  `CalcAckProgressKeepAliveInterval(BucketBufferLeadTime)` intervals. The task is cancelled
  and awaited in the `finally` block before the final ACK/NAK to avoid a stale progress
  signal after the message is finalised.

- **`NatsJetStreamJobsExecutionRunner` backpressure pulse signal**: a `volatile
  TaskCompletionSource<bool>` `pulseSignal` gates `ProcessPayloadAsync` when the engine is
  near capacity (or randomly at 5 %), creating light backpressure that prevents the NATS
  consumer from pulling faster than handlers can process.

- **`NatsJetStreamJobsExecutionRunner` new `OnBoardingResult` handling**:
  `MovedToMaster` (debug log + return), `Invalid` (warning log, marks job `HeldOnMaster`,
  persists), and `Busy` (delegates to `TryNakBusyAsync` with exhaustion escalation).

- **`NatsJetStreamConstants` centralised timing helpers**: `CalcAckWait`,
  `CalcAckProgressKeepAliveInterval`, and `CalcMessageLockDuration` replace duplicated
  inline calculations. New constants: `AckOperationTimeout` (5 s), `HeartbeatPublishInterval`
  (10 s), `ConsumerIdleHeartbeat` (5 s), `BusyRetryDelays` ([30 s, 75 s, 3 min]).
  `DefaultDbOperationThrottleLimitForAgent` lowered from 1000 → 250.

- **`NatsJetStreamConnector` AckWait refactor**: `ackWait` now calculated via
  `NatsJetStreamConstants.CalcAckWait(bucketBufferLeadTime)` instead of a local formula.

- **`JobsExecutionEngine` staging buffer + engine lock**: `TryOnBoardingJobAsync` now
  appends to a `jobsToFlush` list (guarded by `jobsToFlushLock`); `FlushToOnBoardingControlAsync`
  batch-persists them as `Onboarded` on each pulse. A `SemaphoreSlim engineLock` serialises
  all pulse work in `PulseAsync`. A `recentlyHeldOnMasterIdsGuard` (version-matched, expires
  after `ErrorHoldDuration`) prevents re-onboarding a job just moved to master, avoiding DB
  version conflicts. `Completing` buckets immediately redirect jobs to master at onboard time.
  `PreEnqueuedAsync` (async) changed to `PreEnqueue` (sync), removing an async dependency
  from the enqueue hot path.

- **`TaskQueueControl.ShutdownAsync` race fix**: snapshot of `Tasks` now taken inside a
  lock before iteration. Boolean condition in `while` changed from `||` to `&&`.
  New `GetRunningTimeouts()` returns all running task `Timeout` values.
  New `GetIds()` returns a snapshot of all tracked IDs (waiting + running).

- **`OnBoardingControl` API simplification**: `Push` no longer takes a `departureDeadline`
  parameter — deadline enforcement moved to the engine layer. `ForcePush` removed (folded
  into the staging buffer). `PruneDeadlinedItems` removed. New `GetIds()` method returns a
  snapshot of all tracked IDs.

- **Heartbeat publisher decoupled from data messages**: `NatsJetStreamRunnerBase` now
  tracks `lastHeartbeatPublishedAt` independently and fires on `HeartbeatPublishInterval`
  (10 s) regardless of data message throughput — previously a quiet stream could delay
  heartbeat publication.

- **GUID v7 for all entity IDs** (breaking schema change): jobs, recurring schedules,
  job executions, and distributed lock records now use time-ordered GUID v7
  instead of random v4 GUIDs. Time-ordered IDs eliminate index page splits on insert-heavy
  workloads. `JobMasterRandomUtil` was updated with a cryptographic `NewGuid7()` implementation, and all three SQL provider repositories (MySQL, Postgres, SQL Server) were updated to generate v7 IDs.

- **`JobMasterRandomUtil` allocation optimizations**: Integrated a thread-safe nested generic `EnumCache<T>` inside `JobMasterRandomUtil.GetEnum<T>()` to cache enum value arrays, bypassing expensive reflection allocations during mock data generation on hot paths.

- **Dedicated Log & Job Execution Tables (Database Decoupling)**: Completely decoupled logging and job execution tracking from the high-contention generic records database tables:
  - **New Database Tables**: Introduced the dedicated `log` and `job_execution` tables, featuring concrete columns for properties (e.g. `level`, `category`, `reference_id`, `started_at`, `finalized_at`, `host_id`, `outcome`) and optimized compound indexes (`idx_log_cluster_level_timestamp`, `idx_log_cluster_category`, `idx_job_execution_cluster_job_id`) to accelerate query throughput and audit trail reads.
  - **Decoupled Repositories**: Introduced the new `IMasterLogsRepository` and `SqlMasterLogsRepository` inside `JobMaster.SqlBase` (implemented across MySQL, PostgreSQL, and SQL Server) to manage the dedicated `log` table. `JobMasterLogger` was refactored to flush structured `LogItem` batches directly to this repository, discarding the heavy `LogPayload` and generic record transformations.
  - **Transactional Execution Bindings**: Migrated `job_execution` writes directly into the `SqlMasterJobsRepository.UpdateAsync` database pipeline. Saving a job state change and appending its execution history (upon processing startup or completion) now occurs inside a **single, secure database transaction**, ensuring full atomicity and eliminating version-conflict split-states.
  - **Service Consolidation**: Removed `MasterJobExecutionService` and `IMasterJobExecutionService` entirely; their query responsibilities were absorbed by `IMasterJobsService.QueryJobExecutionsAsync(guid)` and the underlying `IMasterJobsRepository`.

- **NATS key generation standardization**: Refactored `NatsJetStreamAgentFingerprintResolver` and NATS dispatcher repositories to use the centralized framework utility `JobMasterRandomUtil.NewGuid4()` instead of raw `Guid.NewGuid()`.

- **Redesign of `IMasterJobsRepository` contract (breaking change)**: Updated the master repository contract to completely replace legacy `Upsert` methods with `Update`/`UpdateAsync` (which support a single-transaction `JobExecution` payload to prevent split-state database bugs), replace hardcoded `BulkUpdateStatus` with the new type-safe `BulkUpdateAsync(BulkJobUpdateRequest)`, and add the `ProbeForAcquireAsync` lookup.

- **Centralization of SQL Base Repositories**: Refactored the provider-specific databases (PostgreSQL, MySQL, SQL Server) to inherit directly from centralized base classes inside `JobMaster.SqlBase` (such as `SqlMasterJobsRepository` and `SqlMasterLogsRepository`). This fully eliminated thousands of lines of duplicated query-builder and DTO mapping code from individual provider repositories, ensuring high maintainability.

- **`AssignJobsToBucketsRunner` probe mechanism**: a lightweight `JobProbeResult`
  (Count + MinNextPlanExecutionAt) query runs before the full dispatch scan, enabling a
  two-tier pattern — skip the expensive scan entirely when the count is zero or the earliest
  job is not yet due. `ProbeDiagnosticResult` captures timing for observability.
  `IMasterJobsRepository` and `IMasterJobsService` gained the corresponding probe methods.

### Fixed

- **Critical: `NatsJetStreamRunnerBase` NATS consumer restart loop**: `ListenMsgsAsync`
  is now wrapped in `while (!ct.IsCancellationRequested)` so `ConsumeAsync` is automatically
  restarted if the server closes the subscription (heartbeat expiry, server restart, etc.).
  `IdleHeartbeat = 5 s` added to `NatsJSConsumeOpts` to keep the pull subscription alive
  during idle periods. This was the root cause of the 63–81 lost jobs observed in
  `SchedulerTest(1000)` — see `project_nats_ackwait_root_cause.md` for the original analysis.

- **`NatsJetStreamRunnerBase` `OperationCanceledException` handling**: a cancelled
  `ConsumeAsync` that is not a user-requested shutdown now logs and continues the restart
  loop instead of propagating. `StopConsumptionTaskAsync` catches both `TimeoutException`
  and `OperationCanceledException when timeoutCts.IsCancellationRequested`.

- **`NatsJetStreamRunnerBase` bad heartbeat no longer kills the subscription**: a
  heartbeat signature mismatch now `continue`s the inner loop instead of `return`ing, so
  a single malformed heartbeat cannot tear down the entire consumer.

- **`NatsJetStreamConnector` .NET 6 compatibility**: `#if NET8_0_OR_GREATER` changed to
  `#if NET6_0_OR_GREATER` for the `IAsyncDisposable` code path — previously the connector
  would not dispose correctly on .NET 6 or .NET 7.

- **`AckProgress` CTS independence**: the per-message `AckProgress` cancellation token
  source is now independent of the consumer lifecycle token, fixing a potential issue where
  cancelling the consumer would also cancel an in-flight `AckProgressAsync` call.

- **`TaskQueueControl` `IsTaskDead` completion treated as dead**: `RanToCompletion` is
  now included alongside `Faulted`/`Cancelled` in the dead-task check, since
  `ListenMsgsAsync` should never exit normally.

- **`ComputePostponeDuration` missing `PostponeFactor` multiplier**: the average running
  job timeout was not being scaled by `PostponeFactor` before adding `MinPostponeDuration`,
  causing the postpone window to be shorter than intended and re-triggering jobs too soon.

### Renamed

- **`footprint` → `fingerprint`** (pervasive, breaking change): `IAgentFootprintResolver`
  → `IAgentFingerprintResolver`, `GiveYourFootprintAsync` → `GiveYourFingerprintAsync`,
  `NatsJetStreamAgentFootprintResolver` → `NatsJetStreamAgentFingerprintResolver`, NATS KV
  key suffix `agent_footprints` → `agent_fingerprints`, SQL table `agent_conn_footprint` →
  `agent_conn_fingerprint`, SQL column `footprint` → `fingerprint`.

- **`JobMasterLogSubjectType` → `JobMasterLogCategory`** (pervasive, breaking change):
  enum `ApiJobMasterLogSubjectType` deleted; new `ApiJobMasterLogCategory` added with the
  same integer values (Job=1…Api=7). `ApiLogItem.SubjectType` → `Category` (type updated),
  `ApiLogItem.SubjectId` → `ReferenceId`. Same renames applied to
  `ApiLogItemQueryCriteria` and all internal usages in runners and engine.