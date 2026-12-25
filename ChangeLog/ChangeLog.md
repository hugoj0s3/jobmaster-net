# ChangeLog

> **Audience: framework users.**
> Documents new features, breaking changes, and user-visible fixes for each release.
> For internal implementation details see [ChangeLog.internal.md](ChangeLog.internal.md).

---

## JobMaster 0.0.14-alpha (unreleased)

### Breaking changes

- **Public types moved to fewer namespaces.** This is the last planned namespace change before the beta (0.0.15): later changes to the public API will be deliberate and listed here. Most apps now need only `using JobMaster;`. Apart from the renames and the types no longer public listed below, only namespaces changed; behavior is the same. Replace your `using` directives:

  | Old `using` | New `using` |
  |---|---|
  | `JobMaster.Abstractions` | `JobMaster` |
  | `JobMaster.Abstractions.Models` | `JobMaster` |
  | `JobMaster.Abstractions.Models.Attributes` | `JobMaster` |
  | `JobMaster.Abstractions.StaticRecurringSchedules` | `JobMaster` |
  | `JobMaster.Ioc.Extensions` | `JobMaster` |
  | `JobMaster.Abstractions.Ioc`, `JobMaster.Abstractions.Ioc.Selectors` | `JobMaster.Configuration` |
  | `JobMaster.Abstractions.RecurrenceExpressions` | `JobMaster.Extensibility` |
  | `JobMaster.Abstractions.Serialization` | `JobMaster.Serialization` |
  | `JobMaster.SqlBase` (for `DisableAutoProvisionSqlSchema`) | `JobMaster` |
  | `JobMaster.Api.AspNetCore`, `JobMaster.Api.AspNetCore.Auth`, `JobMaster.Api.AspNetCore.Auth.*` | `JobMaster.Api` |

  Unchanged: `JobMaster.Serialization`, `JobMaster.RecurrenceExpressions.NaturalCron`, `JobMaster.RecurrenceExpressions.TimeSpanInterval`, and the storage and recurrence provider namespaces (`JobMaster.Postgres`, `JobMaster.Cronos`, ...).
- **Renamed for consistent spelling:**
  - `IWriteableMessageData` → `IWritableMessageData`, and `WriteableMessageData` → `WritableMessageData` (matching `IWritableMetadata` / `WritableMetadata`).
  - `JobMasterTriggerSourceTypeExtension` → `JobTriggerSourceTypeExtensions` (see the enum renames below).
  - `JobMaster.SqlBase.ConfigExtensions` → `JobMaster.SqlConfigExtensions`. Only matters if you called `DisableAutoProvisionSqlSchema` as a static method; as an extension method it works with `using JobMaster;`.
- **Job enums lose the `JobMaster` prefix**, matching `RecurringScheduleStatus`, `BucketType` and the other enums. Only the type names change; values and behavior are the same, and stored jobs and JSON config are unaffected (enums are stored by value).
  - `JobMasterJobStatus` → `JobStatus`
  - `JobMasterPriority` → `JobPriority`
  - `JobMasterTriggerSourceType` → `JobTriggerSourceType`

  The attributes and service interfaces keep the prefix, since they sit next to other libraries' types in your code: `[JobMasterPriority(JobPriority.High)]`, `IJobMasterHandler`, `IJobMasterScheduler`. In the API's OpenAPI document, the enum schemas are renamed the same way.
- **`RecurrenceCompilerFactory` and `RecurrenceExprCompiler` are merged into `RecurrenceExprCompilers` (`JobMaster.Extensibility`).** One class now registers compilers and compiles expressions:
  - `RecurrenceCompilerFactory.RegisterCompiler(compiler)` → `RecurrenceExprCompilers.Register(compiler)` (same `replaceIfExists` parameter).
  - `RecurrenceExprCompiler.Compile(typeId, expression)` → `RecurrenceExprCompilers.Compile(typeId, expression)`.
  - `RecurrenceExprCompiler.TryCompile` is removed (nothing used it). Call your compiler's own `TryCompile` (`IRecurrenceExprCompiler.TryCompile`) instead.
  - `GetCompiler` / `TryGetCompiler` are no longer public.

  Nothing changes if you only use the built-in expressions, Cronos or NCrontab.
- **No longer public, as they were never meant to be used directly:** `NeverRecursCompiledExpr` and `NeverRecursExprCompiler` (the default value behind `RecurringScheduleContext.RecurExpression`), `JobExecutionOutcomeStatus`, and `JobMaster.SqlBase.SqlJobMasterRuntimeSetup`.
- **JSON config: agent connections use `"RepoType"` instead of `"RepositoryType"`**, the same key the cluster already uses. This applies to the connection itself and to its `"Transport"` / `"Execution"` sections in a hybrid connection. A config that still uses `"RepositoryType"` fails at startup with a message that names the new key:

  ```json
  // Before
  { "Name": "agent-1", "RepositoryType": "Postgres", "ConnectionString": "..." }
  // Now
  { "Name": "agent-1", "RepoType": "Postgres", "ConnectionString": "..." }
  ```

  Configuration in code (`UsePostgresForAgent(...)`, `UseNatsJetStream(...)`, ...) is unchanged, and so is stored data.
- **`Archive(targetActiveClusterId)` is now `SetAsArchived(targetActiveClusterId)`**, on both the cluster and the standalone cluster builder. `Archive("b")` read as "archive into `b`", but `b` is the active cluster that takes over the archived cluster's unfinished jobs and recurring schedules. The target is still optional, and it no longer carries over from an earlier `MigrateTo`: `SetAsArchived()` with no target means the archived cluster has no target. JSON config is unchanged (`"Mode": "Archived"` with `"TargetActiveClusterId"`).

  ```csharp
  // Before
  cluster.Archive(targetActiveClusterId: "billing-v2");
  // Now
  cluster.SetAsArchived(targetActiveClusterId: "billing-v2");
  ```
- **`MaxMessageByteSize` must be greater than 0.** The docs said `-1` disabled the limit, but it rejected every job instead. Zero or a negative value now throws when you configure the cluster, in code or in JSON. There is always a limit; to allow larger messages, set a higher value (up to `int.MaxValue`).
- **`OnceAt` takes `scheduledAt` instead of `dateTime`**, like `OnceAtAsync<T>` and `RescheduleAsync` already did. This covers `OnceAt<T>` and every `OnceAt` / `OnceAtAsync` on `IJobMasterScheduler.Advanced`. Only matters if you pass it by name (`dateTime: ...`).
- **`[JobMasterMetadata]` no longer has a `decimal` constructor or a `DecimalValue` property.** C# doesn't allow `decimal` in attributes, so they could never be used that way. Use a `string` or `double` value, or set it when scheduling.
- **A negative `DefaultMaxRetryCount` now throws when you configure the cluster.** It used to be accepted and fail later, when a job was scheduled.
- **`DataRetentionTtl(ttl)` without an archive target now clears the saved target.** The target is saved with the cluster, and it used to stay there with no way to remove it. Now an app that sets the retention also decides the target, so leaving it out (or calling `RetainDataForever()`) stops archiving. If several apps set the retention of the same cluster, give them all the same target: the last one to start wins. An app that sets no retention keeps the saved target.
- **API: `repositoryTypeId` is now `repoType`** on clusters, agent connections and buckets. Buckets also lose `color`, which no longer exists. Update any client that reads these fields; the dashboard is updated.
- **API: hosts no longer have CPU, memory and disk figures** (`statisticsAt`, `cpuUsagePercent`, `memoryTotalBytes`, `memoryUsedBytes` and `diskAvailableBytes` are removed from `GET {basePath}/{clusterId}/hosts` and `GET {basePath}/{clusterId}/hosts/{hostId}`). JobMaster never collected them, so they were always empty. For machine metrics, use your monitoring tools (OpenTelemetry, Prometheus, ...): a host's `hostDisplayName` and `processId` are their `host.name` and `process.pid`. `processorCount`, also always empty before, is now filled in.
- **`AddJobMasterClusterForApi` is removed: register the API's clusters with `AddJobMasterCluster(...)`**, as in any app. The master connection is enough; add an agent connection if you want jobs added through the API to reach a bucket straight away. Two things the API-only registration did for you are now up to you, as in any app:
  - With several clusters, mark one with `SetAsDefault()`.
  - On a machine whose time zone differs from the cluster's, set `IanaTimeZoneId(...)`. Without it, startup fails with a message that says so.

  ```csharp
  // Before
  builder.Services.AddJobMasterClusterForApi("billing", c => c.UsePostgresForMaster(conn));
  // Now
  builder.Services.AddJobMasterCluster("billing", c => c.UsePostgresForMaster(conn));
  ```

  Start the runtime (`StartJobMasterRuntimeAsync()`) as before.
- **`JobMaster.Api` no longer depends on the `JobMaster` package.** Your storage provider still installs it, so most apps need no change.
- **The runtime doesn't start when the machine's clock is more than 7.5 seconds from the master database's.** Workers on different machines compare times (locks, heartbeats, deadlines) and tolerate up to 15 seconds between any two of them; 7.5 seconds each way keeps them within it. The error says how far the clock is and for which cluster: synchronize the machine's clock (NTP). The clock is checked again every 5 minutes; if it drifts out later, an error is logged and the workers keep running.
- **The API's models are no longer public** (`ApiJobModel`, `ApiClusterModel`, the query criteria, ... in the former `JobMaster.Api.ApiModels` namespace). They only describe the JSON the API returns, and that JSON and the OpenAPI document are unchanged. To call the API from .NET, generate a client from the OpenAPI document (`{basePath}/openapi/jobmaster/openapi.json`, served when `EnableSwagger` is on).

### Added

- **`[TimeSpanIntervalSchedule(hours, minutes, seconds)]`**, alongside the string form, like `new TimeSpan(hours, minutes, seconds)`: `[TimeSpanIntervalSchedule(0, 6, 0)]` is the same as `[TimeSpanIntervalSchedule("00:06:00")]`. An attribute can't take a `TimeSpan` itself, since attribute arguments must be constants.
- **New package `JobMaster.Sdk`: the contracts a storage provider implements.** It holds the storage records (`JobRecord`, `RecurringScheduleRecord`, ...), the repository interfaces, the provider registration (`IMasterStorageProvider` / `IAgentStorageProvider`) and the background runner contracts. Until now a provider could only be written inside this repository; now anyone can write one against this package. All the first-party providers (Postgres, MySql, SqlServer, RavenDB, NATS JetStream) are built on it.
  - **Apps need no change.** `JobMaster` and the providers depend on it and install it for you, but its types stay out of your code: you can't reference them unless you add the package yourself.
  - **Only for provider authors, and still open to change.** Its version follows 0.x rules: a breaking change bumps the minor version (0.1 → 0.2), so pin it exactly. In this release it ships as `0.0.14-alpha`, together with JobMaster.
- **API: a cluster's details say whether it's the default cluster** (`isDefault` on `GET {basePath}/clusters/{clusterId}`). The OpenAPI document now also describes what the `clusters` endpoints return.
- **The API can serve only some of the app's clusters**: `ExposeClusters(...)` or `HideClusters(...)` in `UseJobMasterApi`. The others answer 404 and don't appear in the cluster list, so the dashboard doesn't show them either. Useful for an archive cluster, or one the app only adds jobs to. By default every cluster is served. Use one method or the other: calling both throws, and an ID that isn't a cluster of the app fails at `MapJobMasterApi()`.

  ```csharp
  builder.Services.UseJobMasterApi(o =>
  {
      o.HideClusters("billing-archive");
  });
  ```
- **The packages now include the API documentation**, so your IDE shows it as you type. The comments were also reviewed against the code, and the wrong or outdated ones corrected.

### Changed

- **Jobs start sooner.** A job that is already due now starts on the worker's next check (every 250 ms) when there's room for it, instead of waiting for the next batch save, which ran every 5 to 15 seconds. It's also one database write less per job.
- **Workers reuse a slot sooner after each job.** The pause after a job now goes from 250 ms (`VeryLow` priority) down to 25 ms (`Critical`), instead of 1 s down to 100 ms, so a busy worker runs more jobs per second.

### Fixed

- **Finished data is no longer deleted when its archive cluster isn't configured in the app.** The target of `DataRetentionTtl(ttl, targetArchivedClusterId)` is saved with the cluster, so a worker in an app that sets no retention uses it too. If that app didn't configure the archive cluster, finished jobs and ended recurring schedules were deleted without being archived. They're now kept, with an error in the logs, until a worker runs in an app that configures it.
- **`BucketBufferLeadTime` error messages are the right way round.** A value that was too long said it "must be greater than" the maximum, and one too short "must be lower than" the minimum.
- **The maximum number of retries is really no longer capped at 10.** 0.0.12 announced this, but a value above 10 still threw when the job was scheduled. `MaxNumberOfRetries` and the cluster's `DefaultMaxRetryCount` now accept any value of 0 or more.
- **A recurring schedule whose expression type isn't registered is now rejected when you create it.** Passing an already-compiled expression from a compiler that was never registered (for example, a custom compiler without `RecurrenceExprCompilers.Register`) used to save the schedule, which then failed when it was read back. `Recurring` / `RecurringAsync` and the static schedule `Add` overloads now throw `ArgumentException` ("Unknown recurrence type") right away, as they already did for expressions passed as strings.

---

## JobMaster.Dashboard (next version, unreleased)

### Breaking changes

- **Public types moved to fewer namespaces**, the same change as JobMaster 0.0.14 (behavior is the same). Replace your `using` directives:

  | Old `using` | New `using` |
  |---|---|
  | `JobMaster.Dashboard.Ioc`, `JobMaster.Dashboard.Ioc.Selectors`, `JobMaster.Dashboard.Ioc.Selectors.*`, `JobMaster.Dashboard.AuthRetention`, `JobMaster.Dashboard.OAuthFlow` | `JobMaster.Dashboard` |
  | `JobMaster.Dashboard.Configurations`, `JobMaster.Dashboard.Configurations.*` | `JobMaster.Dashboard.Configuration` |
- **Use it with JobMaster.Api 0.0.14.** The dashboard reads the renamed `repoType` field, so with an older API the agent connections pages show "—" as the repository type.
- **`DefaultForClusterId` takes `clusterId` instead of `clusterIds`.** It's a single ID. Only matters if you pass it by name.

### Added

- **The package now includes the API documentation**, so your IDE shows it as you type. The setup methods' comments were also reviewed against the code, and the wrong ones corrected. For example, in `SetBorderRadii`, `field` is what rounds buttons, and `selector` rounds checkboxes and badges.

### Fixed

- **A failed job looked like it had made one attempt too many** ([#31](https://github.com/hugoj0s3/jobmaster-net/issues/31)). A job runs once and then retries up to `MaxNumberOfRetries` times, so a job with 2 retries that fails every time ends with 3 failures, but the dashboard showed "3/2". It now counts attempts instead of retries:
  - **Jobs list:** the column is now "Failed Attempts" and shows failures out of max attempts (e.g. `3/3`), with a tooltip that explains the count.
  - **Job details:** "Max Number Of Retries" is replaced by "Max Attempts" (retries + 1), and the progress bar measures against it. "Scheduled At" for the next retry only shows while a retry is still pending.

  Only the display changed: jobs never ran an extra attempt.
- **Two samples in the package README didn't work as written.** The setup sample needs `UseApiUrl("/jm-api")`, so `FromOpenApiJson()` can find the API, and the theme sample needs each cluster added with `ConfigCluster` before `DefaultForClusterId`.

---

## JobMaster 0.0.12-alpha

### Breaking changes

- **`JobMasterDefaults.MinDataRetentionTtl` moved to the new `JobMasterLimits`.** `JobMasterDefaults` now holds only values you can change; `JobMasterLimits` holds the fixed ones: `MinDataRetentionTtl` (10 minutes), and the new `MinRetryDelay` (30 seconds) and `RetryInterceptorTimeout` (10 seconds). Use `JobMasterLimits.MinDataRetentionTtl` instead.
- **Workers API: `Status`, `StopRequestedAt` and `StopGracePeriod` removed from the worker, and the `Status` filter from the list and count queries.** The `AgentWorkerStatus` enum is removed too. A worker's status was always the same as `IsAlive` (the stop fields were never set), so use `IsAlive` in the response and the `IsAlive` filter instead.
- **`JobMaster.RavenDb` is now `JobMaster.RavenDB`**, matching the RavenDB client's casing. The package, assembly and namespace are renamed:
  - Reference the `JobMaster.RavenDB` package (NuGet ids ignore case, so an existing `JobMaster.RavenDb` reference still resolves).
  - Change `using JobMaster.RavenDb;` to `using JobMaster.RavenDB;`.
  - Change `UseRavenDb(...)` to `UseRavenDB(...)`, on the cluster, agent connections and standalone clusters.
  - If you load the provider by file name, the dll is now `JobMaster.RavenDB.dll` (file names are case-sensitive on Linux).

  The repository type stays `"RavenDB"`, and the provider's configuration keys are unchanged.
- **Metadata and message data keys ignore case.** `"Category"` and `"category"` are now the same key everywhere:
  - Reads: `GetStringValue("CATEGORY")` finds a value set as `"Category"`.
  - Overrides: call metadata overrides a handler's `[JobMasterMetadata]`, and a derived handler's attribute overrides its base class's, whatever the casing. Before, both keys were kept.
  - Metadata filters (API, dashboard) match keys ignoring case on every provider.

  When one key is set twice in different casings, the last value wins and the key keeps its first spelling and position.
- **A recurring schedule's own metadata now overrides the handler's `[JobMasterMetadata]`.** It was the other way round, unlike one-off jobs (where the call wins) and unlike the schedule's priority, timeout and worker lane.
- **`WritableMetadata.FromDictionary` now copies the dictionary.** Changes to the metadata no longer change your dictionary, and the other way round.
- ⚠️ **Optional parameters now follow one order everywhere: `clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata`.**
  - **`clusterId`** moves from last to right after the payload in every scheduling method, and to right after the id in `JobDefinitionConfig`.
  - **`JobDefinitionConfig`:** `workerLane` also moves before `timeout`.
  - **`RecurringScheduleDefinitionCollection.Add`** and the `Add<Th>` extensions (NaturalCron, `TimeSpan`, Cronos, NCrontab): `metadata` moves before `startAfter`/`endBefore`. These take no `clusterId`/`workerLane`, because those come from the profile.

  New signatures:

  ```csharp
  // IJobMasterScheduler / IJobMasterSchedulerAdvanced (TDefinition overloads)
  OnceNowAsync<T>(msgData, clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata)
  OnceAtAsync<T>(dateTime, msgData, clusterId, priority, ...)      // OnceAfter<T> likewise
  RecurringAsync<T>(expression, data, clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata, startAfter, endBefore)

  // IJobMasterSchedulerAdvanced (JobDefinitionConfig overloads)
  RecurringAsync(config, expression, data, clusterId, startAfter, endBefore)   // Once* already ended in (msgData, clusterId)

  new JobDefinitionConfig(jobDefinitionId, clusterId, priority, workerLane, timeout, maxNumberOfRetries, metadata)

  // Static profiles
  collection.Add<Th>(expressionType, expression, defId, priority, timeout, maxNumberOfRetries, metadata, startAfter, endBefore)
  ```

  The same change applies to the sync versions and to the `Recurring`/`RecurringAsync` extensions for `NaturalCronExpr`, `TimeSpan`, Cronos and NCrontab.
  - **Unaffected calls:** calls that pass these parameters by name (`clusterId: "..."`, `priority: ...`) keep working, and so do calls that pass only the payload positionally, such as `OnceNowAsync<T>(msg)`.
  - **Calls that fail to compile:** a call passing `priority` or a later option positionally with a non-null value, such as `new JobDefinitionConfig("id", JobMasterPriority.High)`, **except a positional end date, see below**. Switch it to named arguments.
  - ⚠️ **Calls that still compile but change meaning: an end date passed positionally after a `null` start date becomes the start date.** These calls skip `startAfter` with `null` and pass `endBefore` positionally:
    - `Recurring`/`RecurringAsync<T>` and the NaturalCron/`TimeSpan`/Cronos/NCrontab extensions;
    - the `Advanced` overloads, e.g. `Recurring(config, expr, data, null, endDate)`;
    - static `collection.Add`/`Add<Th>`, e.g. `Add<H>(expr, null, null, null, null, null, endDate)`.

    The date now lands in `startAfter` and `endBefore` stays `null`, so the schedule stays idle until the date it should have stopped, then runs forever. Pass the dates by name (`startAfter:` / `endBefore:`), and check existing positional calls before upgrading.
  - **Harmless:** any other literal `null` passed positionally now fills a different optional parameter, such as `clusterId`, and has no effect.
- ⚠️ **Handler attributes are now inherited from base classes:** `[JobMasterClusterId]`, `[JobMasterPriority]`, `[JobMasterWorkerLane]`, `[JobMasterTimeout]` and `[JobMasterMaxNumberOfRetries]`.
  - **Before:** they were only read from the handler class itself, and an attribute on a base class was ignored, unlike `JobDefinitionConfigAttribute`, which was already inherited.
  - **Now:** a base class's attribute applies, and a handler's own attribute overrides it. If a handler's base class carries one of these attributes, its jobs now pick that setting up.
  - **`[JobMasterMetadata]` is inherited too.** Its keys are merged across the hierarchy: a handler's key overrides the same key on a base class, and metadata passed when scheduling a one-off job still overrides both.
- **Standalone workers can have a worker lane and a parallelism factor: `AddWorker(workerName, workerLane, parallelismFactor, batchSize)`.** The two new parameters come before `batchSize`, so a call passing the batch size by position (`AddWorker("worker-1", 500)`) no longer compiles; pass it by name: `AddWorker("worker-1", batchSize: 500)`. Before, a standalone worker had no lane, so a job with a lane (`[JobMasterWorkerLane]` or `workerLane:`) on a standalone cluster found no worker and only ran minutes later, through the fallback. `ConfigFromJson` now reads a standalone worker's `workerLane` and `parallelismFactor` too (they were ignored).
- **`JobMasterScheduler` is now `internal`.** The concrete class was public by mistake; it's bootstrap plumbing behind `IJobMasterScheduler`. Inject `IJobMasterScheduler` (or `IJobMasterSchedulerAdvanced`) from DI instead of using `JobMasterScheduler.Instance`.
- ⚠️ **Scheduling methods now return a receipt instead of the context.** Every `Once*` / `Recurring*` method (sync and async, `Advanced` overloads, and the NaturalCron/`TimeSpan`/Cronos/NCrontab extensions) returns a `JobScheduleReceipt` or `RecurringScheduleReceipt`. The context you used to get is on `Context`:

  ```csharp
  // Before
  var ctx = await scheduler.OnceNowAsync<InvoiceHandler>(msg);
  // Now
  var receipt = await scheduler.OnceNowAsync<InvoiceHandler>(msg);
  var ctx = receipt.Context;
  ```

  The receipt also tells you where the job or schedule was when the call returned:
  - `Status`: `StoredOnMaster` (saved on the master database) or `AcceptedOnTransport` (handed to an agent connection, which saves it on master shortly after).
  - `ClusterId`, and for `AcceptedOnTransport` also `BucketId`, `AgentWorkerId` and `AgentConnectionId`.

  The receipt doesn't change afterwards: `Status` keeps the value from scheduling time.
- **Cancel and reschedule methods renamed to one rule.** No `Try` prefix, and "reschedule" is one word:

  | Old | New |
  |:---|:---|
  | `TryCancelJob(id, ...)` | `CancelJob(jobId, ...)` |
  | `TryCancelRecurringAsync(id, ...)` | `CancelRecurringAsync(recurringScheduleId, ...)` |
  | `CancelRecurring(id, ...)` | `CancelRecurring(recurringScheduleId, ...)` |
  | `ReScheduleAsync` / `ReSchedule` | `RescheduleAsync` / `Reschedule` |

  `CancelJobAsync` keeps its name. Calls that pass the id by name (`id: ...`) need the new parameter name.
- **`JobMasterDefinitionIdAttribute.GetJobHandlerTypeFromId` and `GetJobDefinitionId` were removed from the public API.** They're the runtime's handler lookup and were public by mistake.
- **The API's log `ReferenceId` is now base64url for jobs, recurring schedules and executions** (`ApiLogItem.ReferenceId`, 22 characters), the same id the rest of the API and the dashboard show. It used to be 32 hex characters. Other references (buckets, workers, clusters) are unchanged. **Log filter: `ReferenceId` and `ReferenceGuid` are replaced by `ReferenceIds`** (one or more, any of them matches): a job, recurring schedule or execution id in any format (the returned `ReferenceId`, a standard Guid, 32 hex characters) finds its logs, and other references match as written. Stored logs are unchanged, so older logs are found the same way.
- **Disabled priorities are now checked against the cluster each job or schedule goes to, with the priority it actually resolves to.** Some setups that started before now fail at startup or at the call:
  - **Startup** now also fails for a handler whose `JobDefinitionConfig.Priority` is disabled on its cluster, and for an `IStaticJobDefinitionConfig` (also on publisher-only apps) whose priority is disabled on its `ClusterId`. Before, only `[JobMasterPriority]` was checked.
  - **`Recurring<T>` / `RecurringAsync<T>` without a `priority`** now throw when the handler's priority is disabled on the schedule's cluster. Before, the schedule was created and every run was delayed by about 2.5 minutes before running in the fallback bucket. The priority is only checked, not stored: each run still uses the handler's current priority.
  - **Static recurring schedules without a priority** are checked the same way at startup, when the handler is in the app.
- **`UseSqlTablePrefixForMaster` and `UseSqlTablePrefixForAgent` were removed.** They were obsolete since 0.0.11. Pass `tablePrefix` to the provider's own method instead:
  - Master: `UsePostgresForMaster(connectionString, tablePrefix: "jm_")`, likewise `UseMySqlForMaster` / `UseSqlServerForMaster`, and `UsePostgres` / `UseMySql` / `UseSqlServer` for standalone clusters.
  - Agent connection: `UsePostgresForAgent(connectionString, tablePrefix: "jm_")`, likewise `UseMySqlForAgent` / `UseSqlServerForAgent`.
  - JSON config: `"ConnectionOptions": { "tablePrefix": "jm_" }`.
- **`TryGetJson<T>` now throws when the stored value can't be deserialized as `T`.** It used to return `null`, the same as a missing key, so a payload that no longer matched its type was silently treated as absent. It still returns `null` when the key is missing or the value is `null`. Pass `ignoreDeserializationErrors: true` to get `null` on failure instead. `GetJson<T>` also throws `InvalidOperationException` on a deserialization failure; it now throws `KeyNotFoundException` only when the key is missing.
- **`TryGetEnumValue<TEnum>` now throws when the stored value isn't a member of `TEnum`.** Before, a name it couldn't parse (`"WRONG"`) returned `null`, and a number that isn't a member, such as a member removed in a later version, came back as an undefined enum value. Both now throw `InvalidOperationException`; for a `[Flags]` enum, any combination of its members is accepted. A missing key still returns `null`. Pass `ignoreInvalidValues: true` to get `null` instead. `GetEnumValue<TEnum>` throws the same way.
- **`IJobMasterMessageJsonSerializer` no longer has `TryDeserialize` methods.** JobMaster never called them. If you implemented the interface, delete both `TryDeserialize` overloads. `Deserialize` must throw when a value can't be deserialized, never return `null`/`default`: that's how a broken value is reported instead of being treated as missing.
- **`JobMasterMessageJson` is no longer public.** It was the framework's internal hook for `SetJson` / `GetJson`. To produce or read the same JSON, use `new SystemTextJsonMessageSerializer()` (or the serializer you defined) directly.

### Added

- **`FallbackMessageJsonSerializer` (`JobMaster.Serialization`): change the `SetJson` / `GetJson` serializer and keep reading values stored before the change.** It writes with the first serializer and, on reads, tries the others in order whenever one throws. A fallback is only tried when a serializer throws, so every serializer except the last must reject data it doesn't own: JSON in another format read without an error comes back as an object with empty properties. When apps update one by one, deploy in two steps:

  ```csharp
  // Step 1, on every app: still writes the default format, already reads the new one.
  services.DefineJobMasterMessageJsonSerializer(new FallbackMessageJsonSerializer(
      new SystemTextJsonMessageSerializer(rejectUnknownProperties: true),
      new MyNewtonsoftSerializer()));

  // Step 2, once every app runs step 1: writes the new format, still reads the old one.
  services.DefineJobMasterMessageJsonSerializer(new FallbackMessageJsonSerializer(
      new MyStrictNewtonsoftSerializer(), // e.g. MissingMemberHandling.Error
      new SystemTextJsonMessageSerializer()));
  ```
- **`SystemTextJsonMessageSerializer` (`JobMaster.Serialization`)**, the `System.Text.Json` serializer JobMaster uses by default for `SetJson` / `GetJson` (`new SystemTextJsonMessageSerializer()`, default options). Its format stays the same across versions, so it can be listed as a fallback. `rejectUnknownProperties: true` makes reads throw on JSON with properties the type doesn't have, for use before other serializers in a fallback; writes are unchanged.
- **`WriteableMessageData.FromDictionary(dictionary)`**, like `WritableMetadata.FromDictionary`: a message data builder pre-populated with a copy of the dictionary.
- **.NET 10 builds.** Every package now also targets `net10.0`: `JobMaster`, the storage and recurrence providers (`net10.0`, `net8.0`, `netstandard2.0`), and `JobMaster.Api` / `JobMaster.Dashboard` (`net10.0`, `net8.0`). Apps on .NET 10 get the `net10.0` build; nothing changes for .NET 8 or `netstandard2.0` apps.
- **Per-handler default cluster: `[JobMasterClusterId("...")]` and `JobDefinitionConfig.ClusterId`.** You can now set a default cluster on the handler, the same way as worker lane, priority and the other job settings. When you don't pass `clusterId`, the scheduler checks the handler before falling back to the default cluster. Resolution order:
  1. the `clusterId` passed to the call;
  2. `ClusterId` from the handler's `JobDefinitionConfigAttribute` config, or from the `JobDefinitionConfig` you pass to an `Advanced` method;
  3. `[JobMasterClusterId]` on the handler;
  4. the default cluster.

  ```csharp
  [JobMasterClusterId("billing-cluster")]
  public sealed class InvoiceHandler : IJobMasterHandler { ... }

  await scheduler.OnceNowAsync<InvoiceHandler>(); // goes to "billing-cluster"
  ```

  This applies to one-off jobs, dynamic recurring schedules, the `Advanced` overloads, and static recurring schedules (both profiles and `[...Schedule]` attributes on the handler). For static schedules, the profile's own `ClusterId` still comes first; a profile that leaves it empty now uses each handler's cluster. Handler-level schedule attributes, which used to always go to the default cluster, now follow `[JobMasterClusterId]` too.
- **Startup validation for unknown cluster ids.** Startup now fails when any of these names a cluster that isn't configured:
  - a handler's `[JobMasterClusterId]`;
  - a `JobDefinitionConfig.ClusterId` on an applied definition attribute;
  - the `Config.ClusterId` of any `IStaticJobDefinitionConfig` type, even one only used for publishing;
  - an `IStaticRecurringSchedulesProfile`'s `ClusterId`. Previously this only failed after the workers had already started, with a `KeyNotFoundException` while registering the profile's schedules.

  Startup also rejects a handler that combines `[JobMasterClusterId]` with a `JobDefinitionConfigAttribute`, the same rule as the other individual attributes.
- **Startup validation for a handler with more than one `JobDefinitionConfigAttribute`** (for example, two different subclasses). Before, this surfaced as a raw `AmbiguousMatchException`, usually crashing startup and otherwise failing scheduling, execution or handler lookup for unrelated jobs. It's now a clear validation error at startup that names the handler.
- **Static recurring schedules now store their resolved worker lane.** A static schedule whose lane comes from the handler (`[JobMasterWorkerLane]` or its `JobDefinitionConfig`) now shows that lane in the API and dashboard. It used to show none. Jobs already ran on the right lane, so execution is unchanged.
- **NaturalCron from a plain string:** `NaturalCronRecurringAsync<T>(string)`, `NaturalCronRecurring<T>(string)` and, for static profiles, `NaturalCronAdd<Th>(string)`. Before, you had to parse a `NaturalCronExpr` first or pass `NaturalCronExprCompiler.TypeId` yourself. An invalid expression throws at the call.

  ```csharp
  await scheduler.NaturalCronRecurringAsync<ReportHandler>("every day at 09:00");
  collection.NaturalCronAdd<ReportHandler>("every monday at 08:00");
  ```
- **Confirm on master: `receipt.ConfirmOnMasterAsync()` and `scheduler.Advanced.ConfirmOnMasterAsync(receipts)`.** Makes sure a job or recurring schedule is saved on master, saving it now if it isn't there yet. When it returns, it's on master. Receipts that are already `StoredOnMaster` need no call to master. The batch version takes receipts from any cluster.

  ```csharp
  var receipt = await scheduler.OnceNowAsync<InvoiceHandler>(msg);
  await receipt.ConfirmOnMasterAsync();

  // Many at once (preferred over many single calls)
  await scheduler.Advanced.ConfirmOnMasterAsync(receipts);
  ```

  Rarely needed: if your agent connections are healthy, you don't need it. Things to know before using it:
  - A confirmed job can start later than it would otherwise, because it's picked up from master instead of going straight to its worker. A confirmed recurring schedule's first run can be delayed by up to about 10 minutes, so avoid it for schedules that recur at short intervals.
  - If it throws, some items may or may not be saved. Calling it again is safe and never creates a second copy.
  - JobMaster runs jobs at least once. Confirming after the cluster's data retention has removed an already-finished job saves it again, and it runs again; a removed cancelled or finished schedule comes back as active. Be careful using it when the data retention is short.
- **Cancel from a receipt: `receipt.CancelAsync()`, `scheduler.CancelJobAsync(receipt)` and `scheduler.CancelRecurringAsync(receipt)`.** Unlike cancelling by id, it also works right after scheduling, before the job or schedule reaches master: it's cancelled there and never runs. Once it's on master, it behaves like cancelling by id, on the cluster it was scheduled on.

  ```csharp
  var receipt = await scheduler.OnceNowAsync<InvoiceHandler>(msg);
  var cancelled = await receipt.CancelAsync();
  ```

  Returns `false` when it can't be cancelled anymore: the job is running or finished, or due to start in less than about a minute (a worker may already have it); the schedule had already ended. If it throws, calling it again is safe.
- **`services.JobMasterAssemblyDiscovery()` for libraries your code never references directly.** JobMaster finds handlers, static recurring schedule profiles and job definitions in the assemblies your application has loaded, and .NET loads a library only when code uses one of its types. So a worker that only runs the handlers of a separate library, without naming any of its types, didn't find them: jobs failed with "handler not found" and the library's static recurring schedules were never created. Add such libraries explicitly:

  ```csharp
  services.JobMasterAssemblyDiscovery()
      .AddAssemblyContaining<BillingHandler>();
  ```

  Also `AddAssembly(assembly)` and `AddAssemblies(...)`. It can be called before or after `AddJobMasterCluster`. The "handler not found" errors now point to it.
- **`Archive(targetActiveClusterId = null)` (also on the standalone cluster builder): jobs waiting on an archived cluster are moved to an active cluster.** A job or recurring schedule saved at the moment its cluster switched to `Archived` used to stay there and never run. With a target, jobs and schedules waiting on the archived cluster, late ones included, are now moved to it and run there. The target is set with `Archive(targetActiveClusterId)`, or kept from an earlier `MigrateTo`. In JSON, use `"Mode": "Archived"` with `"TargetActiveClusterId"`. This needs a worker running for the archived cluster, in an app that also configures the target cluster; until one runs, they wait, and startup warns when the app has none. A late job with nowhere to go (no target, or a target that isn't configured) is logged as Critical.

  ```csharp
  cluster.Archive(targetActiveClusterId: "billing-v2");
  ```

- **RavenDB on a standalone cluster: `UseStandaloneCluster().UseRavenDB(...)`**, like `UsePostgres` / `UseMySql` / `UseSqlServer`. One RavenDB database holds the cluster and its jobs, with the same options as the cluster's `UseRavenDB`. Before, a standalone RavenDB cluster could only be configured with `ConfigFromJson`.

- **`DisableAutoProvisionSqlSchema()` on a standalone cluster** (Postgres, MySQL, SQL Server), for when you create the tables yourself, for example with migrations. Before, it was only available on a regular cluster.

- **Hybrid agent connections: `.UseHybrid().Transport(...).Execution(...)`.** An agent connection can now use one provider for transport (saving newly scheduled jobs and recurring schedules) and another provider for execution (dispatching due jobs for processing, running them on workers, and draining processing buckets). For example, use NATS JetStream for high-throughput scheduling ingestion and RavenDB or Postgres for execution:

  ```csharp
  cluster.AddAgentConnectionConfig("hybrid-conn")
      .UseHybrid()
      .Transport(t => t.UseNatsJetStream("nats://localhost:4222"))
      .Execution(e => e.UseRavenDB("Urls=http://localhost:8080;Database=ExecDb"))
      .ProtectConnectionChanges(true);
  ```

  In JSON (`ConfigFromJson`), configure `"Transport"` and `"Execution"` on the agent connection entry instead of top-level `"RepositoryType"` / `"ConnectionString"`. Workers attach to a hybrid connection by name like any other agent connection.
  - A hybrid connection's repository type and fingerprint are stored as `hybrid:<transport>&&<execution>` (for example `hybrid:NatsJetStream&&RavenDB`), so `ProtectConnectionChanges` detects both endpoint changes and role swaps between transport and execution.
  - **NATS `TransientThreshold` limit (5 minutes) now applies only when NATS is on the execution side.** A hybrid connection that uses NATS only for `Transport` and another provider for `Execution` can use a cluster `TransientThreshold` longer than 5 minutes.

- **`JobContext.CancellationToken`: a handler can stop at its timeout.** It's cancelled when the job's `Timeout` passes while the handler is running, counted from the moment the handler starts (time spent getting the job ready doesn't reduce it), and 5 seconds after the worker starts stopping (deploy, restart, SIGTERM), so a handler about to finish still can. A worker's graceful stop doesn't cancel it: the worker takes no new jobs and lets the running ones finish. Pass it to your own async calls (`await http.GetAsync(url, job.CancellationToken)`) and the handler stops on time; the attempt counts as timed out and is retried like any failure. Before, nothing could stop a running handler: `Timeout` was only checked before the handler started, so a slow or stuck handler ran until it finished and kept its execution slot. A handler that ignores the token still behaves that way. For recurring schedules this matters most: the overlap lock lasts the job's timeout plus a minute, so a run lasting longer than that lets the next occurrence start alongside it. It's `CancellationToken.None` outside a run, e.g. on `JobScheduleReceipt.Context`.
- **Configurable retry delays and retry interceptors.** Set per cluster (regular and standalone):
  ```csharp
  cfg.RetryDelays(TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(5), TimeSpan.FromHours(1)); // the last one repeats
  cfg.InterceptRetry(ctx => ctx.Exception is ArgumentException
      ? JobRetryDecision.StopEarly("invalid input")   // fail now, before MaxNumberOfRetries
      : JobRetryDecision.UseRetryDelays());      // the RetryDelays above
  cfg.InterceptRetry<MyRetryInterceptor>();      // IJobMasterRetryInterceptor from DI, for dependencies or I/O
  ```
  - `RetryDelays`: the wait before each retry, the last one repeating. Each must be at least 30 seconds (`JobMasterLimits.MinRetryDelay`). Also in `ConfigFromJson` as `"RetryDelays": ["00:00:30", "00:05:00"]`.
  - A retry interceptor runs after each failed attempt that still has retries left: `RetryAfter(delay)`, `UseRetryDelays()` or `StopEarly(reason)`. The reason shows in the failed execution's message. It gets the job (`JobContext`), its `NumberOfFailures` (this failure included) and the `Exception` (a `TimeoutException` when the attempt timed out). It never adds attempts: `MaxNumberOfRetries` still caps them, and the interceptor isn't called once they're used up. One interceptor per cluster: a delegate or `InterceptRetry<T>()`.
  - `IJobMasterRetryInterceptor` is resolved from DI in a new scope for each failed attempt (registered as scoped unless you registered it yourself), so scoped dependencies such as a database context work. It has 10 seconds to decide (`JobMasterLimits.RetryInterceptorTimeout`); the cancellation token is cancelled then, or earlier when a stopping worker cuts the job short (the job then retries on `RetryDelays`).
  - A delay under 30 seconds from an interceptor is raised to 30 seconds. If an interceptor throws or doesn't decide in time, the job is retried using `RetryDelays`, and it's logged twice: a warning in the job's logs that points to the cluster's logs, and an error with the interceptor's exception in the cluster's logs (the interceptor applies to every job on the cluster).
  - Every failed execution's message now says what happens next, as applied by the worker that ran it: `Retrying in 00:02:00 (RetryDelays).`, `Retrying in 00:05:00 (retry interceptor MyApp.BillingRetryInterceptor).`, `Stopped early by retry interceptor MyApp.BillingRetryInterceptor: invalid input`, or `Reached max retries (3).` (see "Failed executions say why they failed" under Changed).
  - `GET` cluster (JobMaster.Api) now returns `RetryDelays` and `RetryInterceptor` (`None`, `Delegate` for a lambda or method passed to `InterceptRetry(...)`, or the interceptor type's full name), for information. They show what the last process running jobs (a Full or Execution worker) was configured with when it started; publisher-only and Coordinator-only processes don't change them. Each worker always retries by its own configuration, so during a deploy with mixed versions the failed execution's message is the one to trust. When a starting worker replaces stored settings that differ from its own, it logs it (Info, Cluster category); if that keeps happening, workers are running different configurations.

### Changed

- **Failed jobs are retried sooner.** The default wait before each retry is now 30 seconds, 2 minutes, 10 minutes, 30 minutes, then 1 hour for every later retry (`JobMasterDefaults.RetryDelays`). It used to be at least 10 minutes even for the first retry (a fixed 10 minutes plus a doubling wait), so with the default 3 retries a job took about 32 minutes to fail for good; it's now about 12.5 minutes. Set `RetryDelays` to choose your own.
- **Failed executions say why they failed, and what happens next.** The message on a failed attempt (shown on the execution in the dashboard) used to repeat the log line without the error, e.g. `Job billing-sync failed after 120ms.` It now has the same shape on every failure path: what happened (for a handler error, the exception's type and message, kept to one short line), what happens next (the retry delay and where it came from, stopped early, or max retries reached), and, when there's a stack trace, `See the job's logs for the full error.` For example: `Failed after 120 ms: InvalidOperationException: Payment gateway unavailable. Retrying in 00:02:00 (RetryDelays). See the job's logs for the full error.` The job's log line carries the same text after `Job <definition id>:`, plus the full exception. Ids in these messages are base64, like the dashboard. The exception message is your own text: don't put secrets or personal data in exception messages your handlers throw.
- **A successful run now writes a log with its duration**, at Info level in the JobExecution category, so it shows in the job's logs on the dashboard: `Job billing-sync: Succeeded after 120 ms.` (the handler's own time). Like every job log, it holds only the job definition id and the duration, never the job's message data or metadata. Before, a successful run only left its execution record.
- **The maximum number of retries is no longer capped at 10.** `MaxNumberOfRetries` (call, `[JobMasterMaxNumberOfRetries]`, `JobDefinitionConfig`, static schedules) and the cluster's `DefaultMaxRetryCount` accept any value of 0 or more. Each attempt stores an execution record, so a very high value keeps that many per job.
- **Every startup configuration error is now reported before anything starts, all in one list.** `StartJobMasterRuntimeAsync` throws one exception listing every problem, before any worker starts and before any cluster configuration or agent connection is saved. Before, it stopped at the first structural error, and some errors only showed up later:
  - after the workers were already running: a static recurring schedule profile without a `ProfileId` or `Config`, a `Config` that throws, an invalid definition, `[...Schedule]` on a class that isn't a handler, or a static schedule whose priority is disabled on its cluster;
  - after other clusters had already been saved: an agent connection whose fingerprint changed while `ProtectConnectionChanges` is on, or an archived cluster without a target that still holds unfinished jobs or schedules.
- **Starting with no cluster configured now fails with a clear error** ("No cluster configured"), instead of a `NullReferenceException`.
- **Two static recurring schedule profiles with the same `ProfileId` now fail at startup.** Their schedules got the same id, and one silently replaced the other.
- **Job, recurring schedule and execution ids in log messages and error messages are now base64url**, the same 22-character id the API and dashboard show, so an id copied from the dashboard finds the matching log lines. They used to be written as standard GUIDs (`xxxxxxxx-xxxx-…`). Logs written before the upgrade keep the old format in their text; filtering by `ReferenceGuid` finds both.
- **A recurring schedule's `endBefore` is now exclusive.** Jobs run only before `endBefore`, never at or after it. Before, an occurrence landing exactly on `endBefore` still ran: a daily 00:00 schedule with `endBefore` = 31 Oct 2026 00:00 ran once on 31 Oct. It now stops after 30 Oct. Occurrences at any other time are unaffected.
- **An archived cluster with a target no longer fails startup because it holds unfinished jobs or schedules.** They're moved to the target instead, as described under Added. Without a target, startup still fails until the cluster only holds finished data.
- **NATS: a message that keeps failing is retried longer before it's discarded.** Up to 50 attempts (about 47 minutes) when saving newly scheduled jobs and recurring schedules, and up to 5 (about 2 minutes) when running jobs. It was 30 and 3.
- **Restarting or redeploying every worker no longer logs a burst of Critical "Worker not found" errors.** While an agent connection has no Full or Drain worker alive, its Lost buckets wait for one to come back. That used to log one Critical per bucket every minute, even during a normal restart. It's now one line per agent connection per minute ("No Full or Drain worker alive for agent connection …"), a Warning for the first 10 minutes and Critical after that, so an alert only fires when no worker came back.
- **Your own DI registration of a handler is kept.** JobMaster registers every handler as scoped; it used to override a registration you made before `AddJobMasterCluster` (for example as a singleton or with a factory). It now only registers handlers you haven't registered yourself.

- **NaturalCron upgraded from 1.0.1 to 1.1.0.** See the [NaturalCron 1.1.0 release notes](https://github.com/hugoj0s3/NaturalCron/releases/tag/v1.1.0) for its fixes and new syntax. Custom keywords are configured globally with `NaturalCronCustomKeywords.Configure`, so configure them in every process that schedules or runs recurring schedules.

  > **Existing NaturalCron schedules may fire at different times.** 1.1.0 fixes occurrence bugs, so some existing expressions now produce different dates. For example, `every monday at 08:00` used to fire on Tuesday and now fires on Monday. Check the release notes against your expressions before upgrading.
  >
  > - **Occurrences already planned keep their old date.** The next corrected occurrence is computed after it. A weekly schedule can therefore fire once on the old day and then on the corrected day less than a week later.
  > - **Upgrade every worker in the cluster together.** While old and new versions run side by side, whichever worker plans a schedule decides its next date. That can make a schedule alternate between the old and the corrected day.
  > - **If a downstream process depends on the old day,** change the expression to say what you want before upgrading.

### Deprecated

- **Cronos and NCrontab string methods renamed with a provider prefix.** Methods that take a raw expression string are now named after their provider, like the new NaturalCron ones, since a plain string doesn't say which syntax it is. Use the prefixed names instead:

  | Old (obsolete) | `JobMaster.Cronos` | `JobMaster.NCrontab` |
  |:---|:---|:---|
  | `RecurringAsync<T>(string)` | `CronosRecurringAsync<T>` | `NCrontabRecurringAsync<T>` |
  | `Recurring<T>(string)` | `CronosRecurring<T>` | `NCrontabRecurring<T>` |
  | `Add<Th>(string)` | `CronosAdd<Th>` | `NCrontabAdd<Th>` |

  The old names still work, with an obsolete warning, and will be removed in a later release.

- **Standalone cluster methods lose the `Cluster` prefix**, like the regular cluster ones already did: `DefaultJobTimeout`, `TransientThreshold`, `DefaultMaxRetryCount`, `MaxMessageByteSize`, `IanaTimeZoneId`, `DataRetentionTtl`, `Mode` and `MigrateTo`. The `Cluster…` names still work, with an obsolete warning, and will be removed in a later release. `ClusterId` is unchanged.

### Performance

- **Faster scheduling for handlers configured with attributes.** Handler attribute lookups are now cached per type. Creating a job for a handler using the classic attributes went from about 31 µs to 1.7 µs, with about 85% less memory allocated per job.

### Fixed

- **`GetByteArrayValue` / `TryGetByteArrayValue` now work in a handler.** Message data is stored as JSON, which holds a byte array as base64 text, so in a handler `TryGetByteArrayValue` returned `null` and `GetByteArrayValue` threw. They now read the stored value back as the original bytes.
- **With a single cluster not marked as default, startup now catches a handler whose priority is disabled on it.** The check skipped handlers without their own cluster id in that setup; the call failed only when scheduling.
- **`DisableAutoProvisionSqlSchema()` on one cluster no longer stops table creation for other clusters** (Postgres, MySQL, SQL Server). Depending on startup order, which could change between restarts, clusters and agent connections after the opted-out cluster got no tables and failed later with missing-table errors.
- **Setting `IanaTimeZoneId` to a zone other than the machine's own no longer fails every restart.** The first start saved it, and every start after that failed with "please explicitly set the IanaTimeZoneId", although it was set. That error now appears only for what it describes: a process that doesn't set `IanaTimeZoneId`, on a machine whose time zone differs from the cluster's. Clusters registered with `AddJobMasterClusterForApi` are exempt, since the API uses the cluster's time zone and has no setting for it.
- **`JobContext.NumberOfFailures` now has the job's real number of failures.** It was always `0` in a handler, even on a retry, so a handler couldn't tell a retry from a first attempt.
- **Confirming a job or recurring schedule on master no longer fails when it's saved at the same moment by someone else** (SQL providers). When the agent's own save, or a second `ConfirmOnMasterAsync` for the same receipts, wrote one of them in between, the call threw a raw duplicate-key or deadlock error from the database. It now saves the rest and treats that one as already saved.
- **Logs buffered when the app stops are now saved.** Logs are written to the master database in batches every 15 seconds, and the batch waiting when the process stopped was lost, so the last logs before a redeploy or restart were missing. They're now written when the process exits normally (stop, restart, SIGTERM, Ctrl+C), waiting up to 5 seconds. A hard kill or a crash still loses them.
- **Archiving and migrating no longer delete a job or recurring schedule the other cluster didn't save.** Finished jobs and terminated schedules were deleted after being copied to the archive cluster, and held jobs and active schedules after being moved to the target cluster, even when one of them failed to save there (possible with RavenDB, which can skip a failed row without an error). An archived job then lost its history, and a migrated job never ran. Now only what the other cluster confirms is deleted; the rest stays and is retried on the next run.
- **One unreadable message on an agent connection no longer loses the other messages pulled with it** (SQL providers, RavenDB). If reading a message failed with anything other than a JSON error, the rest of that batch was dropped; now only that message is skipped and logged. With NATS, a message that can't be read, JSON errors included, is now retried with a delay up to the retry limit, instead of restarting the consumer or, for a JSON error, being discarded at once.
- **Message data and metadata are no longer written to the logs.** When a job or recurring schedule couldn't be queued, the Critical log included up to 500 characters of its message data and metadata, which can hold personal or sensitive data. The log now shows only their sizes, along with the id, status and other job details. The same applies when a stored job or recurring schedule can't be read back from the agent connection: that Critical log used to include the whole stored message (with NATS, its first 128 bytes, also on signature mismatch and exhausted retries), and now shows only the id and its size. Logs written by earlier versions may still contain them; purge them if that matters to you.
- **Worker lanes ignore case everywhere.** `GET /workers?workerLane=Billing` returned nothing for a `"billing"` worker while `/workers/count` counted it; both now ignore case, like job routing already did.
- **RavenDB: metadata filters match keys ignoring case**, like the SQL providers. Jobs and recurring schedules saved before this version only match a key typed in all lowercase until they're saved again (jobs are saved again as they run; static recurring schedules at startup).
- **`JobMaster.SqlServer` no longer brings in a vulnerable `System.Security.Cryptography.Pkcs`.** `Microsoft.Data.SqlClient` depends on a version with known high-severity vulnerabilities ([GHSA-846f-f764-76mx](https://github.com/advisories/GHSA-846f-f764-76mx), [GHSA-2fmv-rv2c-59x7](https://github.com/advisories/GHSA-2fmv-rv2c-59x7)). The package now references the patched version directly (8.0.2, or 9.0.22 on .NET 10). `Microsoft.Data.SqlClient` stays on 6.1.4.
- **`JobMaster.NatsJetStream` no longer brings in a vulnerable `Microsoft.Bcl.Memory`.** On `netstandard2.0`, the NATS client depends on version 9.0.0, which has a known high-severity vulnerability ([GHSA-73j8-2gch-69rq](https://github.com/advisories/GHSA-73j8-2gch-69rq)). The package now references the patched 9.0.22 directly. The NATS client stays on 2.7.2; `net8.0` and `net10.0` were never affected.
- **`JobMaster.MySql` now depends on `MySqlConnector` 2.6.2** (was 2.5.0, which has a known moderate-severity vulnerability, [GHSA-473q-m89c-ghf8](https://github.com/advisories/GHSA-473q-m89c-ghf8)).
- **`Archive()` on a standalone cluster now starts.** It always failed with "Coordinator workers (and Full workers on an Archived cluster) must not have an AgentConnectionName configured": a standalone worker is bound to the standalone cluster's own agent connection, while an archived cluster's workers must have none. An archived standalone cluster now has no agent connection, like any archived cluster, and `Archive("target")` moves its late jobs and schedules to the target.
- **An archive cluster with a plain `AddWorker()` now starts.** Startup failed with "Workers without AgentConnectionName", although on an archived cluster that worker acts as its coordinator and needs no agent connection. The error now also names each worker and its cluster (an unnamed worker used to show as an empty list).
- **Startup validation errors are no longer listed twice with more than one cluster.** JobMaster's own startup checks were registered once per configured cluster, so they ran, and reported each error, once per cluster.
- **`ConfigFromJson` now applies `connectionOptions` on a standalone cluster.** With `"standalone": true` they were silently ignored, so options such as `tablePrefix` or the RavenDB certificate and timeouts couldn't be set through JSON. They now apply to the cluster's one connection, used for both its master and agent data.
- **A cluster configured only with `ConfigFromJson` now finds its database provider.** With JSON, the provider is named only by `"RepoType"`, so its package (for example `JobMaster.Postgres`) was never loaded and nothing was registered for the cluster, without any error. JobMaster now loads the provider package for the repository type. Repository types are matched ignoring case (`"postgres"` is `"Postgres"`), in `ConfigFromJson` and in code. An unknown repository type, such as a typo, or a provider used in a role it doesn't support (NATS as the cluster database), now fails at configuration with an error saying what to fix.
- **Cluster ids are now case-insensitive everywhere.** Cluster configuration lookups already ignored case, but the per-cluster component lookup didn't. So `clusterId: "Billing"` (or `[JobMasterClusterId("Billing")]`) against a cluster configured as `"billing"` failed with `KeyNotFoundException`. For a static profile, that failure happened at startup after the workers had started. Any casing now resolves to the configured cluster, and jobs and schedules are always stored with the configured casing.
- **A priority disabled on one cluster no longer fails startup for handlers on other clusters.** Startup checked every handler against every cluster that disables a priority. So a `[JobMasterPriority(Critical)]` handler on the default cluster failed startup when another cluster disabled `Critical`. Each handler is now checked only against its own cluster: its `[JobMasterClusterId]` / `JobDefinitionConfig.ClusterId`, else the default cluster. A job sent to another cluster with an explicit `clusterId:` is still checked at the scheduling call.
- **The synchronous `CancelJob` now saves the cancellation before returning.** It returned `true` without waiting for the database write, so a failed write (for example a concurrent update) was silently lost and the job could still run.
- **Stopping or killing a worker no longer loses the jobs and recurring schedules it was saving** (Postgres, MySQL, SQL Server, RavenDB agent connections). Newly scheduled jobs wait on the agent connection until a worker saves them on master. The worker used to delete a batch from the agent as soon as it read it, so a batch still being saved when the process stopped (deploy, restart, crash) was lost without any log. Messages are now kept until they're confirmed on master, and a batch a worker didn't finish is picked up again by the next poll after a short lease (90 seconds to 10 minutes, depending on the batch size). A job saved twice that way is stored once.
  - **Schema change:** two columns on the agent message table (`leased_until`, `lease_count`). They're added automatically at startup; with `DisableAutoProvisionSqlSchema()`, run the script for your database first: [PostgreSQL](migrations/0.0.12-alpha/agent-message-lease-migration-postgres.sql), [MySQL](migrations/0.0.12-alpha/agent-message-lease-migration-mysql.sql), [SQL Server](migrations/0.0.12-alpha/agent-message-lease-migration-sqlserver.sql). RavenDB needs nothing.
  - A job or recurring schedule that still isn't saved after 1,000 attempts is moved aside on the agent connection (kept, never retried again) and logged as Critical with its id, so it can't block its bucket forever.
- **A job is no longer counted as failed for something it didn't do.**
  - Stopping a worker (deploy, restart) no longer records failed attempts for jobs that were about to start: they go back on master and run after the restart. A stopping worker doesn't start new jobs. A running handler that stops on `JobContext.CancellationToken` because the worker is stopping goes back on master the same way, without a failed attempt.
  - A job whose handler finished but whose result couldn't be saved on master (database error at that moment) is no longer counted as failed and retried. It's logged as an error; if the result never reached master, the job runs again later.
  - Jobs still count as failed when their handler throws or times out, and when the handler can't be created (for example a missing registration).
- **Cancelling or rescheduling no longer fails when JobMaster updates the item at the same moment.** `CancelJobAsync` / `CancelJob`, `CancelRecurringAsync` / `CancelRecurring` and `RescheduleAsync` / `Reschedule` could throw an internal version-conflict exception when another update landed between reading the item and saving the change, typically cancelling a recurring schedule right after creating it, while its first occurrence was being planned. They now read the item again and retry (up to 3 times), and still return `false` if the item can no longer be cancelled or rescheduled (for example another process cancelled it, or it finished, meanwhile).
- **Draining a bucket no longer takes back a job another bucket already has.** When a bucket was drained, its jobs were moved back to master even if one had meanwhile passed its deadline and been given to another bucket. That job could then run twice. Now a job is only moved back if nothing changed it since it was sent to the drained bucket. With NATS, a deleted job (for example cancelled, then removed by data retention) could also be brought back by a drain; it no longer is.
- **NATS no longer keeps every message forever.** The JetStream stream of a NATS agent connection had no age or size limit, so every job and recurring schedule ever sent through it stayed on the NATS server's disk, even after it was handled, until the server's storage filled up and publishing failed. Messages are now kept for 30 days, handled or not. Existing streams are updated at the next startup (logged, Cluster category). Two new optional settings on the NATS agent connection:
  ```csharp
  .UseNatsJetStream("nats://localhost:4222", streamMaxAge: TimeSpan.FromDays(14), streamNumReplicas: 3)
  ```
  - `streamMaxAge` (default 30 days): a message still waiting after that is deleted, for example when every worker of the connection has been down that long, so keep it longer than any outage you want to survive.
  - `streamNumReplicas` (default 1): how many NATS servers keep a copy of the messages. With 1, losing that server's disk loses its messages; use 3 on a 3-node NATS cluster. NATS rejects more replicas than it supports (at most 5, and at most the number of servers) when the stream is created.
  - In `ConfigFromJson`: `"ConnectionOptions": { "streamMaxAge": "14.00:00:00", "streamNumReplicas": "3" }`.
  - If processes using the same NATS agent connection set different values, the last one to start applies its own.
- **The hardcoded job-timeout fallback now uses the documented default.** When no cluster configuration was available, a job with no timeout set fell back to a hardcoded 5 minutes instead of `JobMasterDefaults.DefaultJobTimeout` (1 minute). That fallback is now `JobMasterDefaults.DefaultJobTimeout`. Normal scheduling, with the cluster configuration loaded, already used the configured `DefaultJobTimeout` and is unaffected.

### Notes

- `CancelJob`/`CancelJobAsync`, `CancelRecurring`/`CancelRecurringAsync` and `Reschedule`/`RescheduleAsync` only receive an id, so they don't look up the handler's cluster. For a job or schedule on a non-default cluster, pass `clusterId` explicitly; it's available from `JobContext.ClusterId` / `RecurringScheduleContext.ClusterId`.

---

## JobMaster.Dashboard 0.0.7-alpha
### Breaking changes
- **Requires `JobMaster.Api` 0.0.12-alpha or later.** The job and recurring schedule pages now load their logs with the API's new `ReferenceIds` filter, which replaced `ReferenceId` / `ReferenceGuid` in 0.0.12 (see JobMaster 0.0.12-alpha above). Against an older API, those pages show no logs.
### Changed
- **New JobMaster theme colors.** The built-in `JobMaster Light` and `JobMaster Dark` themes are now green (`oklch(0.77 0.20 142)`, `#5cd251`) instead of indigo, with the same primary, secondary, accent, info, success, warning and error colors in both; only the backgrounds and text differ. Success is a darker emerald, so "Succeeded" badges stay distinct from the brand color. Custom themes and the other built-in themes are unchanged.
### Added
- **.NET 10 build.** The package now targets `net10.0` and `net8.0`.

## JobMaster.Cronos 0.0.2-alpha / JobMaster.NCrontab 0.0.2-alpha
### Deprecated
- **String methods renamed with a provider prefix**: `CronosRecurringAsync<T>(string)` / `CronosRecurring<T>(string)` / `CronosAdd<Th>(string)`, and the same with `NCrontab`. The old `RecurringAsync<T>(string)` / `Recurring<T>(string)` / `Add<Th>(string)` names are `[Obsolete]`: with both packages referenced they were ambiguous. See JobMaster 0.0.12-alpha above.
### Added
- **.NET 10 build.** The packages now target `net10.0`, `net8.0` and `netstandard2.0`, and depend on `JobMaster` 0.0.12-alpha.

## JobMaster 0.0.11-alpha.3

### Added

- **`IsAlive` query filter on `GET {basePath}/hosts` and `GET {basePath}/hosts/count`** (`JobMaster.Api`) — mirrors the filter already available on `/workers`. Lets a caller ask specifically for online or offline hosts instead of fetching every host and filtering client-side.

### Fixed

- **Dead hosts were never actually deleted** — the runner responsible for removing hosts that stopped heartbeating existed and was fully unit-tested, but was never started by the coordinator, so nothing ever ran it. Host records accumulated indefinitely across every process restart, showing as an ever-growing, mostly-"offline" host count. It now runs alongside the other coordinator-owned cleanup work.

- ⚠️ **A host's timestamps could drift into the future over time on SQL providers (Postgres, MySQL, SQL Server), permanently hiding it from cleanup and making it look "alive" forever** — reading a `DateTime` back from a `timestamp`/`datetime` column returns it with an unspecified time-zone marker; converting that value (rather than simply re-labeling it as UTC, which is what it already was) treated it as local time and shifted it by the server's UTC offset. Because a host's periodic stats update reads its own record back and writes it out again with that same field unchanged, the shift compounded a little further on every update cycle — over enough cycles, the timestamp could end up far enough in the future that every "is this host still alive" check (including the cleanup runner's own dead-check above, which compares against "now") could never match it again. **If you're upgrading from an affected version, host records already corrupted by this need a one-time manual cleanup** — check for hosts with implausible future `LastHeartbeat`/`CreatedAt` values and delete them; the fix here only prevents new drift going forward, it doesn't repair rows already affected.

## JobMaster.Dashboard 0.0.6-alpha.2

### Added

- **"Coordinator Mode" row on the Workers Online card** — the total already included Coordinator-mode workers, but the breakdown beneath it had no row for them, so the visible rows didn't sum to the total whenever one was online.
- **Failed Jobs count now links through to the Jobs page**, filtered to failed status — matching the click-through behavior already present on every other Overview card.
- **Upcoming Execution and Failed Jobs links now carry the same time window shown on their card** — clicking a status under "Upcoming Execution (next N min)", or the Failed Jobs count, previously landed on the Jobs page with an unrelated default ±60-minute filter instead of the window the number actually represented.
- **Browser tab title** — every page now shows `JobMaster | <Page>` (e.g. `JobMaster | Jobs`) instead of the raw URL.

### Fixed

- **The Overview's "Offline" host count was hardcoded to `0`** — it now queries the real count instead of a placeholder value.

---

## JobMaster.Dashboard 0.0.6-alpha

### Added

- **Inline consent link** — wrap one word/phrase in a single pair of square brackets inside `WithConsentText`'s `checkboxLabel`, e.g. `"I agree to how sign-in data is used. [Details]"`, to turn it into the "View details" trigger sitting naturally inside the sentence, instead of as a separate line below the checkbox. Falls back to the original separate-line trigger if the label has no brackets, so existing calls are unaffected.
- **`OAuthUserIdentity.IsConsent()`** — lets a `WithTokenIssuer`/`OnLoginSucceeded` hook check whether the visitor actually checked the consent box at this login (`false` when no consent gate is configured), e.g. `if (!identity.IsConsent()) return;` before recording a lead or other consent-gated side effect. The underlying claim key is also exposed as `OAuthUserIdentity.ConsentClaimKey` for the rare case a consumer needs the raw string.
- **Server-side consent enforcement** — when a consent gate is configured (`WithConsentText`), the OAuth login-initiate endpoint now rejects the request (`400`, `{ "error": "consent_required" }`) if consent wasn't affirmed, rather than relying solely on the frontend disabling the sign-in button. Closes a gap where a request that skipped the frontend entirely (a stale cached page, a direct call, a modified client) could start a login without consent.

### Fixed

- **A consent-gated login could fail with "consent_required" even after checking the box** — the frontend sends the consent flag as `1`/`0`, but the initiate endpoint bound it as a plain `bool` query parameter, and ASP.NET Core's default `bool` binder only accepts the literal strings `"true"`/`"false"` — `"1"` silently failed to parse, leaving the server-side value `false` regardless of what was actually checked. Fixed by binding it as a string and comparing directly.

## JobMaster.Dashboard 0.0.5-alpha

### Added

- **OAuth login consent gate** — `dashboard.ConfigOAuth().WithConsentText(checkboxLabel, detailsText?)` gates every OAuth provider button behind a required checkbox, useful for disclosing what signing in records (e.g. a visitor log) or how the user may be contacted afterward before they click through to the provider. An optional `detailsText` renders as a "View details" link opening a dialog with the longer disclosure text. Consent is remembered per browser (`localStorage`, keyed by a hash of `checkboxLabel + detailsText`), so a returning visitor isn't asked again — editing either string invalidates every previously stored consent and shows the gate again, without needing a separate version number to bump.

### Fixed

- **The job/recurring-schedule "Log Detail" modal showed a truncated exception message** — clicking "Details" on a log row reused the row already fetched from the log list endpoint, which the API caps to 100 characters to keep list payloads small (e.g. `System.InvalidOperationException: Fake sandbox failure...` cut off mid-sentence as `System.Invali...`). The modal now fetches the full log via `GET {basePath}/logs/{id}` when opened, showing the complete message and stack trace.

## JobMaster.Cronos 0.0.1-alpha

### Added

- **New package: standard cron syntax via [Cronos](https://github.com/HangfireIO/Cronos)** — `JobMaster.Cronos` adds a recurrence provider for standard 5-field (`* * * * *`) or 6-field-with-seconds (`* * * * * *`) cron expressions, an alternative to `NaturalCron`'s DSL and `TimeSpanInterval`. Unlike the built-in compilers, it ships as a separate package and must be registered explicitly — call `services.AddJobMasterCronos()` before `AddJobMasterCluster`. Supports the same dynamic (`await scheduler.RecurringAsync<T>("*/5 * * * *")`) and static (`[CronosSchedule("...")]`, or `RecurringScheduleDefinitionCollection.Add<T>("...")`) registration paths as the built-in providers, with the 5-vs-6-field format auto-detected from the expression. Note that standard cron is wall-clock grid-aligned (`*/5 * * * *` fires at fixed `:00/:05/:10/...` marks), unlike `NaturalCron`'s `every N minutes` or `TimeSpanInterval`, both of which fire relative to when the schedule was created.

## JobMaster.NCrontab 0.0.1-alpha

### Added

- **New package: standard cron syntax via [NCrontab](https://github.com/atifaziz/NCrontab)** — `JobMaster.NCrontab` adds the same standard-cron recurrence provider as `JobMaster.Cronos` above, backed by the NCrontab library instead. Register via `services.AddJobMasterNCrontab()` before `AddJobMasterCluster`; use `[NCrontabSchedule("...")]` for static schedules. Both packages support identical syntax — pick whichever you already know or depend on elsewhere.

## JobMaster.Dashboard 0.0.4-alpha.3

### Fixed

- **`DashboardAuthRetentionType.Custom` was mapped to `"none"` in the dashboard's public config, silently disabling a custom `IJobMasterAuthRetentionStorage` implementation's server-side session persistence** — `DashboardPublicConfigConvertUtil.ToPublicConfig`'s auth-retention mapping only recognized `ServerSideInMemory`/`ServerSideDistributed` as `"server"`; `Custom` fell through to the `_ => "none"` default, telling the frontend the dashboard has no server-side session at all even when `dashboard.ConfigureAuthRetention().UseCustom<T>()` had registered a real one. Sessions backed by a custom retention storage now round-trip correctly. No configuration changes are needed — upgrading is sufficient.

## JobMaster 0.0.11-alpha.2

### Added

- **`GET {basePath}/whoami`** (`JobMaster.Api`) — Returns the authenticated caller's identity (`{ subject, authenticationType }`) as already resolved by whichever authentication provider is configured (API key, username/password, or JWT bearer). Mainly useful for a client that only holds a secret (e.g. an API key) and needs to know who that secret actually resolves to — `JobMaster.Dashboard`'s login screen uses it to show the API key's owner name after signing in.

- **RavenDB agent dispatch operations now retry automatically on a transient connection reset** (`JobMaster.RavenDb`) — Under heavy concurrent write load, RavenDB can reset a `bulk_docs` connection mid-request (`Connection reset by peer`, sometimes preceded by a `503 ServiceUnavailable`) while the server itself stays healthy — a transient hiccup, not a real failure. Every RavenDB agent-dispatcher operation (`PushMessage(Async)`, `BulkPushMessageAsync`, `PullMessagesAsync`, `HasJobsAsync`, `DestroyBucketAsync`) now retries up to 5 times on that specific error, with an escalating 250ms-step backoff (250, 500, 750, 1000, 1250ms) between attempts, before giving up and surfacing the exception as before. Each retry is logged at `Debug`; only the final exhausted failure logs at `Error`. Benchmarking under a 20-worker burst load found this eliminated job scheduling failures entirely that previously occurred under contention on a single shared RavenDB agent connection.

### Changed

- **RavenDB's default scheduling-throttler capacity/timeout retuned** (`JobMaster.RavenDb`) — The scheduling throttler that gates concurrent RavenDB agent-dispatch operations now defaults to a higher capacity with a longer acquire-timeout (`OperationThrottlerSettingsTemplate(200, 2500)`, was `(30, 500)`). Benchmarking found that a short acquire-timeout paired with low capacity was counterproductive: the throttler's fail-open behavior meant operations frequently bypassed the cap rather than waiting for a slot, letting more concurrent requests reach RavenDB at exactly the moments it was already under the most contention. The new defaults reduce that effect; no configuration changes are required to pick this up.

## JobMaster 0.0.11-alpha

### Added

- **`IJobMasterScheduler.Advanced` — schedule a job without referencing the handler's assembly** — For scenarios where the publisher and the consumer/worker are meant to be fully separate deployables, `Advanced.OnceNow`/`OnceAt`/`OnceAfter`/`Recurring` (+ `*Async`) let you schedule against a `JobDefinitionConfig` (an id plus optional priority/timeout/retries/worker-lane/metadata) instead of a concrete handler type. Define a `JobDefinitionConfigAttribute` subclass carrying that config in a shared "contracts" project — a `public static JobDefinitionConfig Config { get; }` member, with `IStaticJobDefinitionConfig` implemented to enforce it's declared (compile-time on the primary `net8.0` target, and validated again at cluster startup either way, so a subclass missing `Config` is always caught before it can cause a confusing failure later) — and the publisher references only that (`Advanced.OnceNow<TDefinition>(...)`, or build a `JobDefinitionConfig` inline with `Advanced.OnceNow(config, ...)`), while the consumer applies the same attribute to its `IJobMasterHandler` implementation. `Config` is deliberately static rather than per-instance: it's a fixed identity shared by every call site using that attribute type, so a `TDefinition` subclass can't be constructed differently to silently produce a different config for the same type. `JobDefinitionConfig` itself is not sealed, so you can derive your own subclass to carry extra fields if needed. The classic `OnceNow<THandler>()`/`Recurring<THandler>()` direct-handler methods are unchanged. Recurring schedules created this way still defer Priority/Timeout/MaxNumberOfRetries/WorkerLane resolution to each occurrence (same as classic recurring schedules always have), so a long-lived schedule picks up a definition's config changes on its next firing rather than freezing them in at creation. `IJobMasterSchedulerAdvanced` can also be injected directly from DI, if you only need the `Advanced` surface. ⚠️ This adds a new `Advanced` member to the public `IJobMasterScheduler` interface — if you have your own hand-written class implementing `IJobMasterScheduler` directly (e.g. a test double, not a mocking-framework proxy like `Mock<IJobMasterScheduler>`), it will need an `Advanced` implementation to keep compiling.

- **`[NaturalCronSchedule("...")]`/`[TimeSpanIntervalSchedule("...")]` — static recurring schedules without a profile class** — A lighter alternative to `IStaticRecurringSchedulesProfile` for the common case of one handler with one fixed schedule: decorate the handler class directly, e.g. `[NaturalCronSchedule("every 6 minutes")]` on an `IJobMasterHandler`, and it's registered automatically at cluster startup — no profile class needed. A handler can carry more than one such attribute if it needs more than one schedule. Registers to the default cluster; priority/timeout/retries/worker-lane come from the handler's own `[JobMasterPriority]`/`[JobMasterTimeout]`/etc. (or `JobDefinitionConfigAttribute`) if set, same as every other handler-level attribute. Both built-in recurrence compilers (`NaturalCron`, `TimeSpanInterval`) have an attribute; a custom compiler registered via `RecurrenceCompilerFactory.RegisterCompiler` can supply its own `RecurringScheduleAttribute` subclass the same way. `IStaticRecurringSchedulesProfile.Configure`'s `RecurringScheduleDefinitionCollection` also gained non-generic `Add(Type handlerType, ...)` overloads alongside the existing generic `Add<Th>(...)` ones, for the rarer case where you only have a handler `Type` at hand (e.g. your own reflection-driven registration) rather than a compile-time type parameter.

- **New RavenDB connection options: `requestTimeout`, `pooledConnectionLifetime`, `pooledConnectionIdleTimeout`** — Three new optional parameters on `UseRavenDb` (both the master/cluster and agent overloads), and their `ConfigFromJson` equivalents (`requestTimeoutMs`/`pooledConnectionLifetimeMs`/`pooledConnectionIdleTimeoutMs`, integer milliseconds). Useful for tuning RavenDB's HTTP behavior under load — in particular, `pooledConnectionLifetime`/`pooledConnectionIdleTimeout` control how long a pooled connection is kept before being recycled, which can help avoid client-side "Connection reset by peer" errors caused by a stale pooled connection outliving the server's own idle timeout. `pooledConnectionLifetime`/`pooledConnectionIdleTimeout` have no effect when running on `netstandard2.0` (silently ignored there — the underlying `SocketsHttpHandler` APIs they rely on aren't available on that target framework); `requestTimeout` works on both.

### Changed

- **SQL table prefix is now a parameter on each provider's connection method** — `UsePostgresForMaster`/`UseMySqlForMaster`/`UseSqlServerForMaster` (and the `ForAgent`/standalone equivalents) now accept an optional `tablePrefix` parameter, e.g. `UsePostgresForMaster(connectionString, tablePrefix: "jm_")`. It's also available through `ConfigFromJson`'s `ConnectionOptions` (`{"tablePrefix": "jm_"}`). `UseSqlTablePrefixForMaster`/`UseSqlTablePrefixForAgent` are now obsolete — they applied regardless of which provider a cluster or agent connection actually used, which didn't make sense (e.g. a Postgres agent connection on a RavenDB-master cluster). Old calls still compile and behave the same; migrate to the `tablePrefix` parameter at your convenience. `DisableAutoProvisionSqlSchema` is unaffected by this change — it remains cluster-wide.

- **DB operation concurrency limits and bulk-batch sizes are now tuned per database technology** — Each provider (Postgres, SqlServer, MySql, RavenDB, NatsJetStream) now applies its own concurrency and batch-size settings, tuned to that technology, instead of every provider sharing the same defaults. You may notice different throughput/latency characteristics after upgrading, especially for RavenDB (larger batch sizes) and NatsJetStream (retuned concurrency) — no configuration changes are required, this is an internal default-tuning improvement.

- **A worker's default `ParallelismFactor` now scales with its container's CPU instead of a fixed 1.0** — When `IAgentWorkerSelector.ParallelismFactor(...)` isn't called, a worker now defaults to its own `Environment.ProcessorCount` (capped at 10) rather than a flat multiplier of 1.0. This means a worker on a beefier container gets proportionally more concurrent execution capacity out of the box, and one on a small/constrained container gets less, without needing to set it explicitly. Explicitly calling `ParallelismFactor(...)` (or setting it via `ConfigFromJson`) is unaffected and always takes precedence over this default.

- **Per-priority base execution capacity changed from an arithmetic to a Fibonacci progression** — The base number of concurrent execution slots per bucket, per priority level, is now `VeryLow=2, Low=3, Medium=5, High=8, Critical=13` (was `2, 3, 4, 5, 6`). The old progression grew by a fixed +1 each step, so the relative gap between priority levels shrank the higher you went (Critical was only 3x VeryLow); the new one keeps a roughly constant ~1.6x ratio between adjacent tiers, so priority keeps mattering at the top end (Critical is now ~6.5x VeryLow). This multiplies with `ParallelismFactor` (see above), so the combined effect can be significant on a high-CPU worker — e.g. a 10-CPU worker's default Critical-priority capacity goes from 60 to 130 concurrent slots per bucket (and its waiting-queue capacity, `RunCapacity × 5`, from 300 to 650). If you're relying on the previous concurrency ceiling for Critical-priority work, consider setting `ParallelismFactor` explicitly rather than depending on the default.

### Fixed

- ⚠️ **Startup validation errors (duplicate `JobDefinitionId`s, workers missing `AgentConnectionName`, and similar) now actually stop startup** — Previously these checks ran and produced real error messages, but the result was silently discarded, so a misconfigured cluster would start anyway. If your cluster has one of these pre-existing issues, upgrading will surface it as a startup failure for the first time — fix the reported issue rather than treating this as a regression. A handler decorated with both a `JobDefinitionConfigAttribute` (see Added, above) and any classic individual attribute (`JobMasterDefinitionId`/`JobMasterTimeout`/`JobMasterPriority`/`JobMasterWorkerLane`/`JobMasterMaxNumberOfRetries`) is now also rejected at startup, since mixing the two usually means a stale attribute left over from switching modes. Coordinator-mode workers (which correctly have no `AgentConnectionName`) are exempted from the missing-`AgentConnectionName` check — found and fixed as part of wiring this up, so a cluster with a Coordinator worker won't be incorrectly rejected.

- **Retrying a failed job with attempts remaining could throw instead of retrying** — Recording a job's failed execution attempt while it still has retries left leaves the job's status `OnMaster` (a normal in-progress retry state), not `Failed` — but the update path only accepted a failed execution outcome when the job's own status was also `Failed`, so persisting that attempt-and-retry always threw an exception. Fixed by simplifying the check to only cross-validate the two statuses where job status and execution outcome are guaranteed to correspond: a `Succeeded` job requires a `Succeeded` outcome, and a `Failed` job requires a `Failed` outcome. Every other status (`OnMaster`, `InBucket`, etc.) now accepts any execution outcome, since only those two statuses have a fixed 1:1 relationship with an outcome in the first place.

- **A transient SQL deadlock while acquiring jobs no longer surfaces as an error** — Acquiring jobs to dispatch could hit a database deadlock under concurrent load; this previously retried a few times before giving up and throwing. A deadlock here means the transaction was rolled back before claiming anything, which is functionally the same as a poll that simply found nothing ready to claim — it's now treated that way (no jobs acquired this tick, tried again on the next one) instead of propagating as an exception.

- **Archiving a job silently discarded its execution history and error logs** — `DeleteOldFinalJobsRunner` already archived a finalized job's own row to the target `Archived` cluster before deleting it locally, but never copied that job's `JobExecution` records (one per attempt, carrying start time, outcome, and any error message) or its `JobExecution`-category log entries, so both were permanently lost the moment a job was archived. Both now travel with the job to the archive cluster. This also closes an independent race, when archiving is configured: `DeleteOldLogsRunner`'s own blanket log purge could delete a `JobExecution`-category log before it was ever archived — that category's cleanup is now owned solely by the archiving/purge runner in that case, so the two can no longer race each other (with no archive target configured, `DeleteOldLogsRunner` still purges `JobExecution` logs like any other category, since there's nothing to protect). Cluster migration (`MigrateJobsRunner`) was updated the same way, so a migrated job's execution history and logs are no longer dropped either.

## JobMaster.Dashboard 0.0.4-alpha.2

### Fixed

- 🔒 **Security: OAuth/SSO login callback accepted a missing `state` parameter, weakening its CSRF protection** — `POST {basePath}/oauth/confirm` only validated the `state` value returned by the identity provider when the caller actually supplied one; a request with `state` omitted skipped that check entirely. Depending on the configured provider's own PKCE enforcement, this could allow an attacker to trick a victim's browser into completing an OAuth login as the attacker's own identity (a "login CSRF"). `state` is now always required and validated. No configuration changes are needed — upgrading is sufficient. If you're on 0.0.4-alpha with OAuth login enabled, upgrade to this version.

### Added

- **OAuth/SSO login** — `dashboard.ConfigOAuth()` configures one or more OAuth/OIDC providers (e.g. "Sign in with GitHub") as a real Authorization Code + PKCE browser-redirect flow, alongside the existing API Key/Username-Password/JWT login types:
  ```csharp
  dashboard.ConfigOAuth()
      .AddOAuthProvider("github", "Sign in with GitHub",
              "https://github.com/login/oauth/authorize",
              "https://github.com/login/oauth/access_token", "<client-id>")
          .WithClientSecret("<client-secret>")
          .WithScopes("read:user")
          .WithUserInfoUrl("https://api.github.com/user")
          .WithIcon(githubIconDataUri)
          .WithBackgroundColor("#24292f")
          .WithForegroundColor("#ffffff")
      .WithTokenIssuer(identity => Task.FromResult(jwtProvider.GenerateToken(identity.Subject)))
      .WithTabLabel("Sign in with SSO");
  ```
  The dashboard's own backend acts as the OAuth client and never hands the IdP's own token to the browser: it exchanges the authorization code, resolves identity (from the token response's `id_token` if present, otherwise a configured `WithUserInfoUrl` fallback for non-OIDC providers like classic GitHub OAuth Apps), and passes that identity to your `WithTokenIssuer(...)` hook, which mints the actual JobMaster JWT — typically by calling your existing `IJobMasterJwtBearerAuthProvider.GenerateToken`. **No changes to `JobMaster.Api` are required for OAuth itself** — the token-minting glue lives entirely in your own `Program.cs`. `WithClientSecret(...)` is optional (PKCE is always used regardless); every provider added under one `ConfigOAuth()` call shares the same `WithTokenIssuer`/`WithStorage`/`OnLoginSucceeded`/`WithTabLabel` settings, and all configured OAuth providers collapse into a single tab in the login screen (customizable via `WithTabLabel`) showing each as its own branded button.
  - **Flow-state storage** — the short-lived `{ state, PKCE verifier }` record created when a login starts is stored via `WithStorage(OAuthFlowStateStorage.Cookie | InMemory | Distributed)` (defaults to `Cookie`, which needs no server-side storage at all — sealed via ASP.NET Core Data Protection) or a fully custom implementation via `UseCustomStorage<T>() where T : class, IJobMasterOAuthFlowStateStorage`.
  - **`OnLoginSucceeded(Func<OAuthUserIdentity, Task>)`** — optional, best-effort hook for side effects after a successful OAuth login (analytics, audit logging, welcome emails); any exception it throws is swallowed rather than failing the login.
- **`IJobMasterAuthRetentionStorage`** (renamed and promoted to `public`, was the internal `IAuthRetentionService`) — the credential-retention storage abstraction is now a supported extensibility point: `dashboard.ConfigureAuthRetention().UseCustom<T>() where T : class, IJobMasterAuthRetentionStorage` plugs in your own implementation, matching the same pattern OAuth flow-state storage uses.
- **"Signed in as ..." shown for every login type** — the app shell now shows the current user's name (icon + name next to the cluster switcher, and inside its dropdown alongside Logout): the typed username for Username/Password logins, the API key's registered owner name for API Key logins (via the new `GET /whoami` on `JobMaster.Api`, see above — gracefully shows nothing against an older `JobMaster.Api` without that endpoint), and the `sub` claim of the held JWT for JWT and OAuth logins alike.

### Changed

- ⚠️ **Breaking change: `DashboardAuthProviderId` renamed to `DashboardAuthType`** (also gained a new `OAuth` member). There is no obsolete alias for the old name — update any reference (e.g. `DisableAuth(DashboardAuthProviderId.SimpleJwt)` → `DisableAuth(DashboardAuthType.SimpleJwt)`) before upgrading, or your build will fail to compile.
- **`PublicAuthProviderConfig.Id` renamed to `Key`** — for consistency with `OAuthProviderConfig.Key` and the rest of the public config surface. If you consume the dashboard's static `jobmaster-config.json` directly (outside the C# host), update any reference to `auth.providers[].id`.
- **`PublicAuthConfig.OAuthTabLabel`** — new optional field carrying the shared tab label configured via `WithTabLabel(...)` for every OAuth provider.

## JobMaster 0.0.10-alpha.2

### Added

- **`InternalsVisibleTo` grant for `JobMaster.RavenDb`** — Core `JobMaster` now grants internal-member access to `JobMaster.RavenDb`, published for the first time in this release. No other changes in this version; Postgres/MySql/SqlServer/NatsJetStream/Api/Dashboard packages are unaffected and remain at their previously published versions.

## JobMaster 0.0.10-alpha / JobMaster.Dashboard 0.0.3-alpha

### Added

- **`DisablePriority` on cluster and standalone selectors** — A priority level can now be disabled for a cluster via `DisablePriority(JobMasterPriority)` (or `ClusterDisablePriority` for standalone clusters) and via JSON config. A disabled priority prevents bucket creation at that level. Any handler class decorated with a `[JobMasterPriority]` that resolves to a disabled priority throws at cluster startup. Static recurring schedules with an explicitly-set disabled priority also throw at startup. Scheduling a job at a disabled priority throws `InvalidOperationException` at the call site.

- **`AddJobMasterClusterForApi` — API-only cluster registration** (`JobMaster.Api`) — New `IServiceCollection` extension for registering a cluster in API-only mode (no workers or job handlers). Accepts `Action<IBaseClusterConfigSelector<IClusterConfigSelector>>`, which exposes only connection and identity methods. When all registered clusters go through `AddJobMasterClusterForApi`, the first one is automatically promoted to default — since cluster routing in API calls is always explicit by cluster ID, the "default" has no functional meaning in pure API deployments and requiring the user to call `SetAsDefault()` manually would be unnecessary friction.

- **`IBaseClusterConfigSelector<TSelector>` — base interface for connection-only cluster config** — New generic base interface that exposes only connection and identity configuration (`ClusterId`, `SetAsDefault`, and the internal provider-connection methods). `IClusterConfigSelector` now extends `IBaseClusterConfigSelector<IClusterConfigSelector>`, so all existing builder methods still return the full selector type — no changes required at the call site.

- **`ConfigFromJson` — full cluster config from JSON** — The entire cluster setup (cluster settings, agent connections, workers) can now be driven from a JSON file or string via `ConfigFromJson`, removing the need for code-level wiring. Provider-specific connection settings (e.g. NATS auth and TLS) are supported through a `connectionOptions` dictionary — `JobMaster.NatsJetStream` accepts auth keys (`username`, `password`, `token`, `credentialsFile`, `nkey`, `jwt`) and TLS keys (`tlsCertBundleFile`, `tlsCaFile`, `tlsMode`, etc.).

- **`DataRetentionTtl` / `RetainDataForever` in the cluster config selector** — The data retention window for executed jobs, inactive recurring schedules, and JobMaster logs can now be set at startup via `DataRetentionTtl(TimeSpan)` (or `ClusterDataRetentionTtl` for standalone clusters) and through `ConfigFromJson`, instead of only being adjustable by editing the saved cluster configuration directly. `RetainDataForever()` is also available as a named alternative to `DataRetentionTtl(TimeSpan.Zero)`. The minimum accepted positive TTL is 10 minutes (`JobMasterDefaults.MinDataRetentionTtl`) — passing a smaller positive value throws `ArgumentException`. Cleanup runners adapt their check interval automatically to `Clamp(TTL/2, 5 min, 1 hr)`. ⚠️ **Breaking change**: the default `DataRetentionTtl` is now `TimeSpan.Zero` (infinite — no automatic purge), changed from the previous 30 days. Existing deployments that relied on the 30-day automatic cleanup should set `DataRetentionTtl(TimeSpan.FromDays(30))` explicitly.

- **Auto-archive to another cluster before purging** — `DataRetentionTtl(TimeSpan, string? targetArchivedClusterId = null)` (and `ClusterDataRetentionTtl` for standalone clusters) now accepts an optional id of another configured cluster to archive to. When set, finalized jobs and terminated recurring schedules are moved to that cluster instead of being deleted outright once they age past the TTL. The target must be a dedicated archive cluster: configured with `Mode(ClusterMode.Archived)`, only Coordinator workers, and no agent connections — enforced at startup, along with a check that the archive cluster itself never holds anything but finalized data. An archive cluster can set its own `targetArchivedClusterId` pointing at a further cluster, so retention can cascade through multiple tiers (e.g. a 30-day archive that itself archives into a 365-day archive). If the target cluster can't be reached when a purge runs, jobs/schedules are deleted directly instead (a `Critical` log is written so this doesn't go unnoticed, since data is being lost rather than archived).

### Changed

- **`BucketQtyConfig` is now sparse** — `BucketQtyConfig(priority, qty)` stores only the priorities you explicitly configure; unconfigured priorities default to 1 bucket at startup. An explicit `qty = 0` is valid and means no buckets for that priority. If `DisablePriority` is set for a priority and an explicit non-zero qty is also configured for it, startup throws. Previously all five priorities were always seeded to 1 regardless of what was configured, so `BucketQtyConfig(High, 4)` implicitly created 1 bucket for every other priority — now only `High` is affected.

- **Provider extension methods now accept `IBaseClusterConfigSelector<IClusterConfigSelector>`** — `UsePostgresForMaster`, `UseMySqlForMaster`, `UseSqlServerForMaster`, `UseSqlTablePrefixForMaster`, and `DisableAutoProvisionSqlSchema` are now generic (`where T : IBaseClusterConfigSelector<IClusterConfigSelector>`). This is fully backward-compatible — all existing call sites continue to work — and enables calling these methods inside `AddJobMasterClusterForApi` without requiring the full cluster selector.

- **`ReadIsolationLevel` removed** — The internal `ReadIsolationLevel` enum and all `ReadIsolationLevel` properties on query criteria classes have been removed. All database reads now use `READ COMMITTED`. SQL Server users are recommended to enable `READ_COMMITTED_SNAPSHOT` (RCSI) on their database to achieve equivalent non-blocking read behaviour without dirty reads.

- **`IClusterConfigSelector` method renames** — The `Cluster` prefix has been removed from cluster configuration methods (`DefaultJobTimeout`, `TransientThreshold`, `DefaultMaxRetryCount`, `MaxMessageByteSize`, `IanaTimeZoneId`, `Mode`). Old names still compile but are marked obsolete and will be removed in a future release. `ClusterId` is unchanged.

- **Coordinator workers no longer take an agent connection — and now must not have one** — A Coordinator only assigns jobs to buckets and manages their lifecycle; it never owns a bucket or claims one for draining, so it has no use for an agent connection of its own. Configuring an `AgentConnectionName` for a Coordinator worker now throws at startup instead of being silently accepted. Every other mode (`Full`, `Execution`, `Drain`) is unaffected and still requires one.

- **`IJobHandler` renamed to `IJobMasterHandler`** — Brings the interface you implement to define a job in line with the rest of the library's naming (`IJobMasterScheduler`, `IJobMasterLogger`, etc.). Existing code implementing `IJobHandler` keeps compiling as-is — it's now marked obsolete and will be removed in a future release, so there's no rush to migrate, but new handlers should implement `IJobMasterHandler` directly.

- **Reserved agent connection names now use a `JMReserved-` prefix** — The framework's internal standalone and fallback-bucket connections are now named `JMReserved-standalone` and `JMReserved-fallback` (previously `standalone-agent-conn` and `master-fallback-agent-conn`). Attempting to name your own agent connection with the `JMReserved-` prefix is rejected at startup, guarding against future collisions with any reserved name the framework introduces. ⚠️ **Breaking change**: this name is persisted as the connection identifier in the master database. If you run a standalone cluster, or any cluster that has used a fallback bucket, fully drain on the previous version before upgrading — the old reserved connection name won't be recognized after upgrading. New deployments are unaffected.

- **NATS JetStream: `TransientThreshold` cap raised from 2 to 5 minutes** — Jobs dispatched into NATS ahead of their execution time sit in the stream as unacknowledged messages until they're due, so this transport has always needed a cap on `TransientThreshold`; it's now more generous. JobMaster automatically scales the NATS consumer's pending-message capacity to match whatever `TransientThreshold` you configure, up to the cap, so no manual NATS tuning is required. If you're unsure what to set, 2 minutes is a good starting recommendation. See the [NATS JetStream provider guide](https://docs.jobmaster.hugoj0s3.dev/docs/configuration/providers/nats#transientthreshold-and-nats-capacity) for sizing guidance.

- ⚠️ **Breaking change: `byte[]` and enum values removed from `Metadata`** — `GetByteArrayValue`/`TryGetByteArrayValue`/`SetByteArrayValue` and `GetEnumValue<TEnum>`/`TryGetEnumValue<TEnum>`/`SetEnumValue<TEnum>` are no longer available on `IReadableMetadata`/`IWritableMetadata`. Both round-trip ambiguously through Metadata's JSON-based serialization — a `byte[]` comes back indistinguishable from a plain base64 string, and an enum comes back as a bare number with no type information to reconstruct it from — so support for them was removed rather than left silently unreliable. Store a byte array as a Base64 string, or an enum as its underlying numeric/string value, and convert on read instead. Message data (`IReadableMessageData`/`IWriteableMessageData`, used for job/recurring-schedule payloads) is unaffected and still supports both.

### Fixed

- **`IsStandalone` not applied when cluster is configured via `ConfigFromJson`** — `ClusterDefinition.IsStandalone` is now nullable. When it is null (not set in code), the runtime correctly falls back to the value already stored in the database (`modelToSave.IsStandalone`). Previously a null code-level value unconditionally overwrote the stored value with `false`, so a cluster configured as standalone purely through JSON would silently start in cluster mode.

- **Fallback bucket is now a real, master-DB-backed bucket, not an in-process queue** — When no bucket is available for a job for too long, the Coordinator's temporary "fallback bucket" used to hold those jobs purely in memory, so they were lost if the Coordinator restarted. It's now created and dispatched through the same path as a normal bucket, persisted to the master database via a dedicated reserved connection — so fallback jobs survive a Coordinator restart instead of being lost. It tries `Critical` priority first, then `High`, then `Medium` (which can never be disabled), skipping any priority the cluster has disabled via `DisablePriority`.

- **Orphaned fallback buckets after a Coordinator crash** — If the worker that created a fallback bucket died, the bucket could get stuck forever instead of being cleaned up, leaking rows in the master database (the jobs themselves were never at risk — only the bucket's own bookkeeping). Fallback buckets are now destroyed automatically once their owning worker is confirmed dead.

- **`ProtectConnectionChanges` now actually protects a connection** — Previously this setting was silently dropped and never persisted, so no agent connection could ever truly become protected regardless of configuration. It's now saved correctly. Dead connections with no buckets left are automatically cleaned up after 30 minutes regardless of this setting — `ProtectConnectionChanges` only affects whether a silently-changed connection is rejected at startup, not how long a dead connection lingers.

- **A recreated agent connection, worker, or host could be marked dead immediately** — If a connection, worker, or host was deleted and later recreated, its previous heartbeat history wasn't cleared, and could incorrectly make the brand-new record look already stale enough to be considered dead. All three now correctly treat a freshly (re)created record as alive.

- **Worker "alive" window standardized to 45 seconds** — Agent workers previously used a 30-second window with no allowance for clock drift between machines, while agent connections used 90 seconds and hosts used 45 seconds. All three now consistently use the same 45-second window (30s heartbeat threshold + 15s clock-skew allowance).

- **SQL agent connections: possible false-positive "fingerprint has changed" failure on startup** — If two processes bootstrapped the same brand-new agent connection at the same moment (e.g. starting several instances together for the first time), a rare race could cause one of them to register a fingerprint that didn't match what was actually saved. On the next restart this could look like the connection had changed, which is a hard failure for connections with `ProtectConnectionChanges` enabled. The fingerprint registration is now atomic, so this can no longer happen.

- **Cached reads could serve stale data far longer than expected after a change** — Agent connection saves/deletes and host registration/stats/deletion notified other processes' caches to refresh *after* writing the change. If anything went wrong between the write and that notification (including the process simply stopping), other processes kept serving pre-change data until their cache entry's normal expiry, rather than picking up the change promptly. The notification now always happens first, so a change is never silently missed.

- **Message size validation consolidated and made consistent** — The maximum message size limit is now checked once, consistently, every time you schedule a job or recurring schedule, regardless of whether it's saved immediately or held for later dispatch. Scheduling a batch of jobs now validates the entire batch up front, so a single oversized job can no longer cause part of the batch to be saved before the call fails.

- **Clearer NATS `TransientThreshold` validation error** — The startup error thrown when a NATS cluster's `TransientThreshold` exceeds the allowed cap (now 5 minutes, see above) now reports your actual configured value alongside the limit, and links to the relevant documentation.

- **Static recurring schedules built with `NaturalCronBuilder` failed to parse at startup** — Registering a static recurring schedule from a `NaturalCronExpr` built via the fluent `NaturalCronBuilder` (e.g. `NaturalCronBuilder.Every(6).Minutes().Build()`) was evaluated by the wrong expression compiler internally, causing a parse failure when the cluster started. Static schedules registered from a raw natural-language string were unaffected.

- **A bucket could be marked `Lost` after it had already progressed further in its lifecycle** — A race in the internal drain/retire bucket lifecycle meant a bucket could be marked `Lost` even after it had already started draining, or was already on its way to being safely deleted — potentially stalling an agent connection's retirement instead of letting it complete. The status is now re-checked immediately before marking a bucket lost, and a bucket already scheduled for deletion is no longer eligible to be marked lost at all.

- **A bucket belonging to a crashed worker could occasionally fail to be marked `Lost` at all** — The periodic sweep that detects a dead worker's orphaned buckets could, in rare cases, silently skip marking one `Lost` due to a stale internal read, leaving it behind instead of letting the normal drain/retire lifecycle reclaim it. Fixed.

- **Draining multiple workers on the same agent connection at once was slower than it needed to be** — An internal lock meant to prevent workers from interfering with each other's bucket bookkeeping was being shared more broadly than necessary, so multiple workers draining in parallel ended up waiting on each other unnecessarily. Draining now scales better with the number of workers involved.

- **Coordinator dispatch throughput was capped regardless of cluster size** — The Coordinator's per-batch dispatch parallelism was hardcoded to a fixed value, so adding more execution workers/buckets to a cluster didn't actually increase how fast the Coordinator could dispatch jobs to them — throughput plateaued well below what the cluster's own workers could otherwise handle. Dispatch parallelism now scales with how many distinct buckets a batch actually targets, so it grows with your cluster instead of staying fixed.

- **Rare corruption when a process first resolved multiple agent connections concurrently** — Internal per-connection caching (repository and fingerprint-resolver lookups) used a plain, non-thread-safe cache, which could corrupt if two agent connections were resolved for the first time at the same moment in the same process (most likely on a Coordinator reaching several executors' connections concurrently right after startup). Fixed to use a thread-safe cache.

- **Recurring schedules with an interval longer than the cluster's `TransientThreshold` could have their first occurrence delayed by several minutes, computed from the wrong reference time** — In practice this only affects NATS JetStream clusters, where `TransientThreshold` is capped at 5 minutes regardless of configuration, combined with a recurring schedule whose own interval is longer than that. The planner used to fall back to an internal planning-window boundary as its next reference point whenever an occurrence didn't fit within that window — a value unrelated to the recurring schedule's actual cadence — throwing off when the real next occurrence was computed from. Fixed: the next occurrence is now always computed relative to the schedule's own true starting point, and is dispatched as soon as it's known even if it's further out than `TransientThreshold` (if the schedule is later cancelled, that already-dispatched job is cancelled along with it, same as any other).

- **A cluster's very first startup against a brand-new, empty database could fail** — Startup validation ran a consistency check against the previously-saved cluster configuration before the database schema had a chance to be created, so on a genuinely first-ever startup this check hit a "table doesn't exist" error instead of proceeding to provision the schema. Fixed: a not-yet-provisioned database is now correctly treated the same as "no configuration saved yet."

- **Postgres: `LIKE`-based queries could fail against a database with a nondeterministic collation** — Postgres rejects `LIKE`/`ILIKE` outright in that configuration. Fixed by explicitly forcing a deterministic collation for the one comparison involved, without changing the case-insensitive matching behavior. MySQL and SQL Server were unaffected.

- **A cluster that had ever run in standalone mode could never be reconfigured back to distributed mode** — Reconfiguring away from standalone silently had no effect once a cluster had been persisted as standalone at least once; it would keep running as standalone forever regardless of later configuration changes. Fixed.

- **Migrating a recurring schedule to another cluster could fail on Postgres in one specific case** — If the schedule had ever been materialized from a static definition, an internal timestamp on it was missing timezone information, which Postgres rejects on write. The schedule would silently stay stuck on its original cluster, retried indefinitely, without surfacing as an error. Fixed.

- **A job could rarely be executed twice under high load** — When assigning a batch of jobs to buckets, an internal bulk-update step didn't check that a job's data hadn't changed since it was last read, so two concurrent writers racing on the same job could both "win," with the second silently overwriting the first instead of being rejected. Fixed: this step now enforces the same optimistic-concurrency check already used everywhere else in the framework.

- **MySQL: distributed locks could occasionally be granted while still held by someone else** — On MySQL clusters specifically, JobMaster's internal distributed lock (used for bucket coordination, agent-connection bookkeeping, and other internal safety checks) could report a lock as successfully acquired even though the previous holder's lease hadn't actually expired yet. Postgres and SQL Server were unaffected. Fixed by using the same reliable "read back and verify" check the other two providers already used, instead of relying on a database-reported row count that didn't behave as expected for this specific MySQL query.

- **A job could rarely be executed twice under high load (second case)** — Dispatching a batch of jobs to a bucket could, if part of that batch failed to dispatch, incorrectly reset the status of *other* jobs in the same batch that had already started executing moments earlier on the same worker — making them eligible to be picked up and dispatched again elsewhere while the original execution was still running. Fixed: a dispatch failure now only affects the jobs that were actually part of it.

- **NATS: configuring only a password (no username) via `connectionOptions` silently produced no authentication** — If a NATS connection's username was already part of the base connection string and only the password was supplied separately through `connectionOptions` (a common way to keep secrets out of a checked-in config), the password was silently dropped and the connection proceeded with no authentication configured, instead of using it. Fixed.

### JobMaster.Dashboard 0.0.3-alpha

- **Theme-builder parameters now correctly annotated as nullable** — `IJobMasterDashboardThemeColorSelector`/`IJobMasterDashboardFontFamilySelector` methods that genuinely accept an optional value (e.g. `Logo`'s `content`, `SetFontSans`'s `fontUrl`) are now typed `string?` instead of `string`. No behavior change — this only fixes inaccurate nullable-reference-type warnings for callers.

---

## JobMaster 0.0.9-alpha / JobMaster.Dashboard 0.0.2-alpha

### Fixed

- **Dashboard: worker mode display** (`JobMaster.Dashboard`): the Workers Online KPI on the dashboard overview incorrectly swapped the `Execution` and `Full` worker counts. Workers running in `Full` mode were reported as `Execution` and vice versa.

- **Dashboard: OpenAPI auto-discovery** (`JobMaster.Api`, `JobMaster.Dashboard`): `FromOpenApiJson()` failed to auto-discover clusters and auth providers on first load. Two root causes: the `x-jobmaster-doc` extension value used to identify the JobMaster OpenAPI document was written incorrectly, and the `x-jobmaster-clusters` extension was written to the wrong location in the document. Both are now fixed — clusters and auth schemes are discovered correctly without any manual `ConfigCluster` or auth configuration.

- **Dashboard: config endpoint returning 500** (`JobMaster.Dashboard`): the `/jobmaster-config.json` endpoint returned a 500 error when the OpenAPI spec was not yet reachable at startup. The endpoint now returns 404 when the spec responds with 404, and includes a startup retry so transient timing issues are handled automatically.

---

## JobMaster.Dashboard 0.0.1-alpha

Initial release of the `JobMaster.Dashboard` package. The dashboard is versioned independently from the core JobMaster packages — it has no dependency on `JobMaster` or its agents and can be deployed alongside any JobMaster API instance.

### Added

- **`StartJobMasterDashboard()`**: single call that registers middleware and maps all dashboard endpoints. `UseJobMasterDashboard` and `MapJobMasterDashboard` are now internal — `StartJobMasterDashboard` is the only public entry point.

- **Dashboard overview KPIs**: Upcoming Execution breakdown (On Master, In Bucket, Onboarded, Queued, Processing), Failed Jobs count with configurable time window, Workers Online, Hosts, and Buckets cards.

- **Failed Jobs time window**: the Failed Jobs KPI respects the configured `lastHours` setting, passing `ScheduledFrom` to the API count endpoint so only jobs scheduled within the window are counted.

- **Status tooltips**: hovering any status row in the Upcoming Execution breakdown shows a description of what that status means in the job lifecycle.

- **Recently Executed Jobs table**: shows the most recent Succeeded and Failed jobs in a single merged query, sorted by finalized time.

- **Date display localisation**: all dates are displayed in the browser's local timezone using the browser's locale. UTC strings without a `Z` suffix are normalised before parsing so the timezone offset is always applied correctly.

- **Per-cluster theme assignment**: themes can be pinned to a specific cluster ID so users get an immediate visual cue about which environment they are in (e.g. blue for production, amber for QA).

- **`IncludeClusterIdsInOpenApi()`** on `JobMaster.Api`: embeds all registered cluster IDs in the OpenAPI document under `x-jobmaster-clusters`, enabling the dashboard's `FromOpenApiJson()` auto-discovery to resolve clusters without manual configuration.

- **`jobmaster-config.example.json`**: reference template for the dashboard's static config file, used when running the frontend standalone outside the C# host.

### Documentation

- `ApiConfiguration.md`: full guide covering cluster connection, base configuration, all authentication providers (API Key, User & Password, JWT Bearer), advanced customisation, and the isolated Swagger UI with cluster discovery.
- `DashboardConfiguration.md`: full guide covering registration, base path, cluster configuration, all auth provider types, auth retention, themes (including per-cluster assignment), OpenAPI auto-config, and a complete wiring example.

---

## JobMaster.Api 0.0.8-alpha

### Changed

- **Swagger document name**: the internal OpenAPI document is now registered under `"jobmaster"` instead of `"v1"`, ensuring it never conflicts with a host application that already uses `"v1"` as its own document name.

- **Swagger endpoint isolation**: endpoint filtering is now based solely on the `DocName` tag — the previous `x-jobmaster-doc` extension double-check on the inclusion predicate has been removed, simplifying the logic without changing behaviour.

- **Host docs in JobMaster UI**: the JobMaster Swagger UI now also surfaces any host application Swagger documents alongside the JobMaster document, so the isolated UI is a complete view of the application.

- **Guard for empty host Swagger configuration**: a fallback `"v1"` document is registered when the host application has no Swagger docs, preventing Swashbuckle from throwing on startup.

- **Default API key header corrected**: the Swagger security scheme default for API key auth was `"api-key"`, now `"X-Api-Key"` to match the actual header name used at runtime.

### Added

- **`IncludeClusterIdsInOpenApi()`** on `JobMasterApiOptions`: embeds all registered cluster IDs in the OpenAPI document info under the `x-jobmaster-clusters` extension key. Used by the dashboard's `FromOpenApiJson()` to auto-discover clusters without manual configuration.

---

## 0.0.7-alpha

### Added

- **`Onboarded` job status** (`= 10`): a new intermediate status between `InBucket` and
  `Queued`. Jobs in this state have been accepted by a bucket and are being prepared for
  execution. Visible in job queries, API responses, and status filters.

- **`UseNatsJetStream` multi-server overloads**: configure a NATS cluster connection by
  passing multiple servers as a `string[]` of connection strings or a
  `(url, userName, password)[]` tuple array. URL normalisation (`nats://` prefix,
  credential embedding) is handled automatically.
  ```csharp
  .UseNatsJetStream(new[] { "nats-1:4222", "nats-2:4222" }, userName, password)
  ```

- **`notifyAgent` parameter on `Schedule`/`ScheduleAsync`**: optional `bool notifyAgent = true`
  flag suppresses the agent wake-up notification when scheduling in bulk, reducing
  unnecessary traffic.

- **`JobMasterDefaults` static class**: a single reference point for all framework
  defaults — `DefaultJobTimeout` (1 min), `TransientThreshold` (10 min), `MaxRetryCount`
  (3), `MaxMessageByteSize` (128 KB), `DataRetentionTtl` (30 days), and worker defaults
  (`TransferBatchSize`, `BucketBufferSize`, `BucketBufferLeadTime`, etc.). Useful when
  you want to set a config value relative to the framework default.

- **`ApiJobExecution` enriched fields**: job execution records returned by the API now
  include `AgentConnectionName`, `HostId`, and `HostDisplayName`.

- **`ApiJobQueryCriteria` new filters**: the jobs query endpoint now accepts `HostId`,
  `BucketId`, `WorkerLane`, `AgentConnectionId`, and `WorkerId` filter parameters.

- **`ApiRecurringScheduleModel.IsStaticIdle`**: new boolean field in the recurring
  schedule API response — `true` when the schedule is static (startup-defined) but not
  currently active.

- **Swagger OpenAPI Auto-Documentation**: fully annotated all HTTP API request, response, and authentication DTOs with XML documentation comments, enabling auto-generation of clean OpenAPI (Swagger) specifications inside integration portals.

- **NATS busy-retry backoff**: when a bucket's onboarding buffer is full, the runner
  automatically retries with increasing delays (30 s → 75 s → 3 min). After three retries
  the job is returned to the master. No configuration required.

### Changes

- **Worker auto-name format changed**: auto-generated worker names are now
  `{hostname}-{timestampId}` (e.g. `myserver-3c1a8b2`). Explicitly named workers follow
  `{workerName}-{timestampId}` (e.g. `payroll-01-3c1a8b2`). The worker ID for explicit
  names is now derived from `workerName` instead of `hostId`, making it stable across
  restarts. See [WorkersConfiguration](docs/WorkersConfiguration.md) for details.

- **GUID v7 for all entity IDs** ⚠️ *breaking schema change*: jobs, recurring schedules,
  job executions, and distributed lock records now use time-ordered GUID v7 instead of
  random v4 GUIDs. This improves insert performance on large tables but requires a fresh
  database — existing v4 IDs are not migrated.

- **Dedicated `job_execution` and `log` tables** ⚠️ *breaking schema change*: job execution history and system logs are now stored in dedicated, highly indexed database tables (`job_execution` and `log` respectively) rather than generic record tables. This dramatically reduces table contention, but requires a fresh database setup or manual migrations.

- **Deadline runner is now a safety net only**: the deadline runner no longer races with
  the normal drain path. It only reclaims jobs when a bucket is lost or the drain fails.
  This reduces unnecessary job re-routing under normal load.

- **`ApiLogItem` and `ApiLogItemQueryCriteria`**: see **Renamed** below — the field names
  changed in a breaking way.

### Fixed

- **Lost jobs under high throughput (NATS)**: a bug caused the NATS consumer to silently
  stop receiving messages when the server closed an idle subscription (heartbeat expiry,
  server restart). Jobs already delivered but not yet acked would wait the full `AckWait`
  window before redelivery. The consumer now automatically restarts, and an idle heartbeat
  (5 s) keeps the subscription alive between messages.

- **Postpone duration too short**: when a bucket temporarily couldn't accept a job, the
  re-dispatch delay was missing a scaling factor (`PostponeFactor`), causing jobs to be
  retried sooner than intended and adding unnecessary load.

- **.NET 6 / .NET 7 compatibility**: the NATS connector's `IAsyncDisposable` code path
  was guarded by `#if NET8_0_OR_GREATER` — it now correctly applies from .NET 6 onward.

### Renamed ⚠️ breaking changes

- **`footprint` → `fingerprint`** (all layers): the agent connection fingerprint
  interface, method names, NATS KV key suffix (`agent_footprints` → `agent_fingerprints`),
  SQL table (`agent_conn_footprint` → `agent_conn_fingerprint`), and SQL column
  (`footprint` → `fingerprint`) are all renamed. Update any custom SQL queries or
  direct interface implementations.

- **`JobMasterLogSubjectType` → `JobMasterLogCategory`**: the enum is replaced and the
  API log model fields are renamed — `SubjectType` → `Category`, `SubjectId` →
  `ReferenceId`. Update any code that reads or filters log items via the API.

---

## 0.0.6-alpha

### Added
- **TriggerSourceTypes filter on JobQueryCriteria**

- **Host and Agent Connection Tracking**: Enhanced visibility and monitoring
  of infrastructure components
  - **Agent Connection Fingerprint**: Capture and persist agent connection
    metadata to detect configuration changes and prevent unexpected behavior
  - **Host Information**: Track which physical/virtual hosts are running
    workers, enabling better resource allocation and troubleshooting
  - **System Metrics Collection**: Abstract infrastructure (`IHostStatsProvider`)
    for collecting host statistics (CPU, RAM, disk I/O, network, etc.) to
    support future monitoring and auto-scaling capabilities
  - **New API endpoints**: `/hosts` and `/agent-connections` exposed via the
    REST API with pagination and filtering support

- **Generic Record Tables Reorganization**: Split generic record storage into
  specialized table families for better performance and maintainability
  - `generic_record_entry` / `generic_record_entry_value` — cluster config
    and general records
  - `generic_record_entry_topology` / `..._topology` — topology entities
    (Buckets, Workers, Hosts, Agent Connections)
  - `generic_record_entry_runtime` / `..._runtime` — runtime/heartbeat data
  - `generic_record_entry_log` / `..._log` — system logs
  - `generic_record_entry_job_metadata` / `..._job_metadata` — job metadata
  - `generic_record_entry_recurring_schedule_metadata` / `..._recurring_schedule_metadata`
    — recurring schedule metadata

- **Split BatchSize into TransferBatchSize, BucketBufferSize, and BucketBufferLeadTime**
  - **`TransferBatchSize`** — number of jobs pulled per DB round-trip. Default: `1000` (standalone: `250`).
  - **`BucketBufferSize`** — maximum jobs held in memory per bucket. Default: `250`.
  - **`BucketBufferLeadTime`** — how far ahead jobs are pre-loaded. Must be between `250ms` and `30s`. Default: `30s`.
  - See [WorkersConfiguration](docs/WorkersConfiguration.md) for sizing guidance.

- **Pagination and sorting for all API endpoints**

### Changes

- **Job Property Renames** *(migration required)*
  - `RecurringScheduleId` → `SourceId`
  - `ScheduledAt` → `NextPlanExecutionAt`
  - `OriginalScheduledAt` → `ScheduledAt`
  - `SucceedExecutedAt` → `FinalizedAt` (now also set on failure and cancellation)
  - `ProcessingStartedAt` → `ProcessStartedAt`
  - `PartitionLockId (int)` → `PartitionLockId (guid)`
  - **Migration Scripts** in [`migrations/0.0.6-alpha/`](migrations/0.0.6-alpha/)
    - ⚠️ **Alpha Notice**: Not fully tested. Recommended approach: let
      JobMaster create a fresh database. Only use migration scripts if you
      cannot afford to lose existing data, and always test in a lower
      environment first.
    - [PostgreSQL](migrations/0.0.6-alpha/job-properties-rename-migration-postgres.sql)
    - [SQL Server](migrations/0.0.6-alpha/job-properties-rename-migration-sqlserver.sql)
    - [MySQL](migrations/0.0.6-alpha/job-properties-rename-migration-mysql.sql)

- **Generic Record Table Migration Scripts** in [`migrations/0.0.6-alpha/`](migrations/0.0.6-alpha/)
  - ⚠️ Same alpha notice as above applies.
  - [PostgreSQL](migrations/0.0.6-alpha/generic-tables-family-migration-postgres.sql)
  - [SQL Server](migrations/0.0.6-alpha/generic-tables-family-migration-sqlserver.sql)
  - [MySQL](migrations/0.0.6-alpha/generic-tables-family-migration-mysql.sql)

### Fixes
- Fix pagination bug for SQL providers
- Create fallback bucket when no buckets were configured to the jobs
- Implement better fail policy for the Runners
- Improve dequeue performance with SQL provider-specific implementations
  (Postgres, SQL Server, MySQL each have optimized paths)
- Improve upsert performance on generic record repository with
  provider-specific implementations

## 0.0.5-alpha
### Added
- **Core API**: Implementation to consult all system entities (Jobs, Buckets, Workers, Clusters, etc.).
- **Standalone Mode**: Quick-start configuration for users who do not require multiple agents or external brokers.
- **Performance Optimization**: Improved job fetching logic with AcquireAndFetchAsync to reduce database round-trips.
- **ReadIsolationLevel**: Add ReadIsolationLevel some we can have dirty reads. e.g API, Logs and counts.
- **Improve the config selector internal code**: get ride of the internal advance selector.

## 0.0.4-alpha
### Added
- Rename AgentWorkerMode.Standalone to AgentWorkerMode.Full
- Fix project, classes, namespace typo (NatJetStream -> NatsJetStream)
- Consolidate/Rename ScheduleType and ScheduledSourceType to TriggerSourceType
  - DB change required if using JobMaster v0.0.3
    - Postgres:
      ```sql 
      ALTER TABLE your_table RENAME COLUMN schedule_type TO trigger_source_type;
      ```
    - SQL Server: 
      ```sql 
      EXEC sp_rename 'dbo.your_table.schedule_type', 'trigger_source_type', 'COLUMN';
      ```
    - MySQL: 
      ```sql 
      ALTER TABLE your_table RENAME COLUMN schedule_type TO trigger_source_type;
      ```
- Make SDK.Abstractions internal and expose what is needed
- Make Utils and Utils.Extensions internal and move to JobMaster.Sdk namespace
