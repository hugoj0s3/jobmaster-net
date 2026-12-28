using JobMaster.Sdk.Utils;
using JobMaster.Sdk;
using JobMaster.Sdk.Services;
using JobMaster.Engine.Abstractions;
using JobMaster.Engine.Abstractions.Config;
using JobMaster.Engine.Abstractions.Models;
using JobMaster.Engine.Abstractions.Models.Agents;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Engine.Abstractions.Models.Jobs;
using JobMaster.Engine.Abstractions.Models.RecurringSchedules;
using JobMaster.Engine.Abstractions.Services;
using JobMaster.Engine.Abstractions.Services.Agent;
using JobMaster.Engine.Abstractions.Services.Master;
using JobMaster.Engine.Utils;
using JobMaster.Engine.Models;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Repositories;

namespace JobMaster.UnitTests.Background.Runners;

internal static class RunnerFakes
{
    internal sealed class FakeDistributedLocker : IMasterDistributedLockerService
    {
        private readonly Dictionary<string, (string Token, DateTime ExpiresAt)> _locks = new();

        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        /// <summary>
        /// When true, TryLock always returns null (simulates all keys pre-locked).
        /// </summary>
        public bool BlockAllLocks { get; set; } = false;

        public bool IsLocked(string key)
            => _locks.TryGetValue(key, out var entry) && entry.ExpiresAt > DateTime.UtcNow;

        public string? TryLock(string key, TimeSpan leaseDuration)
        {
            if (BlockAllLocks)
                return null;

            if (IsLocked(key))
                return null;

            var token = JobMasterRandomUtil.NewGuid4().ToString("N");
            _locks[key] = (token, DateTime.UtcNow.Add(leaseDuration));
            return token;
        }

        /// <summary>Pre-locks a key so IsLocked returns true without going through TryLock.</summary>
        public void ForceAddLock(string key, TimeSpan duration)
            => _locks[key] = (JobMasterRandomUtil.NewGuid4().ToString("N"), DateTime.UtcNow.Add(duration));

        public bool ReleaseLock(string key, string? lockToken)
        {
            if (_locks.TryGetValue(key, out var entry) && entry.Token == lockToken)
            {
                _locks.Remove(key);
                return true;
            }

            return false;
        }

        public bool ForceReleaseLock(string key)
            => _locks.Remove(key);
    }

    // â”€â”€ FakeAgentWorkersService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeAgentWorkersService : IMasterAgentWorkersService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<AgentWorkerRecord> Workers { get; } = new();

        public IList<AgentWorkerRecord> QueryWorkers(string? agentConnectionId = null, bool useCache = true)
            => agentConnectionId == null
                ? Workers
                : Workers.Where(w => w.AgentConnectionId == agentConnectionId).ToList();

        public Task<IList<AgentWorkerRecord>> QueryWorkersAsync(string? agentConnectionId = null, bool useCache = true)
            => Task.FromResult<IList<AgentWorkerRecord>>(QueryWorkers(agentConnectionId));

        public AgentWorkerRecord? GetWorker(string workerId)
            => Workers.FirstOrDefault(w => w.Id == workerId);

        public Task<AgentWorkerRecord?> GetWorkerAsync(string workerId)
            => Task.FromResult(GetWorker(workerId));

        public Task<AgentWorkerRecord?> GetWorkerFreshAsync(string workerId)
            => Task.FromResult(GetWorker(workerId));

        public Task<AgentWorkerRecord> RegisterWorkerAsync(
            string? agentConnectionId, string? workerName, string? workerLane, AgentWorkerRecordMode mode, double parallelismFactor)
            => throw new NotImplementedException();

        public void DeleteWorker(string workerId)
            => Workers.RemoveAll(w => w.Id == workerId);

        public Task DeleteWorkerAsync(string workerId)
        {
            DeleteWorker(workerId);
            return Task.CompletedTask;
        }

        public Task MarkStoppingAsync(string workerId, TimeSpan period)
        {
            MarkStopping(workerId, period);
            return Task.CompletedTask;
        }

        public void MarkStopping(string workerId, TimeSpan period)
        {
            var worker = GetWorker(workerId);
            if (worker != null && worker.StoppingSince == null)
            {
                worker.StoppingSince = DateTime.UtcNow;
                worker.StopGracePeriod = period;
            }
        }

        public Task<WorkerStopResult> TryStopGracefullyAsync(string workerId, TimeSpan? period = null)
            => throw new NotImplementedException();

        public Task<WorkerStopResult> TryStopImmediatelyAsync(string workerId)
            => throw new NotImplementedException();
    }
    
    internal sealed class FakeJobsService : IMasterJobsService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<JobRecord> Jobs { get; } = new();

        /// <summary>All BulkJobUpdateRequest calls recorded for assertion.</summary>
        public List<BulkJobUpdateRequest> BulkUpdateRequests { get; } = new();

        private static IEnumerable<JobRecord> ApplyFilters(IEnumerable<JobRecord> source, JobQueryCriteria c)
        {
            if (c.Status.HasValue)
                source = source.Where(j => j.Status == c.Status);

            if (c.Statuses.Count > 0)
                source = source.Where(j => c.Statuses.Contains(j.Status));

            if (c.ProcessDeadlineTo.HasValue)
                source = source.Where(j => j.ProcessDeadline.HasValue && j.ProcessDeadline <= c.ProcessDeadlineTo);

            if (c.BucketId != null)
                source = source.Where(j => j.BucketId == c.BucketId);

            if (c.ExcludeBucketIds.Count > 0)
                source = source.Where(j => j.BucketId == null || !c.ExcludeBucketIds.Contains(j.BucketId));

            if (c.SortBy != null)
            {
                source = c.SortBy.Property switch
                {
                    nameof(JobRecord.ProcessDeadline) => c.SortBy.Ascending
                        ? source.OrderBy(j => j.ProcessDeadline)
                        : source.OrderByDescending(j => j.ProcessDeadline),
                    _ => source
                };
            }

            if (c.Offset > 0)
                source = source.Skip(c.Offset);

            return source.Take(c.CountLimit);
        }

        private static IEnumerable<JobRecord> ApplyFiltersNoPage(IEnumerable<JobRecord> source, JobQueryCriteria c)
        {
            if (c.Status.HasValue)
                source = source.Where(j => j.Status == c.Status);

            if (c.ProcessDeadlineTo.HasValue)
                source = source.Where(j => j.ProcessDeadline.HasValue && j.ProcessDeadline <= c.ProcessDeadlineTo);

            if (c.BucketId != null)
                source = source.Where(j => j.BucketId == c.BucketId);

            if (c.ExcludeBucketIds.Count > 0)
                source = source.Where(j => j.BucketId == null || !c.ExcludeBucketIds.Contains(j.BucketId));

            return source;
        }

        public long Count(JobQueryCriteria criteria)
            => ApplyFiltersNoPage(Jobs, criteria).LongCount();

        public Task<JobProbeResult> ProbeForAcquireAsync(JobQueryCriteria criteria)
        {
            var filtered = ApplyFiltersNoPage(Jobs, criteria);
            if (criteria.NextPlanExecutionAtTo.HasValue)
                filtered = filtered.Where(j => j.NextPlanExecutionAt <= criteria.NextPlanExecutionAtTo);
            var list = filtered.ToList();
            return Task.FromResult(new JobProbeResult
            {
                Count = list.Count,
                MinNextPlanExecutionAt = list.Count > 0 ? list.Min(j => j.NextPlanExecutionAt) : null,
            });
        }

        public IList<JobRecord> Query(JobQueryCriteria criteria)
            => ApplyFilters(Jobs, criteria).ToList();

        public Task<IList<JobRecord>> QueryAsync(JobQueryCriteria criteria)
            => Task.FromResult<IList<JobRecord>>(Query(criteria));

        public Task<IList<JobRecord>> AcquireAndFetchAsync(JobQueryCriteria criteria, DateTime expiresAtUtc)
        {
            var fetched = ApplyFilters(Jobs, criteria).ToList();
            foreach (var job in fetched)
                job.ProcessDeadline = expiresAtUtc;
            return Task.FromResult<IList<JobRecord>>(fetched);
        }

        public OperationThrottler AcquireThrottler { get; } = new(1);

        public Task BulkUpdateAsync(BulkJobUpdateRequest request, OperationThrottler? throttler = null)
        {
            BulkUpdateRequests.Add(request);
            return Task.CompletedTask;
        }

        public Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobs, OperationThrottler? throttler = null)
        {
            foreach (var updated in jobs)
            {
                var idx = Jobs.FindIndex(j => j.Id == updated.Id);
                if (idx >= 0) Jobs[idx] = updated;
            }
            return Task.FromResult<IList<JobRecord>>(jobs);
        }

        public List<JobExecutionRecord> JobExecutions { get; } = new();

        public void Add(JobRecord jobRaw) => Jobs.Add(jobRaw);
        public Task AddAsync(JobRecord jobRaw) { Jobs.Add(jobRaw); return Task.CompletedTask; }
        /// <summary>Ids <see cref="BulkInsertIfNotExistsAsync"/> reports as not confirmed (not inserted either).</summary>
        public HashSet<Guid> UnknownOnInsert { get; } = new();
        /// <summary>When set, <see cref="BulkInsertIfNotExistsAsync"/> throws it (e.g. master down).</summary>
        public Exception? ThrowOnInsert { get; set; }

        public Task<IDictionary<BulkInsertStatus, IList<Guid>>> BulkInsertIfNotExistsAsync(IList<JobRecord> jobs)
        {
            if (ThrowOnInsert is not null)
            {
                throw ThrowOnInsert;
            }

            var result = new Dictionary<BulkInsertStatus, IList<Guid>>
            {
                [BulkInsertStatus.Inserted] = new List<Guid>(),
                [BulkInsertStatus.AlreadyInserted] = new List<Guid>(),
                [BulkInsertStatus.Unknown] = new List<Guid>(),
            };

            foreach (var job in jobs.DistinctBy(j => j.Id))
            {
                if (UnknownOnInsert.Contains(job.Id))
                {
                    result[BulkInsertStatus.Unknown].Add(job.Id);
                }
                else if (Jobs.Any(j => j.Id == job.Id))
                {
                    result[BulkInsertStatus.AlreadyInserted].Add(job.Id);
                }
                else
                {
                    Jobs.Add(job);
                    result[BulkInsertStatus.Inserted].Add(job.Id);
                }
            }

            return Task.FromResult<IDictionary<BulkInsertStatus, IList<Guid>>>(result);
        }

        public Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> jobIds) =>
            Task.FromResult<IList<Guid>>(jobIds.Where(id => Jobs.Any(j => j.Id == id)).ToList());
        public void Update(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null, OperationThrottler? throttler = null)
        {
            var idx = Jobs.FindIndex(j => j.Id == jobRaw.Id);
            if (idx >= 0) Jobs[idx] = jobRaw;
            if (addJobExecution != null) JobExecutions.Add(addJobExecution);
        }

        public Task UpdateAsync(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null, OperationThrottler? throttler = null)
        {
            Update(jobRaw, addJobExecution);
            return Task.CompletedTask;
        }

        public Task AddJobExecutionAsync(JobExecutionRecord jobExecution) { JobExecutions.Add(jobExecution); return Task.CompletedTask; }
        public Task<IList<JobExecutionRecord>> QueryJobExecutionsAsync(Guid jobId) => Task.FromResult<IList<JobExecutionRecord>>(JobExecutions.Where(e => e.JobId == jobId).ToList());
        public bool CheckVersion(Guid jobId, string? version) => throw new NotImplementedException();
        public Task<bool> CheckVersionAsync(Guid jobId, string? version) => throw new NotImplementedException();
        public JobRecord? Get(Guid jobId) => Jobs.FirstOrDefault(j => j.Id == jobId);
        public Task<JobRecord?> GetAsync(Guid jobId) => Task.FromResult(Get(jobId));
    }

    // â”€â”€ FakeBucketsService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeBucketsService : IMasterBucketsService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<BucketRecord> Buckets { get; } = new();
        public List<string> DestroyedBucketIds { get; } = new();
        public List<BucketRecord> UpdatedBuckets { get; } = new();

        public BucketRecord? Get(string bucketId)
            => Buckets.FirstOrDefault(b => b.Id == bucketId);

        public Task<BucketRecord?> GetFreshAsync(string bucketId)
            => Task.FromResult(Buckets.FirstOrDefault(b => b.Id == bucketId));

        public IList<BucketRecord> Query(MasterBucketQueryCriteria criteria)
        {
            IEnumerable<BucketRecord> result = Buckets;

            if (criteria.Statuses.Count > 0)
                result = result.Where(b => criteria.Statuses.Contains(b.Status));

            if (criteria.Status.HasValue)
                result = result.Where(b => b.Status == criteria.Status);

            return result.ToList();
        }

        public Task<IList<BucketRecord>> QueryAsync(MasterBucketQueryCriteria criteria)
            => Task.FromResult(Query(criteria));

        public Task<IList<BucketRecord>> QueryAllFreshAsync(BucketRecordStatus? bucketStatus = null)
        {
            IEnumerable<BucketRecord> result = Buckets;
            if (bucketStatus.HasValue)
                result = result.Where(b => b.Status == bucketStatus.Value);
            return Task.FromResult<IList<BucketRecord>>(result.ToList());
        }

        public IList<BucketRecord> QueryAllFresh(BucketRecordStatus? bucketStatus = null)
        {
            IEnumerable<BucketRecord> result = Buckets;
            if (bucketStatus.HasValue)
                result = result.Where(b => b.Status == bucketStatus.Value);
            return result.ToList();
        }

        public Task UpdateAsync(BucketRecord model)
        {
            UpdatedBuckets.Add(model);
            var idx = Buckets.FindIndex(b => b.Id == model.Id);
            if (idx >= 0) Buckets[idx] = model;
            else Buckets.Add(model);
            return Task.CompletedTask;
        }

        public Task DestroyAsync(string bucketId)
        {
            DestroyedBucketIds.Add(bucketId);
            Buckets.RemoveAll(b => b.Id == bucketId);
            return Task.CompletedTask;
        }

        public BucketRecord? SelectBucket(JobRecordPriority? jobPriority = null, string? workerLane = null)
            => Buckets.FirstOrDefault(b => b.Status == BucketRecordStatus.Active);

        public Task<BucketRecord?> SelectBucketAsync(JobRecordPriority? jobPriority = null, string? workerLane = null)
            => Task.FromResult(SelectBucket(jobPriority, workerLane));

        public Task<BucketRecord> CreateAsync(
            string agentConnectionId, string workerId, JobRecordPriority priority, BucketRecordType type = BucketRecordType.Standard)
        {
            var bucket = new BucketRecord
            {
                ClusterId = new AgentConnectionIdRecord(agentConnectionId).ClusterId,
                Id = $"{workerId}:{type}:{Guid.NewGuid():N}",
                AgentConnectionId = agentConnectionId,
                AgentWorkerId = workerId,
                Priority = priority,
                Status = BucketRecordStatus.Active,
                BucketType = type,
            };
            Buckets.Add(bucket);
            return Task.FromResult(bucket);
        }

        public void Update(BucketRecord model) => throw new NotImplementedException();

        public Task<int> CountAsync(MasterBucketQueryCriteria criteria) => throw new NotImplementedException();
        public int Count(MasterBucketQueryCriteria criteria) => throw new NotImplementedException();
    }

    // â”€â”€ FakeClusterConfigService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeClusterConfigService : IMasterClusterConfigurationService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public ClusterConfigurationRecord? Config { get; set; }

        public ClusterConfigurationRecord? Get() => Config;
        public ClusterConfigurationRecord? GetFresh() => Config;
        public void Save(ClusterConfigurationRecord cfg) => Config = cfg;
        public bool IsSaved() => Config != null;
    }

    // â”€â”€ FakeJobsRepository â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeJobsRepository : IMasterJobsRepository
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        public string MasterRepoTypeId { get; } = "fake";

        public List<JobRecord> Jobs { get; } = new();

        public Task<IList<Guid>> PurgeFinalizedAsync(DateTime cutoffUtc, int limit)
        {
            var toRemove = Jobs
                .Where(j => j.Status.IsFinalStatus()
                         && j.FinalizedAt.HasValue
                         && j.FinalizedAt.Value <= cutoffUtc)
                .Take(limit)
                .ToList();

            foreach (var j in toRemove) Jobs.Remove(j);
            return Task.FromResult<IList<Guid>>(toRemove.Select(j => j.Id).ToList());
        }

        public Task<IList<JobRecord>> QueryFinalizedToPurgeAsync(DateTime cutoffUtc, int limit)
        {
            var candidates = Jobs
                .Where(j => j.Status.IsFinalStatus()
                         && j.FinalizedAt.HasValue
                         && j.FinalizedAt.Value <= cutoffUtc)
                .Take(limit)
                .ToList();
            return Task.FromResult<IList<JobRecord>>(candidates);
        }

        public Task<int> DeleteByIdsAsync(IList<Guid> ids)
        {
            var toRemove = Jobs.Where(j => ids.Contains(j.Id)).ToList();
            foreach (var j in toRemove) Jobs.Remove(j);
            return Task.FromResult(toRemove.Count);
        }

        public Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> jobIds) =>
            Task.FromResult<IList<Guid>>(jobIds.Where(id => Jobs.Any(j => j.Id == id)).ToList());

        public Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<JobRecord> jobs, IList<JobExecutionRecord> jobExecutions)
        {
            var insertedIds = new List<Guid>();
            foreach (var job in jobs)
            {
                if (Jobs.Any(j => j.Id == job.Id)) continue;
                Jobs.Add(job);
                insertedIds.Add(job.Id);
            }

            JobExecutions.AddRange(jobExecutions.Where(e => insertedIds.Contains(e.JobId)));
            return Task.FromResult<IList<Guid>>(insertedIds);
        }

        public List<JobExecutionRecord> JobExecutions { get; } = new();

        public Task<IList<JobExecutionRecord>> QueryJobExecutionsForJobsAsync(IList<Guid> jobIds)
            => Task.FromResult<IList<JobExecutionRecord>>(JobExecutions.Where(e => jobIds.Contains(e.JobId)).ToList());

        public void Add(JobRecord jobRaw) => Jobs.Add(jobRaw);
        public Task AddAsync(JobRecord jobRaw) { Jobs.Add(jobRaw); return Task.CompletedTask; }
        public JobRecord? Get(Guid jobId) => Jobs.FirstOrDefault(j => j.Id == jobId);
        public Task<JobRecord?> GetAsync(Guid jobId) => Task.FromResult(Get(jobId));

        public void Update(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null) => throw new NotImplementedException();
        public Task UpdateAsync(JobRecord jobRaw, JobExecutionRecord? addJobExecution = null) => throw new NotImplementedException();
        public Task AddJobExecutionAsync(JobExecutionRecord jobExecution) { JobExecutions.Add(jobExecution); return Task.CompletedTask; }
        public Task<IList<JobExecutionRecord>> QueryJobExecutionsAsync(Guid jobId) => Task.FromResult<IList<JobExecutionRecord>>(JobExecutions.Where(e => e.JobId == jobId).ToList());
        public bool Exists(Guid jobId) => throw new NotImplementedException();
        public Task<bool> ExistsAsync(Guid jobId) => throw new NotImplementedException();
        public IList<JobRecord> Query(JobQueryCriteria criteria) => throw new NotImplementedException();
        public Task<IList<JobRecord>> QueryAsync(JobQueryCriteria criteria) => throw new NotImplementedException();
        public long Count(JobQueryCriteria criteria) => throw new NotImplementedException();
        public Task<JobProbeResult> ProbeForAcquireAsync(JobQueryCriteria criteria) => throw new NotImplementedException();
        public Task BulkUpdateAsync(BulkJobUpdateRequest request) => throw new NotImplementedException();
        public Task<IList<JobRecord>> BulkUpdateAsync(IList<JobRecord> jobRawModels) => throw new NotImplementedException();

        public Task<IList<JobRecord>> AcquireAndFetchAsync(
            JobQueryCriteria criteria, Guid partitionLockId, DateTime expiresAtUtc)
            => throw new NotImplementedException();
    }

    // â”€â”€ FakeGenericRecordRepository â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeGenericRecordRepository : IMasterGenericRecordRepository
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        public string MasterRepoTypeId { get; } = "fake";

        public List<GenericRecordEntry> Records { get; } = new();

        /// <summary>Number of records to return from <see cref="DeleteExpiredAsync"/>.</summary>
        public int DeleteExpiredReturnValue { get; set; } = 0;

        /// <summary>Number of times <see cref="DeleteExpiredAsync"/> has been called.</summary>
        public int DeleteExpiredCallCount { get; private set; }

        public Task<int> DeleteByCreatedAtAsync(string groupId, DateTime createdAtTo, int limit)
        {
            var toRemove = Records
                .Where(r => r.GroupId == groupId && r.CreatedAt <= createdAtTo)
                .Take(limit)
                .ToList();

            foreach (var r in toRemove) Records.Remove(r);
            return Task.FromResult(toRemove.Count);
        }

        public Task<int> DeleteExpiredAsync(DateTime expiresAtTo, int limit)
        {
            DeleteExpiredCallCount++;
            return Task.FromResult(Math.Min(DeleteExpiredReturnValue, limit));
        }

        public GenericRecordEntry? Get(string groupId, string entryId, bool includeExpired = false)
            => throw new NotImplementedException();

        public Task<GenericRecordEntry?> GetAsync(string groupId, string entryId, bool includeExpired = false)
            => throw new NotImplementedException();

        public IList<GenericRecordEntry> Query(string groupId, GenericRecordQueryCriteria? criteria = null)
            => throw new NotImplementedException();

        public Task<IList<GenericRecordEntry>> QueryAsync(string groupId, GenericRecordQueryCriteria? criteria = null)
            => throw new NotImplementedException();

        public void Upsert(GenericRecordEntry recordEntry) => throw new NotImplementedException();
        public Task UpsertAsync(GenericRecordEntry recordEntry) => throw new NotImplementedException();
        public void Insert(GenericRecordEntry recordEntry) => throw new NotImplementedException();
        public Task InsertAsync(GenericRecordEntry recordEntry) => throw new NotImplementedException();
        public void Delete(string groupId, string id) => throw new NotImplementedException();
        public Task DeleteAsync(string groupId, string id) => throw new NotImplementedException();
        public Task BulkInsertAsync(IList<GenericRecordEntry> records) => throw new NotImplementedException();
        public int Count(string groupId, GenericRecordQueryCriteria? criteria = null) => throw new NotImplementedException();
        public Task<int> CountAsync(string groupId, GenericRecordQueryCriteria? criteria = null) => throw new NotImplementedException();
    }

    // â”€â”€ FakeLogsRepository â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeLogsRepository : IMasterLogsRepository
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        public string MasterRepoTypeId { get; } = "fake";

        public List<LogRecord> Logs { get; } = new();

        public Task BulkInsertAsync(IList<LogRecord> items)
        {
            Logs.AddRange(items);
            return Task.CompletedTask;
        }

        public Task<int> DeleteByTimestampAsync(DateTime timestampTo, int limit, JobMasterLogCategory? excludeCategory = null)
        {
            var toRemove = Logs
                .Where(r => r.TimestampUtc <= timestampTo && (excludeCategory == null || r.Category != excludeCategory))
                .Take(limit)
                .ToList();

            foreach (var r in toRemove) Logs.Remove(r);
            return Task.FromResult(toRemove.Count);
        }

        public Task<IList<LogRecord>> QueryForReferenceIdsAsync(JobMasterLogCategory category, IList<string> referenceIds)
            => Task.FromResult<IList<LogRecord>>(Logs.Where(l => l.Category == category && l.ReferenceId != null && referenceIds.Contains(l.ReferenceId)).ToList());

        public Task<int> DeleteByIdsAsync(IList<Guid> ids)
        {
            var toRemove = Logs.Where(l => ids.Contains(l.Id)).ToList();
            foreach (var l in toRemove) Logs.Remove(l);
            return Task.FromResult(toRemove.Count);
        }

        public Task<List<LogRecord>> QueryAsync(LogQueryCriteria criteria) => throw new NotImplementedException();
        public Task<int> CountAsync(LogQueryCriteria criteria) => throw new NotImplementedException();
        public Task<LogRecord?> GetAsync(Guid id) => throw new NotImplementedException();
    }

    // â”€â”€ FakeRecurringSchedulesRepository â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeRecurringSchedulesRepository : IMasterRecurringSchedulesRepository
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        public string MasterRepoTypeId { get; } = "fake";

        public List<RecurringScheduleRecord> Schedules { get; } = new();

        public Task<long> ProbeCountForAcquireAsync(RecurringScheduleQueryCriteria queryCriteria)
        {
            throw new NotImplementedException();
        }

        public Task<int> PurgeTerminatedAsync(DateTime cutoffUtc, int limit)
        {
            var toRemove = Schedules
                .Where(s => s.TerminatedAt.HasValue && s.TerminatedAt.Value <= cutoffUtc)
                .Take(limit)
                .ToList();

            foreach (var s in toRemove) Schedules.Remove(s);
            return Task.FromResult(toRemove.Count);
        }

        public Task<IList<RecurringScheduleRecord>> QueryTerminatedToPurgeAsync(DateTime cutoffUtc, int limit)
        {
            var candidates = Schedules
                .Where(s => s.TerminatedAt.HasValue && s.TerminatedAt.Value <= cutoffUtc)
                .Take(limit)
                .ToList();
            return Task.FromResult<IList<RecurringScheduleRecord>>(candidates);
        }

        public Task<int> DeleteByIdsAsync(IList<Guid> ids)
        {
            var toRemove = Schedules.Where(s => ids.Contains(s.Id)).ToList();
            foreach (var s in toRemove) Schedules.Remove(s);
            return Task.FromResult(toRemove.Count);
        }

        public Task<IList<Guid>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules)
        {
            var insertedIds = new List<Guid>();
            foreach (var schedule in schedules)
            {
                if (Schedules.Any(s => s.Id == schedule.Id)) continue;
                Schedules.Add(schedule);
                insertedIds.Add(schedule.Id);
            }
            return Task.FromResult<IList<Guid>>(insertedIds);
        }

        public Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> recurringScheduleIds) =>
            Task.FromResult<IList<Guid>>(recurringScheduleIds.Where(id => Schedules.Any(s => s.Id == id)).ToList());

        public void Add(RecurringScheduleRecord scheduleRaw) => throw new NotImplementedException();
        public Task AddAsync(RecurringScheduleRecord scheduleRaw) => throw new NotImplementedException();
        public void Update(RecurringScheduleRecord scheduleRaw) => throw new NotImplementedException();
        public Task UpdateAsync(RecurringScheduleRecord scheduleRaw) => throw new NotImplementedException();
        public bool Exists(Guid recurringScheduleId) => throw new NotImplementedException();
        public Task<bool> ExistsAsync(Guid recurringScheduleId) => throw new NotImplementedException();
        public IList<RecurringScheduleRecord> Query(RecurringScheduleQueryCriteria queryCriteria) => throw new NotImplementedException();
        public Task<IList<RecurringScheduleRecord>> QueryAsync(RecurringScheduleQueryCriteria queryCriteria) => throw new NotImplementedException();
        public RecurringScheduleRecord? Get(Guid recurringScheduleId) => throw new NotImplementedException();
        public Task<RecurringScheduleRecord?> GetAsync(Guid recurringScheduleId) => throw new NotImplementedException();
        public RecurringScheduleRecord? GetByStaticId(string staticId) => throw new NotImplementedException();

        public Task<IList<RecurringScheduleRecord>> AcquireAndFetchAsync(
            RecurringScheduleQueryCriteria queryCriteria, Guid partitionLockId, DateTime expiresAtUtc)
            => throw new NotImplementedException();

        public long Count(RecurringScheduleQueryCriteria queryCriteria) => throw new NotImplementedException();

        public void BulkUpdateStaticDefinitionLastEnsuredByStaticIds(IList<string> staticDefinitionIds, DateTime ensuredAt)
            => throw new NotImplementedException();

        public Task<int> InactivateStaticDefinitionsOlderThanAsync(DateTime cutoff)
            => throw new NotImplementedException();
    }

    // â”€â”€ FakeAgentJobsDispatcherService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeAgentJobsDispatcherService : IAgentJobsDispatcherService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        /// <summary>Jobs waiting to be pulled (keyed by BucketId).</summary>
        public List<JobRecord> PendingQueue { get; } = new();

        /// <summary>Jobs that were re-queued by the runner on processing failure.</summary>
        public List<JobRecord> RequeuedJobs { get; } = new();

        /// <summary>Recurring schedules waiting to be pulled.</summary>
        public List<RecurringScheduleRecord> PendingRecurQueue { get; } = new();

        /// <summary>Recurring schedules that were re-queued by the runner on processing failure.</summary>
        public List<RecurringScheduleRecord> RequeuedRecurSchedules { get; } = new();

        /// <summary>Return value for <see cref="HasJobsAsync"/>.</summary>
        public bool HasJobsResult { get; set; } = false;

        /// <summary>Leased messages not acked yet, by ack key.</summary>
        public Dictionary<string, JobRecord> LeasedJobs { get; } = new();

        /// <summary>Every ack key the runner acked.</summary>
        public List<string> AckedKeys { get; } = new();

        /// <summary>Jobs the runner published for processing.</summary>
        public List<JobRecord> PublishedForProcessing { get; } = new();

        public Task<IList<(JobRecord Job, string AckKey)>> LeaseSavePendingJobsAsync(
            AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfJobs, TimeSpan lease, OperationThrottler? throttler = null)
        {
            var leased = PendingQueue
                .Where(j => j.BucketId == bucketId)
                .Take(numberOfJobs)
                .ToList();

            var result = new List<(JobRecord Job, string AckKey)>();
            foreach (var j in leased)
            {
                PendingQueue.Remove(j);
                var ackKey = Guid.NewGuid().ToString("N");
                LeasedJobs[ackKey] = j;
                result.Add((j, ackKey));
            }

            return Task.FromResult<IList<(JobRecord Job, string AckKey)>>(result);
        }

        public Task AckSavePendingJobsAsync(
            AgentConnectionIdRecord agentConnectionId, string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null)
        {
            foreach (var key in ackKeys)
            {
                AckedKeys.Add(key);
                LeasedJobs.Remove(key);
            }

            return Task.CompletedTask;
        }

        public string PushSavePendingJob(JobRecord jobRaw, OperationThrottler? throttler = null) { PendingQueue.Add(jobRaw); return "ok"; }

        public Task<string> PushSavePendingJobAsync(JobRecord jobRaw, OperationThrottler? throttler = null)
        {
            RequeuedJobs.Add(jobRaw);
            return Task.FromResult("ok");
        }

        public Task<IList<string>> BulkPushSavePendingJobAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, List<JobRecord> jobRawModels, OperationThrottler? throttler = null)
            => throw new NotImplementedException();

        public string PushSavePendingRecur(RecurringScheduleRecord recurringScheduleRaw, OperationThrottler? throttler = null)
            => throw new NotImplementedException();

        public Task<string> PushSavePendingRecurAsync(RecurringScheduleRecord recurringScheduleRaw, OperationThrottler? throttler = null)
        {
            RequeuedRecurSchedules.Add(recurringScheduleRaw);
            return Task.FromResult("ok");
        }

        public Task<string> PushForProcessingAsync(JobRecord jobRaw, OperationThrottler? throttler = null)
            => throw new NotImplementedException();

        public Task<IList<string>> BulkPushForProcessingAsync(AgentConnectionIdRecord agentConnectionId, string bucketId, List<JobRecord> jobRawModels, OperationThrottler? throttler = null)
        {
            PublishedForProcessing.AddRange(jobRawModels);
            return Task.FromResult<IList<string>>(jobRawModels.Select(j => j.Id.ToString("N")).ToList());
        }

        public Task<IList<JobRecord>> PullForProcessingAsync(
            AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfJobs, DateTime? scheduleTo, OperationThrottler? throttler = null)
            => throw new NotImplementedException();


        /// <summary>Leased recurring-schedule messages not acked yet, by ack key.</summary>
        public Dictionary<string, RecurringScheduleRecord> LeasedRecurSchedules { get; } = new();

        /// <summary>Every recurring-schedule ack key the runner acked.</summary>
        public List<string> AckedRecurKeys { get; } = new();

        public Task<IList<(RecurringScheduleRecord Schedule, string AckKey)>> LeaseSavePendingRecurAsync(
            AgentConnectionIdRecord agentConnectionId, string bucketId, int numberOfSchedules, TimeSpan lease, OperationThrottler? throttler = null)
        {
            var leased = PendingRecurQueue.Take(numberOfSchedules).ToList();
            var result = new List<(RecurringScheduleRecord Schedule, string AckKey)>();
            foreach (var s in leased)
            {
                PendingRecurQueue.Remove(s);
                var ackKey = Guid.NewGuid().ToString("N");
                LeasedRecurSchedules[ackKey] = s;
                result.Add((s, ackKey));
            }

            return Task.FromResult<IList<(RecurringScheduleRecord Schedule, string AckKey)>>(result);
        }

        public Task AckSavePendingRecurAsync(
            AgentConnectionIdRecord agentConnectionId, string bucketId, IList<string> ackKeys, OperationThrottler? throttler = null)
        {
            foreach (var key in ackKeys)
            {
                AckedRecurKeys.Add(key);
                LeasedRecurSchedules.Remove(key);
            }

            return Task.CompletedTask;
        }

        public Task<bool> HasJobsAsync(AgentConnectionIdRecord agentConnectionId, string bucketId)
            => Task.FromResult(HasJobsResult);

        public Task CreateBucketAsync(AgentConnectionIdRecord agentConnectionId, string bucketId)
            => throw new NotImplementedException();

        public Task DestroyBucketAsync(AgentConnectionIdRecord agentConnectionId, string bucketId)
            => throw new NotImplementedException();
    }

    // â”€â”€ FakeHeartbeatService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeHeartbeatService : IMasterHeartbeatService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        /// <summary>All heartbeat calls recorded in order.</summary>
        public List<(ResourceHeartbeatType Type, string ResourceId)> HeartbeatCalls { get; } = new();

        public void Heartbeat(ResourceHeartbeatType type, string resourceId)
            => HeartbeatCalls.Add((type, resourceId));

        public DateTime? GetLastHeartbeat(ResourceHeartbeatType type, string resourceId) => null;

        public IDictionary<string, DateTime?> GetLastHeartbeats(ResourceHeartbeatType type, IList<string> resourceIds)
            => new Dictionary<string, DateTime?>();
    }

    // â”€â”€ FakeHostService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeHostService : IMasterHostService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<HostRecord> Hosts { get; } = new();
        public List<string> DeletedHostIds { get; } = new();

        public Task<IList<HostRecord>> QueryAllAsync()
            => Task.FromResult<IList<HostRecord>>(Hosts);

        public Task DeleteHostsAsync(IList<string> hostIds)
        {
            Hosts.RemoveAll(h => hostIds.Contains(h.Id));
            DeletedHostIds.AddRange(hostIds);
            return Task.CompletedTask;
        }

        public Task<HostRecord> RegisterNewHostAsync() => throw new NotImplementedException();
    }

    // â”€â”€ FakeAgentConnectionService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeAgentConnectionService : IMasterAgentConnectionService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<AgentConnectionRecord> Connections { get; } = new();
        public List<string> DeletedConnectionIds { get; } = new();

        /// <summary>Key = AgentConnectionId.IdValue â†’ whether connection owns buckets.</summary>
        public Dictionary<string, bool> HasBucketsMap { get; } = new();

        public Task<IList<AgentConnectionRecord>> QueryAllAsync(bool useCache = true)
            => Task.FromResult<IList<AgentConnectionRecord>>(Connections);

        public Task<bool> SafeDeleteConnectionAsync(string agentConnectionId)
        {
            var removed = Connections.RemoveAll(c => c.Id == agentConnectionId) > 0;
            if (removed)
                DeletedConnectionIds.Add(agentConnectionId);
            return Task.FromResult(removed);
        }

        public Task<bool> HasBucketsAsync(string agentConnectionId)
        {
            HasBucketsMap.TryGetValue(agentConnectionId, out var hasBuckets);
            return Task.FromResult(hasBuckets);
        }

        public Task<AgentConnectionRecord> SaveConnectionAsync(
            string agentConnectionId, string repositoryTypeId, string fingerprint, bool protectChanges)
            => throw new NotImplementedException();

        public Task<AgentConnectionRecord?> GetConnectionAsync(string agentConnectionId, bool useCache = true)
            => throw new NotImplementedException();
    }

    // â”€â”€ FakeMasterRecurringSchedulesService â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeMasterRecurringSchedulesService : IMasterRecurringSchedulesService
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<RecurringScheduleRecord> Schedules { get; } = new();

        /// <summary>All BulkUpdateStaticDefinitionLastEnsured calls recorded for assertion.</summary>
        public List<(IList<string> Ids, DateTime EnsuredAt)> BulkUpdateLastEnsuredCalls { get; } = new();

        /// <summary>Number of times InactivateStaticDefinitionsOlderThanAsync was called.</summary>
        public int InactivateCallCount { get; private set; }

        public long Count(RecurringScheduleQueryCriteria queryCriteria)
            => ApplyFilters(Schedules, queryCriteria).LongCount();

        public Task<long> ProbeCountForAcquireAsync(RecurringScheduleQueryCriteria queryCriteria)
            => Task.FromResult(Count(queryCriteria));

        public Task<IList<RecurringScheduleRecord>> AcquireAndFetchAsync(
            RecurringScheduleQueryCriteria queryCriteria, DateTime expiresAtUtc)
            => Task.FromResult<IList<RecurringScheduleRecord>>(
                ApplyFilters(Schedules, queryCriteria).ToList());

        public Task<IList<RecurringScheduleRecord>> AcquireAndFetchByIdsAsync(
            IList<Guid> ids, DateTime expiresAtUtc)
            => Task.FromResult<IList<RecurringScheduleRecord>>(
                Schedules.Where(s => ids.Contains(s.Id)).ToList());

        public void BulkUpdateStaticDefinitionLastEnsured(IList<string> staticDefinitionIds, DateTime ensuredAt)
            => BulkUpdateLastEnsuredCalls.Add((staticDefinitionIds, ensuredAt));

        public Task<int> InactivateStaticDefinitionsOlderThanAsync(DateTime cutoff)
        {
            InactivateCallCount++;
            return Task.FromResult(0);
        }

        private static IEnumerable<RecurringScheduleRecord> ApplyFilters(
            IEnumerable<RecurringScheduleRecord> source, RecurringScheduleQueryCriteria c)
        {
            if (c.Status.HasValue)
                source = source.Where(s => s.Status == c.Status);

            if (c.CanceledOrInactive == true)
                source = source.Where(s =>
                    s.Status == RecurringScheduleRecordStatus.Inactive ||
                    s.Status == RecurringScheduleRecordStatus.Canceled);

            if (c.IsJobCancellationPending == true)
                source = source.Where(s => s.IsJobCancellationPending == true);

            if (c.CoverageUntil.HasValue)
                source = source.Where(s =>
                    s.LastPlanCoverageUntil == null ||
                    s.LastPlanCoverageUntil <= c.CoverageUntil);

            return source.Take(c.CountLimit);
        }

        public Task UpdateAsync(RecurringScheduleRecord scheduleRaw)
        {
            var idx = Schedules.FindIndex(s => s.Id == scheduleRaw.Id);
            if (idx >= 0) Schedules[idx] = scheduleRaw;
            return Task.CompletedTask;
        }

        public void Update(RecurringScheduleRecord scheduleRaw)
        {
            var idx = Schedules.FindIndex(s => s.Id == scheduleRaw.Id);
            if (idx >= 0) Schedules[idx] = scheduleRaw;
        }

        public Task AddAsync(RecurringScheduleRecord scheduleRaw)
        {
            Schedules.Add(scheduleRaw);
            return Task.CompletedTask;
        }

        public void Add(RecurringScheduleRecord scheduleRaw)
        {
            Schedules.Add(scheduleRaw);
        }

        /// <summary>Ids <see cref="BulkInsertIfNotExistsAsync"/> reports as not confirmed (not inserted either).</summary>
        public HashSet<Guid> UnknownOnInsert { get; } = new();

        public Task<IDictionary<BulkInsertStatus, IList<Guid>>> BulkInsertIfNotExistsAsync(IList<RecurringScheduleRecord> schedules)
        {
            var result = new Dictionary<BulkInsertStatus, IList<Guid>>
            {
                [BulkInsertStatus.Inserted] = new List<Guid>(),
                [BulkInsertStatus.AlreadyInserted] = new List<Guid>(),
                [BulkInsertStatus.Unknown] = new List<Guid>(),
            };

            foreach (var schedule in schedules.DistinctBy(s => s.Id))
            {
                if (UnknownOnInsert.Contains(schedule.Id))
                {
                    result[BulkInsertStatus.Unknown].Add(schedule.Id);
                }
                else if (Schedules.Any(s => s.Id == schedule.Id))
                {
                    result[BulkInsertStatus.AlreadyInserted].Add(schedule.Id);
                }
                else
                {
                    Schedules.Add(schedule);
                    result[BulkInsertStatus.Inserted].Add(schedule.Id);
                }
            }

            return Task.FromResult<IDictionary<BulkInsertStatus, IList<Guid>>>(result);
        }
        public Task<IList<Guid>> QueryExistingIdsAsync(IList<Guid> recurringScheduleIds) =>
            Task.FromResult<IList<Guid>>(recurringScheduleIds.Where(id => Schedules.Any(s => s.Id == id)).ToList());
        public void UpsertStatic(StaticRecurringScheduleDefinitionRecord definition) => throw new NotImplementedException();
        public IList<RecurringScheduleRecord> Query(RecurringScheduleQueryCriteria queryCriteria) => throw new NotImplementedException();
        public Task<IList<RecurringScheduleRecord>> QueryAsync(RecurringScheduleQueryCriteria queryCriteria) => throw new NotImplementedException();
        public Task<IList<Guid>> QueryIdsAsync(RecurringScheduleQueryCriteria queryCriteria) => throw new NotImplementedException();
        public RecurringScheduleRecord? Get(Guid recurringScheduleId) => throw new NotImplementedException();
        public Task<RecurringScheduleRecord?> GetAsync(Guid recurringScheduleId) => throw new NotImplementedException();
    }

    // â”€â”€ FakeRecurringSchedulePlanner â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeRecurringSchedulePlanner : IRecurringSchedulePlanner
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        /// <summary>All schedules that were planned, in order.</summary>
        public List<RecurringScheduleRecord> PlannedSchedules { get; } = new();

        public Task ScheduleNextJobsAsync(RecurringScheduleRecord schedule)
        {
            PlannedSchedules.Add(schedule);
            return Task.CompletedTask;
        }
    }

    // â”€â”€ FakeRecentlyInsertedRecurringScheduleQueue â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€â”€

    internal sealed class FakeRecentlyInsertedRecurringScheduleQueue : IRecentlyInsertedRecurringScheduleQueue
    {
        public JobMasterClusterConnectionConfig ClusterConnConfig { get; } = null!;
        IClusterConnectionConfig IJobMasterClusterAwareComponent.ClusterConnConfig => ClusterConnConfig;

        public List<Guid> Queue { get; } = new();

        public void Enqueue(Guid scheduleId)
            => Queue.Add(scheduleId);

        public IReadOnlyList<Guid> Dequeue(int maxCount)
        {
            var result = Queue.Take(maxCount).ToList();
            foreach (var id in result) Queue.Remove(id);
            return result;
        }
    }
}
