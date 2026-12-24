using System.Collections;
using System.Diagnostics;
using System.Linq.Expressions;
using JobMaster.Engine.Abstractions.Models.GenericRecords;
using JobMaster.Sdk;
using JobMaster.Sdk.Models;
using JobMaster.Sdk.Utils;

namespace JobMaster.Engine.Cache;

/// <summary>
/// Keeps a list loaded from the database up to date in the background, so reads never go to the database.
/// Every <c>checkInterval</c> a loop asks <see cref="SentinelCachedReader"/> for the list: it answers from the cache
/// while the sentinel shows no change, and calls <c>load</c> when it changed or the entry is older than <c>maxAge</c>.
/// Reads return copies of only the items they match, so callers can change what they get and the held list is never
/// changed.
/// </summary>
/// <remarks>
/// The loop starts with the first read; only that read waits for a load. A failed load keeps the previous list and
/// is tried again on the next check. <see cref="Dispose"/> stops the loop. Create it with
/// <see cref="SentinelRefreshedSnapshotFactory"/>.
/// </remarks>
internal sealed class SentinelRefreshedSnapshot<T> : IDisposable where T : IJobMasterCloneable<T>
{
    private const int MaxCheckJitterMs = 250;

    private readonly SentinelCachedReader sentinelCachedReader;
    private readonly string cacheKey;
    private readonly string sentinelKey;
    private readonly Func<Task<List<T>>> load;
    private readonly TimeSpan checkInterval;
    private readonly TimeSpan maxAge;
    private readonly IJobMasterLogWriter logger;

    private readonly SemaphoreSlim refreshLock = new(1, 1);
    private readonly CancellationTokenSource stop = new();
    private int loopStarted;

    // When the last load from the database that succeeded started (forced or not), as a Stopwatch timestamp. Only
    // changes under refreshLock; a GetFresh caller that waited reuses a load that started after its call.
    private long lastFreshLoadStartedAt;

    // Null until the first load. Shared by every reader: never handed out, only copies of its items.
    private volatile List<T>? current;

    public SentinelRefreshedSnapshot(
        SentinelCachedReader sentinelCachedReader,
        string cacheKey,
        string sentinelKey,
        Func<Task<List<T>>> load,
        TimeSpan checkInterval,
        TimeSpan maxAge,
        IJobMasterLogWriter logger)
    {
        this.sentinelCachedReader = sentinelCachedReader ?? throw new ArgumentNullException(nameof(sentinelCachedReader));
        this.cacheKey = cacheKey ?? throw new ArgumentNullException(nameof(cacheKey));
        this.sentinelKey = sentinelKey ?? throw new ArgumentNullException(nameof(sentinelKey));
        this.load = load ?? throw new ArgumentNullException(nameof(load));
        this.checkInterval = checkInterval;
        this.maxAge = maxAge;
        this.logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }

    /// <summary>
    /// A query over the current list: filter and order it, then <c>ToList</c> or <c>FirstOrDefault</c> return copies of
    /// only what's left. Only the first call waits for a load.
    /// </summary>
    public SnapshotQuery<T> Query()
    {
        var items = current;
        if (items != null)
        {
            return new SnapshotQuery<T>(items);
        }

        // First read only: wait for the load off this thread, so a synchronization context can't deadlock it.
        return Task.Run(QueryAsync).GetAwaiter().GetResult();
    }

    /// <inheritdoc cref="Query"/>
    public async Task<SnapshotQuery<T>> QueryAsync()
    {
        var items = current;
        if (items == null)
        {
            StartLoop();
            items = await RefreshAsync();
        }

        return new SnapshotQuery<T>(items);
    }

    /// <summary>
    /// Loads the list from the database now, whatever the sentinel says, keeps it (also in the cache, so the next
    /// check continues from it) and returns a query over it. For callers that need the database's current state.
    /// Calls that arrive together share a load: one that started after a call is fresh enough for it.
    /// </summary>
    public SnapshotQuery<T> QueryFresh()
    {
        return Task.Run(QueryFreshAsync).GetAwaiter().GetResult();
    }

    /// <inheritdoc cref="QueryFresh"/>
    public async Task<SnapshotQuery<T>> QueryFreshAsync()
    {
        return new SnapshotQuery<T>(await LoadFreshAsync());
    }

    /// <summary>
    /// For a service right after it saved a change: reloads now, so this process sees the change at once (the others
    /// within <c>checkInterval</c>). The change is already saved, so a failed reload is only logged: the next check
    /// catches up.
    /// </summary>
    public async Task RefreshAfterWriteAsync()
    {
        try
        {
            await LoadFreshAsync();
        }
        catch (Exception e)
        {
            logger.Warn($"Couldn't refresh '{cacheKey}' after a change: {e.Message}", JobMasterLogCategory.Cluster, exception: e);
        }
    }

    /// <inheritdoc cref="RefreshAfterWriteAsync"/>
    public void RefreshAfterWrite()
    {
        Task.Run(RefreshAfterWriteAsync).GetAwaiter().GetResult();
    }

    public void Dispose()
    {
        stop.Cancel();
    }

    private async Task<List<T>> LoadFreshAsync()
    {
        StartLoop();

        // Stopwatch, not DateTime: it only moves forward, so a clock adjustment can't make an older load look newer.
        var calledAt = Stopwatch.GetTimestamp();

        await refreshLock.WaitAsync();
        try
        {
            if (Interlocked.Read(ref lastFreshLoadStartedAt) > calledAt)
            {
                // A load started after this call and succeeded while this one waited.
                return current!;
            }

            return await ReloadAsync(force: true);
        }
        finally
        {
            refreshLock.Release();
        }
    }

    private void StartLoop()
    {
        if (Interlocked.Exchange(ref loopStarted, 1) == 0)
        {
            _ = Task.Run(() => RunAsync(stop.Token));
        }
    }

    private async Task RunAsync(CancellationToken stopToken)
    {
        while (!stopToken.IsCancellationRequested)
        {
            try
            {
                // A new random jitter on every wait, so processes started together don't keep checking (and
                // reloading) at the same moment: the jitters add up and spread them over the interval.
                var jitter = TimeSpan.FromMilliseconds(JobMasterRandomUtil.GetInt(0, MaxCheckJitterMs + 1));
                await Task.Delay(checkInterval + jitter, stopToken);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            try
            {
                await RefreshAsync();
            }
            catch (Exception e)
            {
                logger.Warn(
                    $"Couldn't refresh '{cacheKey}'; the previous list is kept until the next check: {e.Message}",
                    JobMasterLogCategory.Cluster, exception: e);
            }
        }
    }

    // The loop and the first read: reloads only when the sentinel shows a change or the entry expired.
    private async Task<List<T>> RefreshAsync()
    {
        await refreshLock.WaitAsync();
        try
        {
            return await ReloadAsync(force: false);
        }
        finally
        {
            refreshLock.Release();
        }
    }

    // Caller holds refreshLock. force: reload even when the sentinel shows no change.
    private async Task<List<T>> ReloadAsync(bool force)
    {
        if (force)
        {
            sentinelCachedReader.Invalidate(cacheKey);
        }

        var startedAt = Stopwatch.GetTimestamp();
        var loaded = false;
        var items = await sentinelCachedReader.GetOrFetchAsync(
            cacheKey,
            sentinelKey,
            () =>
            {
                loaded = true;
                return load();
            },
            // A sentinel read within the last check is trusted: this loop reads it once per check anyway.
            allowedDiscrepancy: checkInterval,
            durationToExpire: maxAge) ?? new List<T>();

        current = items;

        if (loaded)
        {
            // The query ran after startedAt, so this list is fresh for any GetFresh called before it.
            Interlocked.Exchange(ref lastFreshLoadStartedAt, startedAt);
        }

        return items;
    }
}
