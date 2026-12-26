using JobMaster.Sdk;
using JobMaster.Sdk.Runners;
using System.Linq;
using System;
using System.Threading.Tasks;
using JobMaster.Engine.Abstractions;

namespace JobMaster.Engine.Background.Runners.JobsExecution;

/// <summary>
/// A point-in-time snapshot of a single running slot, used for monitoring and debugging.
/// </summary>
internal class TaskInfo
{
    public int Index { get; set; }
    public DateTime StartTime { get; set; }
    public TimeSpan ElapsedTime { get; set; }
    public TimeSpan Timeout { get; set; }
    public bool IsTimedOut { get; set; }
    public TaskStatus TaskStatus { get; set; }
}

/// <summary>
/// Concurrent execution manager for jobs inside a single bucket.
/// </summary>
/// <remarks>
/// <para>
/// Maintains two layers:
/// <list type="bullet">
///   <item><term>Running slots (<c>Tasks[]</c>)</term>
///   <description>Fixed-size array sized by priority and parallelism factor (see <see cref="Create"/>).
///   Each slot holds one actively executing <see cref="ITaskQueueItem{T}"/>. Slots are freed lazily
///   the next time <see cref="StartQueuedTasksIfHasSlotAvailable"/> is called.</description></item>
///   <item><term>Waiting queue (<c>WaitingQueue</c>)</term>
///   <description>Bounded FIFO queue (capacity = run slots × 5). Jobs sit here until a running slot
///   opens up. <see cref="CountAvailability"/> measures remaining space in this queue, not in the
///   running slots.</description></item>
/// </list>
/// </para>
/// <para>
/// This type is <b>thread-safe</b>: all state mutations are guarded by an internal lock.
/// </para>
/// </remarks>
/// <typeparam name="T">The job value type stored in each queue item.</typeparam>
internal class TaskQueueControl<T> : ITaskQueueControl<T>, IDisposable
{
    private ITaskQueueItem<T>?[] Tasks { get; set; }

    private Queue<ITaskQueueItem<T>> WaitingQueue { get; set; } = new();

    private readonly HashSet<string> itemIds = new HashSet<string>();

    public int WaitingQueueCapacity { get; private set; }

    private readonly object syncLock = new();
    private readonly Func<T, bool>? preEnqueueAction;

    private bool isShuttingDown = false;


    /// <summary>
    /// Creates a <see cref="TaskQueueControl{T}"/> sized for the given <paramref name="priority"/>
    /// and optionally scaled by <paramref name="factor"/>.
    /// </summary>
    /// <param name="priority">
    /// Determines the base number of concurrent running slots:
    /// <c>VeryLow=2, Low=3, Medium=5, High=8, Critical=13</c>.
    /// </param>
    /// <param name="factor">
    /// Multiplier applied to the base run capacity (rounded to nearest integer, minimum 1).
    /// Defaults to <c>1.0</c> (no scaling). The waiting queue capacity is always
    /// <c>runCapacity × 5</c>.
    /// </param>
    /// <param name="preEnqueueAction">
    /// Optional callback invoked with the item's value just before it is added to the waiting queue.
    /// Return <see langword="false"/> to reject the item. Not called for duplicate IDs.
    /// </param>
    public static TaskQueueControl<T> Create(
        JobPriority priority,
        double factor = 1,
        Func<T, bool>? preEnqueueAction = null)
    {
        // Fibonacci progression (was a flat +1 arithmetic one: 2,3,4,5,6) -- keeps a roughly
        // constant ~1.6x ratio between adjacent tiers instead of a shrinking one, so priority
        // keeps mattering at the top end rather than flattening out (Critical is now ~6.5x
        // VeryLow's base capacity, vs 3x before).
        var runCapacity = priority switch
        {
            JobPriority.VeryLow => 2,
            JobPriority.Low => 3,
            JobPriority.Medium => 5,
            JobPriority.High => 8,
            JobPriority.Critical => 13,
            _ => 1
        };
        
        runCapacity = (int)Math.Round(runCapacity * factor, 0);
        if (runCapacity < 1) runCapacity = 1;

        var waitingQueueCapacity = runCapacity * 5;

        return new TaskQueueControl<T>(runCapacity, waitingQueueCapacity,  preEnqueueAction);
    }
    
    private TaskQueueControl(int runCapacity, int waitingQueueCapacity, Func<T, bool>? preEnqueueAction = null)
    {
        this.preEnqueueAction = preEnqueueAction;
        Tasks = new ITaskQueueItem<T>?[runCapacity];
        WaitingQueue = new Queue<ITaskQueueItem<T>>();
        WaitingQueueCapacity = waitingQueueCapacity;
    }
    
    /// <inheritdoc/>
    public bool StartQueuedTasksIfHasSlotAvailable()
    {
        lock (syncLock)
        {
            if (isShuttingDown) return false;
            
            bool hasStartedAny = false;
            for (int i = 0; i < Tasks.Length; i++)
            {
                if (Tasks[i]?.Task?.IsCompleted == true || 
                    Tasks[i]?.Task?.IsCanceled == true || 
                    Tasks[i]?.Task?.IsFaulted == true)
                {
                    // Remove ID from tracking when task completes
                    if (Tasks[i] != null)
                    {
                        itemIds.Remove(Tasks[i]!.Id);
                    }
                    Tasks[i]?.Dispose();
                    Tasks[i] = null;
                }
                
                if (Tasks[i] == null)
                {
                    if (WaitingQueue.Count > 0)
                    {
                        var queueItem = WaitingQueue.Dequeue();
                        Tasks[i] = queueItem;
                        queueItem.Start();
                        hasStartedAny = true;
                    }
                }
            }
            
            return hasStartedAny;
        }
    }
    
    /// <inheritdoc/>
    public int CountRunning()
    {
        lock (syncLock)
        {
            if (isShuttingDown) return 0;
            return Tasks.Count(x => x is not null);
        }
    }
    
    /// <inheritdoc/>
    public int CountAvailability()
    {
        lock (syncLock)
        {
            if (isShuttingDown) return 0;
            return WaitingQueueCapacity - WaitingQueue.Count;
        }
    }
    
    /// <inheritdoc/>
    public int CountWaiting()
    {
        lock (syncLock)
        {
            if (isShuttingDown) return 0;
            return WaitingQueue.Count;
        }
    }

    /// <inheritdoc/>
    public bool Contains(string id)
    {
        lock (syncLock)
        {
            return itemIds.Contains(id);
        }
    }
    
    /// <inheritdoc/>
    public bool Enqueue(ITaskQueueItem<T> queueItem)
    {
        lock (syncLock)
        {
            if (isShuttingDown) return false;

            if (itemIds.Contains(queueItem.Id))
            {
                return true; // Already in queue or running, treat as success
            }

            if (WaitingQueue.Count >= WaitingQueueCapacity)
            {
                return false;
            }

            if (preEnqueueAction is not null && queueItem.Value is not null)
            {
                var result = preEnqueueAction(queueItem.Value);
                if (!result)
                {
                    return false;
                }
            }

            WaitingQueue.Enqueue(queueItem);
            itemIds.Add(queueItem.Id);
            return true;
        }
    }

    /// <inheritdoc/>
    public async Task<IList<T>> ShutdownAsync()
    {
        List<ITaskQueueItem<T>> waitingItems;
        lock (syncLock)
        {
            isShuttingDown = true;
            waitingItems = WaitingQueue.ToList();

            WaitingQueue.Clear();
            itemIds.Clear();
        }

        // Never started: only their values go back; their stop controls are linked to the runner's, so release them.
        IList<T> result = waitingItems.Select(x => x.Value).ToList();
        waitingItems.ForEach(x => x.Dispose());

        ITaskQueueItem<T>[] taskSnapshot;
        lock (syncLock)
        {
            taskSnapshot = Tasks.Where(x => x is not null).Select(x => x!).ToArray();
        }

        var tasksToStop = taskSnapshot.Where(x => !x.Task.IsCompleted && !x.Task.IsCanceled && !x.Task.IsFaulted).ToList();
        if (tasksToStop.Count > 0)
        {
            // A stopped job gets the immediate graceful stop period, then goes back to master (the cleanup); past that,
            // what still runs is aborted here, as a last resort.
            var timeoutAt = DateTime.UtcNow.Add(JobMasterConstants.ImmediateStopTimeout);
            while (tasksToStop.Any(x => !x.Task.IsCompleted && !x.Task.IsCanceled && !x.Task.IsFaulted))
            {
                if (DateTime.UtcNow >= timeoutAt)
                {
                    // Timeout reached, stop waiting for tasks to complete
                    break;
                }

                await Task.Delay(TimeSpan.FromMilliseconds(250));
            }

            tasksToStop = tasksToStop.Where(x => !x.Task.IsCompleted && !x.Task.IsCanceled && !x.Task.IsFaulted).ToList();

            if (tasksToStop.Count > 0)
            {
                tasksToStop.ForEach(x =>
                {
                    x?.Abort();
                    x?.Dispose();
                });
            }
        }
        
        return result;
    }

    /// <inheritdoc/>
    public IList<T> PullWaiting(int limit)
    {
        var pulledItems = new List<ITaskQueueItem<T>>();
        lock (syncLock)
        {
            if (isShuttingDown) return new List<T>();

            while (pulledItems.Count < limit && WaitingQueue.Count > 0)
            {
                var item = WaitingQueue.Dequeue();
                itemIds.Remove(item.Id);
                pulledItems.Add(item);
            }
        }

        // Never started: only their values go back; their stop controls are linked to the runner's, so release them.
        var values = pulledItems.Select(x => x.Value).ToList();
        pulledItems.ForEach(x => x.Dispose());
        return values;
    }

    public IEnumerable<TimeSpan> GetRunningTimeouts()
    {
        lock (syncLock)
        {
            return Tasks
                .Where(x => x is not null)
                .Select(x => x!.Timeout)
                .ToList();
        }
    }

    /// <inheritdoc/>
    public IList<string> GetIds()
    {
        lock (syncLock)
        {
            return new List<string>(itemIds);
        }
    }

    /// <inheritdoc/>
    public bool TryAbort(string id)
    {
        lock (syncLock)
        {
            if (!itemIds.Contains(id))
            {
                return false;
            }

            var item = Tasks.FirstOrDefault(x => x is not null && x.Id == id) ?? WaitingQueue.FirstOrDefault(x => x.Id == id);
            if (item is null)
            {
                return false;
            }

            item.Abort();
            return true;
        }
    }

    /// <summary>
    /// Gets information about currently running tasks, including their timeout status
    /// </summary>
    /// <returns>A list of task information for monitoring purposes</returns>
    public IList<TaskInfo> GetTasksInfo()
    {
        lock (syncLock)
        {
            var taskInfos = new List<TaskInfo>();
            
            for (int i = 0; i < Tasks.Length; i++)
            {
                var task = Tasks[i];
                if (task != null)
                {
                    taskInfos.Add(new TaskInfo
                    {
                        Index = i,
                        StartTime = task.EnqueuedAt,
                        ElapsedTime = task.GetElapsedTime(),
                        Timeout = task.Timeout,
                        IsTimedOut = task.IsTimedOut(),
                        TaskStatus = task.Task.Status
                    });
                }
            }
            
            return taskInfos;
        }
    }

    /// <summary>
    /// Disposes all items currently held in running slots and clears all internal state.
    /// Does not wait for running tasks to finish; use <see cref="ShutdownAsync"/> to drain the
    /// waiting queue before calling this.
    /// </summary>
    public void Dispose()
    {
        lock (syncLock)
        {
            foreach (var taskContainerItem in Tasks)
            {
                if (taskContainerItem is not null)
                {
                    taskContainerItem.Dispose();
                }
            }
            
            itemIds.Clear();
            WaitingQueue.Clear();
        }
    }
}