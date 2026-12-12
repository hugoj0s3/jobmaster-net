using JobMaster.Sdk.Runners;

namespace JobMaster.Engine.Abstractions.Background;

/// <summary>
/// A worker's running runners, each in its <see cref="RunnerLifeCycle"/>. Life cycles add and remove themselves from their own
/// tasks while stops read the list, so every access is locked and reads get a copy.
/// </summary>
internal sealed class RunnerRegistry
{
    private readonly object sync = new();
    private readonly List<RunnerLifeCycle> lifeCycles = new();

    public void Add(RunnerLifeCycle lifeCycle)
    {
        lock (sync)
        {
            lifeCycles.Add(lifeCycle);
        }
    }

    public void Remove(RunnerLifeCycle lifeCycle)
    {
        lock (sync)
        {
            lifeCycles.Remove(lifeCycle);
        }
    }

    public IReadOnlyList<RunnerLifeCycle> Snapshot()
    {
        lock (sync)
        {
            return lifeCycles.ToList();
        }
    }

    public IReadOnlyList<IJobMasterRunner> Runners()
    {
        lock (sync)
        {
            return lifeCycles.Select(h => h.Runner).ToList();
        }
    }

    /// <summary>The life cycle running <paramref name="runner"/>, or <see langword="null"/> if it isn't running.</summary>
    public RunnerLifeCycle? Find(IJobMasterRunner runner)
    {
        lock (sync)
        {
            return lifeCycles.FirstOrDefault(h => ReferenceEquals(h.Runner, runner));
        }
    }
}
