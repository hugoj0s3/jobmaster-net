using JobMaster.Engine.Abstractions.Models.GenericRecords;

namespace JobMaster.Engine.Cache;

/// <summary>
/// A query over a <see cref="SentinelRefreshedSnapshot{T}"/>'s list. Filtering and ordering run on the shared items;
/// <see cref="ToList"/> and <see cref="FirstOrDefault"/> return copies of what's left, so callers never get (or change)
/// the shared items. It reads the list it was created from: a reload installs a new list and doesn't change this one.
/// </summary>
internal sealed class SnapshotQuery<T>
{
    private readonly IEnumerable<T> items;

    public SnapshotQuery(IEnumerable<T> items)
    {
        this.items = items;
    }

    public SnapshotQuery<T> Where(Func<T, bool> where)
    {
        return new SnapshotQuery<T>(items.Where(where));
    }

    public SnapshotQuery<T> OrderBy<TKey>(Func<T, TKey> key)
    {
        return new SnapshotQuery<T>(items.OrderBy(key));
    }

    public SnapshotQuery<T> OrderByDescending<TKey>(Func<T, TKey> key)
    {
        return new SnapshotQuery<T>(items.OrderByDescending(key));
    }

    /// <summary>Copies of the items left.</summary>
    public IList<T> ToList()
    {
        return items.Select(x => x.DeepCloneViaGenericEntry()!).ToList();
    }

    /// <summary>A copy of the first item left, or the default when none is.</summary>
    public T? FirstOrDefault()
    {
        foreach (var item in items)
        {
            return item.DeepCloneViaGenericEntry();
        }

        return default;
    }
}
