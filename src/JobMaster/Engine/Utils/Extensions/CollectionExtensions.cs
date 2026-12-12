using JobMaster.Sdk.Utils;

namespace JobMaster.Engine.Utils.Extensions;

internal static class CollectionExtensions
{
    internal static T? Random<T>(this IList<T> list)
    {
        if (list.IsNullOrEmpty())
        {
            return default;
        }
        
        // Directly access the index. 
        // No .ElementAt(), no .ToList(), no allocations.
        var index = JobMasterRandomUtil.GetInt(list.Count);
        return list[index];
    }
    
#if !NET6_0_OR_GREATER
    internal static TSource? MinBy<TSource, TKey>(
        this IEnumerable<TSource> source,
        Func<TSource, TKey> keySelector,
        IComparer<TKey>? comparer = null)
    {
        if (source == null) throw new ArgumentNullException(nameof(source));
        if (keySelector == null) throw new ArgumentNullException(nameof(keySelector));
        comparer ??= Comparer<TKey>.Default;

        using var e = source.GetEnumerator();
        if (!e.MoveNext()) return default;

        var minElem = e.Current;
        var minKey = keySelector(minElem);
        while (e.MoveNext())
        {
            var cur = e.Current;
            var key = keySelector(cur);
            if (comparer.Compare(key, minKey) < 0)
            {
                minKey = key;
                minElem = cur;
            }
        }
        return minElem;
    }

    // Finds the element with the maximum key (O(n))
    internal static TSource? MaxBy<TSource, TKey>(
        this IEnumerable<TSource> source,
        Func<TSource, TKey> keySelector,
        IComparer<TKey>? comparer = null)
    {
        if (source == null) throw new ArgumentNullException(nameof(source));
        if (keySelector == null) throw new ArgumentNullException(nameof(keySelector));
        comparer ??= Comparer<TKey>.Default;

        using var e = source.GetEnumerator();
        if (!e.MoveNext()) return default;

        var maxElem = e.Current;
        var maxKey = keySelector(maxElem);
        while (e.MoveNext())
        {
            var cur = e.Current;
            var key = keySelector(cur);
            if (comparer.Compare(key, maxKey) > 0)
            {
                maxKey = key;
                maxElem = cur;
            }
        }
        return maxElem;
    }

    // Keeps the first element per key, in order (same as .NET 6+ Enumerable.DistinctBy).
    internal static IEnumerable<TSource> DistinctBy<TSource, TKey>(
        this IEnumerable<TSource> source,
        Func<TSource, TKey> keySelector,
        IEqualityComparer<TKey>? comparer = null)
    {
        if (source == null) throw new ArgumentNullException(nameof(source));
        if (keySelector == null) throw new ArgumentNullException(nameof(keySelector));

        var seen = new HashSet<TKey>(comparer);
        foreach (var element in source)
        {
            if (seen.Add(keySelector(element)))
            {
                yield return element;
            }
        }
    }
#endif
}