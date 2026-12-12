namespace JobMaster.Sdk.Utils;

public static class JobMasterCollectionExtensions
{
    public static bool IsNullOrEmpty<T>(this ICollection<T>? list) => list == null || !list.Any();

    /// <summary>Splits the collection into chunks of at most <paramref name="partitionSize"/> items, in order.</summary>
    public static IEnumerable<ICollection<T>> Partition<T>(this ICollection<T> list, int partitionSize)
    {
        if (partitionSize < 2)
        {
            throw new ArgumentOutOfRangeException(
                nameof(partitionSize),
                partitionSize,
                "Must be greater or equal to 2.");
        }

        T[]? partition = null;
        var count = 0;

        using (var e = list.GetEnumerator())
        {
            if (e.MoveNext())
            {
                partition = new T[partitionSize];
                partition[0] = e.Current;
                count = 1;
            }
            else
            {
                yield break;
            }

            while (e.MoveNext())
            {
                partition[count] = e.Current;
                count++;

                if (count == partitionSize)
                {
                    yield return partition;
                    count = 0;
                    partition = new T[partitionSize];
                }
            }
        }

        if (count > 0)
        {
            Array.Resize(ref partition, count);
            yield return partition;
        }
    }
}
