using JobMaster.Sdk.Models;
using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.BucketSelector;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Utils.Extensions;

namespace JobMaster.Engine.BucketSelector;

[Obsolete]
internal class BoostRecentCreatedBucketsFirstSelectorAlgorithm : IBucketSelectorAlgorithm
{
    private readonly TimeSpan threshold;
    private readonly IBucketSelectorAlgorithm bucketSelectorAlgorithm;
    public BoostRecentCreatedBucketsFirstSelectorAlgorithm(TimeSpan threshold, IBucketSelectorAlgorithm bucketSelectorAlgorithm)
    {
        this.threshold = threshold;
        this.bucketSelectorAlgorithm = bucketSelectorAlgorithm;
    }

    public BucketRecord? Select(IList<BucketRecord> availableBuckets)
    {
        if (availableBuckets.IsNullOrEmpty())
        {
            return null;
        }

        // Filter recent buckets based on the threshold
        var recentCreatedBuckets = availableBuckets
            .Where(x => x.CreatedAt > DateTime.UtcNow.Subtract(threshold))
            .ToList();

        var bucketToSelect = recentCreatedBuckets.Count > 0 ? recentCreatedBuckets : availableBuckets;

        return bucketSelectorAlgorithm.Select(bucketToSelect);
    }
}