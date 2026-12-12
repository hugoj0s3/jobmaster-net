using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.BucketSelector;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Utils.Extensions;

namespace JobMaster.Engine.BucketSelector;

internal class RandomBucketSelectorAlgorithm : IBucketSelectorAlgorithm
{
    public BucketRecord? Select(IList<BucketRecord> availableBuckets)
    {
        // 1. Safety Checks
        if (availableBuckets.Count == 0)
        {
            return null;
        }

        // 2. Optimization: Don't calculate random if there's only one choice
        if (availableBuckets.Count == 1)
        {
            return availableBuckets[0];
        }

        return availableBuckets.Random();
    }
}