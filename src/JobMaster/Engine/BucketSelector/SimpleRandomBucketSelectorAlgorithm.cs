using JobMaster.Sdk.Models;
using JobMaster.Sdk.Utils;
using JobMaster.Engine.Abstractions.BucketSelector;
using JobMaster.Engine.Abstractions.Models.Buckets;
using JobMaster.Engine.Utils.Extensions;

namespace JobMaster.Engine.BucketSelector;

[Obsolete]
internal class SimpleRandomBucketSelectorAlgorithm : IBucketSelectorAlgorithm
{
    public BucketRecord? Select(IList<BucketRecord> availableBuckets)
    {
        if (availableBuckets.IsNullOrEmpty())
        {
            return null;
        }
        
        // Randomly select a bucket.
        return availableBuckets.Random();
    }
}