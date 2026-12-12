using JobMaster.Sdk.Models;
using JobMaster.Engine.Abstractions.Models.Buckets;

namespace JobMaster.Engine.Abstractions.BucketSelector;

internal interface IBucketSelectorAlgorithm
{
    BucketRecord? Select(IList<BucketRecord> availableBuckets);
}

