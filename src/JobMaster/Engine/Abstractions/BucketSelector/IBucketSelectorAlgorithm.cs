using JobMaster.Engine.Abstractions.Models.Buckets;

namespace JobMaster.Engine.Abstractions.BucketSelector;

internal interface IBucketSelectorAlgorithm
{
    BucketModel? Select(IList<BucketModel> availableBuckets);
}

