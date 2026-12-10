namespace JobMaster.Engine.Abstractions.Ioc.Markups;

internal interface IJobMasterClusterAwareMasterRepository : IJobMasterClusterAwareComponent
{
    public string MasterRepoTypeId { get; }
}