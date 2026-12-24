namespace JobMaster.Sdk.Models;

/// <summary>A type that copies itself deeply: changing the copy never changes the original.</summary>
public interface IJobMasterCloneable<out T>
{
    T Clone();
}
