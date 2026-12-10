namespace JobMaster.Engine.Abstractions.Exceptions;

internal interface IKnownExceptionIdentifierStrategy
{
    string RepoType { get; }
    JobMasterKnownExceptionId? Identify(Exception ex);
}
