namespace JobMaster.Sdk;

/// <summary>
/// A publish whose outcome isn't known (it timed out after the message may have been sent). The engine treats the
/// message as possibly published under <see cref="SupposedPublishedId"/>.
/// </summary>
public sealed class PublishOutcomeUnknownException : Exception
{
    public string SupposedPublishedId { get; }

    public PublishOutcomeUnknownException(string message, string supposedPublishedId, Exception inner)
        : base(message, inner)
    {
        SupposedPublishedId = supposedPublishedId;
    }
}
