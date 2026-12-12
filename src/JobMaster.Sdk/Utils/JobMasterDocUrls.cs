namespace JobMaster.Sdk.Utils;

/// <summary>Links to the JobMaster docs, for error messages.</summary>
public static class JobMasterDocUrls
{
    private const string BaseUrl = "https://docs.jobmaster.hugoj0s3.dev/docs/";

    /// <param name="pagePath">The page's path under the docs root, e.g. <c>configuration/providers/nats</c>.</param>
    /// <param name="reference">An anchor on the page, without <c>#</c>.</param>
    public static string Page(string pagePath, string? reference = null)
    {
        var url = BaseUrl + pagePath.Trim('/');
        return string.IsNullOrWhiteSpace(reference) ? url : $"{url}#{reference}";
    }
}
