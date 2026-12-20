using JobMaster.Dashboard.Configuration;

namespace JobMaster.Dashboard;

/// <summary>Configures the dashboard: where it's served, the API it reads, its clusters, themes and login methods.</summary>
public interface IJobMasterDashboardBuilder
{
    /// <summary>
    /// Sets the path the dashboard is served at. Defaults to <c>/jm-dashboard</c>.
    /// </summary>
    /// <param name="basePath">A single path segment, such as <c>/jm-dashboard</c>.</param>
    /// <exception cref="ArgumentException">The path has more than one segment.</exception>
    IJobMasterDashboardBuilder UseBasePath(string basePath);

    /// <summary>
    /// Sets the address of the JobMaster API. The user's browser calls it, so it must be reachable from there.
    /// </summary>
    /// <param name="apiUrl">A path on the same host as the dashboard (<c>/jm-api</c>), or a full URL.</param>
    IJobMasterDashboardBuilder UseApiUrl(string apiUrl);

    /// <summary>
    /// Adds a cluster to the dashboard, or updates it if <paramref name="id"/> was already added.
    /// </summary>
    /// <param name="id">The cluster's ID, as reported by the JobMaster API.</param>
    /// <param name="environmentName">
    /// Label shown next to the cluster's ID, such as <c>"QA"</c>. Without it, only the ID is shown.
    /// When updating a cluster, leaving it out keeps the current one.
    /// </param>
    /// <param name="disabled">
    /// When <see langword="true"/> the cluster is hidden from the dashboard even if the API reports it.
    /// </param>
    IJobMasterDashboardBuilder ConfigCluster(string id, string? environmentName = null, bool disabled = false);

    /// <summary>
    /// Hides a cluster from the dashboard, even if the API reports it.
    /// Same as <c>ConfigCluster(id, disabled: true)</c>.
    /// </summary>
    IJobMasterDashboardBuilder DisableCluster(string id);

    /// <summary>
    /// Adds a theme users can pick. Once you add a theme, only the ones you add are available; without any, the
    /// dashboard offers JobMaster Light and JobMaster Dark.
    /// </summary>
    /// <param name="theme">The built-in theme to start from. Change its colors with the returned selector.</param>
    /// <param name="displayName">
    /// Name shown in the theme picker. Defaults to the name of <paramref name="theme"/>. It identifies the theme, so
    /// each theme needs a different one.
    /// </param>
    IJobMasterDashboardThemeSelector AddTheme(DashboardBuiltInTheme theme, string? displayName = null);

    /// <summary>
    /// Adds a theme and makes it the primary one: the theme used by clusters that don't have their own, and the one
    /// whose fonts and border radii apply to every theme. If you call this more than once, the last one is the primary.
    /// </summary>
    /// <inheritdoc cref="AddTheme" path="/param"/>
    IJobMasterDashboardPrimaryThemeSelector AddPrimaryTheme(DashboardBuiltInTheme theme, string? displayName = null);

    /// <summary>
    /// Lets users sign in with an API key. Calling it again changes the same login method.
    /// </summary>
    IJobMasterDashboardApiKeyAuthSelector ConfigApiKeyAuth();

    /// <summary>
    /// Lets users sign in with a username and password. Calling it again changes the same login method.
    /// </summary>
    IJobMasterDashboardUserPasswordAuthSelector ConfigUserPasswordAuth();

    /// <summary>
    /// Lets users sign in by pasting a JWT. Calling it again changes the same login method.
    /// </summary>
    IJobMasterDashboardSimpleJwtAuthSelector ConfigSimpleJwtAuth();

    /// <summary>
    /// Lets users sign in with a form of your own, which is sent to a token endpoint that returns a JWT. Add the form's
    /// fields with <see cref="IJobMasterDashboardJwtFormAuthSelector.AddField"/>. Calling it again changes the same login
    /// method.
    /// </summary>
    /// <param name="tokenUrl">
    /// The token endpoint; see <see cref="IJobMasterDashboardJwtFormAuthSelector.WithTokenUrl"/> for what it must return.
    /// </param>
    IJobMasterDashboardJwtFormAuthSelector ConfigJwtFormAuth(string tokenUrl);

    /// <summary>
    /// Lets users sign in with OAuth providers, such as GitHub or Google. Add each one with
    /// <see cref="IJobMasterDashboardOAuthSelector.AddOAuthProvider"/>, and set how the API token is created with
    /// <see cref="IJobMasterDashboardOAuthSelector.WithTokenIssuer"/>.
    /// </summary>
    IJobMasterDashboardOAuthSelector ConfigOAuth();

    /// <summary>
    /// Hides a login method from the dashboard, even if you configured it or the API reports it.
    /// <see cref="DashboardAuthType.OAuth"/> hides every OAuth provider.
    /// </summary>
    IJobMasterDashboardBuilder DisableAuth(DashboardAuthType authType);

    /// <summary>
    /// Adds the clusters and login methods found in the JobMaster API's OpenAPI document. What you configure yourself
    /// wins over what the document says.
    /// </summary>
    /// <param name="urlOrPath">
    /// The full URL of the document, or the path of a <c>.json</c> file (relative paths start at the app's content root).
    /// Leave it out to look for the document under <see cref="UseApiUrl"/>. That only works if the API is on the same host
    /// as the dashboard and is set as a path (<c>/jm-api</c>); for an API elsewhere, pass the document's full URL.
    /// </param>
    /// <remarks>
    /// <para>
    /// Clusters are only listed in the document if the API calls <c>IncludeClusterIdsInOpenApi()</c>. The login methods
    /// it can find are API key, username and password, and pasted JWT. Form and OAuth logins must be configured here.
    /// </para>
    /// <para>The document is read when the dashboard is first opened, not at startup, so that's when an error shows up.</para>
    /// </remarks>
    IJobMasterDashboardBuilder FromOpenApiJson(string urlOrPath = "");

    /// <summary>
    /// Configures how a user's sign-in is kept when the page is refreshed. Set this if the dashboard has a login: the
    /// default, <see cref="DashboardAuthRetentionType.NoRetention"/>, doesn't keep it.
    /// </summary>
    IJobMasterDashboardAuthRetentionSelector ConfigureAuthRetention();
}
