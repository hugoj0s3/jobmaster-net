using JobMaster.Dashboard.Configuration;

namespace JobMaster.Dashboard;

/// <summary>Configures sign-in with a form of your own, sent to a token endpoint that returns a JWT.</summary>
public interface IJobMasterDashboardJwtFormAuthSelector : IJobMasterDashboardAuthProviderSelector<IJobMasterDashboardJwtFormAuthSelector>
{
    /// <summary>
    /// Sets the token endpoint. The user's browser sends it the form as a <c>POST</c>
    /// (<c>application/x-www-form-urlencoded</c>), so an endpoint on another host must allow it with CORS. It must return
    /// JSON with the token in <c>token</c>, <c>access_token</c> or <c>jwt</c>.
    /// </summary>
    IJobMasterDashboardJwtFormAuthSelector WithTokenUrl(string tokenUrl);

    /// <summary>
    /// Sets the HTTP header that carries the token to the API. Defaults to <c>Authorization</c>.
    /// </summary>
    IJobMasterDashboardJwtFormAuthSelector WithHeaderName(string headerName);

    /// <summary>
    /// Sets the scheme written before the token. Defaults to <c>Bearer</c>.
    /// </summary>
    IJobMasterDashboardJwtFormAuthSelector WithScheme(string scheme);

    /// <summary>
    /// Adds a field to the login form. Fields are shown in the order you add them.
    /// </summary>
    /// <remarks>
    /// Only fields the user edits are sent to the token endpoint. A field left at its default value, including a hidden or
    /// disabled one, isn't sent.
    /// </remarks>
    /// <param name="id">The field's name in the form data sent to the token endpoint.</param>
    /// <param name="label">Label shown above the field.</param>
    /// <param name="type">The kind of field.</param>
    /// <param name="isRequired">Whether the user must fill it in.</param>
    /// <param name="defaultValue">Value the field starts with.</param>
    /// <param name="isDisabled">When <see langword="true"/> the field is shown but can't be edited.</param>
    IJobMasterDashboardJwtFormAuthSelector AddField(
        string id,
        string label,
        DashboardJwtFormFieldType type = DashboardJwtFormFieldType.Text,
        bool isRequired = true,
        string? defaultValue = null,
        bool isDisabled = false
    );
}
