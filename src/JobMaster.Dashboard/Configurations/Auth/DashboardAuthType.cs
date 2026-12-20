namespace JobMaster.Dashboard.Configuration;

/// <summary>The ways a user can sign in to the dashboard.</summary>
public enum DashboardAuthType
{
    /// <summary>An API key.</summary>
    ApiKey = 1,

    /// <summary>A username and password.</summary>
    UserPassword = 2,

    /// <summary>A JWT pasted by the user.</summary>
    SimpleJwt = 3,

    /// <summary>A form of your own, sent to a token endpoint that returns a JWT.</summary>
    JwtForm = 4,

    /// <summary>OAuth providers, such as GitHub or Google.</summary>
    OAuth = 5
}
