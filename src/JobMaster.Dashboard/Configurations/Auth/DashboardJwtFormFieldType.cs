namespace JobMaster.Dashboard.Configuration;

/// <summary>The kind of field in the JWT login form. See <see cref="IJobMasterDashboardJwtFormAuthSelector.AddField"/>.</summary>
public enum DashboardJwtFormFieldType
{
    /// <summary>Single-line text.</summary>
    Text = 1,

    /// <summary>Text that isn't shown while typing.</summary>
    Password = 2,

    /// <summary>An email address, checked by the browser.</summary>
    Email = 3,

    /// <summary>A number.</summary>
    Number = 4,

    /// <summary>An input the user can't see.</summary>
    Hidden = 5,

    /// <summary>Longer text. Currently shown as a single line.</summary>
    TextArea = 6,

    /// <summary>A checkbox. Whether it's ticked isn't sent to the token endpoint yet.</summary>
    Checkbox = 7

    // Future versions:
    // Select     = 8  — requires Options: string[] on JwtFormFieldConfig
    // Tel        = 9  — phone/MFA, niche
    // Otp        = 10 — digit-box rendering, non-trivial UI
    // FileUpload = 11 — certificate/key file upload, non-trivial handling
}
