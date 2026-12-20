> [!WARNING]
> **Experimental Alpha Release**
>
> This package is in an early stage and subject to significant changes before 1.0.
> Features and APIs may evolve, and stability is not guaranteed. Not recommended for production environments.

# JobMaster.Dashboard

📚 [Documentation](https://docs.jobmaster.hugoj0s3.dev)

A browser-based single-page application for monitoring and managing your JobMaster clusters. Served as embedded static assets directly from your ASP.NET Core application — no separate deployment required.

![JobMaster Dashboard](https://docs.jobmaster.hugoj0s3.dev/img/dashboard/dashboard-overview.png)

**🚀 Live demo:** [sandbox.jobmaster.hugoj0s3.dev](https://sandbox.jobmaster.hugoj0s3.dev) — sign in with GitHub and click around a realistic multi-cluster deployment before installing anything.

## 📦 Installation

```bash
dotnet add package JobMaster.Dashboard
```

> The dashboard connects to the **JobMaster API** over HTTP. If both live in the same process, also install `JobMaster.Api`. If the API is deployed separately, no additional package is needed.
>
> This version requires **JobMaster.Api 0.0.12** or later.

## ⚙️ Setup

```csharp
// 1. Register the cluster (master DB only — no workers required for the dashboard)
builder.Services.AddJobMasterCluster(config =>
{
    config.ClusterId("prod");
    config.UsePostgresForMaster("Host=db.internal;Database=jobmaster;Username=app;Password=...;");
});

// 2. Configure the API
builder.Services.UseJobMasterApi(o =>
{
    o.BasePath = "/jm-api";
    o.RequireAuthentication = true;
    o.EnableSwagger = true;
    o.IncludeClusterIdsInOpenApi();
    o.UseApiKeyAuth()
     .AddApiKey("dashboard", "secure-key-here");
});

// 3. Configure the Dashboard
builder.Services.AddJobMasterDashboard(dashboard =>
{
    dashboard.UseBasePath("/jm-dashboard");
    dashboard.UseApiUrl("/jm-api"); // the API's BasePath
    dashboard.FromOpenApiJson(); // auto-discovers clusters and auth from the API spec

    dashboard.ConfigureAuthRetention()
        .SetAuthRetentionType(DashboardAuthRetentionType.ServerSideInMemory);

    dashboard.AddPrimaryTheme(DashboardBuiltInTheme.JobMasterLight, "Light")
        .SetBorderRadii(box: "0.75rem", selector: "0.5rem");
});

var app = builder.Build();

// 4. Start the runtime and serve the dashboard
await app.Services.StartJobMasterRuntimeAsync();
app.MapJobMasterApi();
app.StartJobMasterDashboard();

app.Run();
```

## 🛡️ Authentication

Supports **API Key**, **Username & Password**, **Simple JWT** (paste token), **JWT Form** (login form → token endpoint), and **OAuth** (GitHub, Google, ...). Configure which providers appear in the sign-in UI:

```csharp
dashboard.ConfigApiKeyAuth().WithDisplayName("API Key");
dashboard.ConfigUserPasswordAuth().WithDisplayName("Username & Password");
dashboard.ConfigSimpleJwtAuth().WithDisplayName("Bearer Token");
```

Or let `FromOpenApiJson()` auto-discover providers from the API's OpenAPI spec.

## 🎨 Themes & Per-Cluster Visual Identity

Pin a distinct theme to each cluster so users instantly know which environment they are in:

```csharp
// Add each cluster before its theme: clusters that only come from FromOpenApiJson() can't have one.
dashboard.ConfigCluster("prod", "Production");
dashboard.ConfigCluster("qa", "QA");

dashboard.AddPrimaryTheme(DashboardBuiltInTheme.JobMasterLight, "Light");

dashboard.AddTheme(DashboardBuiltInTheme.Corporate, "Production")
    .DefaultForClusterId("prod");

dashboard.AddTheme(DashboardBuiltInTheme.Dark, "QA")
    .DefaultForClusterId("qa");
```

## 📚 Full Documentation

- [Dashboard Configuration](https://docs.jobmaster.hugoj0s3.dev/docs/monitoring/dashboard/configuration) — complete configuration reference
- [Live demo](https://sandbox.jobmaster.hugoj0s3.dev) — try every dashboard page on a realistic multi-cluster deployment

---
**Main Project:** [JobMaster .Net](https://github.com/hugoj0s3/jobmaster-net)  
**License:** MIT
