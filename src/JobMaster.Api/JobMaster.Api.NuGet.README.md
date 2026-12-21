# JobMaster.Api

📚 [Documentation](https://docs.jobmaster.hugoj0s3.dev)

The `JobMaster.Api` package transforms your orchestrator into a manageable service. It provides RESTful endpoints to monitor and manage clusters, jobs, and workers.

## 📦 Installation & NuGet
```bash
dotnet add package JobMaster
dotnet add package JobMaster.Postgres   # or the provider of your master database
dotnet add package JobMaster.Api
```

## ⚙️ Base Configuration
The API serves the clusters registered in the app with `AddJobMasterCluster(...)`. An app that only hosts the API needs just each cluster's master connection, and starts the runtime like any other app. Call `app.MapJobMasterApi()` after building the app to map the routes.

Settings it doesn't set (timeout, time zone, ...) keep the values saved for the cluster. The one exception to watch: if the machine's time zone differs from the cluster's, set `IanaTimeZoneId(...)` to the cluster's zone, as on any other instance; otherwise startup fails and says which zone to set.

```csharp
builder.Services.AddJobMasterCluster("billing", c => c.UsePostgresForMaster(conn));

builder.Services.UseJobMasterApi(o =>
{
    o.BasePath = "/jm-api";      // Base route for all JobMaster endpoints
    o.RequireAuthentication = true; // Global toggle for security
    o.EnableSwagger = true;      // Enables isolated Swagger UI
    o.EnableLogging = true;      // Logs API requests to the Cluster Logger
});

var app = builder.Build();

// This maps the endpoints (e.g., /jm-api/billing/jobs)
app.MapJobMasterApi();

await app.Services.StartJobMasterRuntimeAsync();
```

## 📚 Full Documentation

- [API Configuration](https://docs.jobmaster.hugoj0s3.dev/docs/monitoring/api-configuration) — authentication, Swagger, logging, and full endpoint reference

---
**Main Project:** [JobMaster .Net](https://github.com/hugoj0s3/jobmaster-net)  
**License:** MIT