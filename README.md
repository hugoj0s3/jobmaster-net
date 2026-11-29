# <img src=".github/assets/logo.svg" width="52" valign="middle" /> JobMaster

**Distributed job orchestration engine for .NET. Built for horizontal scale, designed for resilience.**

[![NuGet (pre)](https://img.shields.io/nuget/vpre/JobMaster?label=JobMaster)](https://www.nuget.org/packages/JobMaster)
[![Unit Tests](https://github.com/hugoj0s3/jobmaster-net/actions/workflows/unit-tests.yml/badge.svg)](https://github.com/hugoj0s3/jobmaster-net/actions/workflows/unit-tests.yml)
[![Sponsor](https://img.shields.io/badge/Sponsor-%E2%9D%A4-red?logo=github)](https://github.com/sponsors/hugoj0s3)

📖 **[docs.jobmaster.hugoj0s3.dev](https://docs.jobmaster.hugoj0s3.dev)**

---

## Benchmarks

AWS `m6id` NVMe benchmarks — 5 bursts of 5,000 regular jobs (`300–750 ms` each, 25,000 total) across **40 workers** (`2 CPU / 4 GB` each, 30 slots per worker, real HTTP single-job scheduling, `0` lost / `0` duplicated):

| Backend | Scheduling | End-to-End | Backend CPU (used / limit) |
|---|---:|---:|---:|
| **RavenDB Hybrid** (`T=NATS, E=RavenDB`) | **23.2k jobs/sec** | 618 jobs/sec | DB 2.12 / 3 CPU (71%) + NATS 0.35 / 6 CPU (6%) |
| **RavenDB + NATS** (`T=NATS, E=NATS`) | **19.9k jobs/sec** | **630 jobs/sec** | DB 2.46 / 3 CPU (82%) + NATS 0.25 / 6 CPU (4%) |
| **RavenDB** (single DB)\* | 7.2k jobs/sec | 612 jobs/sec | **2.03 / 3 CPU (68%)** |
| **PostgreSQL** (single DB) | 5.8k jobs/sec | 628 jobs/sec | 4.05 / 6 CPU (67%) |
| **MySQL** (single DB) | 1.1k jobs/sec | 447 jobs/sec | 5.27 / 6 CPU (88%) |

*\*RavenDB Community Edition caps itself at 3 CPU cores (half the 6-CPU container limit given to PostgreSQL and MySQL) and still led single-DB burst scheduling. NATS JetStream works with any supported Master DB (PostgreSQL, MySQL, SQL Server, or RavenDB).*

On steady paced traffic (10 workers, PostgreSQL), JobMaster schedules at **29.2k jobs/sec** (`12 ms` p50).

- [Framework Comparison (JobMaster vs. TickerQ, Hangfire & Quartz.NET)](https://docs.jobmaster.hugoj0s3.dev/docs/benchmarks/frameworks-comparison)
- [JobMaster Storage & NATS Comparison](https://docs.jobmaster.hugoj0s3.dev/docs/benchmarks/jobmaster-storage-comparison)
- [Reproducible benchmark harness (`bg-scheduler-benchmark`)](https://github.com/hugoj0s3/bg-scheduler-benchmark)

---

## Quick Start

Standalone is the simplest way to run JobMaster. A single database connection handles coordination, job storage, and the transport layer — no additional brokers required.

### Register in Program.cs

```csharp
builder.Services.AddJobMasterCluster(config =>
{
    config.UseStandaloneCluster()
          .ClusterId("Local-Cluster-01")
          .UsePostgres("Host=localhost;Database=jobmaster_db;Username=postgres;Password=pwd")
          .AddWorker();
});

var app = builder.Build();

await app.Services.StartJobMasterRuntimeAsync();
```

### Implement a Job Handler

```csharp
public sealed class HelloJobHandler : IJobMasterHandler
{
    public async Task HandleAsync(JobContext job)
    {
        var name = job.MsgData.TryGetStringValue("Name") ?? "World";
        Console.WriteLine($"Hello {name}");
        await Task.CompletedTask;
    }
}
```

Handlers are resolved from the .NET DI container — inject your services (repositories, HTTP clients, etc.) directly into the constructor.

### Schedule a Job

`IJobMasterScheduler` is registered automatically. Inject it anywhere in your application.

```csharp
app.MapPost("/schedule-job", async (IJobMasterScheduler jobScheduler) =>
{
    var msg = WriteableMessageData.New().SetStringValue("Name", "John Doe");

    await jobScheduler.OnceNowAsync<HelloJobHandler>(msg);

    return Results.Accepted();
}).WithOpenApi();
```

---

## Core Concepts

JobMaster separates responsibilities into three layers:

- **Cluster Database (Master)** — source of truth. Stores jobs, coordinates agents, and persists configuration.
- **Agents (Transport Layer)** — ephemeral, high-speed buffers for in-flight jobs. Supports PostgreSQL, MySQL, SQL Server, and NATS JetStream.
- **Workers (Execution Layer)** — claim and execute jobs using atomic locks. Scale horizontally with zero downtime.

---

## Recurring Schedules

JobMaster supports recurrence expressions using the [NaturalCron](https://github.com/hugoj0s3/NaturalCron) library.

```csharp
// Fluent builder
var expression = NaturalCronBuilder.Every(1).Minutes().Build();
await jobScheduler.RecurringAsync<HelloJobHandler>(expression);

// Expression string
await jobScheduler.RecurringAsync<HelloJobHandler>(NaturalCronExprCompiler.TypeId, "every 1 minutes");
```

---

## Dashboard & API

JobMaster ships a browser-based dashboard and a REST API for monitoring clusters, jobs, workers, buckets, and agent connections in real time.

🚀 **[Live sandbox](https://sandbox.jobmaster.hugoj0s3.dev/jm-dashboard/?utm_source=github&utm_content=readme)** — sign in with GitHub and explore a realistic multi-cluster deployment.

```bash
dotnet add package JobMaster.Api
dotnet add package JobMaster.Dashboard
```

Both can run in a completely separate process from your workers — all they need is access to the master database.

---

## Documentation

Full documentation is available at **[docs.jobmaster.hugoj0s3.dev](https://docs.jobmaster.hugoj0s3.dev)**:

- [Getting Started](https://docs.jobmaster.hugoj0s3.dev/docs/getting-started)
- [Scheduling] (https://docs.jobmaster.hugoj0s3.dev/docs/scheduling/one-off-scheduling)
- [Architecture Overview](https://docs.jobmaster.hugoj0s3.dev/docs/core-concepts/architecture-overview)

---

## Roadmap

See [docs.jobmaster.hugoj0s3.dev/docs/roadmap](https://docs.jobmaster.hugoj0s3.dev/docs/roadmap).
