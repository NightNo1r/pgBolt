using System.Runtime.CompilerServices;
using System.Text.Json.Serialization;
using PgBolt;

[assembly: PgBoltJsonContext(typeof(PgBolt.Testing.Fakes.Tests.TestJsonContext))]

namespace PgBolt.Testing.Fakes.Tests;

[Job("send-email", Queue = "emails", MaxAttempts = 5, Priority = 3, RetryDelaysSeconds = [10, 30])]
public sealed record SendEmailArgs(string To, string Subject);

[Job("process-item", Queue = "work", MaxAttempts = 3)]
public sealed record ProcessItemArgs(int Index, string Value);

public sealed record PlainArgs(string Payload);

[JsonSerializable(typeof(SendEmailArgs))]
[JsonSerializable(typeof(ProcessItemArgs))]
[JsonSerializable(typeof(PlainArgs))]
public sealed partial class TestJsonContext : JsonSerializerContext;

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.SnakeCaseLower)]
[JsonSerializable(typeof(SendEmailArgs))]
public sealed partial class SnakeCaseTestJsonContext : JsonSerializerContext;

internal static class TestJobMetadataInit
{
    [ModuleInitializer]
    internal static void Register()
    {
        JobMetadataRegistry.Register(
            new JobDescriptor("send-email", "emails", MaxAttempts: 5, Priority: 3, RetryDelaysSeconds: [10, 30]),
            TestJsonContext.Default.SendEmailArgs);

        JobMetadataRegistry.Register(
            new JobDescriptor("process-item", "work", MaxAttempts: 3, Priority: 0, RetryDelaysSeconds: null),
            TestJsonContext.Default.ProcessItemArgs);
    }
}
