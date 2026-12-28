using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Schema;
using System.Text.Json.Serialization.Metadata;
using PgBolt.Postgres.Storage;

namespace PgBolt.Postgres.Jobs;

/// <summary>Invokes a registered job executor with UTF-8 serialized arguments and execution context.</summary>
/// <param name="services">Scoped service provider for resolving dependencies.</param>
/// <param name="argsUtf8">UTF-8 encoded JSON job arguments.</param>
/// <param name="context">Current execution context.</param>
/// <param name="ct">Token for cancelling job execution.</param>
public delegate Task JobInvoker(IServiceProvider services, ReadOnlyMemory<byte> argsUtf8, JobContext context, CancellationToken ct);

/// <summary>Metadata and invocation delegate for a registered job executor.</summary>
/// <param name="Descriptor">Job descriptor metadata.</param>
/// <param name="ArgsType">Argument CLR type.</param>
/// <param name="JobType">Executor CLR type.</param>
/// <param name="ArgsTypeInfo">JSON serializer metadata for <paramref name="ArgsType"/>.</param>
/// <param name="Invoke">Compiled invocation delegate.</param>
public sealed record JobExecutorRegistration(
    JobDescriptor Descriptor, Type ArgsType, Type JobType, JsonTypeInfo ArgsTypeInfo, JobInvoker Invoke);

/// <summary>Job executors registered by generated PgBoltJobRegistry.Register methods (§7).</summary>
public sealed class JobRegistry
{
    private readonly Lock _gate = new();
    private readonly Dictionary<string, JobExecutorRegistration> _byName = new(StringComparer.Ordinal);
    private readonly Dictionary<string, JobExecutorRegistration> _byAlias = new(StringComparer.Ordinal);
    private volatile FrozenDictionary<string, JobExecutorRegistration>? _frozen;

    /// <summary>All registered job executors keyed by canonical job name.</summary>
    public IReadOnlyCollection<JobExecutorRegistration> All => _byName.Values;

    /// <summary>Looks up a job executor registration by canonical name or alias.</summary>
    /// <param name="name">Canonical job name or alias.</param>
    /// <param name="registration">Resolved registration when found.</param>
    /// <returns><see langword="true"/> if found; otherwise <see langword="false"/>.</returns>
    public bool TryGet(string name, [MaybeNullWhen(false)] out JobExecutorRegistration registration)
    {
        var map = _frozen;
        if (map is null)
        {
            lock (_gate)
            {
                if (_frozen is null)
                {
                    var combined = new Dictionary<string, JobExecutorRegistration>(_byName.Count + _byAlias.Count, StringComparer.Ordinal);
                    foreach (var kv in _byName)
                    {
                        combined[kv.Key] = kv.Value;
                    }

                    foreach (var kv in _byAlias)
                    {
                        combined.TryAdd(kv.Key, kv.Value);
                    }

                    _frozen = combined.ToFrozenDictionary(StringComparer.Ordinal);
                }

                map = _frozen;
            }
        }

        return map.TryGetValue(name, out registration);
    }

    /// <summary>Records for job_types. JsonSchemaExporter builds the argument schema from JsonTypeInfo (§7).</summary>
    public IReadOnlyList<JobTypeRecord> ToJobTypeRecords() =>
        _byName.Values
            .OrderBy(r => r.Descriptor.Name, StringComparer.Ordinal)
            .Select(r => new JobTypeRecord(
                r.Descriptor.Name,
                JsonSchemaExporter.GetJsonSchemaAsNode(r.ArgsTypeInfo).ToJsonString(),
                r.Descriptor.Queue,
                r.Descriptor.MaxAttempts,
                r.Descriptor.Priority,
                r.Descriptor.RetryDelaysSeconds))
            .ToList();

    /// <returns>True if added. False if an identical registration already exists.</returns>
    internal bool TryAdd(JobExecutorRegistration registration)
    {
        lock (_gate)
        {
            if (!_byName.TryGetValue(registration.Descriptor.Name, out var existing))
            {
                if (registration.Descriptor.Aliases is { Length: > 0 } aliases)
                {
                    foreach (var alias in aliases)
                    {
                        if (_byName.TryGetValue(alias, out var nameOwner) && nameOwner.JobType != registration.JobType)
                        {
                            throw new InvalidOperationException(
                                $"Job alias '{alias}' for '{registration.Descriptor.Name}' conflicts with job registered for {nameOwner.JobType.FullName}.");
                        }

                        if (_byAlias.TryGetValue(alias, out var aliasOwner)
                            && (aliasOwner.ArgsType != registration.ArgsType || aliasOwner.JobType != registration.JobType
                                || !aliasOwner.Descriptor.SameAs(registration.Descriptor)))
                        {
                            throw new InvalidOperationException(
                                $"Job alias '{alias}' is already registered with executor {aliasOwner.JobType.FullName}; " +
                                $"cannot register {registration.JobType.FullName}.");
                        }
                    }

                    foreach (var alias in aliases)
                    {
                        _byAlias[alias] = registration;
                    }
                }

                _byName.Add(registration.Descriptor.Name, registration);
                _frozen = null;
                return true;
            }

            if (existing.ArgsType == registration.ArgsType && existing.JobType == registration.JobType
                && existing.Descriptor.SameAs(registration.Descriptor))
            {
                return false;
            }

            throw new InvalidOperationException(
                $"Job '{registration.Descriptor.Name}' is already registered with executor {existing.JobType.FullName}; " +
                $"cannot register {registration.JobType.FullName}.");
        }
    }
}
