namespace PgBolt;

/// <summary>Identifies the assembly's JsonSerializerContext declaring the job argument types (§7).</summary>
/// <param name="contextType">Type deriving from <c>System.Text.Json.Serialization.JsonSerializerContext</c>.</param>
[AttributeUsage(AttributeTargets.Assembly)]
public sealed class PgBoltJsonContextAttribute(Type contextType) : Attribute
{
    /// <summary>The <c>JsonSerializerContext</c> type configured for this assembly.</summary>
    public Type ContextType { get; } = contextType;
}
