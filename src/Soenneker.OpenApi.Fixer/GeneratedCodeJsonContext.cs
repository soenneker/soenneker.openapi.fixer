using System.Text.Json.Serialization;

namespace Soenneker.OpenApi.Fixer;

[JsonSerializable(typeof(string))]
internal sealed partial class GeneratedCodeJsonContext : JsonSerializerContext;
