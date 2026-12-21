using System.Text.Json.Nodes;
using System.Text.Json.Serialization;

namespace Soenneker.OpenApi.Fixer;

[JsonSourceGenerationOptions(WriteIndented = true)]
[JsonSerializable(typeof(JsonNode))]
internal partial class OpenApiOutputContext : JsonSerializerContext;
