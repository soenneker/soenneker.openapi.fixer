using System.Text.Json.Nodes;

namespace Soenneker.OpenApi.Fixer;

internal static class OpenApiJsonValueExtensions
{
    internal static string? StringOrNull(this JsonNode node) =>
        node is JsonValue scalar && scalar.TryGetValue(out string? text) ? text : null;

    internal static bool? BooleanOrNull(this JsonNode node) =>
        node is JsonValue scalar && scalar.TryGetValue(out bool value) ? value : null;
}
