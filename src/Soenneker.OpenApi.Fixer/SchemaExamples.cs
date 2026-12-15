using Microsoft.OpenApi;
using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;

namespace Soenneker.OpenApi.Fixer;

internal static class SchemaExamples
{
    // A process-local key avoids treating any vendor extension in the input as an example.
    internal static readonly string LegacyKey = $"x-fixer-example-{Guid.NewGuid():N}";

    internal static void Merge(OpenApiSchema target, OpenApiSchema source)
    {
        target.Examples ??= source.Examples is { } examples ? [.. examples] : null;
        if (source.Extensions?.TryGetValue(LegacyKey, out IOpenApiExtension? example) == true)
        {
            target.Extensions ??= new Dictionary<string, IOpenApiExtension>();
            target.Extensions.TryAdd(LegacyKey, example);
        }
    }

    internal static void Sanitize(OpenApiSchema schema)
    {
        if (schema.Extensions?.TryGetValue(LegacyKey, out IOpenApiExtension? extension) == true &&
            extension is JsonNodeExtension { Node: { } legacy })
        {
            if (Clean(legacy, schema.Type) is not { } cleaned)
                schema.Extensions.Remove(LegacyKey);
            else if (cleaned != legacy)
                schema.Extensions[LegacyKey] = new JsonNodeExtension(cleaned);
        }

        if (schema.Examples is not { Count: > 0 } examples)
            return;

        var result = new List<JsonNode>(examples.Count);
        foreach (JsonNode example in examples)
            if (Clean(example, schema.Type) is { } candidate)
                result.Add(candidate);

        schema.Examples = result.Count > 0 ? result : null;
    }

    private static JsonNode? Clean(JsonNode example, JsonSchemaType? type)
    {
        if (example is JsonArray { Count: > 0 } array && type.HasValue && !type.Value.HasFlag(JsonSchemaType.Array))
        {
            if ((type & ~JsonSchemaType.Null) != JsonSchemaType.String || array[0] is not JsonValue first || !first.TryGetValue<string>(out _))
                return null;

            example = first.DeepClone();
        }

        return example is JsonValue value && value.TryGetValue(out string? text) && text?.Length > 5_000 ? null : example;
    }
}
