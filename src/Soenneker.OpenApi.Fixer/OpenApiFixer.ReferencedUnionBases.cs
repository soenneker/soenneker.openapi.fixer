using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;

namespace Soenneker.OpenApi.Fixer;

public sealed partial class OpenApiFixer
{
    // Kiota treats an allOf reference as a base class, but a union has no concrete model to inherit.
    internal static bool NormalizeReferencedUnionBases(JsonNode root)
    {
        if (root["components"]?["schemas"] is not JsonObject schemas) return false;
        bool changed = false;
        int comparisons = 0;
        foreach (var (_, node) in schemas)
        {
            if (node is not JsonObject schema || schema["allOf"] is not JsonArray { Count: 1 or 2 } parts)
                continue;

            JsonObject? union = ResolveReference(parts[0]);
            JsonNode? inline = parts.Count == 2 ? parts[1] : null;
            if (union == null && parts.Count == 2)
            {
                union = ResolveReference(parts[1]);
                inline = parts[0];
            }
            if (union == null) continue;

            string keyword = union["oneOf"] != null ? "oneOf" : "anyOf";
            if (union[keyword] is not JsonArray { Count: > 1 } variants ||
                union.Any(p => p.Key != keyword && p.Key is not ("description" or "title" or "discriminator" or "x-client-original-discriminator")))
                continue;

            if (parts.Count == 2)
            {
                // A documented copy of the same union can introduce new component names.
                // Keep its descriptions only when every branch has the same constraints.
                comparisons = 128;
                if (schema.Count != 1 || inline is not JsonObject detail || detail[keyword] is not JsonArray alternatives ||
                    alternatives.Count != variants.Count || !variants.Zip(alternatives, Equivalent).All(equal => equal))
                    continue;

                schema.Remove("allOf");
                foreach (var (key, value) in detail)
                    schema[key] = value?.DeepClone();
            }
            else
            {
                // Distribute the common object fields without modifying the shared union or its members.
                if (schema["type"]?.StringOrNull() != "object" || schema["properties"] is not JsonObject ||
                    schema.Any(p => p.Key is not ("type" or "properties" or "required" or "allOf" or "title" or "description")) ||
                    !variants.All(v => ResolveReference(v)?["type"]?.StringOrNull() == "object"))
                    continue;

                var fields = new JsonObject();
                foreach (string key in new[] { "type", "properties", "required" })
                    if (schema.Remove(key, out JsonNode? value)) fields[key] = value;

                var choices = new JsonArray();
                foreach (JsonNode? variant in variants)
                    choices.Add((JsonNode)new JsonObject { ["allOf"] = new JsonArray(variant!.DeepClone(), fields.DeepClone()) });

                schema.Remove("allOf");
                schema[keyword] = choices;
            }
            changed = true;
        }
        return changed;

        JsonObject? ResolveReference(JsonNode? node)
        {
            const string prefix = "#/components/schemas/";
            return node is JsonObject { Count: 1 } obj && obj["$ref"]?.StringOrNull() is string id &&
                   id.StartsWith(prefix, StringComparison.Ordinal)
                ? schemas[JsonPointerToken.Decode(id.AsSpan(prefix.Length))] as JsonObject : null;
        }

        bool Equivalent(JsonNode? left, JsonNode? right) => SameSchema(left, right, 0);

        bool SameSchema(JsonNode? left, JsonNode? right, int depth)
        {
            if (JsonNode.DeepEquals(left, right)) return true;
            if (--comparisons < 0 || depth >= 16) return false;
            JsonObject? a = ResolveReference(left) ?? left as JsonObject;
            JsonObject? b = ResolveReference(right) ?? right as JsonObject;
            if (a == null || b == null) return false;

            foreach (string key in a.Select(p => p.Key).Union(b.Select(p => p.Key)))
            {
                if (key is "description" or "title" or "x-ms-enum") continue;
                if (!a.ContainsKey(key) || !b.ContainsKey(key)) return false;
                if (key == "properties" && a[key] is JsonObject first && b[key] is JsonObject second)
                {
                    if (first.Count != second.Count || !first.All(p => second.ContainsKey(p.Key) && SameSchema(p.Value, second[p.Key], depth + 1)))
                        return false;
                }
                else if (key == "items" ? !SameSchema(a[key], b[key], depth + 1) : !JsonNode.DeepEquals(a[key], b[key]))
                    return false;
            }
            return true;
        }
    }
}
