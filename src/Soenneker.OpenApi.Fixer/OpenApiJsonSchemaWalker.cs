using System;
using System.Collections.Generic;
using System.Text.Json.Nodes;

namespace Soenneker.OpenApi.Fixer;

// Follow OpenAPI and JSON Schema structure, never arbitrary payloads. Map keys are user-defined:
// a property named "example", "type", or "x-value" is still a schema, not a keyword or extension.
internal static class OpenApiJsonSchemaWalker
{
    [ThreadStatic]
    private static Stack<(JsonObject Node, string? Name, string Kind)>? _spare;

    internal static bool Visit(JsonNode root, Func<JsonObject, string?, bool> visitor, Func<JsonObject, bool>? contentVisitor = null,
        bool normalizeBooleanSchemas = false, Func<JsonObject, string?, bool>? responseVisitor = null, bool deriveNames = false)
    {
        if (root is not JsonObject document)
            return false;

        // A visitor may recurse. Give nested visits their own stack and cap retained storage.
        var pending = _spare ?? new Stack<(JsonObject Node, string? Name, string Kind)>();
        _spare = null;
        try
        {
            return Traverse(document, visitor, contentVisitor, normalizeBooleanSchemas, responseVisitor, deriveNames, pending);
        }
        finally
        {
            pending.Clear();
            if (pending.Capacity <= 4096)
                _spare = pending;
        }
    }

    private static bool Traverse(JsonObject document, Func<JsonObject, string?, bool> visitor, Func<JsonObject, bool>? contentVisitor,
        bool normalizeBooleanSchemas, Func<JsonObject, string?, bool>? responseVisitor, bool deriveNames,
        Stack<(JsonObject Node, string? Name, string Kind)> pending)
    {
        bool changed = false;
        bool swagger = document.ContainsKey("swagger");

        AddMap(document["definitions"], "schema");
        AddMap(document["parameters"], "parameter");
        AddMap(document["responses"], "componentResponse");
        AddMap(document["paths"], "path", skipExtensions: true);
        AddMap(document["webhooks"], "path");

        if (document["components"] is JsonObject components)
        {
            AddMap(components["schemas"], "schema");
            AddMap(components["parameters"], "parameter");
            AddMap(components["headers"], "parameter");
            AddMap(components["responses"], "componentResponse");
            AddMap(components["requestBodies"], "body");
            AddMap(components["callbacks"], "callback");
            AddMap(components["pathItems"], "path");
            AddMap(components["mediaTypes"], "media");
        }

        while (pending.TryPop(out var entry))
        {
            (JsonObject node, string? name, string kind) = entry;
            switch (kind)
            {
                case "schema":
                    changed |= visitor(node, name);
                    AddSchemaChildren(node, name);
                    break;
                case "path":
                    AddArray(node["parameters"], "parameter");
                    for (int i = 0; i < node.Count; i++)
                    {
                        (string method, JsonNode? operation) = node.GetAt(i);
                        if (IsOperation(method))
                            Add(operation, "operation", name);
                    }
                    AddMap(node["additionalOperations"], "operation");
                    break;
                case "operation":
                    AddArray(node["parameters"], "parameter");
                    Add(node["requestBody"], "body", name);
                    AddMap(node["responses"], "response", skipExtensions: true);
                    AddMap(node["callbacks"], "callback");
                    break;
                case "callback":
                    for (int i = 0; i < node.Count; i++)
                    {
                        (string expression, JsonNode? path) = node.GetAt(i);
                        if (expression != "$ref" && !expression.StartsWith("x-", StringComparison.Ordinal))
                            Add(path, "path", name);
                    }
                    break;
                case "parameter":
                    name = node["name"] is JsonValue value && value.TryGetValue(out string? parameterName) ? parameterName : name;
                    if (swagger && node.ContainsKey("type"))
                    {
                        changed |= visitor(node, name);
                        AddSchemaChildren(node, name);
                    }
                    Add(node["schema"], "schema", name);
                    AddContent(node["content"]);
                    break;
                case "response":
                case "componentResponse":
                    if (kind == "response" && responseVisitor != null)
                        changed |= responseVisitor(node, name);
                    Add(node["schema"], "schema", name);
                    AddMap(node["headers"], "parameter");
                    AddContent(node["content"]);
                    break;
                case "body":
                    AddContent(node["content"]);
                    break;
                case "media":
                    Add(node["schema"], "schema", name);
                    Add(node["itemSchema"], "schema", name);
                    AddMap(node["encoding"], "encoding");
                    Add(node["itemEncoding"], "encoding", name);
                    AddArray(node["prefixEncoding"], "encoding");
                    break;
                case "encoding":
                    AddMap(node["headers"], "parameter");
                    AddMap(node["encoding"], "encoding");
                    break;
            }
        }

        return changed;

        void AddContent(JsonNode? node)
        {
            if (node is JsonObject content && contentVisitor != null)
                changed |= contentVisitor(content);
            AddMap(node, "media");
        }

        void Add(JsonNode? node, string kind, string? name)
        {
            // Microsoft.OpenApi 3.10 reads boolean schemas in collections as null, then
            // dereferences them while registering identifiers. Use equivalent object schemas.
            if (normalizeBooleanSchemas && kind == "schema" && node is JsonValue value && value.TryGetValue(out bool allowed))
            {
                JsonObject replacement = allowed ? new JsonObject() : new JsonObject { ["not"] = new JsonObject() };
                if (node.Parent is JsonArray array)
                    array[node.GetElementIndex()] = replacement;
                else if (node.Parent is JsonObject parent)
                    parent[node.GetPropertyName()] = replacement;
                node = replacement;
                changed = true;
            }
            if (node is JsonObject obj)
                pending.Push((obj, name, kind));
        }

        void AddMap(JsonNode? node, string kind, bool skipExtensions = false)
        {
            if (node is not JsonObject map)
                return;
            // Add may replace a boolean schema at the same index. It never changes map membership.
            for (int i = map.Count - 1; i >= 0; i--)
            {
                (string key, JsonNode? value) = map.GetAt(i);
                if (!skipExtensions || !key.StartsWith("x-", StringComparison.Ordinal))
                    Add(value, kind, key);
            }
        }

        void AddArray(JsonNode? node, string kind, string? name = null)
        {
            if (node is not JsonArray array)
                return;
            for (int i = array.Count - 1; i >= 0; i--)
                Add(array[i], kind, name);
        }

        void AddSchemaChildren(JsonObject schema, string? name)
        {
            for (int i = 0; i < schema.Count; i++)
            {
                (string key, JsonNode? child) = schema.GetAt(i);
                switch (key)
                {
                    case "properties":
                    case "patternProperties":
                    case "dependentSchemas":
                    case "$defs":
                    case "definitions":
                        AddMap(child, "schema");
                        break;
                    case "allOf":
                    case "anyOf":
                    case "oneOf":
                    case "prefixItems":
                        AddArray(child, "schema", name);
                        break;
                    case "items":
                        Add(child, "schema", deriveNames ? $"{name ?? "Item"}Item" : null);
                        AddArray(child, "schema", name);
                        break;
                    case "additionalProperties":
                        // This keyword already has native boolean support in the reader.
                        if (child is JsonObject)
                            Add(child, "schema", deriveNames ? $"{name ?? "AdditionalProperty"}AdditionalProperty" : null);
                        break;
                    case "additionalItems":
                    case "unevaluatedItems":
                    case "unevaluatedProperties":
                    case "propertyNames":
                    case "contains":
                    case "not":
                    case "if":
                    case "then":
                    case "else":
                    case "contentSchema":
                        Add(child, "schema", name);
                        break;
                }
            }
        }
    }

    internal static bool IsOperation(string key) =>
        key is "get" or "put" or "post" or "delete" or "options" or "head" or "patch" or "trace" or "query";
}
