using Microsoft.Extensions.Logging;
using Microsoft.OpenApi;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Text.Json.Nodes;
using Soenneker.OpenApi.Fixer.Fixers.Abstract;

namespace Soenneker.OpenApi.Fixer.Fixers;

/// <summary>
/// Provides functionality to manage and fix OpenAPI schema references, including replacing, validating, and scrubbing broken references.
/// </summary>
/// <inheritdoc cref="IOpenApiReferenceFixer" />
public sealed class OpenApiReferenceFixer : IOpenApiReferenceFixer
{
    private readonly ILogger<OpenApiReferenceFixer> _logger;

    public OpenApiReferenceFixer(ILogger<OpenApiReferenceFixer> logger)
    {
        _logger = logger;
    }

    public void ReplaceAllRefs(OpenApiDocument document, string oldKey, string newKey)
    {
        UpdateAllReferences(document, new Dictionary<string, string>
        {
            [oldKey] = newKey
        });
    }

    public void UpdateAllReferences(OpenApiDocument doc, Dictionary<string, string> mapping)
    {
        if (mapping.Count == 0)
            return;

        var visited = new HashSet<IOpenApiSchema>();
        var replacementCount = 0;

        bool TryCreateReplacement(IOpenApiSchema? schema, out IOpenApiSchema replacement)
        {
            replacement = null!;

            if (schema is not OpenApiSchemaReference schemaRef)
                return false;
            if (!string.IsNullOrEmpty(schemaRef.Reference.ExternalResource))
                return false;

            string? referenceId = schemaRef.Reference.Id;
            if (!string.IsNullOrWhiteSpace(referenceId) && mapping.TryGetValue(referenceId, out string? newKey))
            {
                replacement = new OpenApiSchemaReference(newKey);
                return true;
            }

            string? referenceV3 = schemaRef.Reference.ReferenceV3;
            const string schemaPrefix = "#/components/schemas/";

            if (!string.IsNullOrWhiteSpace(referenceV3) && referenceV3.StartsWith(schemaPrefix, StringComparison.Ordinal) &&
                mapping.TryGetValue(referenceV3[schemaPrefix.Length..], out newKey))
            {
                replacement = new OpenApiSchemaReference(newKey);
                return true;
            }

            return false;
        }

        void PatchSchema(IOpenApiSchema? schema)
        {
            if (schema == null || !visited.Add(schema))
                return;

            if (schema.Properties != null)
            {
                foreach (KeyValuePair<string, IOpenApiSchema> kvp in schema.Properties.ToList())
                {
                    if (TryCreateReplacement(kvp.Value, out IOpenApiSchema replacement))
                    {
                        schema.Properties[kvp.Key] = replacement;
                        replacementCount++;
                    }
                    else
                    {
                        PatchSchema(kvp.Value);
                    }
                }
            }

            if (schema is not OpenApiSchema concreteSchema)
                return;

            if (concreteSchema.Discriminator?.Mapping != null)
            {
                foreach ((string mappingKey, OpenApiSchemaReference mappingReference) in concreteSchema.Discriminator.Mapping.ToList())
                {
                    if (TryCreateReplacement(mappingReference, out IOpenApiSchema replacement) && replacement is OpenApiSchemaReference replacementReference)
                    {
                        concreteSchema.Discriminator.Mapping[mappingKey] = replacementReference;
                        replacementCount++;
                    }
                }
            }

            if (concreteSchema.Items != null)
            {
                if (TryCreateReplacement(concreteSchema.Items, out IOpenApiSchema replacement))
                {
                    concreteSchema.Items = replacement;
                    replacementCount++;
                }
                else
                {
                    PatchSchema(concreteSchema.Items);
                }
            }

            if (concreteSchema.UnrecognizedKeywords is { Count: > 0 } keywords)
            {
                var schemaJson = new JsonObject();
                foreach (var entry in keywords)
                    schemaJson[entry.Key] = entry.Value?.DeepClone();
                var documentJson = new JsonObject { ["components"] = new JsonObject { ["schemas"] = new JsonObject { ["Root"] = schemaJson } } };
                OpenApiJsonSchemaWalker.Visit(documentJson, (child, _) =>
                {
                    if (child["$ref"] is not JsonValue value || !value.TryGetValue(out string? reference) ||
                        reference == null || !reference.StartsWith("#/components/schemas/", StringComparison.Ordinal)) return false;
                    string id = reference["#/components/schemas/".Length..].Replace("~1", "/", StringComparison.Ordinal).Replace("~0", "~", StringComparison.Ordinal);
                    if (!mapping.TryGetValue(id, out string? renamed)) return false;
                    child["$ref"] = "#/components/schemas/" + renamed.Replace("~", "~0", StringComparison.Ordinal).Replace("/", "~1", StringComparison.Ordinal);
                    replacementCount++;
                    return true;
                });
                foreach (var entry in schemaJson)
                    if (entry.Value is { } keyword)
                        keywords[entry.Key] = keyword.DeepClone();
            }

            IOpenApiSchema? PatchChild(IOpenApiSchema? child)
            {
                if (TryCreateReplacement(child, out IOpenApiSchema replacement))
                {
                    replacementCount++;
                    return replacement;
                }
                PatchSchema(child);
                return child;
            }
            void PatchMap(IDictionary<string, IOpenApiSchema>? children)
            {
                if (children == null) return;
                foreach (string key in children.Keys.ToList())
                    children[key] = PatchChild(children[key])!;
            }
            concreteSchema.Not = PatchChild(concreteSchema.Not);
            concreteSchema.Contains = PatchChild(concreteSchema.Contains);
            concreteSchema.PropertyNames = PatchChild(concreteSchema.PropertyNames);
            concreteSchema.UnevaluatedPropertiesSchema = PatchChild(concreteSchema.UnevaluatedPropertiesSchema);
            concreteSchema.If = PatchChild(concreteSchema.If);
            concreteSchema.Then = PatchChild(concreteSchema.Then);
            concreteSchema.Else = PatchChild(concreteSchema.Else);
            concreteSchema.ContentSchema = PatchChild(concreteSchema.ContentSchema);
            PatchMap(concreteSchema.PatternProperties);
            PatchMap(concreteSchema.DependentSchemas);
            PatchMap(concreteSchema.Definitions);

            if (concreteSchema.AllOf != null)
                PatchSchemaList(concreteSchema.AllOf);

            if (concreteSchema.AnyOf != null)
                PatchSchemaList(concreteSchema.AnyOf);

            if (concreteSchema.OneOf != null)
                PatchSchemaList(concreteSchema.OneOf);

            if (concreteSchema.AdditionalProperties != null)
            {
                if (TryCreateReplacement(concreteSchema.AdditionalProperties, out IOpenApiSchema replacement))
                {
                    concreteSchema.AdditionalProperties = replacement;
                    replacementCount++;
                }
                else
                {
                    PatchSchema(concreteSchema.AdditionalProperties);
                }
            }
        }

        void PatchSchemaList(IList<IOpenApiSchema> schemas)
        {
            for (var i = 0; i < schemas.Count; i++)
            {
                if (TryCreateReplacement(schemas[i], out IOpenApiSchema replacement))
                {
                    schemas[i] = replacement;
                    replacementCount++;
                }
                else
                {
                    PatchSchema(schemas[i]);
                }
            }
        }

        void PatchMediaContent(IDictionary<string, IOpenApiMediaType>? content)
        {
            if (content == null)
                return;

            foreach (IOpenApiMediaType mediaInterface in content.Values)
            {
                if (mediaInterface is not OpenApiMediaType media)
                    continue;

                if (TryCreateReplacement(media.Schema, out IOpenApiSchema replacement))
                {
                    media.Schema = replacement;
                    replacementCount++;
                }
                else
                {
                    PatchSchema(media.Schema);
                }
            }
        }

        void PatchParameter(IOpenApiParameter? parameter)
        {
            if (parameter is not OpenApiParameter concreteParam)
                return;

            if (TryCreateReplacement(concreteParam.Schema, out IOpenApiSchema replacement))
            {
                concreteParam.Schema = replacement;
                replacementCount++;
            }
            else
            {
                PatchSchema(concreteParam.Schema);
            }
            PatchMediaContent(concreteParam.Content);
        }

        if (doc.Components?.Schemas != null)
        {
            foreach (KeyValuePair<string, IOpenApiSchema> kvp in doc.Components.Schemas.ToList())
            {
                if (TryCreateReplacement(kvp.Value, out IOpenApiSchema replacement))
                {
                    doc.Components.Schemas[kvp.Key] = replacement;
                    replacementCount++;
                }
                else
                {
                    PatchSchema(kvp.Value);
                }
            }
        }

        var visitedPaths = new HashSet<IOpenApiPathItem>();
        void PatchPath(IOpenApiPathItem? pathItem)
        {
            if (pathItem == null || !visitedPaths.Add(pathItem))
                return;
            if (pathItem?.Parameters != null)
            {
                foreach (IOpenApiParameter parameter in pathItem.Parameters)
                {
                    PatchParameter(parameter);
                }
            }

            if (pathItem?.Operations == null)
                return;

            foreach (OpenApiOperation operation in pathItem.Operations.Values)
            {
                PatchMediaContent(operation.RequestBody?.Content);

                if (operation.Responses != null)
                {
                    foreach (IOpenApiResponse response in operation.Responses.Values)
                    {
                        PatchMediaContent(response?.Content);
                        if (response?.Headers != null)
                            foreach (IOpenApiHeader header in response.Headers.Values)
                                PatchHeader(header);
                    }
                }

                if (operation.Parameters != null)
                {
                    foreach (IOpenApiParameter parameter in operation.Parameters)
                    {
                        PatchParameter(parameter);
                    }
                }
                if (operation.Callbacks != null)
                    foreach (IOpenApiCallback callback in operation.Callbacks.Values)
                        PatchCallback(callback);
            }
        }

        void PatchCallback(IOpenApiCallback callback)
        {
            if (callback.PathItems != null)
                foreach (IOpenApiPathItem path in callback.PathItems.Values)
                    PatchPath(path);
        }

        if (doc.Paths != null)
            foreach (IOpenApiPathItem path in doc.Paths.Values)
                PatchPath(path);
        if (doc.Webhooks != null)
            foreach (IOpenApiPathItem path in doc.Webhooks.Values)
                PatchPath(path);
        if (doc.Components?.PathItems != null)
            foreach (IOpenApiPathItem path in doc.Components.PathItems.Values)
                PatchPath(path);
        if (doc.Components?.Callbacks != null)
            foreach (IOpenApiCallback callback in doc.Components.Callbacks.Values)
                PatchCallback(callback);

        if (doc.Components?.Parameters != null)
        {
            foreach (IOpenApiParameter parameter in doc.Components.Parameters.Values)
            {
                PatchParameter(parameter);
            }
        }

        if (doc.Components?.RequestBodies != null)
        {
            foreach (IOpenApiRequestBody requestBody in doc.Components.RequestBodies.Values)
            {
                PatchMediaContent(requestBody?.Content);
            }
        }

        if (doc.Components?.Responses != null)
        {
            foreach (IOpenApiResponse response in doc.Components.Responses.Values)
            {
                PatchMediaContent(response?.Content);
                if (response?.Headers != null)
                    foreach (IOpenApiHeader header in response.Headers.Values)
                        PatchHeader(header);
            }
        }

        void PatchHeader(IOpenApiHeader header)
        {
            if (header is not OpenApiHeader concreteHeader)
                return;

            if (TryCreateReplacement(concreteHeader.Schema, out IOpenApiSchema replacement))
            {
                concreteHeader.Schema = replacement;
                replacementCount++;
            }
            else
            {
                PatchSchema(concreteHeader.Schema);
            }
            PatchMediaContent(concreteHeader.Content);
        }

        if (doc.Components?.Headers != null)
            foreach (IOpenApiHeader header in doc.Components.Headers.Values)
                PatchHeader(header);

        _logger.LogVerbose("Updated {ReferenceCount} schema references across {MappingCount} schema renames.", replacementCount, mapping.Count);
    }

    public bool IsValidSchemaReference(OpenApiSchemaReference? reference, OpenApiDocument doc)
    {
        return reference != null && !string.IsNullOrWhiteSpace(reference.Reference.Id) &&
               doc.Components?.Schemas?.ContainsKey(reference.Reference.Id) == true;
    }

    public void ScrubBrokenRefs(IDictionary<string, IOpenApiMediaType>? contentDict, OpenApiDocument doc)
    {
        if (contentDict == null)
            return;

        // Nested references only produce verbose diagnostics. Direct references still produce warnings.
        HashSet<IOpenApiSchema>? visited = _logger.IsVerboseEnabled() ? new() : null;

        foreach ((string key, IOpenApiMediaType media) in contentDict)
        {
            IOpenApiSchema? schema = media.Schema;
            if (schema is OpenApiSchemaReference schemaRef && !IsValidSchemaReference(schemaRef, doc))
            {
                _logger.LogWarning("Unresolved schema reference '{RefId}' for media type '{MediaType}'", schemaRef.Reference.Id, key);
            }

            if (visited != null)
                ScrubAllRefs(schema, doc, visited);
        }
    }

    public void FixRefsPointingIntoPathsExamples(OpenApiDocument doc)
    {
        if (doc.Paths == null)
            return;

        // Ensure components/schemas exists
        doc.Components ??= new OpenApiComponents();
        doc.Components.Schemas ??= new Dictionary<string, IOpenApiSchema>();
        IDictionary<string, IOpenApiSchema>? comps = doc.Components.Schemas;

        // Create (or reuse) a generic placeholder schema
        const string placeholderName = "ExamplePayload";
        if (!comps.ContainsKey(placeholderName))
        {
            comps[placeholderName] = new OpenApiSchema
            {
                Type = JsonSchemaType.Object,
                Description = "Placeholder schema for path example refs"
            };
        }

        void FixMedia(OpenApiMediaType? media)
        {
            if (media?.Schema is OpenApiSchemaReference schemaRef)
            {
                string? refPath = schemaRef.Reference.ReferenceV3;
                if (!string.IsNullOrWhiteSpace(refPath) && refPath.StartsWith("#/paths/", StringComparison.OrdinalIgnoreCase))
                {
                    // Retarget to placeholder
                    media.Schema = new OpenApiSchemaReference(placeholderName);
                }
            }
        }

        foreach (var path in doc.Paths.Values)
        {
            if (path?.Operations == null)
                continue;
            foreach (OpenApiOperation op in path.Operations.Values)
            {
                // Request body
                if (op.RequestBody?.Content != null)
                {
                    foreach (OpenApiMediaType mt in op.RequestBody.Content.Values)
                        FixMedia(mt);
                }

                // Responses
                if (op.Responses != null)
                {
                    foreach (var resp in op.Responses.Values)
                    {
                        if (resp?.Content == null)
                            continue;
                        foreach (OpenApiMediaType mt in resp.Content.Values)
                            FixMedia(mt);
                    }
                }
            }
        }
    }

    public void ScrubAllRefs(IOpenApiSchema? schema, OpenApiDocument doc, HashSet<IOpenApiSchema> visited)
    {
        if (schema == null || !visited.Add(schema))
            return;

        if (schema is OpenApiSchemaReference schemaRef && !IsValidSchemaReference(schemaRef, doc))
        {
            _logger.LogVerbose("Unresolved schema reference '{RefId}' during reference scrubbing", schemaRef.Reference.Id);
        }

        if (schema.AllOf != null)
            foreach (IOpenApiSchema? s in schema.AllOf)
                ScrubAllRefs(s, doc, visited);

        if (schema.OneOf != null)
            foreach (IOpenApiSchema? s in schema.OneOf)
                ScrubAllRefs(s, doc, visited);

        if (schema.AnyOf != null)
            foreach (IOpenApiSchema? s in schema.AnyOf)
                ScrubAllRefs(s, doc, visited);

        if (schema.Properties != null)
            foreach (IOpenApiSchema? p in schema.Properties.Values)
                ScrubAllRefs(p, doc, visited);

        if (schema.Items != null)
            ScrubAllRefs(schema.Items, doc, visited);

        if (schema.AdditionalProperties != null)
            ScrubAllRefs(schema.AdditionalProperties, doc, visited);
    }

    public void ScrubComponentRefs(OpenApiDocument doc, CancellationToken cancellationToken)
    {
        HashSet<IOpenApiSchema>? visited = _logger.IsVerboseEnabled() ? new() : null;

        void PatchSchema(IOpenApiSchema? sch)
        {
            if (sch != null && visited != null)
            {
                ScrubAllRefs(sch, doc, visited);
            }
        }

        void PatchContent(IDictionary<string, IOpenApiMediaType>? content)
        {
            if (content == null)
                return;
            foreach (OpenApiMediaType media in content.Values)
            {
                PatchSchema(media.Schema);
            }
        }

        if (doc.Components == null)
            return;

        if (doc.Components.RequestBodies != null)
        {
            foreach (KeyValuePair<string, IOpenApiRequestBody> kv in doc.Components.RequestBodies)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (kv.Value?.Content != null)
                    PatchContent(kv.Value.Content);
            }
        }

        if (doc.Components.Responses != null)
        {
            foreach (KeyValuePair<string, IOpenApiResponse> kv in doc.Components.Responses)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (kv.Value?.Content != null)
                    PatchContent(kv.Value.Content);
            }
        }

        if (doc.Components?.Parameters != null)
        {
            foreach (KeyValuePair<string, IOpenApiParameter> kv in doc.Components.Parameters)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (kv.Value != null && kv.Value.Schema != null)
                    PatchSchema(kv.Value.Schema);
            }
        }

        if (doc.Components?.Headers != null)
        {
            foreach (KeyValuePair<string, IOpenApiHeader> kv in doc.Components.Headers)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (kv.Value != null && kv.Value.Schema != null)
                    PatchSchema(kv.Value.Schema);
            }
        }
    }
}
