using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Soenneker.OpenApi.Fixer.Fixers;

public sealed partial class OpenApiPreprocessingFixer
{
    private static Dictionary<string, string>? NormalizeSecuritySchemeNames(JsonObject document)
    {
        if (document["components"] is not JsonObject components || components["securitySchemes"] is not JsonObject schemes)
            return null;

        Dictionary<string, string>? renamed = null;
        var usedNames = new HashSet<string>(schemes.Select(entry => entry.Key), StringComparer.Ordinal);
        foreach (string key in usedNames.ToArray())
        {
            if (key.Length != 0 && key.All(c => char.IsAsciiLetterOrDigit(c) || c is '.' or '-' or '_'))
                continue;

            string candidate = Regex.Replace(key, "[^a-zA-Z0-9]+", " ");
            if (string.IsNullOrWhiteSpace(candidate))
                candidate = "SecurityScheme";
            string unique = OpenApiNameNormalizer.MakeUniqueIdentifier(candidate, usedNames);
            usedNames.Add(unique);
            (renamed ??= new(StringComparer.Ordinal)).Add(key, unique);
            schemes.Remove(key, out JsonNode? scheme);
            schemes.Add(unique, scheme);
        }

        if (renamed == null)
            return null;

        const string prefix = "#/components/securitySchemes/";
        foreach (JsonObject scheme in schemes.Select(entry => entry.Value).OfType<JsonObject>())
        {
            if (scheme["$ref"] is JsonValue value && value.TryGetValue(out string? reference) && reference.StartsWith(prefix, StringComparison.Ordinal))
            {
                string key = Uri.UnescapeDataString(reference[prefix.Length..]).Replace("~1", "/").Replace("~0", "~");
                if (renamed.TryGetValue(key, out string? name))
                    scheme["$ref"] = prefix + name;
            }
        }

        return renamed;
    }

    private static void RenameSecurityRequirements(JsonNode? security, Dictionary<string, string> renamed)
    {
        if (security is not JsonArray requirements)
            return;

        foreach (JsonObject requirement in requirements.OfType<JsonObject>())
        {
            foreach ((string oldName, string newName) in renamed)
            {
                if (requirement.Remove(oldName, out JsonNode? scopes))
                    requirement.Add(newName, scopes);
            }
        }
    }
}
