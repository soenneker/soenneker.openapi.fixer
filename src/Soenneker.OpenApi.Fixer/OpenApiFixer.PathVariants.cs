using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;

namespace Soenneker.OpenApi.Fixer;

public sealed partial class OpenApiFixer
{
    // Kiota uses a single indexer for /{id}, /{name} and /{id}.suffix under the same parent.
    private static bool PreserveKiotaPathVariants(JsonObject paths)
    {
        const string parameter = @"\{[^/{}]+\}";
        static string Signature(string path) =>
            Regex.Replace(Regex.Replace(path, parameter, "{}"), @"(?<=/)\{\}\.[^/{}]+(?=/|$)", "{}");

        var reserved = paths.Select(p => Signature(p.Key)).ToHashSet(StringComparer.OrdinalIgnoreCase);
        var groups = paths.Where(p => p.Key.Contains('{') && p.Value is JsonObject)
                          .GroupBy(p => Signature(p.Key), StringComparer.Ordinal)
                          .Where(g => g.Skip(1).Any()).ToArray();
        bool changed = false;
        foreach (var group in groups)
        {
            // Keep the normal merge for compatible paths exposing different verbs.
            if (!HttpVerbs.Any(verb => group.Count(p => p.Value![verb] != null) > 1))
                continue;

            foreach ((string path, JsonNode? node) in group)
            {
                JsonObject item = node!.AsObject();
                Match last = Regex.Matches(path, parameter)[^1];
                int segment = path.LastIndexOf('/', last.Index) + 1;
                string name = Regex.Replace(path[segment..].Split('/')[0], @"[^A-Za-z0-9]+", "-").Trim('-');
                string prefix = path[..segment] + "by-" + name;
                string tail = Regex.Replace(path[segment..], @"^(\{[^/{}]+\})\.[^/{}]+(?=/|$)", "$1");
                string alias = prefix + "/" + tail;
                for (int i = 2; !reserved.Add(Signature(alias)); i++)
                    alias = prefix + "-" + i + "/" + tail;

                paths.Remove(path);
                item["x-client-original-path"] ??= path;
                paths.Add(alias, item);
                changed = true;
            }
        }
        return changed;
    }
}
