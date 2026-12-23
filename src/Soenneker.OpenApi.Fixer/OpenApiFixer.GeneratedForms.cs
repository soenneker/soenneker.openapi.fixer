using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;

namespace Soenneker.OpenApi.Fixer;

public sealed partial class OpenApiFixer
{
    private async ValueTask RepairGeneratedFormSerialization(string root, CancellationToken ct)
    {
        string lockPath = Path.Combine(root, "kiota-lock.json");
        if (!await _fileUtil.Exists(lockPath, ct)) return;
        JsonNode? configuration = JsonNode.Parse(await _fileUtil.Read(lockPath, cancellationToken: ct));
        string? location = configuration?["descriptionLocation"]?.GetValue<string>();
        if (string.IsNullOrWhiteSpace(location)) return;
        string path;
        if (Uri.TryCreate(location, UriKind.Absolute, out Uri? uri))
        {
            if (!uri.IsFile) return;
            path = uri.LocalPath;
        }
        else path = Path.GetFullPath(Path.Combine(root, location));
        if (!await _fileUtil.Exists(path, ct) || Path.GetExtension(path).Equals(".yaml", StringComparison.OrdinalIgnoreCase) || Path.GetExtension(path).Equals(".yml", StringComparison.OrdinalIgnoreCase)) return;
        JsonNode document = JsonNode.Parse(await _fileUtil.Read(path, cancellationToken: ct))!;
        if (document["paths"] is not JsonObject paths) return;
        var operations = new Dictionary<string, Dictionary<string, (string Rules, bool Projected)>>(StringComparer.Ordinal);
        var scalarForms = new HashSet<string>(StringComparer.Ordinal);
        foreach ((string route, JsonNode? item) in paths)
        {
            if (ResolveFormNode(document, item) is not JsonObject pathItem) continue;
            foreach (string method in HttpVerbs)
            {
                if (pathItem[method] is not JsonObject operation) continue;
                JsonObject? body = ResolveFormNode(document, operation["requestBody"]);
                bool projected = body?["x-client-original-form-content"] is JsonObject;
                if ((body?["x-client-original-form-content"] ?? body?["content"]?["application/x-www-form-urlencoded"]) is not JsonObject media) continue;
                var rules = media["encoding"] as JsonObject ?? new JsonObject();
                // Only style-based form encodings are handled; other content representations remain on their original path.
                if (rules.Any(r => r.Value is not JsonObject rule || rule["contentType"] != null || rule["headers"] != null ||
                    rule["style"] != null && rule["style"]!.ToString() is not ("form" or "deepObject" or "spaceDelimited" or "pipeDelimited"))) continue;
                string signature = FormRouteSignature(route);
                if (ResolveFormNode(document, media["schema"])?["type"]?.StringOrNull() == "string")
                    scalarForms.Add(signature + "|" + method.ToUpperInvariant());
                if (!operations.TryGetValue(signature, out Dictionary<string, (string Rules, bool Projected)>? methods)) operations[signature] = methods = new(StringComparer.Ordinal);
                methods[method.ToUpperInvariant()] = (rules.ToJsonString(), projected);
            }
        }
        if (operations.Count == 0) return;
        var changed = new Dictionary<string, string>(StringComparer.Ordinal);
        bool used = false;
        foreach (string file in Directory.EnumerateFiles(root, "*RequestBuilder.cs", SearchOption.AllDirectories))
        {
            ct.ThrowIfCancellationRequested();
            string source = await _fileUtil.Read(file, cancellationToken: ct);
            if (!source.Contains("GeneratedCode(\"Kiota\"", StringComparison.Ordinal)) continue;
            Match template = Regex.Match(source, "base\\(requestAdapter, \"\\{\\+baseurl\\}(?<path>[^\"]*)\"");
            if (!template.Success) continue;
            string route = template.Groups["path"].Value;
            int query = route.IndexOf("{?", StringComparison.Ordinal);
            if (query >= 0) route = route[..query];
            if (!operations.TryGetValue(FormRouteSignature(route), out Dictionary<string, (string Rules, bool Projected)>? methods)) continue;
            string repaired = Regex.Replace(source,
                @"(?<prefix>var requestInfo = new RequestInformation\(Method\.(?<method>\w+),[^;]+;(?:(?!return requestInfo;)[\s\S])*?)(?:requestInfo\.SetContentFrom(?<writer>Parsable|Scalar)\(RequestAdapter, ""(?<media>application/(?:x-www-form-urlencoded|json)|text/plain)"", body\);|global::Soenneker\.OpenApi\.Generated\.OpenApiFormSerializer\.SetContent\(requestInfo, body, ""(?:[^""\\]|\\.)*""\);)",
                match =>
                {
                    if (match.Groups["writer"].Value == "Scalar" && !scalarForms.Contains(FormRouteSignature(route) + "|" + match.Groups["method"].Value)) return match.Value;
                    if (!methods.TryGetValue(match.Groups["method"].Value, out var formConfiguration) ||
                        match.Groups["media"].Value is "application/json" or "text/plain" && !formConfiguration.Projected) return match.Value;
                    string rules = formConfiguration.Rules;
                    used = true;
                    string literal = "\"" + rules.Replace("\\", "\\\\").Replace("\"", "\\\"").Replace("\r", "\\r").Replace("\n", "\\n") + "\"";
                    return match.Groups["prefix"].Value + "global::Soenneker.OpenApi.Generated.OpenApiFormSerializer.SetContent(requestInfo, body, " + literal + ");";
                });
            if (repaired != source) changed[file] = repaired;
        }
        if (!used) return;
        string output = Path.Combine(root, "Serialization", "OpenApiFormSerializer.cs");
        using Stream resource = typeof(OpenApiFixer).Assembly.GetManifestResourceStream("Soenneker.OpenApi.Fixer.Resources.OpenApiFormSerializer.cs.txt")
            ?? throw new InvalidOperationException("Missing generic form serializer source resource.");
        using var reader = new StreamReader(resource);
        string content = await reader.ReadToEndAsync(ct);
        if (await _fileUtil.Exists(output, ct) && !(await _fileUtil.Read(output, cancellationToken: ct)).StartsWith("// <auto-generated/>", StringComparison.Ordinal))
            throw new InvalidOperationException("Refusing to replace a user-authored form serializer.");
        await _directoryUtil.Create(Path.GetDirectoryName(output)!, cancellationToken: ct);
        if (!await _fileUtil.Exists(output, ct) || await _fileUtil.Read(output, cancellationToken: ct) != content) await _fileUtil.Write(output, content, cancellationToken: ct);
        foreach ((string file, string source) in changed) await _fileUtil.Write(file, source, cancellationToken: ct);
    }

    private static string FormRouteSignature(string route) => Regex.Replace(Uri.UnescapeDataString(route), @"\{[^}]+\}", "{}");
}
