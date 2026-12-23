using Soenneker.Utils.Directory.Abstract;
using Soenneker.Utils.File.Abstract;
using System;
using System.IO;
using System.Linq;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.OpenApi.Fixer.Abstract;
using Soenneker.Tests.HostedUnit;

namespace Soenneker.OpenApi.Fixer.Tests;

[ClassDataSource<Host>(Shared = SharedType.PerTestSession)]
public sealed class OpenApiPremergeTests(Host host) : HostedUnitTest(host)
{
    [Test]
    public async ValueTask Fix_preserves_renamed_primitive_references_in_callbacks_and_headers(CancellationToken cancellationToken)
    {
        const string source = """
            {"openapi":"3.0.3","info":{"title":"Callbacks","version":"1"},"paths":{},"components":{
              "schemas":{"date_time":{"type":"string","format":"date-time","minLength":20}},
              "callbacks":{"event":{"{$request.body#/url}":{"post":{"requestBody":{"content":{"application/json":{"schema":{"type":"object","properties":{"created":{"$ref":"#/components/schemas/date_time"}}}}}},
                "responses":{"200":{"description":"OK","headers":{"created":{"schema":{"$ref":"#/components/schemas/date_time"}}}}}}}}}
            }}
            """;
        string directory = Path.Combine(Path.GetTempPath(), "fix-premerge-" + Guid.NewGuid().ToString("N"));
        await Resolve<IDirectoryUtil>(true).Create(directory, cancellationToken: cancellationToken);
        try
        {
            string path = Path.Combine(directory, "api.json");
            await Resolve<IFileUtil>(true).Write(path, source, cancellationToken: cancellationToken);
            await Resolve<IOpenApiFixer>(true).Fix(path, path, cancellationToken);
            JsonNode root = JsonNode.Parse(await Resolve<IFileUtil>(true).Read(path, cancellationToken: cancellationToken))!;
            JsonNode operation = root["components"]!["callbacks"]!["event"]!["{$request.body#/url}"]!["post"]!;
            foreach (JsonNode schema in new[] {
                         operation["requestBody"]!["content"]!["application/json"]!["schema"]!["properties"]!["created"]!,
                         operation["responses"]!["200"]!["headers"]!["created"]!["schema"]! })
            {
                string reference = schema["$ref"]!.GetValue<string>();
                await Assert.That(reference).IsEqualTo("#/components/schemas/DateTime");
                await Assert.That(root["components"]!["schemas"]!["DateTime"]!["minLength"]!.GetValue<int>()).IsEqualTo(20);
            }
        }
        finally { await Resolve<IDirectoryUtil>(true).Delete(directory); }
    }

    [Test]
    public async ValueTask Fix_bundles_only_referenced_local_schemas_and_preserves_cycles_and_examples(CancellationToken cancellationToken)
    {
        const string dependency = """
            {"components":{"schemas":{
              "Node":{"type":"object","properties":{"next":{"$ref":"#/components/schemas/Node"},"name":{"type":"string"}}},
              "Unused":{"type":"object","properties":{"unused":{"type":"string"}}}
            }}}
            """;
        const string source = """
            {"openapi":"3.0.3","info":{"title":"Dependencies","version":"1"},"paths":{},"components":{"schemas":{
              "external_Node":{"type":"object","properties":{"existing":{"type":"boolean"}}},
              "Container":{"type":"object","properties":{"node":{"$ref":"external.yml#/components/schemas/Node"}},"example":{"$ref":"literal-payload"}}
            }}}
            """;
        string directory = Path.Combine(Path.GetTempPath(), "fix-premerge-" + Guid.NewGuid().ToString("N"));
        await Resolve<IDirectoryUtil>(true).Create(directory, cancellationToken: cancellationToken);
        try
        {
            string path = Path.Combine(directory, "api.json");
            string dependencyPath = Path.Combine(directory, "external.yml");
            await Resolve<IFileUtil>(true).Write(path, source, cancellationToken: cancellationToken);
            await Resolve<IFileUtil>(true).Write(dependencyPath, dependency, cancellationToken: cancellationToken);
            await Resolve<IOpenApiFixer>(true).Fix(path, path, cancellationToken);
            JsonNode root = JsonNode.Parse(await Resolve<IFileUtil>(true).Read(path, cancellationToken: cancellationToken))!;
            JsonObject schemas = root["components"]!["schemas"]!.AsObject();
            string reference = schemas["Container"]!["properties"]!["node"]!["$ref"]!.GetValue<string>();
            await Assert.That(reference.StartsWith("#/components/schemas/", StringComparison.Ordinal)).IsTrue();
            JsonNode imported = schemas[reference.Split('/')[^1]]!;
            await Assert.That(imported["properties"]!["name"]).IsNotNull();
            await Assert.That(schemas["ExternalNode"]!["properties"]!["existing"]).IsNotNull();
            await Assert.That(imported["properties"]!["next"]!["$ref"]!.GetValue<string>()).IsEqualTo(reference);
            await Assert.That(schemas.Any(entry => entry.Key.Contains("Unused", StringComparison.Ordinal))).IsFalse();
            await Assert.That(schemas["Container"]!["example"]!["$ref"]!.GetValue<string>()).IsEqualTo("literal-payload");
            await Assert.That(await Resolve<IFileUtil>(true).Read(dependencyPath, cancellationToken: cancellationToken)).IsEqualTo(dependency);
        }
        finally { await Resolve<IDirectoryUtil>(true).Delete(directory); }
    }

    [Test]
    public async ValueTask Fix_rejects_missing_dependency_schema_without_replacing_output(CancellationToken cancellationToken)
    {
        string directory = Path.Combine(Path.GetTempPath(), "fix-premerge-" + Guid.NewGuid().ToString("N"));
        await Resolve<IDirectoryUtil>(true).Create(directory, cancellationToken: cancellationToken);
        try
        {
            string source = Path.Combine(directory, "api.json");
            string target = Path.Combine(directory, "fixed.json");
            await Resolve<IFileUtil>(true).Write(source, """
                {"openapi":"3.0.3","info":{"title":"Missing","version":"1"},"paths":{},
                 "components":{"schemas":{"Container":{"$ref":"external.json#/components/schemas/Missing"}}}}
                """, cancellationToken: cancellationToken);
            await Resolve<IFileUtil>(true).Write(Path.Combine(directory, "external.json"), """{"components":{"schemas":{}}}""", cancellationToken: cancellationToken);
            await Resolve<IFileUtil>(true).Write(target, "existing output", cancellationToken: cancellationToken);
            bool rejected = false;
            try { await Resolve<IOpenApiFixer>(true).Fix(source, target, cancellationToken); }
            catch (InvalidOperationException exception) { rejected = exception.Message.Contains("Unresolved schema reference", StringComparison.Ordinal); }
            await Assert.That(rejected).IsTrue();
            await Assert.That(await Resolve<IFileUtil>(true).Read(target, cancellationToken: cancellationToken)).IsEqualTo("existing output");
        }
        finally { await Resolve<IDirectoryUtil>(true).Delete(directory); }
    }
}
