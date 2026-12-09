using System;
using System.Collections.Generic;
using System.Reflection;
using System.Text.Json.Nodes;
using System.Threading.Tasks;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.OpenApi;
using Soenneker.OpenApi.Fixer.Fixers;
using System.Threading;

namespace Soenneker.OpenApi.Fixer.Tests;

public sealed class OpenApiRunnerRegressionTests
{
    [Test]
    public async ValueTask Invalid_security_scheme_names_preserve_authentication_requirements(CancellationToken cancellationToken)
    {
        const string source = """
            {"openapi":"3.1.0","info":{"title":"API","version":"1"},"components":{"securitySchemes":{
              "Scoped API/Key":{"type":"apiKey","name":"AccessKey","in":"header"},
              "ScopedApiKey":{"type":"http","scheme":"basic"},
              "alias":{"$ref":"#/components/securitySchemes/Scoped%20API~1Key"}
            }},"security":[{"Scoped API/Key":["read"],"ScopedApiKey":[]}],
            "paths":{"/items":{"get":{"security":[{"Scoped API/Key":[]}],"responses":{}}}},
            "webhooks":{"event":{"post":{"security":[{"Scoped API/Key":[]}],"responses":{}}}},
            "x-example":{"security":[{"Scoped API/Key":[]}]}}
            """;
        var fixer = new OpenApiPreprocessingFixer(NullLogger<OpenApiPreprocessingFixer>.Instance);
        string output = fixer.Fix(source);
        JsonNode document = JsonNode.Parse(output)!;
        JsonNode schemes = document["components"]!["securitySchemes"]!;
        await Assert.That(schemes["ScopedApiKey2"]!["name"]!.GetValue<string>()).IsEqualTo("AccessKey");
        await Assert.That(schemes["alias"]!["$ref"]!.GetValue<string>()).IsEqualTo("#/components/securitySchemes/ScopedApiKey2");
        await Assert.That(document["security"]![0]!["ScopedApiKey2"]![0]!.GetValue<string>()).IsEqualTo("read");
        await Assert.That(document["security"]![0]!["ScopedApiKey"] is JsonArray).IsTrue();
        await Assert.That(document["paths"]!["/items"]!["get"]!["security"]![0]!["ScopedApiKey2"] is JsonArray).IsTrue();
        await Assert.That(document["webhooks"]!["event"]!["post"]!["security"]![0]!["ScopedApiKey2"] is JsonArray).IsTrue();
        await Assert.That(document["x-example"]!["security"]![0]!["Scoped API/Key"] is JsonArray).IsTrue();
        await Assert.That(fixer.Fix(output)).IsEqualTo(output);
    }

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async ValueTask Recursive_array_components_keep_a_reference_at_the_cycle(bool mutual, CancellationToken cancellationToken)
    {
        var array = new OpenApiSchema { Type = JsonSchemaType.Array, Items = new OpenApiSchemaReference(mutual ? "Other" : "Recursive") };
        var document = new OpenApiDocument
        {
            Components = new OpenApiComponents { Schemas = new Dictionary<string, IOpenApiSchema>
            {
                ["Recursive"] = array,
                ["Other"] = new OpenApiSchema { Type = JsonSchemaType.Array, Items = new OpenApiSchemaReference("Recursive") },
                ["Text"] = new OpenApiSchema { Type = JsonSchemaType.String, MinLength = 3 },
                ["Model"] = new OpenApiSchema { Type = JsonSchemaType.Object, Properties = new Dictionary<string, IOpenApiSchema>
                {
                    ["first"] = new OpenApiSchemaReference("Recursive"),
                    ["second"] = new OpenApiSchemaReference("Recursive"),
                    ["text"] = new OpenApiSchemaReference("Text")
                } }
            } }
        };
        RunInlinePass(document);
        foreach (string name in new[] { "first", "second" })
        {
            IOpenApiSchema schema = document.Components.Schemas["Model"].Properties![name];
            int depth = 0;
            while (schema is OpenApiSchema { Items: not null } concrete && depth++ < 10)
                schema = concrete.Items;
            await Assert.That(schema is OpenApiSchemaReference).IsTrue();
            await Assert.That(depth < 10).IsTrue();
        }
        await Assert.That(document.Components.Schemas["Model"].Properties!["text"].MinLength).IsEqualTo(3);
    }

    [Test]
    public async ValueTask Cyclic_component_aliases_do_not_loop_during_primitive_resolution(CancellationToken cancellationToken)
    {
        var document = new OpenApiDocument { Components = new OpenApiComponents { Schemas = new Dictionary<string, IOpenApiSchema>
        {
            ["First"] = new OpenApiSchemaReference("Second"),
            ["Second"] = new OpenApiSchemaReference("First")
        } } };
        RunInlinePass(document);
        await Assert.That(document.Components.Schemas["First"] is OpenApiSchemaReference).IsTrue();
    }

    private static void RunInlinePass(OpenApiDocument document) => typeof(OpenApiFixer)
        .GetMethod("InlinePrimitivePropertyRefs", BindingFlags.Static | BindingFlags.NonPublic)!.Invoke(null, [document]);

    [Test]
    public async ValueTask Preprocessing_repairs_publisher_schema_shapes_without_modifying_example_payloads(CancellationToken cancellationToken)
    {
        const string source = """
            {"openapi":"3.0.3","info":{"title":"API","version":"1"},"paths":{},"components":{"schemas":{
              "Ids":{"type":"array","items":[{"type":"string"}]},
              "Value":{"type":["string","number","null"],"examples":{"type":["literal"],"items":[1]}},
              "Constrained":{"type":["string","number"],"allOf":{"maxLength":3},"anyOf":[{"enum":["a",1]}]}
            }}}
            """;
        var fixer = new OpenApiPreprocessingFixer(NullLogger<OpenApiPreprocessingFixer>.Instance);
        JsonNode root = JsonNode.Parse(fixer.Fix(source))!;
        JsonNode schemas = root["components"]!["schemas"]!;
        await Assert.That(schemas["Ids"]!["items"]!["type"]!.GetValue<string>()).IsEqualTo("string");
        await Assert.That(schemas["Value"]!["anyOf"]!.AsArray().Count).IsEqualTo(3);
        await Assert.That(schemas["Value"]!["examples"]![0]!["type"]![0]!.GetValue<string>()).IsEqualTo("literal");
        await Assert.That(schemas["Constrained"]!["allOf"]![0]!["maxLength"]!.GetValue<int>()).IsEqualTo(3);
        await Assert.That(schemas["Constrained"]!["allOf"]![1]!["anyOf"]!.AsArray().Count).IsEqualTo(2);
        await Assert.That(schemas["Constrained"]!["anyOf"]![0]!["enum"]!.AsArray().Count).IsEqualTo(2);
    }
}
