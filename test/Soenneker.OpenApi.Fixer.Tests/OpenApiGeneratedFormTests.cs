using Soenneker.Utils.Directory.Abstract;
using Soenneker.Utils.File.Abstract;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Text.Json.Nodes;
using Soenneker.OpenApi.Fixer.Abstract;
using Soenneker.Tests.HostedUnit;

namespace Soenneker.OpenApi.Fixer.Tests;

[ClassDataSource<Host>(Shared = SharedType.PerTestSession)]
public sealed class OpenApiGeneratedFormTests : HostedUnitTest
{
    private readonly IOpenApiFixer _fixer;
    public OpenApiGeneratedFormTests(Host host) : base(host) => _fixer = Resolve<IOpenApiFixer>(true);

    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async ValueTask Repairs_match_route_and_method_preserve_json_and_are_idempotent(bool projected, CancellationToken ct)
    {
        string root = Path.Combine(Path.GetTempPath(), System.Guid.NewGuid().ToString());
        await Resolve<IDirectoryUtil>(true).Create(root, cancellationToken: ct);
        try
        {
            await Resolve<IFileUtil>(true).Write(Path.Combine(root, "fixed.json"), """
            {"paths":{"/things/{id}":{"post":{"requestBody":{"content":{"application/x-www-form-urlencoded":{"schema":{"type":"object"},"encoding":{"data":{"style":"deepObject","explode":true}}}}}},"patch":{"requestBody":{"content":{"application/json":{"schema":{"type":"object"}}}}}}}}
            """, cancellationToken: ct);
            await Resolve<IFileUtil>(true).Write(Path.Combine(root, "kiota-lock.json"), """{"descriptionLocation":"fixed.json"}""", cancellationToken: ct);
            string source = """
            [GeneratedCode("Kiota", "1.0.0")]
            public class ItemRequestBuilder
            {
                public ItemRequestBuilder() : base(requestAdapter, "{+baseurl}/things/{thing%2Did}{?q}", pathParameters) { }
                public void Post() {
                    var requestInfo = new RequestInformation(Method.POST, UrlTemplate, PathParameters);
                    requestInfo.SetContentFromParsable(RequestAdapter, "application/x-www-form-urlencoded", body);
                    return requestInfo;
                }
                public void Patch() {
                    var requestInfo = new RequestInformation(Method.PATCH, UrlTemplate, PathParameters);
                    requestInfo.SetContentFromParsable(RequestAdapter, "application/json", body);
                    return requestInfo;
                }
            }
            """;
            if (projected)
            {
                string specPath = Path.Combine(root, "fixed.json");
                JsonNode spec = JsonNode.Parse(await Resolve<IFileUtil>(true).Read(specPath, cancellationToken: ct))!;
                JsonNode body = spec["paths"]!["/things/{id}"]!["post"]!["requestBody"]!;
                JsonNode form = body["content"]!["application/x-www-form-urlencoded"]!;
                body["x-client-original-form-content"] = form.DeepClone();
                body["content"] = new JsonObject { ["application/json"] = form.DeepClone() };
                await Resolve<IFileUtil>(true).Write(specPath, spec.ToJsonString(), cancellationToken: ct);
                source = source.Replace("application/x-www-form-urlencoded", "application/json");
            }
            string file = Path.Combine(root, "ItemRequestBuilder.cs");
            await Resolve<IFileUtil>(true).Write(file, source, cancellationToken: ct);
            await Resolve<IFileUtil>(true).Write(Path.Combine(root, "OtherRequestBuilder.cs"), source.Replace("/things/", "/other/"), cancellationToken: ct);
            await Resolve<IFileUtil>(true).Write(Path.Combine(root, "HandwrittenRequestBuilder.cs"), source.Replace("[GeneratedCode(\"Kiota\", \"1.0.0\")]", ""), cancellationToken: ct);
            await _fixer.SanitizeGeneratedEnumMembers(root, ct);
            string result = await Resolve<IFileUtil>(true).Read(file, cancellationToken: ct);
            await Assert.That(result).Contains("OpenApiFormSerializer.SetContent(requestInfo, body,");
            await Assert.That(result).Contains("deepObject");
            await Assert.That(result).Contains("SetContentFromParsable(RequestAdapter, \"application/json\", body)");
            await Assert.That(await Resolve<IFileUtil>(true).Read(Path.Combine(root, "OtherRequestBuilder.cs"), cancellationToken: ct)).IsEqualTo(source.Replace("/things/", "/other/"));
            await Assert.That((await Resolve<IFileUtil>(true).Read(Path.Combine(root, "HandwrittenRequestBuilder.cs"), cancellationToken: ct)).Contains("OpenApiFormSerializer")).IsFalse();
            await Assert.That(await Resolve<IFileUtil>(true).Exists(Path.Combine(root, "Serialization", "OpenApiFormSerializer.cs"), ct)).IsTrue();
            await _fixer.SanitizeGeneratedEnumMembers(root, ct);
            await Assert.That(await Resolve<IFileUtil>(true).Read(file, cancellationToken: ct)).IsEqualTo(result);
        }
        finally { await Resolve<IDirectoryUtil>(true).Delete(root); }
    }
}
