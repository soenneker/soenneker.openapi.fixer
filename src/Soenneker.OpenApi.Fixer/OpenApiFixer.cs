using Microsoft.Extensions.Logging;
using Microsoft.OpenApi;
using Microsoft.OpenApi.Reader;
using Soenneker.Extensions.ValueTask;
using System;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Collections.Generic;
using System.IO;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.Extensions.Task;
using Soenneker.Utils.File.Abstract;
using Soenneker.OpenApi.Fixer.Fixers.Abstract;
using Soenneker.OpenApi.Fixer.Abstract;
using Soenneker.Utils.Directory.Abstract;
using Soenneker.Utils.MemoryStream.Abstract;

namespace Soenneker.OpenApi.Fixer;

public sealed partial class OpenApiFixer : IOpenApiFixer
{
    private static readonly string[] PathSections = ["paths", "webhooks"];
    private static readonly string[] HttpVerbs = ["get", "put", "post", "delete", "options", "head", "patch", "trace"];
    private static readonly string[] FormVerbs = ["post", "put", "patch", "delete", "get", "head", "options", "trace"];
    private static readonly string[] ServerVerbs = ["get", "post", "put", "patch", "delete", "head", "options", "trace"];
    private static readonly string[] ReferenceKeywords = ["$ref", "$dynamicRef", "$recursiveRef"];
    private static readonly string[] SchemaCompositions = ["allOf", "anyOf", "oneOf"];
    private static readonly string[] OneOfFirst = ["oneOf", "anyOf"];
    private static readonly string[] AnyOfFirst = ["anyOf", "oneOf"];

    private static string ReserveJsonSchemaName(JsonObject schemas, ref HashSet<string>? knownNames, string baseName, string suffix)
    {
        knownNames ??= new HashSet<string>(schemas.Select(p => p.Key), StringComparer.OrdinalIgnoreCase);
        string key = OpenApiNameNormalizer.ReserveComponentName(knownNames, baseName, suffix);
        knownNames.Add(key);
        return key;
    }

    private readonly ILogger<OpenApiFixer> _logger;

    private readonly IOpenApiDescriptionFixer _descriptionFixer;
    private readonly IOpenApiReferenceFixer _referenceFixer;
    private readonly IOpenApiNamingFixer _namingFixer;
    private readonly IOpenApiSchemaFixer _schemaFixer;
    private readonly IOpenApiInt32IdFixer _int32IdFixer;
    private readonly IOpenApiPreprocessingFixer _preprocessingFixer;
    private readonly IFileUtil _fileUtil;
    private readonly IDirectoryUtil _directoryUtil;
    private readonly IMemoryStreamUtil _memoryStreamUtil;

    public OpenApiFixer(ILogger<OpenApiFixer> logger, IOpenApiDescriptionFixer descriptionFixer,
        IOpenApiReferenceFixer referenceFixer, IOpenApiNamingFixer namingFixer, IOpenApiSchemaFixer schemaFixer,
        IOpenApiInt32IdFixer int32IdFixer, IOpenApiPreprocessingFixer preprocessingFixer, IFileUtil fileUtil,
        IDirectoryUtil directoryUtil, IMemoryStreamUtil memoryStreamUtil)
    {
        _logger = logger;
        _descriptionFixer = descriptionFixer;
        _referenceFixer = referenceFixer;
        _namingFixer = namingFixer;
        _schemaFixer = schemaFixer;
        _int32IdFixer = int32IdFixer;
        _preprocessingFixer = preprocessingFixer;
        _fileUtil = fileUtil;
        _directoryUtil = directoryUtil;
        _memoryStreamUtil = memoryStreamUtil;
    }

    public ValueTask Fix(string sourceFilePath, string targetFilePath, CancellationToken cancellationToken = default) =>
        Fix(sourceFilePath, targetFilePath, null, cancellationToken);

    private string Preprocess(string json, OpenApiFixerOptions? options, out JsonNode? parsed)
    {
        if (_preprocessingFixer is Fixers.OpenApiPreprocessingFixer concrete)
            return concrete.Fix(json, options, out parsed);

        parsed = null;
        return _preprocessingFixer.Fix(json, options);
    }

    public async ValueTask Fix(string sourceFilePath, string targetFilePath, OpenApiFixerOptions? options,
        CancellationToken cancellationToken = default)
    {
        options ??= new OpenApiFixerOptions();
        using IDisposable loggingScope = OpenApiFixerLogging.Begin(options.VerboseLogging);
        var stopwatch = Stopwatch.StartNew();
        try
        {
            sourceFilePath = Path.GetFullPath(sourceFilePath);
            targetFilePath = Path.GetFullPath(targetFilePath);
            using IDisposable? fileScope = _logger.BeginScope(new Dictionary<string, object>
            {
                ["SourceFilePath"] = sourceFilePath,
                ["TargetFilePath"] = targetFilePath
            });
            _logger.LogProgress("Starting OpenAPI fix: {SourceFilePath} -> {TargetFilePath} (verbose: {VerboseLogging})",
                sourceFilePath, targetFilePath, options.VerboseLogging);
            _logger.LogProgress("Reading and preprocessing OpenAPI source {SourceFilePath}", sourceFilePath);
            // STAGE 0: DOCUMENT LOADING & INITIAL PARSING
            await using MemoryStream pre = await PreprocessSpecFile(sourceFilePath, options, cancellationToken);
            OpenApiSpecVersion sourceSpecVersion = DetectSpecVersion(pre);
            _logger.LogProgress("Parsing OpenAPI source {SourceFilePath} as {SourceSpecVersion}", sourceFilePath, sourceSpecVersion);
            ReadResult read = await new OpenApiJsonReader().ReadAsync(pre, new Uri(Path.GetFullPath(sourceFilePath)),
                new OpenApiReaderSettings(), cancellationToken).NoSync();
            OpenApiDocument? document = read.Document;
            OpenApiDiagnostic? diagnostics = read.Diagnostic;

            if (diagnostics?.Errors?.Any() == true)
            {
                string msgs = string.Join("; ", diagnostics.Errors.Select(e => e.Message));
                _logger.LogWarning("OpenAPI parsing errors in {SourceFilePath}: {Messages}", sourceFilePath, msgs);
            }

            if (document is null)
                throw new InvalidOperationException($"Unable to load OpenAPI document from '{sourceFilePath}'.");

            NormalizeRequiredInfo(document);
            document.Paths ??= new OpenApiPaths();

            Dictionary<string, string> attachedWebhooks = AttachWebhooksToPaths(document!);

            // STAGE 1: IDENTIFIERS, NAMING, AND SECURITY
            _logger.LogProgress("Running initial cleanup on identifiers, paths, and security schemes... Source: {SourceFilePath}", sourceFilePath);
            _descriptionFixer.FixYamlUnsafeDescriptions(document!);
            _namingFixer.RenameConflictingPaths(document!);

            if (options.StripDateSuffixesFromGeneratedNames)
                _namingFixer.StripDateSuffixesFromGeneratedNames(document!);

            _namingFixer.RenameInvalidComponentSchemas(document!);

            _logger.LogVerbose("Normalizing operation IDs...");
            _namingFixer.NormalizeOperationIds(document!);

            _logger.LogVerbose("Ensuring unique operation IDs...");
            _namingFixer.EnsureUniqueOperationIds(document!);

            _logger.LogVerbose("Resolving collisions between operation IDs and schema names...");
            _namingFixer.ResolveSchemaOperationNameCollisions(document!);

            // STAGE 2: REFERENCE INTEGRITY & SCRUBBING
            _logger.LogProgress("Scrubbing all component references to fix broken links... Source: {SourceFilePath}", sourceFilePath);
            _referenceFixer.ScrubComponentRefs(document!, cancellationToken);

            // STAGE 3: STRUCTURAL TRANSFORMATIONS
            _logger.LogProgress("Performing major structural transformations (inlining, extraction)... Source: {SourceFilePath}", sourceFilePath);
            InlinePrimitiveComponents(document!);
            DisambiguateMultiContentRequestSchemas(document!);

            FixContentTypeWrapperCollisions(document!);

            EnsureInlineSchemaTypes(document!);
            ExtractInlineArrayItemSchemas(document!);
            ExtractInlineComponentContentSchemas(document!);
            _schemaFixer.NormalizeNullablePrimitiveCompositions(document!);
            ExtractInlineComposedSchemas(document!);
            ExtractInlineObjectPropertySchemas(document!);
            ExtractInlineSchemas(document!, cancellationToken);

            _logger.LogVerbose("Re-scrubbing references after extraction...");
            _referenceFixer.ScrubComponentRefs(document!, cancellationToken);

            // STAGE 4: DEEP SCHEMA NORMALIZATION & CLEANING
            _logger.LogProgress("Applying deep schema normalizations and cleaning... Source: {SourceFilePath}", sourceFilePath);

            RewriteCombinedUnionsAsIntersection(document);

            ApplySchemaNormalizations(document!, cancellationToken);
            RemoveDiscriminatorsFromNonObjectSchemas(document!);

            FixErrorMessageArrayCollision(document!);

            if (document!.Components?.Schemas != null)
            {
                foreach (IOpenApiSchema schema in document.Components.Schemas.Values)
                {
                    if (schema is OpenApiSchema concreteSchema)
                    {
                        _schemaFixer.DeepCleanSchema(concreteSchema, []);
                    }
                }
            }

            StripEmptyEnumBranches(document);

            _schemaFixer.FixInvalidDefaults(document);
            RemoveStringDefaultsFromUuidSchemas(document);

            FixAllInlineValueEnums(document);

            // Re-scrub references after extracting enum components
            _referenceFixer.ScrubComponentRefs(document, cancellationToken);

            // STAGE 5: FINAL CLEANUP
            _logger.LogProgress("Performing final cleanup of empty keys and invalid structures... Source: {SourceFilePath}", sourceFilePath);
            _schemaFixer.RemoveEmptyInlineSchemas(document);
            _schemaFixer.RemoveInvalidDefaults(document);

            // STAGE 6: FINAL VALIDATION AND CLEANUP
            _logger.LogProgress("Final validation and cleanup process started... Source: {SourceFilePath}", sourceFilePath);

            // Repair enum schema types while retaining extension payloads and inference provenance.
            FixBadEnums(document);

            // A discriminator cannot turn a scalar alternative into an object payload.
            RemoveDiscriminatorsFromNonObjectSchemas(document);

            // Fix properties declared as object that actually allOf an enum schema
            FixEnumAllOfObjectPropertyMismatch(document);

            // Discriminators are only valid for object polymorphism. Drop any carried by primitive convenience unions before further normalization.
            RemoveDiscriminatorsFromNonObjectSchemas(document);

            // Replace $refs that drill into #/paths/.../examples/... with component schema refs
            _referenceFixer.FixRefsPointingIntoPathsExamples(document);

            // Simplify only compositions whose constraints can be preserved.
            NormalizeNonObjectAllOfCompositions(document);
            InlineMapOnlySchemaReferences(document);
            FlattenObjectAllOfCompositions(document);
            RemoveMetadataOnlyAllOfBranches(document);
            FixEnumAllOfObjectPropertyMismatch(document);

            InlinePrimitivePropertyRefs(document);
            NormalizeNonObjectAllOfCompositions(document);
            EnsureInlineSchemaTypes(document!);
            ExtractInlineSchemasCore(document!, cancellationToken, false);
            ExtractInlineComponentContentSchemas(document!);
            ExtractInlineComposedSchemas(document!);
            ExtractInlineObjectPropertySchemas(document!);
            _schemaFixer.NormalizeNullablePrimitiveCompositions(document!);
            NormalizeSingletonStringConstsAsEnums(document!);
            ExtractInlineEnumSchemas(document!);
            RemoveMetadataOnlyAllOfBranches(document);
            EnsureNoNullSchemas(document);

            if (options.Int32IdTransform)
                _int32IdFixer.Transform(document);

            // Kiota (and some other generators) fail on duplicate branches in anyOf/oneOf/allOf (e.g. duplicated $ref entries).
            _schemaFixer.DeduplicateCompositionBranches(document);

            _schemaFixer.CleanDocumentForSerialization(document);
            StripEmptyPropertyNames(document);

            LogDanglingOrPrimitivePropertyRefs(document!);

            RemoveDiscriminatorsFromNonObjectSchemas(document);

            // Kiota can emit invalid assignments when string enum defaults use wire values that differ from generated member names.
            // Remove those defaults so generated C# compiles consistently.
            RemoveStringDefaultsFromEnumOrConstSchemas(document);

            PromoteNestedDiscriminatorUnions(document);

            // Keep branch properties on their object models. Adding them to union wrappers makes
            // Kiota serialize those properties as scalar alternatives instead of JSON object fields.
            FixErrorMessageArrayCollision(document);

            // Structural passes above can introduce new discriminators and operations after the earlier cleanup stages.
            // Repair the final document shape before strict validation of the serialized output.
            EnsureDiscriminatorRequiredEverywhere(document);
            EnsureValidResponses(document);

            // Final validation: ensure all schema names are valid
            _namingFixer.ValidateAndFixSchemaNames(document);

            DetachWebhooksFromPaths(document, attachedWebhooks);

            OpenApiSpecVersion outputSpecVersion = options.OutputSpecVersion ??
                (sourceSpecVersion == OpenApiSpecVersion.OpenApi2_0 ? OpenApiSpecVersion.OpenApi3_0 : sourceSpecVersion);
            _logger.LogProgress("Serializing OpenAPI source {SourceFilePath} to {TargetFilePath} as {OutputSpecVersion}",
                sourceFilePath, targetFilePath, outputSpecVersion);
            string json = await document.SerializeAsync(outputSpecVersion, OpenApiConstants.Json,
                cancellationToken: cancellationToken);

            // Fix JSON boolean values (convert Python-style True/False to JSON true/false)
            json = FixJsonBooleanValues(json);

            // The OpenAPI serializer can write decoded control characters back into string values.
            // Canonicalize once more before the JSON-based post-processing passes.
            json = Preprocess(json, options, out JsonNode? parsed);
            // Preserve the original text if no pass changes the document. Each pass observes
            // changes made by earlier passes without a serialization and parse between them.
            JsonNode root = parsed ?? JsonNode.Parse(json)!;
            bool changed = RestoreUnrecognizedSchemaKeywords(root);
            changed |= CollapseAnnotationOnlyAllOfWrappers(root);
            changed |= OpenApiJsonCompositionNormalizer.NormalizeCore(root);
            changed |= HoistNegationOnlyAllOfBranches(root);

            // Microsoft.OpenApi 3.10 preserves JSON Schema multi-type arrays. Kiota recursively treats unions with
            // multiple non-null types as polymorphic models, so express the same constraint as an explicit anyOf.
            changed |= NormalizeKiotaIncompatibleMultiTypesCore(root);
            if (options.FlattenCompatibleObjectAlternatives)
                changed |= ProjectCompatibleObjectAlternatives(root);
            changed |= NormalizeDisjointObjectArrayUnionsCore(root);
            changed |= NormalizeGeneratorUnionIntersectionsCore(root);
            changed |= NormalizeEquivalentArrayIntersectionsCore(root);
            changed |= PreserveGeneratorUnionBranchesCore(root);
            changed |= NormalizeExplicitFormMediaTypesCore(root);
            changed |= FlattenFixedDeepObjectForms(root);
            changed |= NormalizeKiotaQueryParametersCore(root);
            if (options.NormalizeIntegerRanges) changed |= NormalizeIntegerRangesCore(root);
            changed |= NormalizeKiotaResponseCompatibilityCore(root, options);
            changed |= CorrectKnownProviderOperationsCore(root);
            changed |= NormalizeMalformedDiscriminatorTagsCore(root);
            changed |= NormalizeNullableEnumValuesCore(root);
            changed |= NormalizeUnresolvedServerVariablesCore(root);
            if (options.ProjectDivergentSuccessResponses)
                changed |= ProjectDivergentSuccessResponsesCore(root);

            if (options.ReconcileSchemaExamples)
                changed |= ReconcileSchemaExamplesCore(root);

            // Add enum member names for symbol-only values so Kiota can generate valid identifiers directly from the fixed spec.
            changed |= InlineScalarReferencesCore(root);
            changed |= InjectKiotaEnumValueNamesCore(root);
            changed |= ShareEquivalentUnionReferencesCore(root);
            changed |= NormalizeNullableObjectUnionsCore(root);
            if (options.ProjectTaggedObjectUnions) changed |= ProjectTaggedObjectUnionsCore(root);
            if (options.ProjectComplexFormRequests) changed |= ProjectComplexFormRequestsCore(root);
            changed |= NormalizeClientSchemaCleanupCore(root, options);
            changed |= NormalizeReferencedUnionBases(root);

            string fullTargetPath = Path.GetFullPath(targetFilePath);
            string temporaryTargetPath = $"{fullTargetPath}.{Guid.NewGuid()}.tmp";

            try
            {
                _logger.LogProgress("Writing temporary OpenAPI output {TemporaryFilePath}", temporaryTargetPath);
                if (changed)
                {
                    await using FileStream output = _fileUtil.OpenWrite(temporaryTargetPath, log: false);
                    await JsonSerializer.SerializeAsync(output, root, OpenApiOutputContext.Default.JsonNode, cancellationToken);
                }
                else
                {
                    await _fileUtil.Write(temporaryTargetPath, json, log: false, cancellationToken: cancellationToken);
                }
                _logger.LogProgress("Validating temporary OpenAPI output {TemporaryFilePath}", temporaryTargetPath);
                await ReadAndValidateOpenApi(temporaryTargetPath, cancellationToken).NoSync();
                _logger.LogProgress("Validation succeeded; moving {TemporaryFilePath} to {TargetFilePath}", temporaryTargetPath, fullTargetPath);
                await _fileUtil.Move(temporaryTargetPath, fullTargetPath, log: false, cancellationToken).NoSync();
            }
            finally
            {
                await _fileUtil.TryDelete(temporaryTargetPath, log: false, CancellationToken.None).NoSync();
            }

            _logger.LogProgress("Cleaned OpenAPI spec saved to {TargetFilePath} from {SourceFilePath} in {ElapsedMilliseconds} ms",
                fullTargetPath, sourceFilePath, stopwatch.ElapsedMilliseconds);
        }
        catch (OperationCanceledException)
        {
            _logger.LogProgress("OpenAPI fix was canceled: {SourceFilePath} -> {TargetFilePath} after {ElapsedMilliseconds} ms",
                sourceFilePath, targetFilePath, stopwatch.ElapsedMilliseconds);
            throw;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Error during OpenAPI fix: {SourceFilePath} -> {TargetFilePath} after {ElapsedMilliseconds} ms",
                sourceFilePath, targetFilePath, stopwatch.ElapsedMilliseconds);
            throw;
        }
    }

    private void NormalizeRequiredInfo(OpenApiDocument document)
    {
        document.Info ??= new OpenApiInfo { Title = "OpenAPI", Version = "1.0.0" };

        if (document.Info.Contact is { Email: not null } contact && string.IsNullOrWhiteSpace(contact.Email))
            contact.Email = null;

        if (string.IsNullOrWhiteSpace(document.Info.Title))
        {
            document.Info.Title = "OpenAPI";
            _logger.LogVerbose("Injected fallback OpenAPI info title");
        }

        if (string.IsNullOrWhiteSpace(document.Info.Version))
        {
            document.Info.Version = "1.0.0";
            _logger.LogVerbose("Injected fallback OpenAPI info version");
        }
    }
}
