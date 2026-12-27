using System;
using System.Collections.Generic;
using System.Text.RegularExpressions;

namespace Soenneker.OpenApi.Fixer;

public sealed partial class OpenApiFixer
{
    [GeneratedRegex(@"(?m)^(?<prefix>[ \t]*public\s+[\w:.<>,?\[\]]+\s+)(?<name>[0-9]\w*)(?=\s*\{)")]
    private static partial Regex NumericPropertyDeclaration();

    [GeneratedRegex(@"(?<prefix>\{\s*""_(?<wire>\w+)""\s*,\s*n\s*=>\s*\{\s*)(?<name>[0-9]\w*)(?=\s*=)")]
    private static partial Regex NumericPropertyRead();

    [GeneratedRegex(@"(?<prefix>\bwriter\.Write\w+(?:<[^>\r\n]+>)?\(\s*""_(?<wire>\w+)""\s*,\s*)(?<name>[0-9]\w*)(?=\s*\))")]
    private static partial Regex NumericPropertyWrite();

    private static string RepairGeneratedNumericProperties(string source)
    {
        if (!NumericPropertyDeclaration().IsMatch(source)) return source;

        // Only repair references to invalid declarations. JSON keys and numeric literals must stay intact.
        var names = new Dictionary<string, string>(StringComparer.Ordinal);
        string Rename(Match match)
        {
            string name = match.Groups["name"].Value;
            if (match.Groups["wire"].Success && !name.Equals(match.Groups["wire"].Value, StringComparison.OrdinalIgnoreCase)) return match.Value;
            return names.TryGetValue(name, out string? replacement) ? match.Groups["prefix"].Value + replacement : match.Value;
        }

        foreach (Match match in NumericPropertyDeclaration().Matches(source))
        {
            string name = match.Groups["name"].Value;
            string replacement = "N" + name;
            while (Regex.IsMatch(source, @"\b" + replacement + @"\b"))
                replacement = "N" + replacement;
            names[name] = replacement;
        }

        source = NumericPropertyDeclaration().Replace(source, Rename);
        source = NumericPropertyRead().Replace(source, Rename);
        return NumericPropertyWrite().Replace(source, Rename);
    }
}
