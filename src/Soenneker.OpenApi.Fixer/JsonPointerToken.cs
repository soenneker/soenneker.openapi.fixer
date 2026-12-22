using System;
using System.Buffers;
using System.Runtime.CompilerServices;

namespace Soenneker.OpenApi.Fixer;

internal static class JsonPointerToken
{
    internal static string Decode(ReadOnlySpan<char> token)
    {
        int first = token.IndexOf('~');
        if (first < 0 || first == token.Length - 1)
            return token.ToString();

        if (!token[(first + 1)..].Contains('~'))
        {
            if (token[first + 1] is not ('0' or '1'))
                return token.ToString();

            return string.Concat(token[..first], token[first + 1] == '0' ? "~" : "/", token[(first + 2)..]);
        }

        return DecodeMultiple(token);
    }

    private static string DecodeMultiple(ReadOnlySpan<char> token)
    {
        char[]? rented = null;
        Span<char> buffer = token.Length <= 512 ? stackalloc char[token.Length] : (rented = ArrayPool<char>.Shared.Rent(token.Length));
        try
        {
            int written = DecodeInto(token, buffer);
            return buffer[..written].ToString();
        }
        finally
        {
            if (rented is not null)
                ArrayPool<char>.Shared.Return(rented);
        }
    }

    // Decode each escape once so "~01" stays the literal "~1".
    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    private static int DecodeInto(ReadOnlySpan<char> input, Span<char> output)
    {
        int written = 0;
        for (int i = 0; i < input.Length; i++)
        {
            char c = input[i];
            if (c != '~' && input.Length - i >= 32)
            {
                int next = input[i..].IndexOf('~');
                int count = next < 0 ? input.Length - i : next;
                input.Slice(i, count).CopyTo(output[written..]);
                written += count;
                i += count - 1;
                continue;
            }

            if (c == '~' && i + 1 < input.Length && input[i + 1] is '0' or '1')
                c = input[++i] == '0' ? '~' : '/';

            output[written++] = c;
        }
        return written;
    }
}
