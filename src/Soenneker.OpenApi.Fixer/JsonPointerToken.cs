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

    [MethodImpl(MethodImplOptions.AggressiveOptimization)]
    internal static string Append(string prefix, string name)
    {
        ReadOnlySpan<char> token = name;
        int first = token.IndexOfAny('~', '/');
        if (first < 0)
            return prefix + name;

        ReadOnlySpan<char> tail = token[(first + 1)..];
        int extra = tail.Count('~') + tail.Count('/');
        if (extra == 0)
            return string.Concat(prefix, token[..first], token[first] == '~' ? "~0" : "~1", tail);

        int length = checked(prefix.Length + name.Length + extra + 1);
        return string.Create(length, (prefix, name, first), Write);

        [MethodImpl(MethodImplOptions.AggressiveOptimization)]
        static void Write(Span<char> output, (string prefix, string name, int first) state)
        {
            state.prefix.CopyTo(output);
            Span<char> target = output[state.prefix.Length..];
            ReadOnlySpan<char> source = state.name;
            source[..state.first].CopyTo(target);
            int written = state.first;
            for (int i = state.first; i < source.Length; i++)
            {
                char c = source[i];
                if (c is '~' or '/')
                {
                    target[written++] = '~';
                    c = c == '~' ? '0' : '1';
                }
                else if (source.Length - i >= 32)
                {
                    int next = source[i..].IndexOfAny('~', '/');
                    int count = next < 0 ? source.Length - i : next;
                    source.Slice(i, count).CopyTo(target[written..]);
                    written += count;
                    i += count - 1;
                    continue;
                }

                target[written++] = c;
            }
        }
    }
}
