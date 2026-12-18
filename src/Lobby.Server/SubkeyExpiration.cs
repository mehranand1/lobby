using System.Buffers.Text;
using System.Text;

namespace Lobby.Server;

public sealed record SubkeyExpiration(string Key, IReadOnlyList<string> Fields)
{
    /// <summary>Parses the Redis subkey-expiration payload using its byte-length prefixes.</summary>
    /// <param name="payload">The Redis Pub/Sub message body.</param>
    /// <param name="notification">The membership key and expired fields when parsing succeeds.</param>
    /// <returns><see langword="true"/> if the payload has the expected format.</returns>
    public static bool TryParse(ReadOnlySpan<byte> payload, out SubkeyExpiration? notification)
    {
        notification = null;
        if (!TryReadPart(ref payload, out var key) || payload.IsEmpty || payload[0] != (byte)'|')
        {
            return false;
        }

        payload = payload[1..];
        var fields = new List<string>();
        while (true)
        {
            if (!TryReadPart(ref payload, out var field))
            {
                return false;
            }
            fields.Add(field);
            if (payload.IsEmpty)
            {
                notification = new SubkeyExpiration(key, fields);
                return true;
            }
            if (payload[0] != (byte)',')
            {
                return false;
            }
            payload = payload[1..];
        }
    }

    // Slice by byte count before decoding so embedded separators and multibyte text remain intact.
    private static bool TryReadPart(ref ReadOnlySpan<byte> payload, out string value)
    {
        value = string.Empty;
        var separator = payload.IndexOf((byte)':');
        if (separator <= 0 ||
            !Utf8Parser.TryParse(payload[..separator], out int length, out var consumed) ||
            consumed != separator || length < 0 || length > payload.Length - separator - 1)
        {
            return false;
        }
        payload = payload[(separator + 1)..];
        value = Encoding.UTF8.GetString(payload[..length]);
        payload = payload[length..];
        return true;
    }
}
