using System.Security.Cryptography;
using System.Text.Json;

namespace MessageBroker.Core;

public sealed record TokenEntry(string Token, string Name, string[] Topics);

public enum AccessResult
{
    Allowed,
    NoToken,
    UnknownToken,
    TopicNotAllowed,
}

public sealed record Access(AccessResult Result, string Name, string Error);

public sealed class Tokens
{
    private const string Scheme = "Bearer ";
    private const int TokenBytes = 8;

    private readonly Dictionary<string, TokenEntry> _byToken;

    private Tokens(List<TokenEntry> entries)
    {
        _byToken = entries.ToDictionary(entry => entry.Token);
    }

    public IReadOnlyCollection<TokenEntry> All => _byToken.Values;

    public static Tokens Load(string path)
    {
        if (!File.Exists(path))
            return new Tokens(new List<TokenEntry>());
        return new Tokens(Read(path));
    }

    public Access Check(string? authorization, string topic)
    {
        if (authorization == null || !authorization.StartsWith(Scheme, StringComparison.OrdinalIgnoreCase))
            return new Access(AccessResult.NoToken, "", "no token: send Authorization: Bearer <token>");
        string token = authorization.Substring(Scheme.Length).Trim();
        if (!_byToken.TryGetValue(token, out TokenEntry? entry))
            return new Access(AccessResult.UnknownToken, "", "unknown token");
        if (!entry.Topics.Contains(topic))
            return new Access(AccessResult.TopicNotAllowed, entry.Name, $"{entry.Name} may not publish to {topic}");
        return new Access(AccessResult.Allowed, entry.Name, "");
    }

    public static TokenEntry Add(string path, string name, string[] topics)
    {
        List<TokenEntry> entries = File.Exists(path) ? Read(path) : new List<TokenEntry>();
        TokenEntry entry = new TokenEntry(Convert.ToHexString(RandomNumberGenerator.GetBytes(TokenBytes)).ToLower(), name, topics);
        entries.Add(entry);
        File.WriteAllText(path, JsonSerializer.Serialize(entries, Json.Indented));
        return entry;
    }

    private static List<TokenEntry> Read(string path)
    {
        return JsonSerializer.Deserialize<List<TokenEntry>>(File.ReadAllText(path), Json.Options) ?? new List<TokenEntry>();
    }
}
