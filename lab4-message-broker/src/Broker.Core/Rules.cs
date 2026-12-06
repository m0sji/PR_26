using System.Text.RegularExpressions;

namespace MessageBroker.Core;

public static partial class Rules
{
    public const int MaxBodyLength = 1000;

    [GeneratedRegex("^[a-z0-9_-]{1,32}$")]
    private static partial Regex TopicPattern();

    public static string? TopicError(string topic)
    {
        if (!TopicPattern().IsMatch(topic))
            return "bad topic: 1 to 32 characters, a-z 0-9 _ -";
        return null;
    }

    public static string? BodyError(string? body)
    {
        if (body == null)
            return "missing field body";
        if (body.Length == 0)
            return "body is empty";
        if (body.Length > MaxBodyLength)
            return $"body is longer than {MaxBodyLength} characters";
        return null;
    }
}
