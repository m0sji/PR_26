using System.Text.RegularExpressions;

namespace MessageBroker.Core;

public static partial class Rules
{
    public const int MaxBodyLength = 1000;
    public const int MaxSenderLength = 32;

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

    public static string? SenderError(string? sender)
    {
        if (sender == null)
            return "missing field sender";
        if (sender.Length == 0 || sender.Length > MaxSenderLength)
            return $"sender must have 1 to {MaxSenderLength} characters";
        return null;
    }
}
