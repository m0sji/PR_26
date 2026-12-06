namespace MessageBroker.Core;

public static class Startup
{
    public static bool TryNewToken(string[] args, string tokensPath)
    {
        int index = Array.IndexOf(args, "--new-token");
        if (index < 0)
            return false;
        if (index + 2 >= args.Length)
        {
            Console.Error.WriteLine("usage: --new-token NAME topic1,topic2");
            return true;
        }
        string[] topics = args[index + 2].Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        string? topicError = topics.Select(Rules.TopicError).FirstOrDefault(error => error != null);
        if (topicError != null)
        {
            Console.Error.WriteLine(topicError);
            return true;
        }
        TokenEntry entry = Tokens.Add(tokensPath, args[index + 1], topics);
        Console.WriteLine($"new token for {entry.Name} ({string.Join(",", entry.Topics)}): {entry.Token}");
        Console.WriteLine($"saved in {Path.GetFullPath(tokensPath)}");
        return true;
    }

    public static void PrintStart(string kind, int port, BrokerState state)
    {
        Console.WriteLine($"{kind} broker on port {port}:");
        foreach (string address in CommandLine.LocalAddresses())
            Console.WriteLine($"  http://{address}:{port}");
        Console.WriteLine($"publishers ({state.Tokens.All.Count}):");
        foreach (TokenEntry entry in state.Tokens.All)
            Console.WriteLine($"  {entry.Name}: {string.Join(", ", entry.Topics)}");
        Console.WriteLine("topics:");
        foreach (TopicSize topic in state.Store.List())
            Console.WriteLine($"  {topic.Topic}: {topic.Size} messages");
    }
}
