namespace MessageBroker.Core;

public sealed record Message(long Id, string Topic, string Sender, string Body, DateTime Time);

public sealed record TopicSize(string Topic, long Size);
