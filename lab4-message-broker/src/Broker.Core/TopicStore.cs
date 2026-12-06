namespace MessageBroker.Core;

public sealed class TopicStore
{
    private readonly object _lock = new object();
    private readonly Dictionary<string, List<Message>> _topics = new Dictionary<string, List<Message>>();
    private readonly Delivery _delivery;

    public TopicStore(Delivery delivery)
    {
        _delivery = delivery;
    }

    public Message Publish(string topic, string sender, string body)
    {
        lock (_lock)
        {
            if (!_topics.TryGetValue(topic, out List<Message>? messages))
            {
                messages = new List<Message>();
                _topics[topic] = messages;
            }
            Message message = new Message(LastId(topic) + 1, topic, sender, body, Now());
            messages.Add(message);
            _delivery.Enqueue(message);
            return message;
        }
    }

    public Subscriber Subscribe(string topic, string client)
    {
        lock (_lock)
            return _delivery.Add(topic, client, LastId(topic) + 1);
    }

    public List<TopicSize> List()
    {
        lock (_lock)
            return _topics.OrderBy(pair => pair.Key).Select(pair => new TopicSize(pair.Key, pair.Value.Count)).ToList();
    }

    private long LastId(string topic)
    {
        if (_topics.TryGetValue(topic, out List<Message>? messages) && messages.Count > 0)
            return messages[^1].Id;
        return 0;
    }

    private static DateTime Now()
    {
        DateTime now = DateTime.UtcNow;
        return new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerMillisecond, DateTimeKind.Utc);
    }
}
