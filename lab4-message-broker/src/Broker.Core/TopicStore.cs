using System.Text.Json;

namespace MessageBroker.Core;

public sealed class TopicStore
{
    private const string FileExtension = ".json";
    private const string TempExtension = ".tmp";

    private readonly object _lock = new object();
    private readonly Dictionary<string, List<Message>> _topics = new Dictionary<string, List<Message>>();
    private readonly string _directory;
    private readonly Delivery _delivery;

    public TopicStore(string directory, Delivery delivery)
    {
        _directory = directory;
        _delivery = delivery;
        Load();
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
            try
            {
                Save(topic, messages);
            }
            catch
            {
                messages.RemoveAt(messages.Count - 1);
                throw;
            }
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

    private string PathOf(string topic)
    {
        return Path.Combine(_directory, topic + FileExtension);
    }

    private void Save(string topic, List<Message> messages)
    {
        string path = PathOf(topic);
        string temp = path + TempExtension;
        using (FileStream file = new FileStream(temp, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            JsonSerializer.Serialize(file, messages, Json.Options);
            file.Flush(true);
        }
        File.Move(temp, path, overwrite: true);
    }

    private void Load()
    {
        Directory.CreateDirectory(_directory);
        foreach (string temp in Directory.GetFiles(_directory, "*" + FileExtension + TempExtension))
            File.Delete(temp);
        foreach (string path in Directory.GetFiles(_directory, "*" + FileExtension))
        {
            string topic = Path.GetFileNameWithoutExtension(path);
            if (Rules.TopicError(topic) != null)
                continue;
            using FileStream file = File.OpenRead(path);
            _topics[topic] = JsonSerializer.Deserialize<List<Message>>(file, Json.Options) ?? new List<Message>();
        }
    }

    private static DateTime Now()
    {
        DateTime now = DateTime.UtcNow;
        return new DateTime(now.Ticks - now.Ticks % TimeSpan.TicksPerMillisecond, DateTimeKind.Utc);
    }
}
