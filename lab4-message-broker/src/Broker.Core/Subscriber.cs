using System.Threading.Channels;

namespace MessageBroker.Core;

public sealed class Subscriber
{
    public const int BufferSize = 1000;

    public Subscriber(long id, string topic, string client, long firstId)
    {
        Id = id;
        Topic = topic;
        Client = client;
        FirstId = firstId;
    }

    public long Id { get; }
    public string Topic { get; }
    public string Client { get; }
    public long FirstId { get; }

    public Channel<Message> Messages { get; } = Channel.CreateBounded<Message>(
        new BoundedChannelOptions(BufferSize) { SingleReader = true, SingleWriter = true });
}
