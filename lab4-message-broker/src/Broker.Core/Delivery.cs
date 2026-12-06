using System.Collections.Concurrent;
using System.Threading.Channels;

namespace MessageBroker.Core;

public sealed class Delivery
{
    public static readonly TimeSpan KeepAliveInterval = TimeSpan.FromSeconds(15);

    private readonly Channel<Message> _queue = Channel.CreateUnbounded<Message>(new UnboundedChannelOptions { SingleReader = true });
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<long, Subscriber>> _topics = new ConcurrentDictionary<string, ConcurrentDictionary<long, Subscriber>>();
    private readonly BrokerLog _log;
    private long _lastSubscriberId;

    public Delivery(BrokerLog log)
    {
        _log = log;
    }

    public void Enqueue(Message message)
    {
        _queue.Writer.TryWrite(message);
    }

    public Subscriber Add(string topic, string client, long firstId)
    {
        Subscriber subscriber = new Subscriber(Interlocked.Increment(ref _lastSubscriberId), topic, client, firstId);
        _topics.GetOrAdd(topic, _ => new ConcurrentDictionary<long, Subscriber>())[subscriber.Id] = subscriber;
        return subscriber;
    }

    public int Count(string topic)
    {
        return _topics.TryGetValue(topic, out ConcurrentDictionary<long, Subscriber>? subscribers) ? subscribers.Count : 0;
    }

    public async Task RunAsync(CancellationToken token)
    {
        try
        {
            await foreach (Message message in _queue.Reader.ReadAllAsync(token))
                Dispatch(message);
        }
        catch (OperationCanceledException)
        {
        }
    }

    private void Dispatch(Message message)
    {
        if (!_topics.TryGetValue(message.Topic, out ConcurrentDictionary<long, Subscriber>? subscribers))
            return;
        foreach (Subscriber subscriber in subscribers.Values)
        {
            if (message.Id < subscriber.FirstId)
                continue;
            if (!subscriber.Messages.Writer.TryWrite(message))
            {
                _log.Write($"deliver {message.Topic} id={message.Id} -> {subscriber.Client} too slow, dropped");
                Remove(subscriber);
            }
        }
    }

    public async Task ServeAsync(Subscriber subscriber, ISubscriberStream stream, CancellationToken token)
    {
        try
        {
            await stream.OpenAsync();
            while (await WaitForMessagesAsync(subscriber, stream, token))
            {
                while (subscriber.Messages.Reader.TryRead(out Message? message))
                {
                    if (!await TryDeliverAsync(subscriber, stream, message))
                        return;
                }
            }
        }
        catch (OperationCanceledException)
        {
            _log.Write($"{subscriber.Client} {subscriber.Topic} stream closed");
        }
        catch (Exception e)
        {
            _log.Write($"deliver {subscriber.Topic} keep-alive -> {subscriber.Client} gone ({e.GetType().Name})");
        }
        finally
        {
            Remove(subscriber);
        }
    }

    private async Task<bool> TryDeliverAsync(Subscriber subscriber, ISubscriberStream stream, Message message)
    {
        try
        {
            await stream.WriteAsync(message);
            _log.Write($"deliver {message.Topic} id={message.Id} -> {subscriber.Client} ok");
            return true;
        }
        catch (Exception e)
        {
            _log.Write($"deliver {message.Topic} id={message.Id} -> {subscriber.Client} gone ({e.GetType().Name})");
            return false;
        }
    }

    private static async Task<bool> WaitForMessagesAsync(Subscriber subscriber, ISubscriberStream stream, CancellationToken token)
    {
        while (true)
        {
            using CancellationTokenSource timer = CancellationTokenSource.CreateLinkedTokenSource(token);
            timer.CancelAfter(KeepAliveInterval);
            try
            {
                return await subscriber.Messages.Reader.WaitToReadAsync(timer.Token);
            }
            catch (OperationCanceledException) when (!token.IsCancellationRequested)
            {
                await stream.KeepAliveAsync();
            }
        }
    }

    private void Remove(Subscriber subscriber)
    {
        if (_topics.TryGetValue(subscriber.Topic, out ConcurrentDictionary<long, Subscriber>? subscribers))
            subscribers.TryRemove(subscriber.Id, out _);
        subscriber.Messages.Writer.TryComplete();
    }
}
