namespace MessageBroker.Core;

public sealed class BrokerState : IDisposable
{
    public BrokerState(string dataDirectory, string logDirectory)
    {
        Log = new BrokerLog(logDirectory);
        Delivery = new Delivery(Log);
        Store = new TopicStore(dataDirectory, Delivery);
    }

    public BrokerLog Log { get; }
    public Delivery Delivery { get; }
    public TopicStore Store { get; }

    public Task StartDelivery(CancellationToken token)
    {
        return Task.Run(() => Delivery.RunAsync(token));
    }

    public void Dispose()
    {
        Log.Dispose();
    }
}
