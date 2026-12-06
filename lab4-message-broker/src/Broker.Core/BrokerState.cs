namespace MessageBroker.Core;

public sealed class BrokerState : IDisposable
{
    public BrokerState(string dataDirectory, string tokensPath, string logDirectory)
    {
        Log = new BrokerLog(logDirectory);
        Delivery = new Delivery(Log);
        Store = new TopicStore(dataDirectory, Delivery);
        Tokens = Tokens.Load(tokensPath);
    }

    public BrokerLog Log { get; }
    public Delivery Delivery { get; }
    public TopicStore Store { get; }
    public Tokens Tokens { get; }

    public Task StartDelivery(CancellationToken token)
    {
        return Task.Run(() => Delivery.RunAsync(token));
    }

    public void Dispose()
    {
        Log.Dispose();
    }
}
