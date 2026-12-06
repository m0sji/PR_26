namespace MessageBroker.Core;

public interface ISubscriberStream
{
    Task OpenAsync();
    Task WriteAsync(Message message);
    Task KeepAliveAsync();
}
