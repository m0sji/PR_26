using Grpc.Core;
using Grpc.Net.Client;
using MessageBroker.Contract;
using CommandLine = MessageBroker.Core.CommandLine;

const int RetrySeconds = 2;

string broker = CommandLine.Require(args, "--broker");
string topic = CommandLine.Require(args, "--topic");

using GrpcChannel channel = GrpcChannel.ForAddress(broker);
Broker.BrokerClient client = new Broker.BrokerClient(channel);

CancellationTokenSource stop = new CancellationTokenSource();
Console.CancelKeyPress += (sender, e) =>
{
    e.Cancel = true;
    stop.Cancel();
};

while (!stop.IsCancellationRequested)
{
    try
    {
        using AsyncServerStreamingCall<Message> call = client.Subscribe(new SubscribeRequest { Topic = topic }, cancellationToken: stop.Token);
        await call.ResponseHeadersAsync;
        Console.WriteLine($"subscribed to {topic} at {broker}");
        await foreach (Message message in call.ResponseStream.ReadAllAsync(stop.Token))
            Console.WriteLine($"[{message.Topic}] {message.Sender}: {message.Body}");
        Console.WriteLine("the broker closed the stream");
    }
    catch (Exception) when (stop.IsCancellationRequested)
    {
        break;
    }
    catch (RpcException e) when (e.StatusCode == StatusCode.InvalidArgument)
    {
        Console.WriteLine($"{e.StatusCode} {e.Status.Detail}");
        return;
    }
    catch (RpcException e)
    {
        Console.WriteLine($"{e.StatusCode} {e.Status.Detail}");
    }
    try
    {
        Console.WriteLine($"again in {RetrySeconds} s");
        await Task.Delay(TimeSpan.FromSeconds(RetrySeconds), stop.Token);
    }
    catch (OperationCanceledException)
    {
        break;
    }
}
Console.WriteLine("unsubscribed");
