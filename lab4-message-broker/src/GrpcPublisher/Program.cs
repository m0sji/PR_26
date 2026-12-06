using Grpc.Core;
using Grpc.Net.Client;
using MessageBroker.Contract;
using MessageBroker.Core;

const int TimeoutSeconds = 10;

string broker = CommandLine.Require(args, "--broker");
string topic = CommandLine.Require(args, "--topic");
string name = CommandLine.Require(args, "--name");
string? token = CommandLine.Find(args, "--token");
if (token == null)
{
    Console.Write("Token: ");
    token = Console.ReadLine() ?? "";
}

using GrpcChannel channel = GrpcChannel.ForAddress(broker);
Broker.BrokerClient client = new Broker.BrokerClient(channel);
Metadata headers = new Metadata { { "authorization", "Bearer " + token.Trim() } };
Console.WriteLine($"publishing to {topic} at {broker} as {name}; type a line and press Enter, Ctrl+D (Ctrl+Z on Windows) to quit");

string? line;
while ((line = Console.ReadLine()) != null)
{
    if (line.Length == 0)
        continue;
    try
    {
        PublishRequest request = new PublishRequest { Topic = topic, Body = line };
        PublishReply reply = await client.PublishAsync(request, headers, deadline: DateTime.UtcNow.AddSeconds(TimeoutSeconds));
        Console.WriteLine($"-> OK id {reply.Id}");
    }
    catch (RpcException e)
    {
        Console.WriteLine($"-> {e.StatusCode} {e.Status.Detail}");
    }
}
