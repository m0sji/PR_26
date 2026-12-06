using HttpBroker;
using MessageBroker.Core;

const string DefaultPort = "8080";
const string LogDirectory = "logs";

int port = int.Parse(CommandLine.Get(args, "--port", DefaultPort));

using BrokerState state = new BrokerState(LogDirectory);
HttpBrokerServer server = new HttpBrokerServer(port, state);
server.Start();

Console.WriteLine($"HTTP broker on port {port}:");
foreach (string address in CommandLine.LocalAddresses())
    Console.WriteLine($"  http://{address}:{port}/topics");

TaskCompletionSource stopped = new TaskCompletionSource();
Console.CancelKeyPress += (sender, e) =>
{
    e.Cancel = true;
    stopped.TrySetResult();
};
await stopped.Task;
server.Stop();
Console.WriteLine("broker stopped");
