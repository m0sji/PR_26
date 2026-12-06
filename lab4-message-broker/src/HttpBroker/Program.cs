using HttpBroker;
using MessageBroker.Core;

const string DefaultPort = "8080";
const string DefaultDataDirectory = "data";
const string LogDirectory = "logs";

int port = int.Parse(CommandLine.Get(args, "--port", DefaultPort));
string dataDirectory = CommandLine.Get(args, "--data", DefaultDataDirectory);

using BrokerState state = new BrokerState(dataDirectory, LogDirectory);
HttpBrokerServer server = new HttpBrokerServer(port, state);
server.Start();

Console.WriteLine($"HTTP broker on port {port}:");
foreach (string address in CommandLine.LocalAddresses())
    Console.WriteLine($"  http://{address}:{port}/topics");
Console.WriteLine($"topics in {Path.GetFullPath(dataDirectory)}:");
foreach (TopicSize topic in state.Store.List())
    Console.WriteLine($"  {topic.Topic}: {topic.Size} messages");

TaskCompletionSource stopped = new TaskCompletionSource();
Console.CancelKeyPress += (sender, e) =>
{
    e.Cancel = true;
    stopped.TrySetResult();
};
await stopped.Task;
server.Stop();
Console.WriteLine("broker stopped");
