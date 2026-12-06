using System.Net;
using HttpBroker;
using MessageBroker.Core;

const string DefaultPort = "8080";
const string DefaultDataDirectory = "data";
const string DefaultTokensPath = "tokens.json";
const string LogDirectory = "logs";

int port = int.Parse(CommandLine.Get(args, "--port", DefaultPort));
string dataDirectory = CommandLine.Get(args, "--data", DefaultDataDirectory);
string tokensPath = CommandLine.Get(args, "--tokens", DefaultTokensPath);

if (Startup.TryNewToken(args, tokensPath))
    return;

using BrokerState state = new BrokerState(dataDirectory, tokensPath, LogDirectory);
HttpBrokerServer server = new HttpBrokerServer(port, state);
try
{
    server.Start();
}
catch (HttpListenerException e)
{
    Console.Error.WriteLine($"cannot listen on port {port}: {e.Message}");
    Console.Error.WriteLine("is another broker running? on Windows, see README.md, \"On Windows\"");
    return;
}
Startup.PrintStart("HTTP", port, state);

TaskCompletionSource stopped = new TaskCompletionSource();
Console.CancelKeyPress += (sender, e) =>
{
    e.Cancel = true;
    stopped.TrySetResult();
};
await stopped.Task;
server.Stop();
Console.WriteLine("broker stopped");
