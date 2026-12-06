using GrpcBroker;
using MessageBroker.Core;

const string DefaultPort = "50051";
const string DefaultDataDirectory = "data";
const string DefaultTokensPath = "tokens.json";
const string LogDirectory = "logs";

int port = int.Parse(CommandLine.Get(args, "--port", DefaultPort));
string dataDirectory = CommandLine.Get(args, "--data", DefaultDataDirectory);
string tokensPath = CommandLine.Get(args, "--tokens", DefaultTokensPath);

if (Startup.TryNewToken(args, tokensPath))
    return;

using BrokerState state = new BrokerState(dataDirectory, tokensPath, LogDirectory);
WebApplication app = GrpcBrokerHost.Build(port, state);
await app.StartAsync();
Startup.PrintStart("gRPC", port, state);
await app.WaitForShutdownAsync();
Console.WriteLine("broker stopped");
