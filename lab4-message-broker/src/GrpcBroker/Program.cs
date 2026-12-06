using GrpcBroker;
using MessageBroker.Core;

const string DefaultPort = "50051";
const string DefaultDataDirectory = "data";
const string TokensPath = "tokens.json";
const string LogDirectory = "logs";

int port = int.Parse(CommandLine.Get(args, "--port", DefaultPort));
string dataDirectory = CommandLine.Get(args, "--data", DefaultDataDirectory);

using BrokerState state = new BrokerState(dataDirectory, TokensPath, LogDirectory);
WebApplication app = GrpcBrokerHost.Build(port, state);
await app.StartAsync();
Startup.PrintStart("gRPC", port, state);
await app.WaitForShutdownAsync();
Console.WriteLine("broker stopped");
