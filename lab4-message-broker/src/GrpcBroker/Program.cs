using GrpcBroker;
using MessageBroker.Core;

const string DefaultPort = "50051";
const string DataDirectory = "data";
const string TokensPath = "tokens.json";
const string LogDirectory = "logs";

int port = int.Parse(CommandLine.Get(args, "--port", DefaultPort));

using BrokerState state = new BrokerState(DataDirectory, TokensPath, LogDirectory);
WebApplication app = GrpcBrokerHost.Build(port, state);
await app.StartAsync();
Startup.PrintStart("gRPC", port, state);
await app.WaitForShutdownAsync();
Console.WriteLine("broker stopped");
