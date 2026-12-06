using System.Net;
using System.Net.Sockets;
using MessageBroker.Core;

namespace Broker.Tests;

public sealed class TestFolder : IDisposable
{
    public const string TeacherToken = "a0a0a0a0a0a0a001";
    public const string AnaToken = "a0a0a0a0a0a0a002";
    public const string BobToken = "a0a0a0a0a0a0a003";

    public TestFolder()
    {
        Root = Path.Combine(Path.GetTempPath(), "lab4-tests", Guid.NewGuid().ToString("N"));
        Directory.CreateDirectory(Root);
        File.WriteAllText(TokensFile, $$"""
            [
              { "token": "{{TeacherToken}}", "name": "teacher", "topics": [ "grades", "news" ] },
              { "token": "{{AnaToken}}", "name": "ana", "topics": [ "grades" ] },
              { "token": "{{BobToken}}", "name": "bob", "topics": [ "news" ] }
            ]
            """);
    }

    public string Root { get; }
    public string Data => Path.Combine(Root, "data");
    public string Logs => Path.Combine(Root, "logs");
    public string TokensFile => Path.Combine(Root, "tokens.json");

    public BrokerState NewState()
    {
        return new BrokerState(Data, TokensFile, Logs);
    }

    public string ReadLog()
    {
        using FileStream file = new FileStream(Path.Combine(Logs, "broker.log"), FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
        using StreamReader reader = new StreamReader(file);
        return reader.ReadToEnd();
    }

    public static int FreePort()
    {
        TcpListener listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        int port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    public static async Task WaitUntilAsync(Func<bool> condition)
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new TimeoutException("condition not met in 10 s");
            await Task.Delay(50);
        }
    }

    public void Dispose()
    {
        try
        {
            Directory.Delete(Root, true);
        }
        catch (IOException)
        {
        }
    }
}
