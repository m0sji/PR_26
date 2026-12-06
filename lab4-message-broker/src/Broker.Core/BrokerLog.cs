namespace MessageBroker.Core;

public sealed class BrokerLog : IDisposable
{
    private const string FileName = "broker.log";
    private const string TimeFormat = "yyyy-MM-dd HH:mm:ss.fff";

    private readonly object _lock = new object();
    private readonly StreamWriter _file;

    public BrokerLog(string directory)
    {
        Directory.CreateDirectory(directory);
        FileStream stream = new FileStream(Path.Combine(directory, FileName), FileMode.Append, FileAccess.Write, FileShare.ReadWrite);
        _file = new StreamWriter(stream) { AutoFlush = true };
    }

    public void Write(string text)
    {
        string line = DateTime.Now.ToString(TimeFormat) + " " + text;
        lock (_lock)
        {
            Console.WriteLine(line);
            _file.WriteLine(line);
        }
    }

    public void Dispose()
    {
        lock (_lock)
            _file.Dispose();
    }
}
