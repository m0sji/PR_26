using System.Text.Json;
using MessageBroker.Core;

namespace HttpBroker;

public sealed class HttpSubscriberStream : ISubscriberStream
{
    private static readonly byte[] NewLine = "\n"u8.ToArray();

    private readonly Stream _output;

    public HttpSubscriberStream(Stream output)
    {
        _output = output;
    }

    public Task OpenAsync()
    {
        return KeepAliveAsync();
    }

    public async Task WriteAsync(Message message)
    {
        byte[] json = JsonSerializer.SerializeToUtf8Bytes(message, Json.Options);
        await _output.WriteAsync(json);
        await _output.WriteAsync(NewLine);
        await _output.FlushAsync();
    }

    public async Task KeepAliveAsync()
    {
        await _output.WriteAsync(NewLine);
        await _output.FlushAsync();
    }
}
