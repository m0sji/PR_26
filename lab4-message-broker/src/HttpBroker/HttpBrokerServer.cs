using System.Net;
using System.Text;
using System.Text.Json;
using MessageBroker.Core;

namespace HttpBroker;

public sealed class HttpBrokerServer
{
    public const int MaxRequestBytes = 16 * 1024;
    private const string JsonType = "application/json; charset=utf-8";
    private const string StreamType = "application/x-ndjson";

    private readonly HttpListener _listener = new HttpListener();
    private readonly CancellationTokenSource _stop = new CancellationTokenSource();
    private readonly BrokerState _state;

    public HttpBrokerServer(int port, BrokerState state)
    {
        _state = state;
        _listener.Prefixes.Add($"http://+:{port}/");
    }

    public void Start()
    {
        _listener.Start();
        _state.StartDelivery(_stop.Token);
        _ = AcceptLoopAsync();
    }

    public void Stop()
    {
        _stop.Cancel();
        _listener.Close();
    }

    private async Task AcceptLoopAsync()
    {
        while (_listener.IsListening)
        {
            HttpListenerContext context;
            try
            {
                context = await _listener.GetContextAsync();
            }
            catch (Exception) when (!_listener.IsListening)
            {
                return;
            }
            catch (HttpListenerException)
            {
                continue;
            }
            _ = Task.Run(() => HandleAsync(context));
        }
    }

    private async Task HandleAsync(HttpListenerContext context)
    {
        HttpListenerRequest request = context.Request;
        HttpListenerResponse response = context.Response;
        string client = request.RemoteEndPoint.ToString();
        string method = request.HttpMethod;
        string path = request.Url!.AbsolutePath;
        string[] parts = path.Split('/', StringSplitOptions.RemoveEmptyEntries);
        try
        {
            string? allowed = parts switch
            {
                ["topics"] => "GET",
                ["topics", _, "messages"] => "POST",
                ["topics", _, "stream"] => "GET",
                _ => null,
            };
            if (allowed == null)
                await FailAsync(response, client, method, path, 404, "unknown path");
            else if (method != allowed)
            {
                response.AddHeader("Allow", allowed);
                await FailAsync(response, client, method, path, 405, $"use {allowed} on {path}");
            }
            else if (parts.Length == 1)
                await ListTopicsAsync(response, client);
            else if (parts[2] == "messages")
                await PublishAsync(request, response, client, parts[1]);
            else
                await StreamAsync(response, client, parts[1]);
        }
        catch (Exception e)
        {
            _state.Log.Write($"{client} {method} {path} -> 500 {e.GetType().Name}: {e.Message}");
            try
            {
                await SendJsonAsync(response, 500, new { error = "internal error" });
            }
            catch (Exception)
            {
            }
        }
    }

    private async Task ListTopicsAsync(HttpListenerResponse response, string client)
    {
        List<TopicSize> topics = _state.Store.List();
        _state.Log.Write($"{client} GET topics -> 200");
        await SendJsonAsync(response, 200, topics);
    }

    private async Task PublishAsync(HttpListenerRequest request, HttpListenerResponse response, string client, string topic)
    {
        string? topicError = Rules.TopicError(topic);
        if (topicError != null)
        {
            await FailAsync(response, client, "POST", topic, 400, topicError);
            return;
        }
        Access access = _state.Tokens.Check(request.Headers["Authorization"], topic);
        if (access.Result is AccessResult.NoToken or AccessResult.UnknownToken)
        {
            response.AddHeader("WWW-Authenticate", "Bearer");
            await FailAsync(response, client, "POST", topic, 401, access.Error);
            return;
        }
        if (access.Result == AccessResult.TopicNotAllowed)
        {
            await FailAsync(response, client, "POST", topic, 403, access.Error);
            return;
        }
        string? text = await ReadBodyAsync(request);
        if (text == null)
        {
            await FailAsync(response, client, "POST", topic, 413, $"the body is larger than {MaxRequestBytes} bytes");
            return;
        }
        PublishBody? body = ParseBody(text);
        if (body == null)
        {
            await FailAsync(response, client, "POST", topic, 400, "bad JSON: expected {\"sender\":\"...\",\"body\":\"...\"}");
            return;
        }
        string? bodyError = Rules.BodyError(body.Body);
        if (bodyError != null)
        {
            await FailAsync(response, client, "POST", topic, 400, bodyError);
            return;
        }
        Message message = _state.Store.Publish(topic, access.Name, body.Body!);
        _state.Log.Write($"{client} POST {topic} id={message.Id} {access.Name} -> 202");
        await SendJsonAsync(response, 202, message);
    }

    private async Task StreamAsync(HttpListenerResponse response, string client, string topic)
    {
        string? topicError = Rules.TopicError(topic);
        if (topicError != null)
        {
            await FailAsync(response, client, "GET", topic, 400, topicError);
            return;
        }
        Subscriber subscriber = _state.Store.Subscribe(topic, client);
        _state.Log.Write($"{client} GET {topic} stream -> 200 subscribed");
        response.StatusCode = 200;
        response.ContentType = StreamType;
        response.SendChunked = true;
        try
        {
            await _state.Delivery.ServeAsync(subscriber, new HttpSubscriberStream(response.OutputStream), _stop.Token);
        }
        finally
        {
            CloseQuietly(response);
        }
    }

    private static async Task<string?> ReadBodyAsync(HttpListenerRequest request)
    {
        if (request.ContentLength64 > MaxRequestBytes)
            return null;
        byte[] buffer = new byte[MaxRequestBytes + 1];
        int total = 0;
        while (total < buffer.Length)
        {
            int read = await request.InputStream.ReadAsync(buffer.AsMemory(total));
            if (read == 0)
                break;
            total += read;
        }
        if (total > MaxRequestBytes)
            return null;
        return Encoding.UTF8.GetString(buffer, 0, total);
    }

    private static PublishBody? ParseBody(string text)
    {
        try
        {
            return JsonSerializer.Deserialize<PublishBody>(text, Json.Options);
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private async Task FailAsync(HttpListenerResponse response, string client, string method, string target, int status, string error)
    {
        _state.Log.Write($"{client} {method} {target} -> {status} {error}");
        await SendJsonAsync(response, status, new { error });
    }

    private static async Task SendJsonAsync(HttpListenerResponse response, int status, object body)
    {
        byte[] bytes = JsonSerializer.SerializeToUtf8Bytes(body, Json.Options);
        response.StatusCode = status;
        response.ContentType = JsonType;
        response.ContentLength64 = bytes.Length;
        await response.OutputStream.WriteAsync(bytes);
        response.Close();
    }

    private static void CloseQuietly(HttpListenerResponse response)
    {
        try
        {
            response.Close();
        }
        catch (Exception)
        {
        }
    }

    private sealed record PublishBody(string? Sender, string? Body);
}
