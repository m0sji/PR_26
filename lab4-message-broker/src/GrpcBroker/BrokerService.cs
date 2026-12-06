using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using MessageBroker.Contract;
using MessageBroker.Core;
using CoreMessage = MessageBroker.Core.Message;
using ProtoMessage = MessageBroker.Contract.Message;

namespace GrpcBroker;

public sealed class BrokerService : Broker.BrokerBase
{
    private const string SenderHeader = "sender";

    private readonly BrokerState _state;
    private readonly IHostApplicationLifetime _lifetime;

    public BrokerService(BrokerState state, IHostApplicationLifetime lifetime)
    {
        _state = state;
        _lifetime = lifetime;
    }

    public override Task<PublishReply> Publish(PublishRequest request, ServerCallContext context)
    {
        string client = ClientOf(context);
        string? error = Rules.TopicError(request.Topic) ?? Rules.BodyError(request.Body);
        if (error != null)
            throw Fail(client, "Publish", request.Topic, StatusCode.InvalidArgument, error);
        string sender = context.RequestHeaders.GetValue(SenderHeader) ?? "anonymous";
        CoreMessage message = _state.Store.Publish(request.Topic, sender, request.Body);
        _state.Log.Write($"{client} Publish {request.Topic} id={message.Id} {sender} -> OK");
        return Task.FromResult(new PublishReply { Id = message.Id, Time = Timestamp.FromDateTime(message.Time) });
    }

    public override async Task Subscribe(SubscribeRequest request, IServerStreamWriter<ProtoMessage> responseStream, ServerCallContext context)
    {
        string client = ClientOf(context);
        string? error = Rules.TopicError(request.Topic);
        if (error != null)
            throw Fail(client, "Subscribe", request.Topic, StatusCode.InvalidArgument, error);
        Subscriber subscriber = _state.Store.Subscribe(request.Topic, client);
        _state.Log.Write($"{client} Subscribe {request.Topic} -> OK subscribed");
        using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(context.CancellationToken, _lifetime.ApplicationStopping);
        await _state.Delivery.ServeAsync(subscriber, new GrpcSubscriberStream(responseStream, context), stop.Token);
    }

    public override Task<ListTopicsReply> ListTopics(ListTopicsRequest request, ServerCallContext context)
    {
        ListTopicsReply reply = new ListTopicsReply();
        foreach (TopicSize topic in _state.Store.List())
            reply.Topics.Add(new TopicInfo { Topic = topic.Topic, Size = topic.Size });
        _state.Log.Write($"{ClientOf(context)} ListTopics -> OK");
        return Task.FromResult(reply);
    }

    private RpcException Fail(string client, string call, string topic, StatusCode code, string error)
    {
        _state.Log.Write($"{client} {call} {topic} -> {code} {error}");
        return new RpcException(new Status(code, error));
    }

    private static string ClientOf(ServerCallContext context)
    {
        HttpContext http = context.GetHttpContext();
        return $"{http.Connection.RemoteIpAddress?.MapToIPv4()}:{http.Connection.RemotePort}";
    }
}
