using Google.Protobuf.WellKnownTypes;
using Grpc.Core;
using MessageBroker.Core;
using ProtoMessage = MessageBroker.Contract.Message;

namespace GrpcBroker;

public sealed class GrpcSubscriberStream : ISubscriberStream
{
    private readonly IServerStreamWriter<ProtoMessage> _stream;
    private readonly ServerCallContext _context;

    public GrpcSubscriberStream(IServerStreamWriter<ProtoMessage> stream, ServerCallContext context)
    {
        _stream = stream;
        _context = context;
    }

    public Task OpenAsync()
    {
        return _context.WriteResponseHeadersAsync(new Metadata());
    }

    public Task WriteAsync(Message message)
    {
        return _stream.WriteAsync(ToProto(message));
    }

    public Task KeepAliveAsync()
    {
        return Task.CompletedTask;
    }

    public static ProtoMessage ToProto(Message message)
    {
        return new ProtoMessage
        {
            Id = message.Id,
            Topic = message.Topic,
            Sender = message.Sender,
            Body = message.Body,
            Time = Timestamp.FromDateTime(message.Time),
        };
    }
}
