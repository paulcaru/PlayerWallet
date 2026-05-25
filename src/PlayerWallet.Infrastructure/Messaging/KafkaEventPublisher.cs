using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using PlayerWallet.Application.Events;
using PlayerWallet.Domain.Events;

namespace PlayerWallet.Infrastructure.Messaging;

/// <summary>
/// Confluent Kafka implementation of <see cref="IEventPublisher"/>.
/// Producer config: acks=all, enable.idempotence=true, retries=3, retry.backoff.ms=100, linger.ms=5.
/// Fire-and-observe: never throws; failed deliveries are logged as structured errors.
/// </summary>
public sealed class KafkaEventPublisher : IEventPublisher
{
    private const string TopicName = "wallet-events";

    private static readonly JsonSerializerOptions SerializerOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        WriteIndented = false
    };

    private readonly IProducer<string, string> _producer;
    private readonly ILogger<KafkaEventPublisher> _logger;

    public KafkaEventPublisher(IProducer<string, string> producer, ILogger<KafkaEventPublisher> logger)
    {
        _producer = producer;
        _logger = logger;
    }

    /// <inheritdoc/>
    public async Task PublishAsync(WalletEventBase @event, CancellationToken ct = default)
    {
        // Serialize using base type so [JsonPolymorphic] discriminator is included
        var json = JsonSerializer.Serialize<WalletEventBase>(@event, SerializerOptions);

        var message = new Message<string, string>
        {
            Key   = @event.PlayerId.ToString(),
            Value = json
        };

        try
        {
            await _producer.ProduceAsync(TopicName, message, ct);
        }
        catch (Exception ex)
        {
            _logger.LogError(ex,
                "Kafka publish failed for {EventType} player={PlayerId} transaction={TransactionId} correlation={CorrelationId}",
                @event.GetType().Name, @event.PlayerId, @event.TransactionId, @event.CorrelationId);
        }
    }
}
