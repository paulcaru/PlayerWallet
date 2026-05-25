using System.Text.Json.Serialization;

namespace PlayerWallet.Domain.Events;

/// <summary>
/// Abstract base for all wallet domain events. Serialised as JSON to the <c>wallet-events</c> Kafka topic.
/// The <c>eventType</c> discriminator field is written first and drives polymorphic deserialisation.
/// </summary>
[JsonPolymorphic(TypeDiscriminatorPropertyName = "eventType")]
[JsonDerivedType(typeof(FundsAddedEvent),        "fundsAdded")]
[JsonDerivedType(typeof(FundsDeductedEvent),     "fundsDeducted")]
[JsonDerivedType(typeof(DeductionRejectedEvent), "deductionRejected")]
public abstract class WalletEventBase
{
    public Guid EventId { get; init; }

    /// <summary>Bumped on breaking schema changes so consumers can gate on version.</summary>
    public int SchemaVersion { get; init; } = 1;

    public DateTimeOffset OccurredAt { get; init; }
    public Guid CorrelationId { get; init; }

    /// <summary>Also used as the Kafka partition key to guarantee per-player ordering.</summary>
    public Guid PlayerId { get; init; }

    public Guid TransactionId { get; init; }

    /// <summary>ISO 4217 three-letter code. "USD" until multi-currency is built.</summary>
    public string CurrencyCode { get; init; } = "USD";
}
