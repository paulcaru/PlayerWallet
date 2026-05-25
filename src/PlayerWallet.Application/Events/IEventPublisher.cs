using PlayerWallet.Domain.Events;

namespace PlayerWallet.Application.Events;

/// <summary>
/// Port for publishing wallet domain events. Implemented in Infrastructure (Confluent Kafka).
/// The implementation must never throw — failures are logged internally.
/// </summary>
public interface IEventPublisher
{
    Task PublishAsync(WalletEventBase @event, CancellationToken ct = default);
}
