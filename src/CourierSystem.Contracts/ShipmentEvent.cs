namespace CourierSystem.Contracts;

public record ShipmentEvent
{
    public Guid EventId { get; init; } = Guid.NewGuid();
    public required string EventType { get; init; }
    public required string TrackingNumber { get; init; }
    public DateTime OccurredAt { get; init; } = DateTime.UtcNow;

    public string? SenderName { get; init; }
    public string? RecipientName { get; init; }
    public string? RecipientAddress { get; init; }

    // Dane kurierskie (wypełniane przy próbach doręczenia / zwrocie)
    public int? AttemptNumber { get; init; }
    public string? Details { get; init; }
}