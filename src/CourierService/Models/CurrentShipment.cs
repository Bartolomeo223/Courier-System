using CourierSystem.Contracts;

namespace CourierService.Models;

public class CourierShipment
{
    public Guid Id { get; set; } = Guid.NewGuid();
    public required string TrackingNumber { get; set; }
    public required string SenderName { get; set; }
    public required string RecipientName { get; set; }
    public required string RecipientAddress { get; set; }
    public ShipmentStatus Status { get; set; } = ShipmentStatus.Created;
    public int FailedAttempts { get; set; } = 0;
    public DateTime UpdatedAt { get; set; } = DateTime.UtcNow;
}