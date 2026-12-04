using CourierSystem.Contracts;

namespace RecipientService.Models;

public class ShipmentTracking
{
    public required string TrackingNumber { get; set; }
    public string SenderName { get; set; } = string.Empty;
    public string RecipientName { get; set; } = string.Empty;
    public string RecipientAddress { get; set; } = string.Empty;
    public ShipmentStatus CurrentStatus { get; set; } = ShipmentStatus.Created;
    public int FailedAttempts { get; set; } = 0;
    public DateTime LastUpdatedAt { get; set; } = DateTime.UtcNow;
    public List<ShipmentHistoryEntry> History { get; set; } = [];
}