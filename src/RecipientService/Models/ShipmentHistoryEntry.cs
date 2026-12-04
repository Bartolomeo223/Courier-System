using System.Text.Json.Serialization;

namespace RecipientService.Models;

public class ShipmentHistoryEntry
{
    public Guid EventId { get; set; }
    public required string TrackingNumber { get; set; }
    public required string EventType { get; set; }
    public DateTime OccurredAt { get; set; }
    public string? Details { get; set; }

    [JsonIgnore]
    public ShipmentTracking? Shipment { get; set; }
}