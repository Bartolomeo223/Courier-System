namespace SenderService.Models;

public class Shipment
{
    public Guid Id {get; set;} = Guid.NewGuid();
    public required string TrackingNumber {get; set;}
    public required string SenderName {get; set;}
    public required string RecipientName {get; set;}
    public required string RecipientAddress {get; set;}
    public DateTime CreatedAt {get; set;} = DateTime.UtcNow;
}