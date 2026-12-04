using CourierSystem.Contracts;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using SenderService.Data;
using SenderService.Models;
using SenderService.Services;

namespace SenderService.Controllers;

public record CreateShipmentRequest(string SenderName, string RecipientName, string RecipientAddress);

[ApiController]
[Route("api/[controller]")]
public class ShipmentsController(SenderDbContext db, KafkaProducerService kafka) : ControllerBase
{
    [HttpPost]
    public async Task<IActionResult> CreateShipment([FromBody] CreateShipmentRequest request)
    {
        var trackingNumber = $"PL-{DateTime.UtcNow:yyyyMMdd}-{Guid.NewGuid().ToString("N")[..6].ToUpper()}";

        var shipment = new Shipment
        {
            TrackingNumber = trackingNumber,
            SenderName = request.SenderName,
            RecipientName = request.RecipientName,
            RecipientAddress = request.RecipientAddress
        };

        db.Shipments.Add(shipment);
        await db.SaveChangesAsync();

        var shipmentEvent = new ShipmentEvent
        {
            EventType = ShipmentEventTypes.ShipmentCreated,
            TrackingNumber = shipment.TrackingNumber,
            OccurredAt = shipment.CreatedAt,
            SenderName = shipment.SenderName,
            RecipientName = shipment.RecipientName,
            RecipientAddress = shipment.RecipientAddress,
            Details = "Przesyłka zarejestrowana w systemie przez nadawcę."
        };

        await kafka.PublishAsync(shipmentEvent);

        return CreatedAtAction(nameof(GetAll), new { trackingNumber = shipment.TrackingNumber }, shipment);
    }

    [HttpGet]
    public async Task<IActionResult> GetAll()
    {
        var shipments = await db.Shipments
            .OrderByDescending(s => s.CreatedAt)
            .ToListAsync();

        return Ok(shipments);
    }
}