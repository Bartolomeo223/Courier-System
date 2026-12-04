using CourierService.Data;
using CourierService.Models;
using CourierService.Services;
using CourierSystem.Contracts;
using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;

namespace CourierService.Controllers;

public record FailDeliveryRequest(string? Reason);

[ApiController]
[Route("api/courier/shipments")]
public class CourierShipmentsController(CourierDbContext db, KafkaProducerService kafka) : ControllerBase
{
    [HttpGet("to-pickup")]
    public async Task<IActionResult> GetToPickup()
    {
        var shipments = await db.Shipments
            .Where(s => s.Status == ShipmentStatus.Created)
            .OrderBy(s => s.UpdatedAt)
            .ToListAsync();

        return Ok(shipments);
    }

    [HttpGet("to-deliver")]
    public async Task<IActionResult> GetToDeliver()
    {
        var shipments = await db.Shipments
            .Where(s => s.Status == ShipmentStatus.PickedUp || s.Status == ShipmentStatus.DeliveryFailed)
            .OrderBy(s => s.UpdatedAt)
            .ToListAsync();

        return Ok(shipments);
    }

    [HttpPost("{trackingNumber}/pickup")]
    public async Task<IActionResult> ConfirmPickup(string trackingNumber)
    {
        var shipment = await db.Shipments.FirstOrDefaultAsync(s => s.TrackingNumber == trackingNumber);
        if (shipment is null) return NotFound("Nie znaleziono przesyłki.");
        if (shipment.Status != ShipmentStatus.Created)
            return BadRequest($"Przesyłka ma status {shipment.Status} i nie może zostać odebrana od nadawcy.");

        shipment.Status = ShipmentStatus.PickedUp;
        shipment.UpdatedAt = DateTime.UtcNow;

        var evt = new ShipmentEvent
        {
            EventType = ShipmentEventTypes.ShipmentPickedUp,
            TrackingNumber = shipment.TrackingNumber,
            OccurredAt = shipment.UpdatedAt,
            Details = "Kurier odebrał przesyłkę od nadawcy."
        };

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId });
        await db.SaveChangesAsync();
        await kafka.PublishAsync(evt);

        return Ok(shipment);
    }

    [HttpPost("{trackingNumber}/deliver")]
    public async Task<IActionResult> ConfirmDelivery(string trackingNumber)
    {
        var shipment = await db.Shipments.FirstOrDefaultAsync(s => s.TrackingNumber == trackingNumber);
        if (shipment is null) return NotFound("Nie znaleziono przesyłki.");
        if (shipment.Status is not (ShipmentStatus.PickedUp or ShipmentStatus.DeliveryFailed))
            return BadRequest($"Przesyłka ma status {shipment.Status} i nie może zostać doręczona.");

        shipment.Status = ShipmentStatus.Delivered;
        shipment.UpdatedAt = DateTime.UtcNow;

        var evt = new ShipmentEvent
        {
            EventType = ShipmentEventTypes.ShipmentDelivered,
            TrackingNumber = shipment.TrackingNumber,
            OccurredAt = shipment.UpdatedAt,
            Details = "Przesyłka została doręczona odbiorcy."
        };

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId });
        await db.SaveChangesAsync();
        await kafka.PublishAsync(evt);

        return Ok(shipment);
    }

    [HttpPost("{trackingNumber}/fail-delivery")]
    public async Task<IActionResult> RecordFailedDelivery(string trackingNumber, [FromBody] FailDeliveryRequest? request)
    {
        var shipment = await db.Shipments.FirstOrDefaultAsync(s => s.TrackingNumber == trackingNumber);
        if (shipment is null) return NotFound("Nie znaleziono przesyłki.");
        if (shipment.Status is not (ShipmentStatus.PickedUp or ShipmentStatus.DeliveryFailed))
            return BadRequest($"Nie można zarejestrować nieudanej próby dla przesyłki o statusie {shipment.Status}.");

        shipment.FailedAttempts++;
        shipment.Status = ShipmentStatus.DeliveryFailed;
        shipment.UpdatedAt = DateTime.UtcNow;

        var reason = string.IsNullOrWhiteSpace(request?.Reason) ? "Odbiorca nieobecny" : request.Reason;

        var failEvent = new ShipmentEvent
        {
            EventType = ShipmentEventTypes.DeliveryAttemptFailed,
            TrackingNumber = shipment.TrackingNumber,
            OccurredAt = shipment.UpdatedAt,
            AttemptNumber = shipment.FailedAttempts,
            Details = $"Nieudana próba doręczenia ({shipment.FailedAttempts}/3): {reason}."
        };

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = failEvent.EventId });

        ShipmentEvent? returnEvent = null;
        if (shipment.FailedAttempts >= 3)
        {
            shipment.Status = ShipmentStatus.ReturnedToSender;
            shipment.UpdatedAt = DateTime.UtcNow;

            returnEvent = new ShipmentEvent
            {
                EventType = ShipmentEventTypes.ShipmentReturnedToSender,
                TrackingNumber = shipment.TrackingNumber,
                OccurredAt = shipment.UpdatedAt,
                AttemptNumber = shipment.FailedAttempts,
                Details = "Przesyłka zwrócona do nadawcy po 3 nieudanych próbach doręczenia."
            };

            db.ProcessedEvents.Add(new ProcessedEvent { EventId = returnEvent.EventId });
        }

        await db.SaveChangesAsync();
        await kafka.PublishAsync(failEvent);

        if (returnEvent is not null)
        {
            await kafka.PublishAsync(returnEvent);
        }

        return Ok(shipment);
    }
}