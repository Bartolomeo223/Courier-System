using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using RecipientService.Data;

namespace RecipientService.Controllers;

[ApiController]
[Route("api/[controller]")]
public class TrackingController(RecipientDbContext db) : ControllerBase
{
    [HttpGet("{trackingNumber}")]
    public async Task<IActionResult> GetTracking(string trackingNumber)
    {
        var shipment = await db.Shipments
            .Include(s => s.History.OrderBy(h => h.OccurredAt))
            .FirstOrDefaultAsync(s => s.TrackingNumber == trackingNumber);

        if (shipment is null)
            return NotFound($"Nie znaleziono przesyłki o numerze {trackingNumber}.");

        return Ok(shipment);
    }
}