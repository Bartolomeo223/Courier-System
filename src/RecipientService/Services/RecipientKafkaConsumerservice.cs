using System.Text.Json;
using Confluent.Kafka;
using CourierSystem.Contracts;
using Microsoft.EntityFrameworkCore;
using RecipientService.Data;
using RecipientService.Models;

namespace RecipientService.Services;

public class RecipientKafkaConsumerService(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<RecipientKafkaConsumerService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();

        var config = new ConsumerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"],
            GroupId = configuration["Kafka:GroupId"],
            AutoOffsetReset = AutoOffsetReset.Earliest
        };

        using var consumer = new ConsumerBuilder<string, string>(config).Build();
        consumer.Subscribe(KafkaTopics.ShipmentEvents);

        logger.LogInformation("RecipientService nasłuchuje tematu {Topic}...", KafkaTopics.ShipmentEvents);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = consumer.Consume(stoppingToken);
                if (result?.Message?.Value is null) continue;

                var shipmentEvent = JsonSerializer.Deserialize<ShipmentEvent>(result.Message.Value);
                if (shipmentEvent is null) continue;

                await HandleEventAsync(shipmentEvent, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Błąd podczas przetwarzania zdarzenia w RecipientService.");
                await Task.Delay(2000, stoppingToken);
            }
        }
    }

    private async Task HandleEventAsync(ShipmentEvent evt, CancellationToken ct)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<RecipientDbContext>();

        // Idempotentność: jeśli zdarzenie o tym EventId jest już w historii, pomijamy je
        if (await db.HistoryEntries.AnyAsync(h => h.EventId == evt.EventId, ct))
        {
            logger.LogInformation("Zdarzenie {EventId} już istnieje w historii — pomijam.", evt.EventId);
            return;
        }

        var tracking = await db.Shipments.FirstOrDefaultAsync(s => s.TrackingNumber == evt.TrackingNumber, ct);
        if (tracking is null)
        {
            tracking = new ShipmentTracking
            {
                TrackingNumber = evt.TrackingNumber,
                SenderName = evt.SenderName ?? "Nieznany nadawca",
                RecipientName = evt.RecipientName ?? "Nieznany odbiorca",
                RecipientAddress = evt.RecipientAddress ?? "Brak adresu"
            };
            db.Shipments.Add(tracking);
        }

        tracking.LastUpdatedAt = evt.OccurredAt;

        switch (evt.EventType)
        {
            case ShipmentEventTypes.ShipmentCreated:
                tracking.CurrentStatus = ShipmentStatus.Created;
                tracking.SenderName = evt.SenderName ?? tracking.SenderName;
                tracking.RecipientName = evt.RecipientName ?? tracking.RecipientName;
                tracking.RecipientAddress = evt.RecipientAddress ?? tracking.RecipientAddress;
                break;
            case ShipmentEventTypes.ShipmentPickedUp:
                tracking.CurrentStatus = ShipmentStatus.PickedUp;
                break;
            case ShipmentEventTypes.DeliveryAttemptFailed:
                tracking.CurrentStatus = ShipmentStatus.DeliveryFailed;
                tracking.FailedAttempts = evt.AttemptNumber ?? tracking.FailedAttempts + 1;
                break;
            case ShipmentEventTypes.ShipmentDelivered:
                tracking.CurrentStatus = ShipmentStatus.Delivered;
                break;
            case ShipmentEventTypes.ShipmentReturnedToSender:
                tracking.CurrentStatus = ShipmentStatus.ReturnedToSender;
                break;
        }

        db.HistoryEntries.Add(new ShipmentHistoryEntry
        {
            EventId = evt.EventId,
            TrackingNumber = evt.TrackingNumber,
            EventType = evt.EventType,
            OccurredAt = evt.OccurredAt,
            Details = evt.Details
        });

        await db.SaveChangesAsync(ct);
    }
}