using System.Text.Json;
using Confluent.Kafka;
using CourierService.Data;
using CourierService.Models;
using CourierSystem.Contracts;
using Microsoft.EntityFrameworkCore;

namespace CourierService.Services;

public class CourierKafkaConsumerService(
    IServiceScopeFactory scopeFactory,
    IConfiguration configuration,
    ILogger<CourierKafkaConsumerService> logger) : BackgroundService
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

        logger.LogInformation("CourierService nasłuchuje tematu {Topic}...", KafkaTopics.ShipmentEvents);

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
                logger.LogError(ex, "Błąd podczas przetwarzania zdarzenia w CourierService.");
                await Task.Delay(2000, stoppingToken);
            }
        }
    }

    private async Task HandleEventAsync(ShipmentEvent evt, CancellationToken ct)
    {
        using var scope = scopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<CourierDbContext>();

        // Idempotentność: pomijamy zdarzenie, jeśli jego EventId zostało już przetworzone
        if (await db.ProcessedEvents.AnyAsync(e => e.EventId == evt.EventId, ct))
        {
            logger.LogInformation("Zdarzenie {EventId} zostało już przetworzone — pomijam.", evt.EventId);
            return;
        }

        if (evt.EventType == ShipmentEventTypes.ShipmentCreated)
        {
            var exists = await db.Shipments.AnyAsync(s => s.TrackingNumber == evt.TrackingNumber, ct);
            if (!exists)
            {
                db.Shipments.Add(new CourierShipment
                {
                    TrackingNumber = evt.TrackingNumber,
                    SenderName = evt.SenderName ?? "Nieznany nadawca",
                    RecipientName = evt.RecipientName ?? "Nieznany odbiorca",
                    RecipientAddress = evt.RecipientAddress ?? "Brak adresu",
                    Status = ShipmentStatus.Created,
                    UpdatedAt = evt.OccurredAt
                });
            }
        }

        db.ProcessedEvents.Add(new ProcessedEvent { EventId = evt.EventId });
        await db.SaveChangesAsync(ct);
    }
}