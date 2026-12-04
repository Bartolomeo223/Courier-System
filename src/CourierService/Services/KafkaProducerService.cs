using System.Text.Json;
using Confluent.Kafka;
using CourierSystem.Contracts;

namespace CourierService.Services;

public class KafkaProducerService : IDisposable
{
    private readonly IProducer<string, string> _producer;

    public KafkaProducerService(IConfiguration configuration)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = configuration["Kafka:BootstrapServers"]
        };
        _producer = new ProducerBuilder<string, string>(config).Build();
    }

    public async Task PublishAsync(ShipmentEvent shipmentEvent)
    {
        var message = new Message<string, string>
        {
            Key = shipmentEvent.TrackingNumber,
            Value = JsonSerializer.Serialize(shipmentEvent)
        };

        await _producer.ProduceAsync(KafkaTopics.ShipmentEvents, message);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(5));
        _producer.Dispose();
    }
}