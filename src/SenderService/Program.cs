using CourierSystem.Contracts;
using Microsoft.EntityFrameworkCore;
using SenderService.Data;
using SenderService.Models;
using SenderService.Services;

var builder = WebApplication.CreateBuilder(args);

builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddSwaggerGen();

builder.Services.AddDbContext<SenderDbContext>(options =>
    options.UseNpgsql(builder.Configuration.GetConnectionString("DefaultConnection")));

builder.Services.AddSingleton<KafkaProducerService>();

var app = builder.Build();

// Automatyczne utworzenie tabel oraz załadowanie danych startowych
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<SenderDbContext>();
    var kafka = scope.ServiceProvider.GetRequiredService<KafkaProducerService>();
    db.Database.EnsureCreated();

    if (!db.Shipments.Any())
    {
        var demoShipments = new[]
        {
            new Shipment
            {
                TrackingNumber = "PL-DEMO-000001",
                SenderName = "Księgarnia Alfa",
                RecipientName = "Anna Nowak",
                RecipientAddress = "ul. Słoneczna 5, 30-001 Kraków"
            },
            new Shipment
            {
                TrackingNumber = "PL-DEMO-000002",
                SenderName = "Sklep Sportowy Beta",
                RecipientName = "Piotr Wiśniewski",
                RecipientAddress = "ul. Morska 22, 80-001 Gdańsk"
            }
        };

        db.Shipments.AddRange(demoShipments);
        await db.SaveChangesAsync();

        foreach (var s in demoShipments)
        {
            await kafka.PublishAsync(new ShipmentEvent
            {
                EventType = ShipmentEventTypes.ShipmentCreated,
                TrackingNumber = s.TrackingNumber,
                OccurredAt = s.CreatedAt,
                SenderName = s.SenderName,
                RecipientName = s.RecipientName,
                RecipientAddress = s.RecipientAddress,
                Details = "Przesyłka demonstracyjna załadowana przy starcie."
            });
        }
    }
}

app.UseSwagger();
app.UseSwaggerUI();

app.MapControllers();
app.Run();