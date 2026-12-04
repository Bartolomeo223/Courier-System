using CourierService.Models;
using Microsoft.EntityFrameworkCore;

namespace CourierService.Data;

public class CourierDbContext(DbContextOptions<CourierDbContext> options) : DbContext(options)
{
    public DbSet<CourierShipment> Shipments => Set<CourierShipment>();
    public DbSet<ProcessedEvent> ProcessedEvents => Set<ProcessedEvent>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<CourierShipment>()
            .HasIndex(s => s.TrackingNumber)
            .IsUnique();

        modelBuilder.Entity<ProcessedEvent>()
            .HasKey(e => e.EventId);
    }
}