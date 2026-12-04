using Microsoft.EntityFrameworkCore;
using RecipientService.Models;

namespace RecipientService.Data;

public class RecipientDbContext(DbContextOptions<RecipientDbContext> options) : DbContext(options)
{
    public DbSet<ShipmentTracking> Shipments => Set<ShipmentTracking>();
    public DbSet<ShipmentHistoryEntry> HistoryEntries => Set<ShipmentHistoryEntry>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<ShipmentTracking>()
            .HasKey(s => s.TrackingNumber);

        modelBuilder.Entity<ShipmentHistoryEntry>()
            .HasKey(h => h.EventId);

        modelBuilder.Entity<ShipmentHistoryEntry>()
            .HasOne(h => h.Shipment)
            .WithMany(s => s.History)
            .HasForeignKey(h => h.TrackingNumber);
    }
}