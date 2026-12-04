using Microsoft.EntityFrameworkCore;
using SenderService.Models;

namespace SenderService.Data;

public class SenderDbContext(DbContextOptions<SenderDbContext> options) : DbContext(options)
{
    public DbSet<Shipment> Shipments => Set<Shipment>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Shipment>()
            .HasIndex(s => s.TrackingNumber)
            .IsUnique();
    }
}