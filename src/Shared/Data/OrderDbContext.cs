using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Logging;
using Shared.Entities;

namespace Shared.Data;

public class OrderDbContext : DbContext
{
    public OrderDbContext(DbContextOptions<OrderDbContext> options) : base(options)
    {
    }

    public DbSet<Order> Orders => Set<Order>();
    public DbSet<OrderItem> OrderItems => Set<OrderItem>();
    public DbSet<OrderStatusHistory> OrderStatusHistories => Set<OrderStatusHistory>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();
    public DbSet<Product> Products => Set<Product>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("orders");
            entity.HasKey(o => o.Id);

            entity.Property(o => o.CustomerName)
                .IsRequired()
                .HasMaxLength(150);

            entity.Property(o => o.CustomerEmail)
                .HasMaxLength(200);

            entity.Property(o => o.Status)
                .IsRequired()
                .HasConversion<string>()
                .HasMaxLength(32);

            entity.Property(o => o.StatusNote)
                .HasMaxLength(500);

            entity.Property(o => o.TotalAmount)
                .HasPrecision(18, 2);

            entity.Property(o => o.IdempotencyKey)
                .HasMaxLength(128);

            entity.Property(o => o.CorrelationId)
                .HasMaxLength(128);

            entity.Property(o => o.ProcessedByWorker)
                .HasMaxLength(128);

            entity.HasMany(o => o.Items)
                .WithOne(i => i.Order)
                .HasForeignKey(i => i.OrderId)
                .OnDelete(DeleteBehavior.Cascade);

            entity.HasMany(o => o.StatusHistory)
                .WithOne(h => h.Order)
                .HasForeignKey(h => h.OrderId)
                .OnDelete(DeleteBehavior.Cascade);

            entity.HasIndex(o => o.CreatedAt);
            entity.HasIndex(o => o.Status);
            entity.HasIndex(o => o.CustomerName);
            entity.HasIndex(o => o.CorrelationId);
            entity.HasIndex(o => o.IdempotencyKey).IsUnique();
        });

        modelBuilder.Entity<OrderItem>(entity =>
        {
            entity.ToTable("order_items");
            entity.HasKey(i => i.Id);

            entity.Property(i => i.ProductName)
                .IsRequired()
                .HasMaxLength(150);

            entity.Property(i => i.UnitPrice)
                .HasPrecision(18, 2);
        });

        modelBuilder.Entity<OrderStatusHistory>(entity =>
        {
            entity.ToTable("order_status_history");
            entity.HasKey(h => h.Id);
            entity.Property(h => h.Id).ValueGeneratedNever();

            entity.Property(h => h.PreviousStatus)
                .IsRequired()
                .HasMaxLength(32);

            entity.Property(h => h.NewStatus)
                .IsRequired()
                .HasMaxLength(32);

            entity.Property(h => h.Note)
                .HasMaxLength(500);

            entity.Property(h => h.Actor)
                .HasMaxLength(128);

            entity.HasIndex(h => new { h.OrderId, h.OccurredAt });
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("outbox_messages");
            entity.HasKey(m => m.Id);

            entity.Property(m => m.MessageType)
                .IsRequired()
                .HasMaxLength(64);

            entity.Property(m => m.Exchange)
                .IsRequired()
                .HasMaxLength(128);

            entity.Property(m => m.RoutingKey)
                .IsRequired()
                .HasMaxLength(128);

            entity.Property(m => m.PayloadJson)
                .IsRequired();

            entity.Property(m => m.CorrelationId)
                .HasMaxLength(128);

            entity.Property(m => m.LastError)
                .HasMaxLength(500);

            entity.HasIndex(m => new { m.ProcessedAt, m.CreatedAt });
        });

        modelBuilder.Entity<Product>(entity =>
        {
            entity.ToTable("products");
            entity.HasKey(p => p.Id);

            entity.Property(p => p.Sku)
                .IsRequired()
                .HasMaxLength(64);

            entity.Property(p => p.Name)
                .IsRequired()
                .HasMaxLength(150);

            entity.Property(p => p.UnitPrice)
                .HasPrecision(18, 2);

            entity.HasIndex(p => p.Sku).IsUnique();
            entity.HasIndex(p => p.Name);
        });
    }

    public static Task EnsureCreatedWithRetryAsync(
        OrderDbContext db,
        ILogger logger,
        CancellationToken cancellationToken = default)
        => EnsureCreatedWithRetryAsync(db, logger, maxAttempts: 20, retryDelay: TimeSpan.FromSeconds(3), cancellationToken);

    public static async Task EnsureCreatedWithRetryAsync(
        OrderDbContext db,
        ILogger logger,
        int maxAttempts,
        TimeSpan retryDelay,
        CancellationToken cancellationToken = default)
    {
        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                await db.Database.EnsureCreatedAsync(cancellationToken);
                if (db.Database.IsRelational())
                {
                    await ApplyPostgresSchemaUpgradesAsync(db, cancellationToken);
                }

                await SeedProductsIfEmptyAsync(db, cancellationToken);
                logger.LogInformation("Database schema verified.");
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (attempt < maxAttempts && !cancellationToken.IsCancellationRequested)
            {
                logger.LogWarning(
                    ex,
                    "Database not ready (attempt {Attempt}/{Max}). Retrying in {DelaySeconds}s...",
                    attempt,
                    maxAttempts,
                    retryDelay.TotalSeconds);
                await Task.Delay(retryDelay, cancellationToken);
            }
        }
    }

    /// <summary>
    /// Ensures existing PostgreSQL databases created before schema additions receive new columns and tables idempotently.
    /// </summary>
    private static async Task ApplyPostgresSchemaUpgradesAsync(OrderDbContext db, CancellationToken cancellationToken)
    {
        const string sql = """
            ALTER TABLE orders ADD COLUMN IF NOT EXISTS "IdempotencyKey" character varying(128);
            ALTER TABLE orders ADD COLUMN IF NOT EXISTS "CorrelationId" character varying(128);
            ALTER TABLE orders ADD COLUMN IF NOT EXISTS "ProcessedByWorker" character varying(128);
            ALTER TABLE orders ADD COLUMN IF NOT EXISTS "ProcessingDurationMs" bigint;

            CREATE UNIQUE INDEX IF NOT EXISTS "IX_orders_IdempotencyKey" ON orders ("IdempotencyKey") WHERE "IdempotencyKey" IS NOT NULL;
            CREATE INDEX IF NOT EXISTS "IX_orders_CorrelationId" ON orders ("CorrelationId");

            CREATE TABLE IF NOT EXISTS order_status_history (
                "Id" uuid NOT NULL PRIMARY KEY,
                "OrderId" uuid NOT NULL REFERENCES orders ("Id") ON DELETE CASCADE,
                "PreviousStatus" character varying(32) NOT NULL,
                "NewStatus" character varying(32) NOT NULL,
                "Note" character varying(500),
                "Actor" character varying(128),
                "OccurredAt" timestamp with time zone NOT NULL
            );
            CREATE INDEX IF NOT EXISTS "IX_order_status_history_OrderId_OccurredAt" ON order_status_history ("OrderId", "OccurredAt");

            CREATE TABLE IF NOT EXISTS outbox_messages (
                "Id" uuid NOT NULL PRIMARY KEY,
                "MessageType" character varying(64) NOT NULL,
                "Exchange" character varying(128) NOT NULL,
                "RoutingKey" character varying(128) NOT NULL,
                "PayloadJson" text NOT NULL,
                "CorrelationId" character varying(128),
                "CreatedAt" timestamp with time zone NOT NULL,
                "ProcessedAt" timestamp with time zone,
                "RetryCount" integer NOT NULL DEFAULT 0,
                "LastError" character varying(500)
            );
            CREATE INDEX IF NOT EXISTS "IX_outbox_messages_ProcessedAt_CreatedAt" ON outbox_messages ("ProcessedAt", "CreatedAt");

            CREATE TABLE IF NOT EXISTS products (
                "Id" uuid NOT NULL PRIMARY KEY,
                "Sku" character varying(64) NOT NULL UNIQUE,
                "Name" character varying(150) NOT NULL,
                "UnitPrice" numeric(18,2) NOT NULL,
                "StockQuantity" integer NOT NULL,
                "UpdatedAt" timestamp with time zone NOT NULL
            );
            CREATE INDEX IF NOT EXISTS "IX_products_Name" ON products ("Name");
            """;

        await db.Database.ExecuteSqlRawAsync(sql, cancellationToken);
    }

    public static async Task SeedProductsIfEmptyAsync(OrderDbContext db, CancellationToken cancellationToken = default)
    {
        if (await db.Products.AnyAsync(cancellationToken))
        {
            return;
        }

        var now = DateTime.UtcNow;
        db.Products.AddRange(
            new Product
            {
                Id = Guid.NewGuid(),
                Sku = "LAP-XPS15",
                Name = "Laptop Dell XPS 15",
                UnitPrice = 32_000_000m,
                StockQuantity = 25,
                UpdatedAt = now
            },
            new Product
            {
                Id = Guid.NewGuid(),
                Sku = "KB-K8PRO",
                Name = "Bàn phím cơ Keychron K8",
                UnitPrice = 2_150_000m,
                StockQuantity = 50,
                UpdatedAt = now
            },
            new Product
            {
                Id = Guid.NewGuid(),
                Sku = "MOU-MX3S",
                Name = "Chuột Logitech MX Master 3S",
                UnitPrice = 2_450_000m,
                StockQuantity = 40,
                UpdatedAt = now
            },
            new Product
            {
                Id = Guid.NewGuid(),
                Sku = "MON-LG4K",
                Name = "Màn hình LG UltraFine 4K",
                UnitPrice = 11_500_000m,
                StockQuantity = 15,
                UpdatedAt = now
            },
            new Product
            {
                Id = Guid.NewGuid(),
                Sku = "AUD-XM5",
                Name = "Tai nghe Sony WH-1000XM5",
                UnitPrice = 7_900_000m,
                StockQuantity = 20,
                UpdatedAt = now
            },
            new Product
            {
                Id = Guid.NewGuid(),
                Sku = "GPU-5090",
                Name = "Card đồ họa RTX 5090 (Hết hàng)",
                UnitPrice = 65_000_000m,
                StockQuantity = 0,
                UpdatedAt = now
            });

        await db.SaveChangesAsync(cancellationToken);
    }
}
