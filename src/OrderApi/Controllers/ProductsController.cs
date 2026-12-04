using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using Shared.Contracts;
using Shared.Data;

namespace OrderApi.Controllers;

[ApiController]
[Route("products")]
public class ProductsController : ControllerBase
{
    private readonly OrderDbContext _db;

    public ProductsController(OrderDbContext db)
    {
        _db = db;
    }

    /// <summary>
    /// Lấy danh sách sản phẩm và tồn kho hiện tại.
    /// </summary>
    [HttpGet]
    [ProducesResponseType(typeof(List<ProductResponse>), StatusCodes.Status200OK)]
    public async Task<ActionResult<List<ProductResponse>>> GetProducts(CancellationToken cancellationToken = default)
    {
        await OrderDbContext.SeedProductsIfEmptyAsync(_db, cancellationToken);

        var products = await _db.Products
            .AsNoTracking()
            .OrderBy(p => p.Name)
            .ToListAsync(cancellationToken);

        return Ok(products.Select(p => p.ToResponse()).ToList());
    }

    /// <summary>
    /// Nhập thêm tồn kho cho sản phẩm để kiểm thử luồng đặt hàng thành công/hết hàng.
    /// </summary>
    [HttpPost("{id:guid}/restock")]
    [ProducesResponseType(typeof(ProductResponse), StatusCodes.Status200OK)]
    [ProducesResponseType(StatusCodes.Status400BadRequest)]
    [ProducesResponseType(StatusCodes.Status404NotFound)]
    public async Task<ActionResult<ProductResponse>> Restock(
        Guid id,
        [FromBody] RestockProductRequest request,
        CancellationToken cancellationToken = default)
    {
        if (request is null || request.Quantity <= 0)
        {
            return BadRequest(new { message = "Restock quantity must be greater than 0." });
        }

        var product = await _db.Products.FirstOrDefaultAsync(p => p.Id == id, cancellationToken);
        if (product is null)
        {
            return NotFound(new { message = $"Product '{id}' not found." });
        }

        product.StockQuantity += request.Quantity;
        product.UpdatedAt = DateTime.UtcNow;
        await _db.SaveChangesAsync(cancellationToken);

        return Ok(product.ToResponse());
    }
}
