# Data Engineering Discipline Rules

1. **Financial Precision (No Floats):**
   - Mọi trường `price`, `quantity`, `quote_quantity`, `spread`, `mid_price` phải dùng `decimal.Decimal` trong Python và `NUMERIC` trong PostgreSQL/TimescaleDB.
2. **UTC Everywhere:**
   - Mọi mốc thời gian nội bộ phải là UTC (`datetime.now(timezone.utc)` hoặc epoch milliseconds). Không dùng naive `datetime.now()`.
3. **Bronze Immutability & Idempotency:**
   - Tầng Bronze (`.parquet`) chỉ append, không sửa/xóa.
   - Tầng Silver/Gold (TimescaleDB) bắt buộc idempotent (`ON CONFLICT`).
4. **Order Book L2 Continuity:**
   - Luôn kiểm tra `U == previous_u + 1` khi live. Nếu phát hiện gap, chuyển ngay `DESYNCHRONIZED`, xóa state và gọi REST resync; không ghi snapshot khi chưa `SYNCHRONIZED`.
5. **Pydantic v2 Only:**
   - Dùng `ConfigDict(populate_by_name=True)` và `Field(..., pattern=...)`.
6. **Observability:**
   - Không dùng `print()`. Luôn log qua `structlog` JSON và cập nhật Prometheus metrics tương ứng.
