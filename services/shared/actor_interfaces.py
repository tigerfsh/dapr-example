from dapr.actor import ActorInterface, actormethod


class ShelfActorInterface(ActorInterface):
    @actormethod(name="SetWeight")
    async def set_weight(self, weight: float) -> None: ...

    @actormethod(name="GetWeight")
    async def get_weight(self) -> float: ...

    @actormethod(name="SetTemperature")
    async def set_temperature(self, temp: float) -> None: ...

    @actormethod(name="GetTemperature")
    async def get_temperature(self) -> float: ...

    @actormethod(name="OnProductScan")
    async def on_product_scan(self, product: str) -> int: ...

    @actormethod(name="IncrementViewCount")
    async def increment_view_count(self) -> int: ...


class ProductSalesInterface(ActorInterface):
    @actormethod(name="IncrementSales")
    async def increment_sales(self, quantity: int) -> int: ...

    @actormethod(name="GetSales")
    async def get_sales(self) -> int: ...
