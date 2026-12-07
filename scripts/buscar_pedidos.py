from src.scheduler.jobs.pedidos import receber_pedido_lote

async def buscar():
    return await receber_pedido_lote()

if __name__ == "__main__":
    import asyncio
    asyncio.run(buscar())