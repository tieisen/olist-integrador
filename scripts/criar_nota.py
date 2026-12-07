import asyncio

from database.crud import pedido as crudPedido
from database.crud import nota as crudNota

async def crairNota(nroPedido: int, nroNota: int):
    """
        Criar nota apartir de pedido.
        Script utilizado na BASE DE TESTES para criar o registro da nota
        no banco sem realizar o faturamento no Olist    
    """
    pedido = crudPedido.buscar(nunota=nroPedido)
    
    if not pedido:
        raise Exception("Pedido não encotrado na base utilizada")
    
    await crudNota.criar(id_pedido=nroPedido, id_nota=0, numero=0, serie="Teste")
    
    await crudNota.atualizar(nunota=nroNota)

if __name__ == "__main__":
    asyncio.run(crairNota(314411, 314413))