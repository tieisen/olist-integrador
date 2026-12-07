from fastapi import APIRouter, HTTPException, status
from src.integrador.faturamento import Faturamento
from src.integrador.nota import Nota
from database.crud import nota as crudNota
import asyncio
from pydantic import BaseModel

router = APIRouter()

class NotaModel(BaseModel):
    id_loja:int
    numero:int

class NotaBaixaModel(BaseModel):
    numero: int
    
@router.post("/cancelar")
async def cancelar_nota(nota:NotaModel) -> bool:
    """
    Cancela nota
    """
    _nota = Nota(id_loja=nota.id_loja)
    if not asyncio.run(_nota.integrar_cancelamento(numero=nota.numero)):
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail="Erro ao cancelar nota")
    return True

@router.post("/baixar")
async def baixar_nota(nota: NotaBaixaModel) -> bool:
    """
    Baixar estoque de nota
    """
    
    id_loja = await crudNota.buscar_id_loja_nota(nota.numero)
    
    faturamento = Faturamento(id_loja=id_loja)
    
    result = await faturamento.baixar_nota(nunota=nota.numero)
    
    if not result.get("success"):
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=result.get("__exception__"),
        )
        
    return True