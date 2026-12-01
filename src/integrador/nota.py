import os
import json
from datetime import datetime
from src.integrador.faturamento import Faturamento
from src.olist.nota import Nota as NotaOlist
from src.olist.financeiro import Receita as FinOlist
from src.olist.pedido import Pedido as PedidoOlist
from src.sankhya.nota import Nota as NotaSnk
from database.crud import nota as crudNota
from database.crud import ecommerce as crudEcommerce
from database.crud import log as crudLog
from database.crud import log_pedido as crudLogPed
from src.utils.decorador import contexto, carrega_dados_ecommerce, log_execucao
from src.utils.log import set_logger
from src.utils.load_env import load_env
load_env()
logger = set_logger(__name__)

class Nota:

    def __init__(self, id_loja:int, codemp: int = None):
        self.id_loja:int=id_loja
        self.log_id:int=None
        self.contexto:str='nota'
        self.dados_ecommerce:dict=None
        self.req_time_sleep:float=float(os.getenv('REQ_TIME_SLEEP', 1.5))

    @contexto
    @carrega_dados_ecommerce
    async def gerar(self,dados_pedido:dict,**kwargs) -> dict:
        """
        Gera NF no Olist
            :param dados_pedido: dicionário com os dados do pedido no Olist
            :return dict: dicionário com status, dados da NF gerada e erro
        """

        print(f"[gerar]: dados do pedido: {dados_pedido}")
        print(f"[gerar]: Gerando a nota para o pedido {dados_pedido.get('numero')}...")
        if not self.log_id:
            self.log_id = await crudLog.criar(empresa_id=self.dados_ecommerce.get('empresa_id'),
                                              de='olist',
                                              para='olist',
                                              contexto=kwargs.get('_contexto'))  

        pedido_olist = PedidoOlist(empresa_id=self.dados_ecommerce.get('empresa_id'))
        try:
            # Gera NF no Olist
            dados_nota_olist = await pedido_olist.gerar_nf(id=dados_pedido.get('id_pedido'))
            print(f"[gerar]: dados_nota_olist: {dados_nota_olist}")
            if not dados_nota_olist:
                print(f"Erro ao gerar nota para o pedido {dados_pedido.get('id_pedido')}")
                raise Exception(dados_nota_olist)
            
            if dados_nota_olist.get('mensagem'):
                nota_olist = NotaOlist(id_loja=self.id_loja,empresa_id=self.dados_ecommerce.get('empresa_id'))
                print(f"[gerar]: nota_olist: {nota_olist}")
                dados_nota_olist = await nota_olist.buscar(cod_pedido=dados_pedido.get('cod_pedido'))

            eh_parcelado:bool = True if len(dados_pedido['dados_pedido']['pagamento'].get('parcelas',[])) > 1 else False
            
            # Atualiza nota
            ack = await crudNota.criar(id_pedido=dados_pedido.get('id_pedido'),
                                       id_nota=dados_nota_olist.get('id'),
                                       numero=int(dados_nota_olist.get('numero')),
                                       serie=str(dados_nota_olist.get('serie')),
                                       parcelado=eh_parcelado)
            if not ack:
                msg = f"Erro ao atualizar status da nota. id_pedido: {dados_pedido.get('id_pedido')}, id_nota: {dados_nota_olist.get('id')}, numero: {dados_nota_olist.get('numero')}, serie: {dados_nota_olist.get('serie')}, parcelado: {eh_parcelado}"
                raise Exception(msg)            
            return {"success": True, "dados_nota":dados_nota_olist, "__exception__": None}
        except Exception as e:
            print(e)
            logger.error(f"Erro: {e}")
            return {"success": False, "dados_nota": None, "__exception__": str(e)}

    @contexto
    @carrega_dados_ecommerce
    async def emitir(self,dados_nota:dict,**kwargs) -> dict:
        """
        Autoriza NF do Olist na Sefaz
            :param dados_nota: dicionário com os dados da NF
            :return dict: dicionário com status, chave de acesso da NF autorizada e erro
        """
        if not self.log_id:
            self.log_id = await crudLog.criar(empresa_id=self.dados_ecommerce.get('empresa_id'),
                                              de='olist',
                                              para='olist',
                                              contexto=kwargs.get('_contexto'))  

        nota_olist = NotaOlist(id_loja=self.id_loja,empresa_id=self.dados_ecommerce.get('empresa_id'))
        try:
            # Emite a nota
            dados_emissao = await nota_olist.emitir(id=dados_nota.get('id'))
            if not dados_emissao:
                print(f"Erro ao emitir nota para o pedido {dados_nota.get('id')}")
                msg = f"Erro ao emitir nota"
                raise Exception(msg)
            
            # Atualiza a nota no banco de dados
            ack = await crudNota.atualizar(id_nota=dados_nota.get('id'),
                                           chave_acesso=dados_emissao.get('chaveAcesso'),
                                           dh_emissao=datetime.now())
            if not ack:
                msg = f"Erro ao atualizar status da nota"
                raise Exception(msg)
                        
            return {"success": True, "chave_acesso":dados_emissao.get('chaveAcesso'), "__exception__": None}
        except Exception as e:
            return {"success": False, "chave_acesso": None, "__exception__": str(e)}        

    @carrega_dados_ecommerce
    async def receber_conta(self,dados_nota:dict,**kwargs) -> dict:
        """
        Busca o lançamento de contas a receber referente à NF no Olist
            :param dados_nota: dicionário com os dados da NF
            :return dict: dicionário com status, dados do lançamento e erro
        """
        if not self.log_id:
            self.log_id = await crudLog.criar(empresa_id=self.dados_ecommerce.get('empresa_id'),
                                              de='olist',
                                              para='olist',
                                              contexto=kwargs.get('_contexto'))  

        try:            
            # Busca contas a receber no Olist
            finOlist = FinOlist(id_loja=self.id_loja,empresa_id=self.dados_ecommerce.get('empresa_id'))
            dados_financeiro = await finOlist.buscar(serieNf=str(dados_nota.get('serie')),                                                                  
                                                     numeroNf=str(dados_nota.get('numero')).zfill(6))
            if not dados_financeiro:
                msg = f"Erro ao buscar contas a receber da nota"
                raise Exception(msg)
            
            # Atualiza a nota no banco de dados
            ack = await crudNota.atualizar(id_nota=dados_nota.get('id'),
                                           id_financeiro=dados_financeiro.get('id'))
            if not ack:
                msg = f"Erro ao atualizar contas a receber da nota"
                raise Exception(msg)            
            return {"success": True, "dados_financeiro":dados_financeiro, "__exception__": None}
        except Exception as e:
            logger.error("Erro ao receber conta: %s",str(e))
            return {"success": False, "dados_financeiro": None, "__exception__": str(e)}
    
    async def registrar_cancelamento(self,dados_nota:dict) -> dict:
        """
        Regitra o cancelamento de uma NF            
            :param dados_nota: dicionário com os dados da NF
            :return dict: dicionário com status e erro
        """
        try:
            # Atualiza a nota no banco de dados
            ack = await crudNota.atualizar(id_nota=dados_nota.get('id'),dh_cancelamento=datetime.now()) 
            if not ack:
                msg = f"Erro ao atualizar status da nota"
                raise Exception(msg)                        
            return {"success": True, "__exception__": None}
        except Exception as e:
            return {"success": False, "__exception__": str(e)}
    
    @carrega_dados_ecommerce
    async def cancelar(self,id:int=None,chave:str=None,numero:int=None) -> dict:
        """
        Exclui uma nota de venda no Sankhya. Somente para importação por pedido.
            :param id: ID da NF no Olist
            :param chave: chave de acesso da NF
            :param numero: número da NF
            :return dict: dicionário com status, dados da nota e erro
        """        
        nota_snk = NotaSnk(empresa_id=self.dados_ecommerce.get('empresa_id'))
        try:
            # Busca nota
            numero_ecommerce:dict={}
            if numero:
                numero_ecommerce = {
                    "numero":numero,
                    "ecommerce":self.dados_ecommerce.get('id')
                }            
            dados_nota = await crudNota.buscar(id_nota=id,
                                               chave_acesso=chave,
                                               numero_ecommerce=numero_ecommerce)
            if not dados_nota:
                msg = f"Nota não encontrada"
                raise Exception(msg)            
            # Excluir nota
            ack = await nota_snk.excluir(nunota=dados_nota.get('nunota'))
            if not ack:
                msg = "Erro ao excluir nota."
                raise Exception(msg)                        
            return {"success": True, "dados_nota":dados_nota, "__exception__": None}
        except Exception as e:
            return {"success": False, "dados_nota":None, "__exception__": str(e)}

    @contexto
    @log_execucao
    @carrega_dados_ecommerce
    async def integrar_cancelamento(self,id:int=None,chave:str=None,numero:int=None,**kwargs) -> bool:
        """
        Rotina para excluir uma nota de venda no Sankhya. Somente para importação por pedido.
            :param id: ID da NF no Olist
            :param chave: chave de acesso da NF
            :param numero: número da NF
            :return bool: status da operação
        """ 
        self.log_id = await crudLog.criar(empresa_id=self.dados_ecommerce.get('empresa_id'),
                                          de='olist',
                                          para='sankhya',
                                          contexto=kwargs.get('_contexto'))

        dados_nota:dict={}
        try:
            ack = await self.cancelar(id=id,
                                      chave=chave,
                                      numero=numero)
            if not ack.get('success'):
                raise Exception
            
            dados_nota = ack.get('dados_nota')
            if not dados_nota:
                raise Exception                
            
            ack = await self.registrar_cancelamento(dados_nota=dados_nota)
            if not ack.get('success'):
                raise Exception          
        except:
            pass
        finally:
            await crudLogPed.criar(log_id=self.log_id,
                                   pedido_id=ack.get('pedido_id'),
                                   evento='N',
                                   sucesso=ack.get('success'),
                                   obs=ack.get('__exception__',None))             

        # Atualiza log
        status_log = False if await crudLogPed.buscar_falhas(self.log_id) else True
        await crudLog.atualizar(id=self.log_id,sucesso=status_log)
        return status_log

    async def baixar_nota(self, nunota:int) -> dict:
        """
            Rotina para realizar a baixa de uma nota de transferência que
            não foi baixada.
            param nunota: Nro único da nota. Default=-1
        """
        
        nota = await crudNota.buscar(
            nunota=nunota, 
            numero_ecommerce={"numero":self.id_loja}
        )
        
        ecommerce = await crudEcommerce.buscar(id_loja=self.id_loja)
        
        if not ecommerce:
            return {"success": False, "__exception__": "Error"}
        
        if not nota:
            logger.error(f"Nota não encontrada para a loja {self.id_loja}")
            return {"success": False, "__exception__": "Error"}

        if nota.get("baixa_estoque_ecommerce"):
            return {"success": False, "__exception__": "Error"}
        
        faturamento = Faturamento(id_loja=self.id_loja, empresa_id=ecommerce.get("empresa_id"))
        
        return await faturamento.baixar_ecommerce(nunota_nota=nunota)
        
        
        
        