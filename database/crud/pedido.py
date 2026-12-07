import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import update
from sqlalchemy.future import select

from database.database import AsyncSessionLocal
from database.models import Ecommerce, Nota, Pedido
from src.utils.db import formatar_retorno, validar_dados
from src.utils.load_env import load_env
from src.utils.log import set_logger

load_env()
logger = set_logger(__name__)

COLUNAS_CRIPTOGRAFADAS = None


async def criar(id_loja: int, id_pedido: int, cod_pedido: str, num_pedido: int, **kwargs) -> bool:
    logger.info(f"Criando pedido {id_pedido} na loja {id_loja}")
    if kwargs:
        kwargs = validar_dados(
            modelo=Pedido, kwargs=kwargs, colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS
        )
        if not kwargs:
            return False

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Pedido).where(Pedido.id_pedido == id_pedido))
        pedido = result.scalar_one_or_none()
        if pedido:
            print(f"Pedido {id_pedido} já existe na base")
            return False

        result = await session.execute(select(Ecommerce).where(Ecommerce.id_loja == id_loja))
        ecommerce = result.scalar_one_or_none()
        if not ecommerce:
            print(f"Ecommerce não encontrado para o pedido {id_pedido} na loja {id_loja}")
            return False

        try:
            novo_pedido = Pedido(
                id_pedido=id_pedido,
                cod_pedido=cod_pedido,
                num_pedido=num_pedido,
                ecommerce_id=ecommerce.id,
                **kwargs,
            )
            session.add(novo_pedido)
            await session.commit()
            await session.refresh(novo_pedido)
            logger.info(f"Pedido {id_pedido} criado com sucesso na loja {id_loja}")
            logger.info(json.dumps(novo_pedido.__dict__, default=str, ensure_ascii=False))
            return novo_pedido.id
        except Exception as e:
            print(f"Erro ao criar pedido {id_pedido}: {e}")
            return False


async def buscar(
    id_pedido: int = None,
    num_pedido: int = None,
    cod_pedido: str = None,
    nunota: int = None,
    lista: list[int] = None,
    nunota_nota: int = None
) -> list[dict]:

    if not any([id_pedido, num_pedido, cod_pedido, nunota, lista]):
        print("Nenhum parâmetro informado")
        return False

    async with AsyncSessionLocal() as session:
        if id_pedido:
            result = await session.execute(select(Pedido).where(Pedido.id_pedido == id_pedido))
        elif num_pedido:
            result = await session.execute(select(Pedido).where(Pedido.num_pedido == num_pedido))
        elif cod_pedido:
            result = await session.execute(select(Pedido).where(Pedido.cod_pedido == cod_pedido))
        elif nunota:
            result = await session.execute(select(Pedido).where(Pedido.nunota == nunota))
        elif lista:
            result = await session.execute(select(Pedido).where(Pedido.id_pedido.in_(lista)))
        else:
            return False
        pedidos = result.scalars().all()
        if not pedidos:
            return []
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos


async def atualizar(
    id_pedido: int = None,
    num_pedido: int = None,
    nunota: int = None,
    lista_ids: list[int] = None,
    **kwargs,
) -> bool:

    if not any([id_pedido, num_pedido, nunota, lista_ids]):
        print("Nenhum parâmetro informado")
        return False

    if kwargs:
        kwargs = validar_dados(
            modelo=Pedido, kwargs=kwargs, colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS
        )
        if not kwargs:
            return False

    async with AsyncSessionLocal() as session:
        if nunota and not any([id_pedido, num_pedido, lista_ids]):
            result = await session.execute(select(Pedido).where(Pedido.nunota == nunota))
        elif nunota == -1 and kwargs.get("dh_faturamento"):
            result = await session.execute(
                select(Pedido).where(Pedido.nunota == nunota, Pedido.dh_faturamento.is_(None))
            )
        else:
            kwargs["nunota"] = nunota
            if id_pedido:
                result = await session.execute(select(Pedido).where(Pedido.id_pedido == id_pedido))
            elif num_pedido:
                result = await session.execute(
                    select(Pedido).where(Pedido.num_pedido == num_pedido)
                )
            elif lista_ids:
                result = await session.execute(
                    select(Pedido).where(Pedido.id_pedido.in_(lista_ids))
                )
            else:
                return False

        pedidos = result.scalars().all()
        if not pedidos:
            print(
                f"Pedido não encontrado. Parâmetro: {id_pedido or num_pedido or nunota or lista_ids}"
            )
            return False

        for pedido in pedidos:
            for key, value in kwargs.items():
                setattr(pedido, key, value)

        await session.commit()
        return True


async def buscar_cliente(
    id_pedido: int = None, num_pedido: int = None, cod_pedido: str = None
) -> int:

    if not any([id_pedido, num_pedido, cod_pedido]):
        print("Nenhum parâmetro informado")
        return False

    criterios = []
    if id_pedido:
        criterios.append(Pedido.id_pedido == id_pedido)
    if num_pedido:
        criterios.append(Pedido.num_pedido == num_pedido)
    if cod_pedido:
        criterios.append(Pedido.cod_pedido == cod_pedido)

    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Pedido).where(*criterios))

        pedidos = result.scalars().all()
        if not pedidos:
            return []
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos[0].get("dados_pedido", {}).get("cliente", {}).get("id")


async def buscar_cancelar(
    id_pedido: int = None, num_pedido: int = None, cod_pedido: str = None, lista: list[int] = None
) -> list[dict]:

    if not any([id_pedido, num_pedido, cod_pedido, lista]):
        print("Nenhum parâmetro informado")
        return False

    async with AsyncSessionLocal() as session:
        if id_pedido:
            result = await session.execute(
                select(Pedido).where(
                    Pedido.dh_cancelamento.is_(None), Pedido.id_pedido == id_pedido
                )
            )
        elif num_pedido:
            result = await session.execute(
                select(Pedido).where(
                    Pedido.dh_cancelamento.is_(None), Pedido.num_pedido == num_pedido
                )
            )
        elif cod_pedido:
            result = await session.execute(
                select(Pedido).where(
                    Pedido.dh_cancelamento.is_(None), Pedido.cod_pedido == cod_pedido
                )
            )
        elif lista:
            result = await session.execute(
                select(Pedido).where(Pedido.dh_cancelamento.is_(None), Pedido.id_pedido.in_(lista))
            )
        else:
            return False

        pedidos = result.scalars().all()
        if not pedidos:
            return []
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos


async def cancelar(nunota: int) -> bool:

    async with AsyncSessionLocal() as session:
        try:
            result = await session.execute(select(Pedido).where(Pedido.nunota == nunota))
            pedidos = result.scalars().all()
            if not pedidos:
                print(f"Pedido não encontrado. Parâmetro: {nunota}")
                return False

            for pedido in pedidos:
                # TODO: Alterar o setattr para o formato de dicionário para adequar ao métodos mais modernos de atualização do SQLAlchemy
                pedido.nunota = None
                pedido.dh_importacao = None
                pedido.dh_confirmacao = None
                pedido.dh_faturamento = None

            await session.commit()
            return True
        except Exception as e:
            logger.error(f"Erro ao cancelar pedido {nunota}: {e}")
            return False


async def buscar_importar(ecommerce_id: int) -> list[dict]:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Pedido)
            .where(
                Pedido.dh_importacao.is_(None),
                Pedido.dh_cancelamento.is_(None),
                Pedido.id_separacao.isnot(None),
                Pedido.ecommerce_id == ecommerce_id,
            )
            .order_by(Pedido.num_pedido)
        )
        pedidos = result.scalars().all()
        if not pedidos:
            return []
        dados_pedido = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedido


async def buscar_confirmar(ecommerce_id: int) -> list[dict]:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Pedido)
            .where(
                Pedido.dh_importacao.isnot(None),
                Pedido.dh_confirmacao.is_(None),
                Pedido.ecommerce_id == ecommerce_id,
            )
            .order_by(Pedido.num_pedido)
        )
        pedidos = result.scalars().all()
        if not pedidos:
            return []
        dados_pedido = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedido


async def buscar_checkout(ecommerce_id: int) -> list[dict]:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Pedido)
            .where(
                Pedido.dh_cancelamento.is_(None),
                Pedido.dh_faturamento.is_(None),
                Pedido.id_separacao.isnot(None),
                Pedido.ecommerce_id == ecommerce_id,
            )
            .order_by(Pedido.num_pedido)
        )
        pedidos = result.scalars().all()
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos


async def buscar_faturar(ecommerce_id: int) -> list[dict]:
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Pedido)
            .where(
                Pedido.dh_cancelamento.is_(None),
                Pedido.nunota.isnot(None),
                Pedido.dh_faturamento.is_(None),
                Pedido.ecommerce_id == ecommerce_id,
            )
            .order_by(Pedido.num_pedido)
        )
        pedidos = result.scalars().all()
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos


async def buscar_reimprimir_relatorio(ecommerce_id_list: list[int]) -> list[dict]:
    limite_importacao = datetime.now(UTC) - timedelta(days=5)
    async with AsyncSessionLocal() as session:
        result = await session.execute(
            select(Pedido)
            .where(
                Pedido.dh_cancelamento.is_(None),
                Pedido.dh_faturamento.is_(None),
                Pedido.nunota.isnot(None),
                Pedido.ecommerce_id.in_(ecommerce_id_list),
                Pedido.dh_importacao >= limite_importacao,
            )
            .order_by(Pedido.num_pedido)
        )

        pedidos = result.scalars().all()
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos


async def buscar_baixar_estoque(ecommerce_id: int = None, nunota_nota: int = None) -> list[dict]:
    if not any([ecommerce_id, nunota_nota]):
        return False

    async with AsyncSessionLocal() as session:
        if ecommerce_id:
            result = await session.execute(
                select(Pedido)
                .where(
                    Pedido.ecommerce_id == ecommerce_id,
                    Pedido.nota_.any(Nota.dh_cancelamento.is_(None)),
                    Pedido.nota_.any(Nota.baixa_estoque_ecommerce.is_(False)),
                )
                .order_by(Pedido.num_pedido)
            )

        if nunota_nota:
            result = await session.execute(
                select(Pedido)
                .where(
                    Pedido.nota_.any(Nota.nunota == nunota_nota),
                    Pedido.nota_.any(Nota.dh_cancelamento.is_(None)),
                    Pedido.nota_.any(Nota.baixa_estoque_ecommerce.is_(False)),
                )
                .order_by(Pedido.num_pedido)
            )

        pedidos = result.scalars().all()
        dados_pedidos = formatar_retorno(
            colunas_criptografadas=COLUNAS_CRIPTOGRAFADAS, retorno=pedidos
        )
        return dados_pedidos


async def resetar(id_pedido: int) -> bool:
    async with AsyncSessionLocal() as session:
        result = await session.execute(select(Pedido).filter(Pedido.id_pedido == id_pedido))
        pedido = result.scalar_one_or_none()
        if not pedido:
            print(f"Pedido não encontrado. Parâmetro: {id_pedido}")
            return False

        # TODO: Alterar o setattr para o formato de dicionário para adequar ao métodos mais modernos de atualização do SQLAlchemy
        pedido.id_separacao = None
        pedido.nunota = None
        pedido.dh_importacao = None
        pedido.dh_confirmacao = None
        pedido.dh_faturamento = None
        pedido.dh_cancelamento = None
        await session.commit()
        return True


async def informar_erro(id_pedido: int = None, nunota: int = None, erro: str = "") -> bool:
    if (id_pedido is None) == (nunota is None):
        logger.error("[informar_erro]: é necessário informar id_pedido ou nunota")
        return False

    if nunota == -1:
        logger.warning(
            "[informar_erro]: nunota -1 não identifica o lote; erro não gravado: %s", erro
        )
        return False

    filtro = Pedido.id_pedido == id_pedido if id_pedido is not None else Pedido.nunota == nunota
    try:
        async with AsyncSessionLocal() as session:
            result = await session.execute(
                update(Pedido)
                .where(filtro, Pedido.dh_cancelamento.is_(None))
                .values(erro=True, erro_descricao=erro)
            )
            await session.commit()
    except Exception as err:
        logger.error("[informar_erro]: %s", err)
        return False

    if result.rowcount == 0:
        logger.error(
            "[informar_erro]: pedido não encontrado ou cancelado | id_pedido=%s nunota=%s",
            id_pedido,
            nunota,
        )
        return False

    return True
