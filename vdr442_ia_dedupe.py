# =============================================================================
# PATCH 036 — UMA RESPOSTA POR MENSAGEM DO DISCORD (inclusive multi-instância)
# =============================================================================
import asyncio
import logging
import time

log = logging.getLogger("vida_rasa_442_dedupe")
_trava_local_036 = asyncio.Lock()
_processadas_local_036 = {}
_ultima_limpeza_036 = 0.0
_TTL_LOCAL_036 = 3 * 24 * 60 * 60


async def reivindicar_mensagem_442(mensagem, pool):
    """Retorna True só para o PRIMEIRO processamento da mensagem.

    O identificador é o ID real da mensagem, não o texto ou ID do membro.
    O INSERT atômico é compartilhado por todas as instâncias que usam o mesmo
    PostgreSQL. Nenhuma resposta administrativa ou da Groq pode sair antes dele.
    """
    global _ultima_limpeza_036
    if not mensagem.guild:
        return False
    guild_id = int(mensagem.guild.id)
    mensagem_id = int(mensagem.id)
    chave = (guild_id, mensagem_id)
    agora = time.monotonic()

    # Protege chamadas duplicadas dentro do mesmo processo, sem segurar lock
    # durante operações de rede ou geração de respostas.
    async with _trava_local_036:
        if chave in _processadas_local_036:
            log.info(
                "PATCH 036: evento duplicado local ignorado; mensagem=%s", mensagem_id
            )
            return False
        _processadas_local_036[chave] = agora
        if len(_processadas_local_036) > 6000:
            antigas = [
                k for k, quando in _processadas_local_036.items()
                if agora - quando >= _TTL_LOCAL_036
            ]
            for k in antigas:
                _processadas_local_036.pop(k, None)

    if pool is None:
        log.warning(
            "PATCH 036: PostgreSQL indisponível; bloqueio apenas local %s",
            mensagem_id
        )
        return True

    try:
        async with pool.acquire() as conn:
            await conn.execute("""
                CREATE TABLE IF NOT EXISTS vdr442_ia_respostas_unicas_036 (
                    guild_id BIGINT NOT NULL,
                    mensagem_id BIGINT NOT NULL,
                    primeiro_processamento TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    PRIMARY KEY(guild_id, mensagem_id)
                )
            """)
            registrado = await conn.fetchval("""
                INSERT INTO vdr442_ia_respostas_unicas_036
                    (guild_id, mensagem_id)
                VALUES($1, $2)
                ON CONFLICT(guild_id, mensagem_id) DO NOTHING
                RETURNING mensagem_id
            """, guild_id, mensagem_id)
            if registrado is None:
                log.warning(
                    "PATCH 036: evento já processado em outra instância; mensagem=%s",
                    mensagem_id
                )
                return False
            # A limpeza é limitada a uma tentativa a cada 3 horas por processo.
            if agora - _ultima_limpeza_036 > 3 * 60 * 60:
                _ultima_limpeza_036 = agora
                try:
                    await conn.execute("""
                        DELETE FROM vdr442_ia_respostas_unicas_036
                        WHERE primeiro_processamento < NOW() - INTERVAL '3 days'
                    """)
                except Exception:
                    log.exception("PATCH 036: limpeza da tabela dedupe falhou")
            return True
    except Exception:
        # A indisponibilidade de uma tabela nova não paralisa o bot, mas
        # o log explicita que proteção ENTRE instâncias está degradada.
        log.exception(
            "PATCH 036: não foi possível confirmar exclusividade no banco; "
            "bloqueio local permanece, mensagem=%s",
            mensagem_id
        )
        return True
