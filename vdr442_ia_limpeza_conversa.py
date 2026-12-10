# =============================================================================
# PATCH 043-B — LIMPEZA DA CONVERSA ATUAL PELO PROPRIETARIO
# Independente da limpeza de salas de meta. Nunca exclui o canal.
# =============================================================================
import asyncio
import logging
import re
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import discord

from vdr442_ia_admin import eh_proprietario_442

log = logging.getLogger("vida_rasa_442_limpeza_conversa_043")
LIMITE_MENSAGENS_043 = 250
EXPIRACAO_043 = timedelta(minutes=10)
FUSO_043 = ZoneInfo("America/Bahia")

# Restringe a ordens afirmativas sobre MENSAGENS, nao sobre excluir o canal.
ORDEM_CONVERSA_043 = re.compile(
    r"(?is)^\s*(?:por\s+favor[, ]*)?"
    r"(?:apaga|apague|apagar|limpa|limpe|limpar|deleta|delete|deletar|"
    r"exclui|exclua|excluir|remove|remova|remover)\b"
    r".{0,130}\b(?:conversa|papo|mensagens?|hist[oó]rico|chat)\b"
)
ORDEM_CHAT_043 = re.compile(
    r"(?is)^\s*(?:apaga|apague|limpa|limpe|deleta|delete)\s+"
    r"(?:esse|este|o)\s+chat\b"
)
# "Apaga essa sala" e ambiguo: nao deve excluir o canal por engano.
PEDIDO_AMBIGUO_SALA_043 = re.compile(
    r"(?i)^\\s*(?:apaga|apague|apagar|limpa|limpe|limpar)\\s+"
    r"(?:(?:essa|esta|esse|este|a|o)\\s+)?(?:sala|canal)"
    r"(?:\\s+(?:aqui|atual))?[.!?]*\\s*$"
)

PERGUNTA_043 = re.compile(
    r"(?i)^\s*(?:como|por\s+que|porque|quando|onde|"
    r"seria\s+poss[ií]vel|poderia|d[aá]\s+pra|"
    r"me\s+explica|se\s+eu)\b"
)
TODAS_043 = re.compile(
    r"(?i)\b(?:todas?\s+(?:as\s+)?mensagens|todo\s+o\s+hist[oó]rico)\b"
    r".{0,55}\b(?:canal|chat|sala|aqui)\b|"
    r"\b(?:canal|chat|sala|aqui)\b.{0,55}"
    r"\b(?:todas?\s+(?:as\s+)?mensagens|todo\s+o\s+hist[oó]rico)\b"
)
HOJE_043 = re.compile(r"(?i)\b(?:hoje|do\s+dia|deste\s+dia)\b")
RECENTES_043 = re.compile(r"(?i)\b(?:recentes?|[uú]ltimas?)\b")


def identificar_limpeza_conversa_043(pergunta):
    """Retorna (escopo, periodo) sem acionar comandos hipoteticos."""
    texto = str(pergunta or "").strip()[:300]
    if not texto or PERGUNTA_043.search(texto):
        return None
    if re.search(r"(?i)\b(?:sala|canal)\b.{0,30}\b(?:meta|metas)\b", texto):
        return None
    if not (ORDEM_CONVERSA_043.search(texto) or ORDEM_CHAT_043.search(texto)):
        return None
    # Escopo amplo precisa estar ESCRITO: nunca ampliar pela IA ou historico.
    escopo = "canal" if TODAS_043.search(texto) else "conversa"
    periodo = "hoje" if HOJE_043.search(texto) else "recentes"
    return escopo, periodo


def _inicio_periodo_043(periodo, referencia):
    if periodo == "hoje":
        agora = referencia.astimezone(FUSO_043)
        return agora.replace(hour=0, minute=0, second=0, microsecond=0).astimezone(timezone.utc)
    return referencia - timedelta(hours=24)


def _preservar_043(msg, solicitacao_id, previa_id):
    return bool(
        msg.id in (solicitacao_id, previa_id)
        or msg.pinned or msg.attachments or msg.embeds or msg.components
        or msg.type != discord.MessageType.default
    )


async def _tabela_limpeza_043(pool):
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_limpeza_conversa_043 (
                solicitacao_id BIGINT PRIMARY KEY,
                guild_id BIGINT NOT NULL,
                canal_id BIGINT NOT NULL,
                proprietario_id BIGINT NOT NULL,
                bot_id BIGINT NOT NULL,
                escopo TEXT NOT NULL,
                periodo TEXT NOT NULL,
                corte_inicio TIMESTAMPTZ NOT NULL,
                corte_fim TIMESTAMPTZ NOT NULL,
                previa_id BIGINT,
                status TEXT NOT NULL DEFAULT 'aguardando',
                apagadas INTEGER NOT NULL DEFAULT 0,
                protegidas INTEGER NOT NULL DEFAULT 0,
                falhas INTEGER NOT NULL DEFAULT 0,
                criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                executado_em TIMESTAMPTZ
            )
        """)


async def _confirmar_limpeza_043(pool, interaction, solicitacao_id):
    """Claim atomico. Nunca executar automaticamente apos deploy."""
    await _tabela_limpeza_043(pool)
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow("""
                SELECT * FROM vdr442_ia_limpeza_conversa_043
                WHERE solicitacao_id=$1 FOR UPDATE
            """, solicitacao_id)
            if row is None or row["status"] != "aguardando":
                return False, "Solicitação não encontrada ou já processada."
            if datetime.now(timezone.utc) - row["criado_em"] > EXPIRACAO_043:
                await conn.execute("""
                    UPDATE vdr442_ia_limpeza_conversa_043
                    SET status='expirada' WHERE solicitacao_id=$1
                """, solicitacao_id)
                return False, "A confirmação expirou. Faz o pedido novamente."
            if (not eh_proprietario_442(interaction.user.id)
                    or interaction.user.id != row["proprietario_id"]
                    or interaction.guild_id != row["guild_id"]
                    or interaction.channel_id != row["canal_id"]):
                return False, "Somente o proprietário que pediu pode confirmar."
            await conn.execute("""
                UPDATE vdr442_ia_limpeza_conversa_043
                SET status='executando' WHERE solicitacao_id=$1
            """, solicitacao_id)

    canal = interaction.channel
    if not isinstance(canal, (discord.TextChannel, discord.Thread)):
        return False, "Esse canal não permite a limpeza."
    me = interaction.guild.me if interaction.guild else None
    if not me or not (canal.permissions_for(me).view_channel
                      and canal.permissions_for(me).read_message_history
                      and canal.permissions_for(me).manage_messages):
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_limpeza_conversa_043
                SET status='sem_permissao' WHERE solicitacao_id=$1
            """, solicitacao_id)
        return False, "O bot precisa de Gerenciar Mensagens e Ler Histórico neste canal."

    total = protegidas = falhas = 0
    try:
        # before=mensagem do pedido impede limpar mensagens futuras.
        fim = row["corte_fim"]
        inicio = row["corte_inicio"]
        async for msg in canal.history(
            limit=LIMITE_MENSAGENS_043, before=discord.Object(id=solicitacao_id)
        ):
            if msg.created_at < inicio:
                break
            if msg.created_at > fim:
                continue
            if (row["escopo"] == "conversa"
                    and msg.author.id not in (row["proprietario_id"], row["bot_id"])):
                protegidas += 1
                continue
            if _preservar_043(msg, solicitacao_id, row["previa_id"]):
                protegidas += 1
                continue
            try:
                await msg.delete(reason=(
                    f"Vida Rasa 442: limpeza confirmada por {row['proprietario_id']}"
                ))
                total += 1
            except discord.NotFound:
                continue
            except (discord.HTTPException, discord.Forbidden):
                falhas += 1
    except Exception:
        log.exception("PATCH 043-B: varredura interrompida")
        falhas += 1
    async with pool.acquire() as conn:
        await conn.execute("""
            UPDATE vdr442_ia_limpeza_conversa_043
            SET status=$2, apagadas=$3, protegidas=$4, falhas=$5,
                executado_em=NOW() WHERE solicitacao_id=$1
        """, solicitacao_id, "concluida" if falhas == 0 else "parcial",
            total, protegidas, falhas)
    log.warning("442 limpeza canal=%s dono=%s total=%s preservadas=%s falhas=%s",
                row["canal_id"], row["proprietario_id"], total, protegidas, falhas)
    return True, (
        f"Fechou, cria. Apaguei {total} mensagens. "
        f"Preservei {protegidas} mensagens de terceiros ou protegidas."
        + (f" {falhas} exclusões falharam." if falhas else "")
    )


class ConfirmarLimpezaConversa043(discord.ui.View):
    """View persistente registrada por mensagem e vinculada ao PostgreSQL."""
    def __init__(self, pool, solicitacao_id):
        super().__init__(timeout=None)
        self.pool = pool
        self.solicitacao_id = int(solicitacao_id)
        for item in self.children:
            if isinstance(item, discord.ui.Button):
                acao = "confirm" if item.label == "Confirmar limpeza" else "cancel"
                item.custom_id = f"vdr043:limpeza:{acao}:{solicitacao_id}"

    async def interaction_check(self, interaction):
        if not eh_proprietario_442(interaction.user.id):
            await interaction.response.send_message(
                "Essa limpeza é exclusiva do proprietário.", ephemeral=True
            )
            return False
        return True

    @discord.ui.button(label="Confirmar limpeza", emoji="🗑️",
                       style=discord.ButtonStyle.danger, custom_id="vdr043:confirm")
    async def confirmar(self, interaction, button):
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            ok, texto = await _confirmar_limpeza_043(
                self.pool, interaction, self.solicitacao_id
            )
        except Exception:
            log.exception("PATCH 043-B: erro confirmando limpeza")
            ok, texto = False, "Falha técnica ao limpar. Confira os logs."
        try:
            await interaction.message.edit(view=None)
        except discord.HTTPException:
            pass
        await interaction.followup.send(
            ("✅ " if ok else "⚠️ ") + texto, ephemeral=True
        )
        self.stop()

    @discord.ui.button(label="Cancelar", emoji="❌",
                       style=discord.ButtonStyle.secondary, custom_id="vdr043:cancel")
    async def cancelar(self, interaction, button):
        if not interaction.guild or not interaction.channel:
            await interaction.response.send_message("Canal indisponível.", ephemeral=True)
            return
        await _tabela_limpeza_043(self.pool)
        async with self.pool.acquire() as conn:
            resultado = await conn.execute("""
                UPDATE vdr442_ia_limpeza_conversa_043
                SET status='cancelada'
                WHERE solicitacao_id=$1 AND status='aguardando'
                  AND guild_id=$2 AND canal_id=$3 AND proprietario_id=$4
            """, self.solicitacao_id, interaction.guild_id,
                interaction.channel_id, interaction.user.id)
        if not resultado.endswith("1"):
            await interaction.response.send_message(
                "Essa solicitação já foi processada.", ephemeral=True
            )
            return
        self.stop()
        await interaction.response.edit_message(
            content="Fechou, limpeza cancelada. Nada foi apagado.",
            embed=None, view=None
        )


async def solicitar_limpeza_conversa_043(mensagem, bot, pool, pergunta):
    """Solicita com previa, nunca apaga sem clique explicito do proprietario."""
    if PEDIDO_AMBIGUO_SALA_043.fullmatch(str(pergunta or "").strip()):
        await mensagem.reply(
            "Tu quer **limpar as mensagens** ou **excluir o canal inteiro**, cria? "
            "Pra limpar sem mexer no canal, manda: '442 limpa as mensagens deste chat'.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True
    pedido = identificar_limpeza_conversa_043(pergunta)
    if pedido is None:
        return False
    if not eh_proprietario_442(mensagem.author.id):
        await mensagem.reply(
            "Limpeza do canal é ordem exclusiva do proprietário, cria.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True
    if not pool or not mensagem.guild or not bot.user:
        await mensagem.reply(
            "Banco ou bot indisponível; não vou apagar nada sem auditoria.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True
    canal = mensagem.channel
    if not isinstance(canal, (discord.TextChannel, discord.Thread)):
        await mensagem.reply(
            "Só consigo limpar conversas em canal de texto ou thread.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True
    eu = mensagem.guild.me
    if not eu or not (canal.permissions_for(eu).view_channel
                      and canal.permissions_for(eu).read_message_history
                      and canal.permissions_for(eu).manage_messages):
        await mensagem.reply(
            "Entendi tua ordem, mas tô sem Gerenciar Mensagens ou Ler Histórico aqui.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True

    escopo, periodo = pedido
    fim = datetime.now(timezone.utc)
    inicio = _inicio_periodo_043(periodo, fim)
    try:
        await _tabela_limpeza_043(pool)
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO vdr442_ia_limpeza_conversa_043
                    (solicitacao_id,guild_id,canal_id,proprietario_id,bot_id,
                     escopo,periodo,corte_inicio,corte_fim)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT(solicitacao_id) DO NOTHING
            """, mensagem.id, mensagem.guild.id, canal.id,
                mensagem.author.id, bot.user.id, escopo, periodo, inicio, fim)
        descricao_escopo = (
            "todas as mensagens elegíveis" if escopo == "canal"
            else "as mensagens suas e do 442"
        )
        descricao_periodo = (
            "desde 00:00 de hoje (Bahia)" if periodo == "hoje"
            else "das últimas 24 horas"
        )
        embed = discord.Embed(
            title="👑 VIDA RASA 442 • CONFIRMAR LIMPEZA",
            description=(
                f"**Destino:** {canal.mention}\n"
                f"**Escopo:** {descricao_escopo}\n"
                f"**Período:** {descricao_periodo}\n"
                f"**Limite:** {LIMITE_MENSAGENS_043} mensagens examinadas\n"
                "**Proteções:** mensagens fixadas, anexos, embeds e botões preservados.\n\n"
                "**A exclusão é irreversível. Confirmar?**"
            ),
            color=discord.Color.orange()
        )
        preview = await mensagem.reply(
            embed=embed,
            view=ConfirmarLimpezaConversa043(pool, mensagem.id),
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_limpeza_conversa_043
                SET previa_id=$2
                WHERE solicitacao_id=$1 AND status='aguardando'
            """, mensagem.id, preview.id)
        return True
    except Exception:
        log.exception("PATCH 043-B: falha preparando confirmacao")
        await mensagem.reply(
            "Não consegui preparar a confirmação com auditoria; nada foi apagado.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        return True


async def restaurar_limpezas_conversa_043(bot, pool, guild_id):
    """Restaura botões pendentes apos restart; valida expiracao no clique."""
    if not pool:
        return
    try:
        await _tabela_limpeza_043(pool)
        async with pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT solicitacao_id, previa_id
                FROM vdr442_ia_limpeza_conversa_043
                WHERE guild_id=$1 AND status='aguardando'
                  AND previa_id IS NOT NULL
                  AND criado_em >= NOW() - INTERVAL '10 minutes'
            """, guild_id)
        for row in rows:
            bot.add_view(
                ConfirmarLimpezaConversa043(pool, row["solicitacao_id"]),
                message_id=int(row["previa_id"])
            )
        log.info("PATCH 043-B: %d confirmacoes de limpeza restauradas", len(rows))
    except Exception:
        log.exception("PATCH 043-B: falha restaurando confirmacoes")
