# ══════════════════════════════════════════════════════════════════════════════
# PATCH 028 — VIDA RASA 442: ADMINISTRAÇÃO EXCLUSIVA DO PROPRIETÁRIO
# Discord ID do proprietário autorizado: 467673818375389194
# Ações destrutivas exigem confirmação pelo MESMO usuário e em prazo limitado.
# Sem eval/exec, sem comandos arbitrários e sem alteração das permissões da IA.
# ══════════════════════════════════════════════════════════════════════════════
import asyncio
import json
import logging
import re
import uuid

import discord

logger = logging.getLogger("vdr442_ia_admin")
PROPRIETARIO_442_ID = 467673818375389194

# Pedidos de expulsão incluem kick/expulsar; "banir" NÃO é sinônimo de expulsar.
EXPULSAR_442 = re.compile(
    r"(?i)\b(?:expuls(?:a|ar|e|e-o|e-a|e\s+o|e\s+a)|"
    r"kick(?:a|ar)?|remov(?:a|er)|retir(?:a|ar))\b"
    r".{0,100}\b(?:membro|usu[aá]rio|servidor|discord|da\s+fac[cç][aã]o|do\s+servidor)\b"
)
EXPULSAR_CURTO_442 = re.compile(r"(?i)^\s*(?:expuls(?:a|ar|e)|kick(?:a|ar)?)\b")
APAGAR_SALA_442 = re.compile(
    r"(?i)\b(?:apag(?:a|ar|ue)|exclu(?:i|ir|a)|delet(?:a|ar|e)|remov(?:a|er))\b"
    r".{0,100}\b(?:sala|canal)\b.{0,45}\b(?:meta|metas)\b|"
    r"\b(?:sala|canal)\b.{0,20}\b(?:meta|metas)\b.{0,55}"
    r"\b(?:apag(?:a|ar|ue)|exclu(?:i|ir|a)|delet(?:a|ar|e))\b"
)
ALVO_MENCAO_442 = re.compile(r"<@!?(\d{15,22})>")
ALVO_ID_442 = re.compile(r"(?<!\d)(\d{15,22})(?!\d)")
ALVO_PASSAPORTE_442 = re.compile(
    r"(?i)\b(?:passaporte|pass|membro|usu[aá]rio)\s*(?:n[oº°.]\s*)?[:#-]?\s*(\d{1,9})\b"
)
ALVO_APOS_EXPULSAR_442 = re.compile(
    r"(?i)\b(?:expulsa|expulsar|expulse|kicka|kickar)\s+"
    r"(?:o|a)?\s*(?:membro|usu[aá]rio)?\s*(\d{1,9})\b"
)


def eh_proprietario_442(user_id):
    return int(user_id or 0) == PROPRIETARIO_442_ID


def identificar_ordem_442(texto):
    """Retorna (ação, seletor) ou None. Não encaminhar textos livres à execução."""
    texto = str(texto or "")[:1500]
    expulsar = bool(EXPULSAR_442.search(texto) or EXPULSAR_CURTO_442.search(texto))
    sala = bool(APAGAR_SALA_442.search(texto))
    if not expulsar and not sala:
        return None
    if re.search(r"(?i)\b(?:como|poderia|seria\s+poss[ií]vel|explica|tutorial|simula)\b", texto):
        return None
    m = ALVO_MENCAO_442.search(texto) or ALVO_ID_442.search(texto)
    if m:
        return ("expulsar_e_sala" if expulsar and sala else
                "expulsar" if expulsar else "sala", ("discord", m.group(1)))
    m = ALVO_PASSAPORTE_442.search(texto) or ALVO_APOS_EXPULSAR_442.search(texto)
    if m:
        return ("expulsar_e_sala" if expulsar and sala else
                "expulsar" if expulsar else "sala", ("passaporte", m.group(1)))
    return ("expulsar_e_sala" if expulsar and sala else
            "expulsar" if expulsar else "sala", None)


def _resolver_alvo_442(guild, seletor):
    """Resolve membro inequivocamente; não usa aproximação ambígua."""
    if seletor is None:
        return None, "Informe @membro, ID do Discord ou passaporte, por exemplo: 442, expulsa o membro 820 e exclui a sala de meta."
    tipo, valor = seletor
    if tipo == "discord":
        membro = guild.get_member(int(valor))
        if not membro:
            return None, "Não encontrei esse Discord ID entre os integrantes do servidor."
        return membro, None
    # Passaportes aparecem como primeiro grupo do apelido: 820 - Leon.
    padrao = re.compile(r"^\s*" + re.escape(str(int(valor))) + r"(?=\D|$)")
    encontrados = [
        membro for membro in guild.members
        if padrao.search(membro.nick or membro.display_name or "")
    ]
    if not encontrados:
        return None, ("Não encontrei o passaporte " + valor +
                      " em nenhum apelido do servidor. Use a menção ou ID do Discord.")
    if len(encontrados) != 1:
        return None, "Encontrei mais de um membro com esse passaporte. Use @membro."
    return encontrados[0], None


async def _buscar_meta_442(pool, user_id):
    if pool is None:
        raise RuntimeError("Banco de dados indisponível. Não executarei uma remoção sem registrar a meta.")
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "SELECT * FROM metas WHERE user_id=$1", str(user_id)
        )


async def _tabela_auditoria_admin_442(pool):
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_admin_auditoria (
                operacao_id UUID PRIMARY KEY,
                guild_id BIGINT NOT NULL,
                executor_id BIGINT NOT NULL,
                alvo_id BIGINT NOT NULL,
                acao TEXT NOT NULL,
                status TEXT NOT NULL,
                detalhes TEXT NOT NULL DEFAULT '',
                meta_snapshot JSONB,
                canal_id BIGINT,
                criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)


async def _registrar_admin_442(pool, operacao_id, guild_id, alvo_id,
                               acao, status, detalhes, canal_id, snapshot):
    if pool is None:
        raise RuntimeError("Auditoria administrativa indisponível")
    await _tabela_auditoria_admin_442(pool)
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO vdr442_ia_admin_auditoria(
                operacao_id,guild_id,executor_id,alvo_id,acao,status,
                detalhes,canal_id,meta_snapshot
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb)
            ON CONFLICT(operacao_id) DO UPDATE SET
                status=EXCLUDED.status, detalhes=EXCLUDED.detalhes,
                atualizado_em=NOW()
        """, operacao_id, guild_id, PROPRIETARIO_442_ID, alvo_id,
             acao, status, detalhes[:1500], canal_id,
             json.dumps(snapshot, ensure_ascii=False, default=str) if snapshot else None)


class ConfirmacaoAdministrativa442(discord.ui.View):
    """Confirmar e executar uma vez, sem se apoiar na resposta do modelo de IA."""
    def __init__(self, bot, pool, owner_id, guild_id, alvo_id, acao,
                 canal_id, snapshot):
        super().__init__(timeout=120)
        self.bot = bot
        self.pool = pool
        self.owner_id = owner_id
        self.guild_id = guild_id
        self.alvo_id = alvo_id
        self.acao = acao
        self.canal_id = canal_id
        self.snapshot = snapshot
        self.operacao_id = uuid.uuid4()
        self.trava = asyncio.Lock()
        self.executado = False

    async def interaction_check(self, interaction):
        if (not eh_proprietario_442(interaction.user.id)
                or interaction.user.id != self.owner_id
                or interaction.guild_id != self.guild_id):
            await interaction.response.send_message(
                "⛔ Apenas o proprietário que iniciou a solicitação pode confirmar.",
                ephemeral=True
            )
            return False
        return True

    @discord.ui.button(label="Confirmar operação", style=discord.ButtonStyle.danger,
                       emoji="✅")
    async def confirmar(self, interaction, button):
        await interaction.response.defer(ephemeral=True, thinking=True)
        async with self.trava:
            if self.executado:
                await interaction.followup.send(
                    "Essa solicitação já foi processada.", ephemeral=True
                )
                return
            self.executado = True
            for item in self.children:
                if isinstance(item, discord.ui.Button):
                    item.disabled = True
            guild = self.bot.get_guild(self.guild_id)
            resultado = []
            if guild is None:
                await interaction.followup.send(
                    "Servidor indisponível. Nenhuma ação executada.", ephemeral=True
                )
                self.stop()
                return
            try:
                # Busca e valida a meta novamente (ela pode ter mudado entre os cliques).
                meta = await _buscar_meta_442(self.pool, self.alvo_id)
                canal = guild.get_channel(int(meta["canal_id"])) if meta else None
                if self.acao in ("sala", "expulsar_e_sala"):
                    if meta is None or canal is None or canal.id != self.canal_id:
                        await interaction.followup.send(
                            "A sala de metas mudou ou não existe mais. "
                            "Não executei a operação; solicite novamente.",
                            ephemeral=True
                        )
                        self.stop()
                        return
                membro = guild.get_member(self.alvo_id)
                if self.acao in ("expulsar", "expulsar_e_sala"):
                    if membro is None:
                        await interaction.followup.send(
                            "O membro não está mais no servidor. Nenhuma ação executada.",
                            ephemeral=True
                        )
                        self.stop()
                        return
                    me = guild.me
                    if (membro.id in (PROPRIETARIO_442_ID, self.bot.user.id, guild.owner_id)
                            or me is None or not me.guild_permissions.kick_members
                            or me.top_role <= membro.top_role):
                        await interaction.followup.send(
                            "Expulsão bloqueada: alvo protegido ou hierarquia/permissões "
                            "do Discord insuficientes. Nada foi executado.",
                            ephemeral=True
                        )
                        self.stop()
                        return
                if self.acao in ("sala", "expulsar_e_sala"):
                    if not guild.me or not guild.me.guild_permissions.manage_channels:
                        await interaction.followup.send(
                            "O bot precisa de Gerenciar Canais. Nada foi executado.",
                            ephemeral=True
                        )
                        self.stop()
                        return

                await _registrar_admin_442(
                    self.pool, self.operacao_id, guild.id, self.alvo_id,
                    self.acao, "iniciada", "Identidade e permissões validadas",
                    self.canal_id, self.snapshot
                )
                if self.acao in ("expulsar", "expulsar_e_sala"):
                    await membro.kick(
                        reason=f"Vida Rasa 442: ordem confirmada pelo proprietário {self.owner_id}"
                    )
                    resultado.append("✅ Membro expulso do servidor.")
                if self.acao in ("sala", "expulsar_e_sala"):
                    await canal.delete(
                        reason=f"Vida Rasa 442: ordem confirmada pelo proprietário {self.owner_id}"
                    )
                    resultado.append("✅ Sala individual de metas excluída.")
                    resultado.append(
                        "🗂️ Dados da meta preservados no registro de auditoria. "
                        "A rotina existente de exclusão de canal poderá remover a linha ativa da meta."
                    )
                await _registrar_admin_442(
                    self.pool, self.operacao_id, guild.id, self.alvo_id,
                    self.acao, "concluída", "; ".join(resultado),
                    self.canal_id, self.snapshot
                )
                logger.warning(
                    "442 ADMIN conclusão id=%s guild=%s target=%s action=%s",
                    self.operacao_id, guild.id, self.alvo_id, self.acao
                )
                await interaction.followup.send(
                    "\n".join(resultado) + f"\nAuditoria: `{self.operacao_id}`",
                    ephemeral=True
                )
            except Exception:
                logger.exception(
                    "442 ADMIN falha em operação %s", self.operacao_id
                )
                try:
                    await _registrar_admin_442(
                        self.pool, self.operacao_id, guild.id, self.alvo_id,
                        self.acao, "falha/parcial", "; ".join(resultado) or
                        "Falha técnica; consultar logs do Railway",
                        self.canal_id, self.snapshot
                    )
                except Exception:
                    logger.exception("442 ADMIN falha adicional na auditoria")
                await interaction.followup.send(
                    ("⚠️ Operação interrompida. " +
                     ("\n".join(resultado) + "\n" if resultado else "") +
                     "Confira a auditoria e os logs antes de repetir. "
                     f"ID: `{self.operacao_id}`"),
                    ephemeral=True
                )
            finally:
                self.stop()

    @discord.ui.button(label="Cancelar", style=discord.ButtonStyle.secondary,
                       emoji="❌")
    async def cancelar(self, interaction, button):
        async with self.trava:
            if self.executado:
                await interaction.response.send_message(
                    "Essa operação já foi processada.", ephemeral=True
                )
                return
            self.executado = True
            self.stop()
        await interaction.response.edit_message(
            content="Operação administrativa cancelada. Nenhuma alteração feita.",
            embed=None, view=None
        )


async def receber_ordem_proprietario_442(mensagem, bot, pool, pergunta):
    """Retorna True se uma ordem administrativa foi tratada."""
    # PATCH 033 — "exclui essa sala" é ordem sobre o CANAL ATUAL,
    # sem exigir alvo de membro e sem passar pela Groq.
    from vdr442_ia_canais import (
        identificar_exclusao_atual_442, solicitar_exclusao_atual_442
    )
    if identificar_exclusao_atual_442(pergunta):
        return await solicitar_exclusao_atual_442(mensagem, bot, pool)

    ordem = identificar_ordem_442(pergunta)
    if ordem is None:
        return False
    # Não entregar ferramentas nem botões administrativos a outro usuário.
    if not eh_proprietario_442(mensagem.author.id):
        await mensagem.reply(
            "Esse tipo de operação administrativa é exclusivo do proprietário.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    if not mensagem.guild or bot.user is None:
        return True
    acao, seletor = ordem
    membro, erro = _resolver_alvo_442(mensagem.guild, seletor)
    if erro:
        await mensagem.reply(erro, allowed_mentions=discord.AllowedMentions.none())
        return True
    if membro.id in (PROPRIETARIO_442_ID, bot.user.id, mensagem.guild.owner_id):
        await mensagem.reply(
            "Não vou executar essa ação sobre o proprietário, o bot ou o dono do servidor.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    try:
        meta = await _buscar_meta_442(pool, membro.id)
    except Exception:
        logger.exception("442 ADMIN não pôde buscar meta")
        await mensagem.reply(
            "Não consegui consultar o registro da meta; nada foi executado.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    if acao in ("sala", "expulsar_e_sala") and not meta:
        await mensagem.reply(
            "Não encontrei sala de metas cadastrada para este membro. "
            "Não executei a operação combinada.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    canal_id = int(meta["canal_id"]) if meta else None
    if acao in ("sala", "expulsar_e_sala") and not mensagem.guild.get_channel(canal_id):
        await mensagem.reply(
            "O registro da meta aponta para uma sala ausente. "
            "Não executei nada. Solicite correção do registro antes.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    snapshot = dict(meta) if meta else None
    view = ConfirmacaoAdministrativa442(
        bot, pool, mensagem.author.id, mensagem.guild.id,
        membro.id, acao, canal_id, snapshot
    )
    nomes = {
        "expulsar": "expulsar o membro do servidor",
        "sala": "excluir a sala individual de metas",
        "expulsar_e_sala": "expulsar o membro E excluir a sala de metas"
    }
    embed = discord.Embed(
        title="👑 VIDA RASA 442 • CONFIRMAÇÃO ADMINISTRATIVA",
        description=(
            f"**Alvo:** {discord.utils.escape_markdown(membro.display_name)}\n"
            f"**Discord ID:** `{membro.id}`\n"
            f"**Ação:** {nomes[acao]}\n"
            f"**Sala de metas:** <#{canal_id}>\n" if canal_id else
            f"**Alvo:** {discord.utils.escape_markdown(membro.display_name)}\n"
            f"**Discord ID:** `{membro.id}`\n"
            f"**Ação:** {nomes[acao]}\n"
        ) + (
            "\n**Atenção:** a exclusão do canal é irreversível; o registro "
            "financeiro ativo pode ser removido pelo evento de limpeza já existente. "
            "A auditoria guarda cópia dos dados da meta."
            if acao in ("sala", "expulsar_e_sala") else ""
        ),
        color=discord.Color.gold()
    )
    embed.set_footer(text="Confirmação exclusiva do proprietário • expira em 120 segundos")
    await mensagem.reply(
        embed=embed, view=view,
        allowed_mentions=discord.AllowedMentions.none()
    )
    return True
