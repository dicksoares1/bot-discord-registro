# =============================================================================
# PATCH 033 — EXCLUIR CANAL ATUAL + ALERTA DE SAÍDA NA GERÊNCIA
# Ações irreversíveis restritas ao Discord ID do proprietário, com auditoria.
# Botões persistentes de saída são restaurados pelo PostgreSQL após reinício.
# =============================================================================
import asyncio
import json
import logging
import re
import uuid

import discord

from vdr442_ia_admin import eh_proprietario_442, _registrar_admin_442

log = logging.getLogger("vida_rasa_442_canais")
CANAL_GERENCIA_442 = 1237393478414241854
CANAL_LOG_SAIDA_442 = 1229526645111656563
CANAL_LOGS_GERAIS_442 = 1541438570705977564
CANAIS_PROTEGIDOS_442 = {
    CANAL_GERENCIA_442, CANAL_LOG_SAIDA_442, CANAL_LOGS_GERAIS_442
}
EXCLUIR_AQUI_442 = re.compile(
    r"(?i)^\s*(?:exclu(?:i|ir|a)|apag(?:a|ar|ue)|"
    r"delet(?:a|ar|e)|remov(?:a|er|e))\s+"
    r"(?:(?:essa|esta|esse|este|a|o)\s+)?"
    r"(?:sala|canal)(?:\s+(?:aqui|atual))?\s*[.!?]*$"
)


def identificar_exclusao_atual_442(texto):
    return bool(EXCLUIR_AQUI_442.fullmatch(str(texto or "").strip()))


async def buscar_meta_canal_442(pool, canal_id):
    if pool is None:
        raise RuntimeError("PostgreSQL indisponível")
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "SELECT * FROM metas WHERE canal_id=$1", str(canal_id)
        )


async def buscar_meta_usuario_442(pool, usuario_id):
    if pool is None:
        raise RuntimeError("PostgreSQL indisponível")
    async with pool.acquire() as conn:
        return await conn.fetchrow(
            "SELECT * FROM metas WHERE user_id=$1", str(usuario_id)
        )


async def preparar_pendencias_saida_442(pool):
    if pool is None:
        raise RuntimeError("PostgreSQL indisponível")
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_saidas_pendentes_033 (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                canal_id BIGINT NOT NULL,
                mensagem_id BIGINT,
                apelido TEXT NOT NULL DEFAULT '',
                estado TEXT NOT NULL DEFAULT 'pendente',
                registrado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                decidido_em TIMESTAMPTZ,
                decidido_por BIGINT,
                snapshot_meta JSONB,
                PRIMARY KEY (guild_id, user_id, canal_id)
            )
        """)


async def atualizar_status_saida_442(pool, guild_id, user_id, canal_id,
                                     estado, executor_id):
    async with pool.acquire() as conn:
        resultado = await conn.execute("""
            UPDATE vdr442_ia_saidas_pendentes_033
            SET estado=$4, decidido_em=NOW(), decidido_por=$5
            WHERE guild_id=$1 AND user_id=$2 AND canal_id=$3
              AND estado='pendente'
        """, guild_id, user_id, canal_id, estado, executor_id)
    return resultado == "UPDATE 1"


def _embed_saida_442(nome, usuario_id, canal_id):
    embed = discord.Embed(
        title="📤 VIDA RASA 442 • MEMBRO SAIU DO DISCORD",
        description=(
            f"**Membro:** {discord.utils.escape_markdown(nome)}\n"
            f"**Discord ID:** {usuario_id}\n"
            f"**Sala de meta:** <#{canal_id}>\n\n"
            "O membro saiu do servidor. O que fazemos com a sala de metas?\n\n"
            "**Excluir sala:** operação irreversível, exige autorização do proprietário.\n"
            "**Manter sala:** conserva o canal e os dados para revisão futura."
        ),
        color=discord.Color.orange()
    )
    embed.set_footer(text="Decisão exclusiva do proprietário • botões persistentes")
    return embed


def _canal_exclusao_permitido_442(canal):
    if not isinstance(canal, discord.TextChannel):
        return False
    if canal.id in CANAIS_PROTEGIDOS_442:
        return False
    guild = canal.guild
    protected = (
        getattr(guild, "rules_channel", None),
        getattr(guild, "public_updates_channel", None),
        getattr(guild, "system_channel", None),
    )
    return all(ch is None or ch.id != canal.id for ch in protected)


class ConfirmacaoExcluirCanal442(discord.ui.View):
    """Confirmação temporária de canal atual; alvo imutável por ID."""
    def __init__(self, bot, pool, guild_id, owner_id, canal_id, nome_canal,
                 meta_user_id):
        super().__init__(timeout=120)
        self.bot, self.pool = bot, pool
        self.guild_id, self.owner_id = guild_id, owner_id
        self.canal_id, self.nome_canal = canal_id, nome_canal
        self.meta_user_id = meta_user_id
        self.operacao_id = uuid.uuid4()
        self.trava = asyncio.Lock()
        self.executado = False

    async def interaction_check(self, interaction):
        if (interaction.guild_id != self.guild_id
                or interaction.user.id != self.owner_id
                or not eh_proprietario_442(interaction.user.id)):
            await interaction.response.send_message(
                "Só o proprietário que solicitou pode confirmar.", ephemeral=True
            )
            return False
        return True

    async def _notificar_resultado_034(self, guild, texto, sucesso):
        """Notificação FORA do canal excluído; nunca altera estado da operação."""
        canal = guild.get_channel(CANAL_GERENCIA_442) if guild else None
        if canal is not None:
            try:
                await canal.send(
                    texto, allowed_mentions=discord.AllowedMentions.none()
                )
                return True
            except (discord.HTTPException, discord.Forbidden):
                log.exception(
                    "PATCH 034: falha enviando resultado para gerência; operação=%s",
                    self.operacao_id
                )
        usuario = self.bot.get_user(self.owner_id)
        if usuario is None:
            try:
                usuario = await self.bot.fetch_user(self.owner_id)
            except (discord.HTTPException, discord.Forbidden):
                usuario = None
        if usuario:
            try:
                await usuario.send(
                    texto, allowed_mentions=discord.AllowedMentions.none()
                )
                return True
            except (discord.HTTPException, discord.Forbidden):
                log.warning(
                    "PATCH 034: DM indisponível; operação=%s", self.operacao_id
                )
        log.warning(
            "PATCH 034: notificação não entregue, sucesso=%s, operação=%s: %s",
            sucesso, self.operacao_id, texto[:350]
        )
        return False

    @discord.ui.button(label="Excluir este canal", style=discord.ButtonStyle.danger,
                       emoji="🗑️")
    async def excluir(self, interaction, button):
        # A interação é reconhecida no canal original enquanto ele existe.
        # Após excluir, nunca enviar followup usando a mensagem que sumiu.
        await interaction.response.defer(ephemeral=True, thinking=True)
        async with self.trava:
            if self.executado:
                try:
                    await interaction.followup.send(
                        "Essa operação já foi processada.", ephemeral=True
                    )
                except discord.HTTPException:
                    log.info("PATCH 034: confirmação duplicada sem mensagem ativa")
                return
            self.executado = True
            guild = self.bot.get_guild(self.guild_id)
            canal = guild.get_channel(self.canal_id) if guild else None
            excluido = False
            snapshot = None
            alvo_id = self.owner_id
            try:
                if (canal is None or canal.name != self.nome_canal
                        or not _canal_exclusao_permitido_442(canal)):
                    raise ValueError(
                        "A sala mudou, sumiu ou é protegida. Nada foi excluído."
                    )
                if (guild.me is None or
                        not canal.permissions_for(guild.me).manage_channels):
                    raise PermissionError(
                        "O bot não possui Gerenciar Canais nessa sala."
                    )
                meta = await buscar_meta_canal_442(self.pool, canal.id)
                if (str(meta["user_id"]) if meta else None) != self.meta_user_id:
                    raise ValueError(
                        "O vínculo de metas mudou. Nada foi excluído; faça o pedido novamente."
                    )
                snapshot = {
                    "canal": canal.id,
                    "nome": canal.name,
                    "categoria_id": canal.category_id,
                    "meta": dict(meta) if meta else None
                }
                alvo_id = int(meta["user_id"]) if meta else self.owner_id
                # Esta gravação DEVE acontecer antes da exclusão real.
                await _registrar_admin_442(
                    self.pool, self.operacao_id, guild.id, alvo_id,
                    "excluir_canal_atual", "iniciada",
                    "Confirmada pelo proprietário; snapshot antes da exclusão",
                    canal.id, snapshot
                )
                await canal.delete(
                    reason=f"Vida Rasa 442: proprietário {self.owner_id}; "
                           f"auditoria {self.operacao_id}"
                )
                excluido = True
            except Exception as erro:
                log.exception(
                    "PATCH 034: erro operacional, excluido=%s operacao=%s",
                    excluido, self.operacao_id
                )
                if not excluido:
                    # Em erro HTTP a confirmação do Discord pode ser incerta;
                    # consultar o estado atual antes de afirmar que nada ocorreu.
                    confirmado_ausente = bool(
                        guild and guild.get_channel(self.canal_id) is None
                    )
                    if confirmado_ausente:
                        try:
                            await self.bot.fetch_channel(self.canal_id)
                        except discord.NotFound:
                            excluido = True
                        except (discord.HTTPException, discord.Forbidden):
                            pass
                if not excluido:
                    texto = (
                        f"⚠️ Operação de exclusão não confirmada: #{self.nome_canal} "
                        f"({self.canal_id}). Motivo: {type(erro).__name__}. "
                        f"Auditoria: {self.operacao_id}. Verifique o Discord antes "
                        "de repetir a solicitação."
                    )
                    # O canal ainda pode existir, mas a notificação não pode
                    # disparar outra exceção no fluxo operacional.
                    await self._notificar_resultado_034(guild, texto, False)
                    self.stop()
                    return
            finally:
                self.stop()

            # A sala foi excluída: nunca executar exclusão novamente por
            # falha de auditoria final ou falha de notificação.
            try:
                await _registrar_admin_442(
                    self.pool, self.operacao_id, guild.id, alvo_id,
                    "excluir_canal_atual", "concluída",
                    f"Canal {self.canal_id} excluído; aguardando aviso na gerência",
                    self.canal_id, snapshot
                )
            except Exception:
                log.exception(
                    "PATCH 034: exclusão concluída; erro na auditoria final %s",
                    self.operacao_id
                )

            texto = (
                f"✅ Vida Rasa 442: canal **#{self.nome_canal}** "
                f"(`{self.canal_id}`) excluído por ordem do proprietário "
                f"<@{self.owner_id}>. Auditoria: `{self.operacao_id}`."
            )
            await self._notificar_resultado_034(guild, texto, True)

    @discord.ui.button(label="Cancelar", style=discord.ButtonStyle.secondary,
                       emoji="❌")
    async def cancelar(self, interaction, button):
        async with self.trava:
            if self.executado:
                await interaction.response.send_message(
                    "Já foi processado.", ephemeral=True
                )
                return
            self.executado = True
            self.stop()
        await interaction.response.edit_message(
            content="Cancelado, cria. Nenhuma sala foi excluída.",
            embed=None, view=None
        )


async def solicitar_exclusao_atual_442(mensagem, bot, pool):
    if not eh_proprietario_442(mensagem.author.id):
        await mensagem.reply(
            "Essa operação é exclusiva do proprietário.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    canal = mensagem.channel
    if not _canal_exclusao_permitido_442(canal):
        await mensagem.reply(
            "Esse canal é protegido ou não é uma sala de texto do servidor.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    if pool is None:
        await mensagem.reply(
            "Sem conexão com a auditoria, não vou excluir a sala.",
            allowed_mentions=discord.AllowedMentions.none()
        )
        return True
    try:
        meta = await buscar_meta_canal_442(pool, canal.id)
        view = ConfirmacaoExcluirCanal442(
            bot, pool, mensagem.guild.id, mensagem.author.id,
            canal.id, canal.name,
            str(meta["user_id"]) if meta else None
        )
        embed = discord.Embed(
            title="👑 Confirmar exclusão da sala atual",
            description=(
                f"**Canal:** {canal.mention}\n"
                f"**ID:** {canal.id}\n"
                "**Ação:** excluir este canal, sem expulsar ninguém.\n"
                "**Irreversível:** mensagens e painéis serão perdidos.\n"
                "Se for sala de metas, o registro existente poderá ser removido "
                "pelo evento de exclusão; haverá snapshot na auditoria."
            ),
            color=discord.Color.red()
        )
        await mensagem.reply(
            embed=embed, view=view,
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
    except Exception:
        log.exception("PATCH 033: não foi possível preparar exclusão")
        await mensagem.reply(
            "Não consegui verificar o canal e a meta. Nada foi excluído.",
            allowed_mentions=discord.AllowedMentions.none()
        )
    return True


class DecisaoSaidaMembro442(discord.ui.View):
    """View durável: IDs determinísticos, restauração por mensagem no banco."""
    def __init__(self, bot, pool, guild_id, user_id, canal_id):
        super().__init__(timeout=None)
        self.bot, self.pool = bot, pool
        self.guild_id, self.user_id, self.canal_id = (
            guild_id, user_id, canal_id
        )
        self.trava = asyncio.Lock()
        # Os custom_ids dos botões são estáveis por membro/canal/servidor.
        for item in self.children:
            if isinstance(item, discord.ui.Button):
                item.custom_id = (
                    f"vdr033:{'del' if item.label == 'Excluir sala' else 'keep'}:"
                    f"{guild_id}:{user_id}:{canal_id}"
                )

    async def interaction_check(self, interaction):
        if (interaction.guild_id != self.guild_id
                or not eh_proprietario_442(interaction.user.id)):
            await interaction.response.send_message(
                "Só o proprietário pode decidir a exclusão ou manutenção.",
                ephemeral=True
            )
            return False
        return True

    async def _decidir(self, interaction, excluir):
        await interaction.response.defer(ephemeral=True, thinking=True)
        async with self.trava:
            guild = self.bot.get_guild(self.guild_id)
            canal = guild.get_channel(self.canal_id) if guild else None
            try:
                async with self.pool.acquire() as conn:
                    registro = await conn.fetchrow("""
                        SELECT * FROM vdr442_ia_saidas_pendentes_033
                        WHERE guild_id=$1 AND user_id=$2 AND canal_id=$3
                    """, self.guild_id, self.user_id, self.canal_id)
                if (not registro or registro["estado"] != "pendente"
                        or int(registro["mensagem_id"] or 0) != interaction.message.id):
                    await interaction.followup.send(
                        "Essa decisão já foi registrada.", ephemeral=True
                    )
                    return
                if excluir and guild.get_member(self.user_id) is not None:
                    await interaction.followup.send(
                        "Esse membro voltou ao servidor. Não vou apagar a sala.",
                        ephemeral=True
                    )
                    return
                if excluir and (canal is None or
                                not _canal_exclusao_permitido_442(canal) or
                                guild.me is None or not canal.permissions_for(
                                    guild.me).manage_channels):
                    await interaction.followup.send(
                        "Canal ausente, protegido ou bot sem Gerenciar Canais. "
                        "Nada foi apagado.", ephemeral=True
                    )
                    return
                if excluir:
                    meta = await buscar_meta_usuario_442(self.pool, self.user_id)
                    if not meta or int(meta["canal_id"]) != self.canal_id:
                        await interaction.followup.send(
                            "O vínculo da meta mudou ou não existe mais. "
                            "Não vou excluir essa sala.", ephemeral=True
                        )
                        return
                    snapshot = dict(meta)
                    audit_id = uuid.uuid4()
                    await _registrar_admin_442(
                        self.pool, audit_id, guild.id, self.user_id,
                        "excluir_sala_membro_saiu", "iniciada",
                        "Aprovação do proprietário após saída do Discord",
                        self.canal_id, snapshot
                    )
                    await canal.delete(
                        reason=(f"Vida Rasa 442: proprietário {interaction.user.id}"
                                f" confirmou saída do usuário {self.user_id}")
                    )
                    estado = "excluida"
                    resposta = (
                        "✅ Sala de metas excluída, cria. "
                        f"Auditoria: {audit_id}"
                    )
                    try:
                        await _registrar_admin_442(
                            self.pool, audit_id, guild.id, self.user_id,
                            "excluir_sala_membro_saiu", "concluída",
                            "Sala removida após decisão do proprietário",
                            self.canal_id, snapshot
                        )
                    except Exception:
                        log.exception("PATCH 033: falha final auditoria saída")
                else:
                    estado = "mantida"
                    resposta = "✅ Sala mantida, cria. Não apaguei nada."
                ok = await atualizar_status_saida_442(
                    self.pool, self.guild_id, self.user_id,
                    self.canal_id, estado, interaction.user.id
                )
                if not ok:
                    resposta += " Confira os registros: decisão pode já ter sido salva."
                # Remove botões no card original. Erro visual não reverte o resultado.
                try:
                    await interaction.message.edit(view=None)
                except discord.HTTPException:
                    log.warning("PATCH 033: não consegui remover botões do card")
                await interaction.followup.send(resposta, ephemeral=True)
            except Exception:
                log.exception("PATCH 033: falha decidindo saída de membro")
                await interaction.followup.send(
                    "⚠️ Não consegui concluir. Confira os registros antes "
                    "de tentar de novo.", ephemeral=True
                )

    @discord.ui.button(label="Excluir sala", emoji="🗑️",
                       style=discord.ButtonStyle.danger, custom_id="vdr033:del")
    async def excluir(self, interaction, button):
        await self._decidir(interaction, True)

    @discord.ui.button(label="Manter sala", emoji="📁",
                       style=discord.ButtonStyle.secondary, custom_id="vdr033:keep")
    async def manter(self, interaction, button):
        await self._decidir(interaction, False)


async def avisar_saida_membro_442(bot, pool, membro):
    """Aviso apenas se a pessoa deixou uma sala de metas vinculada."""
    if membro.bot or pool is None:
        return
    try:
        await preparar_pendencias_saida_442(pool)
        meta = await buscar_meta_usuario_442(pool, membro.id)
        if not meta:
            return
        cid = int(meta["canal_id"])
        canal_meta = membro.guild.get_channel(cid)
        gerencia = membro.guild.get_channel(CANAL_GERENCIA_442)
        if canal_meta is None or gerencia is None:
            log.warning("PATCH 033: sem canal de metas ou gerência do membro %s",
                        membro.id)
            return
        async with pool.acquire() as conn:
            estado = await conn.fetchval("""
                SELECT estado FROM vdr442_ia_saidas_pendentes_033
                WHERE guild_id=$1 AND user_id=$2 AND canal_id=$3
            """, membro.guild.id, membro.id, cid)
        if estado == "pendente":
            return  # Evento repetido: não enviar duas mensagens.
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO vdr442_ia_saidas_pendentes_033
                    (guild_id,user_id,canal_id,apelido,estado,snapshot_meta,
                     registrado_em,decidido_em,decidido_por,mensagem_id)
                VALUES($1,$2,$3,$4,'pendente',$5::jsonb,NOW(),NULL,NULL,NULL)
                ON CONFLICT(guild_id,user_id,canal_id) DO UPDATE SET
                    estado='pendente', apelido=EXCLUDED.apelido,
                    snapshot_meta=EXCLUDED.snapshot_meta,
                    registrado_em=NOW(), decidido_em=NULL,
                    decidido_por=NULL,mensagem_id=NULL
            """, membro.guild.id, membro.id, cid, membro.display_name,
                 json.dumps(dict(meta), ensure_ascii=False, default=str))
        view = DecisaoSaidaMembro442(
            bot, pool, membro.guild.id, membro.id, cid
        )
        enviado = await gerencia.send(
            embed=_embed_saida_442(membro.display_name, membro.id, cid),
            view=view,
            allowed_mentions=discord.AllowedMentions.none()
        )
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_saidas_pendentes_033
                SET mensagem_id=$4
                WHERE guild_id=$1 AND user_id=$2 AND canal_id=$3
                  AND estado='pendente'
            """, membro.guild.id, membro.id, cid, enviado.id)
    except Exception:
        log.exception("PATCH 033: falha isolada no alerta de saída")


async def restaurar_saidas_pendentes_442(bot, pool, guild_id):
    if pool is None:
        return
    try:
        await preparar_pendencias_saida_442(pool)
        async with pool.acquire() as conn:
            registros = await conn.fetch("""
                SELECT guild_id,user_id,canal_id,mensagem_id
                FROM vdr442_ia_saidas_pendentes_033
                WHERE guild_id=$1 AND estado='pendente'
                  AND mensagem_id IS NOT NULL
            """, guild_id)
        for row in registros:
            view = DecisaoSaidaMembro442(
                bot, pool, int(row["guild_id"]), int(row["user_id"]),
                int(row["canal_id"])
            )
            bot.add_view(view, message_id=int(row["mensagem_id"]))
    except Exception:
        log.exception("PATCH 033: falha restaurando botões de saída")


def registrar_evento_saida_442(bot, pool, guild_id):
    if getattr(bot, "_vdr_033_saida_registrada", False):
        return

    async def _saida(member):
        if member.guild.id == guild_id:
            await avisar_saida_membro_442(bot, pool, member)

    bot.add_listener(_saida, "on_member_remove")
    bot._vdr_033_saida_registrada = True
