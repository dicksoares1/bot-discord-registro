# ═══════════════════════════════════════════════════════════════════════════════
# BLOCO IA 442 — AÇÕES CONTROLADAS E MEMÓRIA DE PREFERÊNCIAS
# Somente ações explicitamente autorizadas, com confirmação humana.
# ═══════════════════════════════════════════════════════════════════════════════

import asyncio
import logging
import re
from datetime import datetime, timezone

import discord

logger = logging.getLogger("assistente_442_acoes")
LIMITE_LIMPEZA_442 = 250

PADROES_LIMPEZA_442 = (
    re.compile(r"\b(?:limp(?:a|ar|e)|apag(?:a|ar|ue)|exclu(?:i|ir)|delet(?:a|ar))\b.{0,65}\b(?:mensage(?:m|ns)|conversa|chat|hist[oó]rico)\b", re.I),
    re.compile(r"\b(?:deixa|deixar|mantenha|manter)\b.{0,65}\b(?:s[oó]|apenas|somente)\b.{0,45}\bpainel\b", re.I),
    re.compile(r"\b(?:limp(?:a|ar|e)|apag(?:a|ar|ue))\b.{0,50}\b(?:sala|canal)\b", re.I)
)


def intencao_limpeza_442(pergunta):
    """Reconhece ordem direta, não uma pergunta genérica sobre como limpar."""
    texto = (pergunta or "").strip()
    if not texto or re.match(r"(?i)^(?:como|porque|por que|quando|onde|ser[aá] que)\b", texto):
        return False
    return any(expressao.search(texto) for expressao in PADROES_LIMPEZA_442)


def classificar_preferencia_442(pergunta):
    """Mudanças explícitas de preferência; nada de inferir perfil pessoal sensível."""
    texto = (pergunta or "").strip().lower()
    if re.search(r"\b(?:esque(?:ça|ce|cer|ca)|apag(?:a|ue|ar)|limp(?:a|ar))\b.{0,50}\b(?:prefer[eê]ncias|meu jeito de conversar)\b", texto):
        return "esquecer"
    if re.search(r"\b(?:prefiro|responda|responde|fale|fala)\b.{0,60}\b(?:curt[oa]s?|resumid[oa]s?|diret[oa]s?|objetiv[oa]s?)\b", texto):
        return "curto"
    if re.search(r"\b(?:prefiro|responda|responde|fale|fala)\b.{0,60}\b(?:detalhad[oa]s?|explicad[oa]s?|com detalhes)\b", texto):
        return "detalhado"
    if re.search(r"\b(?:prefiro|responda|responde|fale|fala)\b.{0,60}\b(?:formal|s[eé]ri[oa])\b", texto):
        return "formal"
    if re.search(r"\b(?:prefiro|responda|responde|fale|fala)\b.{0,60}\b(?:descontra[ií]d[oa]|informal|natural)\b", texto):
        return "descontraido"
    return None


async def consultar_preferencia_442(pool, guild_id, user_id):
    if pool is None:
        return None
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_preferencias (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                estilo TEXT NOT NULL,
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id, user_id)
            )
        """)
        return await conn.fetchval(
            "SELECT estilo FROM vdr442_ia_preferencias WHERE guild_id=$1 AND user_id=$2",
            guild_id, user_id
        )


async def salvar_preferencia_442(pool, guild_id, user_id, estilo):
    if pool is None:
        raise RuntimeError("Banco de dados indisponível para salvar preferências")
    if estilo not in ("curto", "detalhado", "formal", "descontraido", "esquecer"):
        raise ValueError("Estilo inválido")
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_preferencias (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                estilo TEXT NOT NULL,
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id, user_id)
            )
        """)
        if estilo == "esquecer":
            await conn.execute(
                "DELETE FROM vdr442_ia_preferencias WHERE guild_id=$1 AND user_id=$2",
                guild_id, user_id
            )
            # A pedido do membro, apaga também as interações da memória curta.
            await conn.execute(
                "DELETE FROM vdr442_ia_memoria WHERE guild_id=$1 AND user_id=$2",
                guild_id, user_id
            )
            return
        await conn.execute("""
            INSERT INTO vdr442_ia_preferencias(guild_id, user_id, estilo)
            VALUES ($1,$2,$3)
            ON CONFLICT(guild_id,user_id) DO UPDATE SET
                estilo=EXCLUDED.estilo, atualizado_em=NOW()
        """, guild_id, user_id, estilo)


def resumo_preferencia_442(estilo):
    return {
        "curto": "respostas curtas e objetivas",
        "detalhado": "respostas mais detalhadas, com exemplos quando úteis",
        "formal": "um tom mais formal e profissional",
        "descontraido": "um jeito natural e descontraído de conversar"
    }.get(estilo, "")


async def _ids_paineis_442(pool, canal_id, usuario_meta_id):
    """IDs dos painéis oficiais persistentes; falha fechada se DB indisponível."""
    if not pool:
        raise RuntimeError("Banco indisponível para proteger o painel")
    async with pool.acquire() as conn:
        rows = await conn.fetch("""
            SELECT mensagem_id FROM paineis_ultimos
            WHERE canal_id=$1 AND ativo=true
              AND nome IN ($2,$3)
        """, str(canal_id), "meta_" + str(usuario_meta_id), "meta_v2_" + str(usuario_meta_id))
    ids = {int(row["mensagem_id"]) for row in rows}
    if not ids:
        raise RuntimeError("Não localizei o painel persistente da sala. Nada foi apagado.")
    return ids


def _permitido_limpar_442(usuario, canal, dono_meta_id, cargo_01_id):
    if canal.guild is None:
        return False
    permissoes = canal.permissions_for(usuario)
    # Somente gerência de mensagens, administradores ou o cargo 01 podem limpar toda a sala.
    return bool(permissoes.administrator or permissoes.manage_messages or
                any(cargo.id == cargo_01_id for cargo in getattr(usuario, "roles", [])))


def _deve_preservar_442(msg, ids_paineis):
    """Nunca apaga painel, mensagens fixadas, anexos, embeds ou componentes."""
    return bool(
        msg.id in ids_paineis or msg.pinned or msg.attachments or
        msg.embeds or msg.components or msg.type != discord.MessageType.default
    )


async def _executar_limpeza_442(canal, pool, dono_id, executor, cargo_01_id):
    if not _permitido_limpar_442(executor, canal, dono_id, cargo_01_id):
        raise PermissionError("Você não tem permissão para apagar mensagens dessa sala.")
    eu = canal.guild.me
    if eu is None or not canal.permissions_for(eu).manage_messages:
        raise PermissionError("O bot precisa de Gerenciar Mensagens nesta sala.")
    if not canal.permissions_for(eu).read_message_history:
        raise PermissionError("O bot precisa de Ler Histórico de Mensagens nesta sala.")

    ids_paineis = await _ids_paineis_442(pool, canal.id, dono_id)
    total = 0
    protegidas = 0
    falhas = 0
    # Limite explícito: previne operações ilimitadas e preserva avisos/comprovantes.
    async for msg in canal.history(limit=LIMITE_LIMPEZA_442):
        if _deve_preservar_442(msg, ids_paineis):
            protegidas += 1
            continue
        try:
            await msg.delete(reason="442: limpeza de conversa confirmada por " + str(executor.id))
            total += 1
        except discord.NotFound:
            continue
        except discord.HTTPException:
            falhas += 1

    logger.warning("442: limpeza confirmada guild=%s canal=%s autor=%s apagadas=%s protegidas=%s falhas=%s",
                   canal.guild.id, canal.id, executor.id, total, protegidas, falhas)
    return total, protegidas, falhas


class ConfirmarLimpeza442(discord.ui.View):
    """View transitória de confirmação, vinculada ao autor e canal."""
    def __init__(self, autor_id, dono_meta_id, canal_id, pool, cargo_01_id):
        super().__init__(timeout=90)
        self.autor_id = autor_id
        self.dono_meta_id = dono_meta_id
        self.canal_id = canal_id
        self.pool = pool
        self.cargo_01_id = cargo_01_id
        self.concluido = False

    async def interaction_check(self, interaction):
        if interaction.user.id != self.autor_id or interaction.channel_id != self.canal_id:
            await interaction.response.send_message(
                "👑 Apenas quem pediu a limpeza pode confirmar.", ephemeral=True
            )
            return False
        return True

    @discord.ui.button(label="Confirmar limpeza", style=discord.ButtonStyle.danger,
                       emoji="🗑️")
    async def confirmar(self, interaction, button):
        if self.concluido:
            await interaction.response.send_message("A limpeza já foi processada.", ephemeral=True)
            return
        self.concluido = True
        await interaction.response.defer(ephemeral=True, thinking=True)
        try:
            total, protegidas, falhas = await _executar_limpeza_442(
                interaction.channel, self.pool, self.dono_meta_id,
                interaction.user, self.cargo_01_id
            )
            await interaction.followup.send(
                "👑 Feito! Apaguei **" + str(total) +
                "** mensagens. Preservei **" + str(protegidas) +
                "** mensagens protegidas (painel, anexos, embeds e fixadas). " +
                ("Algumas exclusões falharam: " + str(falhas) + "." if falhas else ""),
                ephemeral=True
            )
        except Exception as erro:
            logger.exception("442: falha ao limpar canal %s", self.canal_id)
            await interaction.followup.send("⚠️ Não limpei a sala: " + str(erro)[:250],
                                            ephemeral=True)
        finally:
            self.stop()

    @discord.ui.button(label="Cancelar", style=discord.ButtonStyle.secondary, emoji="✋")
    async def cancelar(self, interaction, button):
        self.concluido = True
        await interaction.response.edit_message(content="Limpeza cancelada. Tudo permanece como estava.",
                                                view=None)
        self.stop()


async def solicitar_limpeza_442(mensagem, pool, metas_cache, cargo_01_id):
    """Somente salas privadas de metas reconhecidas. Nunca limpa canais arbitrários."""
    if not isinstance(mensagem.channel, discord.TextChannel):
        return "👑 Eu só organizo mensagens nas salas individuais de metas."
    dono = None
    for uid, dados in metas_cache.items():
        if isinstance(dados, dict) and dados.get("canal_id") == mensagem.channel.id:
            dono = int(uid)
            break
    if dono is None:
        return "👑 Esta não é uma sala individual de metas registrada. Não apaguei nada."
    if not _permitido_limpar_442(mensagem.author, mensagem.channel, dono, cargo_01_id):
        return "👑 Essa limpeza precisa ser solicitada por quem gerencia mensagens ou pela liderança."
    if not pool:
        return "⚠️ Preciso consultar o registro do painel antes de apagar algo. Banco indisponível."
    try:
        ids = await _ids_paineis_442(pool, mensagem.channel.id, dono)
        if not ids:
            raise RuntimeError("Painel não encontrado")
        eu = mensagem.guild.me
        if not eu or not mensagem.channel.permissions_for(eu).manage_messages:
            return "⚠️ Preciso da permissão Gerenciar Mensagens nessa sala para fazer a limpeza."
        view = ConfirmarLimpeza442(mensagem.author.id, dono, mensagem.channel.id,
                                   pool, cargo_01_id)
        await mensagem.reply(
            "👑 Posso limpar **até " + str(LIMITE_LIMPEZA_442) +
            " mensagens recentes** desta sala e manter o painel de metas intacto. "
            "Também preservo mensagens fixadas, anexos, embeds e outros botões. "
            "**Mensagens apagadas não podem ser recuperadas.** Confirma?",
            view=view,
            allowed_mentions=discord.AllowedMentions.none()
        )
        return None
    except Exception:
        logger.exception("442: não conseguiu preparar limpeza da sala %s", mensagem.channel.id)
        return "⚠️ Não consegui verificar o painel da sala, então não apaguei nada."
