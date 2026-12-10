# =============================================================================
# PATCH 040 — ROTEAMENTO INTELIGENTE DE MENSAGENS POR CANAL E MEMBRO
# Privado: sala individual obtida do registro de metas pelo Discord ID real.
# Público: canal identificado por menção, ID, nome real ou alias canônico.
# Exclusivo do proprietário; avisos gerais exigem confirmação explícita.
# =============================================================================
import asyncio
import logging
import re
import unicodedata
import uuid

import discord

from vdr442_ia_admin import eh_proprietario_442
from vdr442_ia_identidades import resolver_identidade_442

log = logging.getLogger("vida_rasa_442_mensageria")
PROPRIETARIO_040 = 467673818375389194
AVISOS_GERAIS_040 = 1229526645342339075
AVISOS_ACOES_040 = 1366528075621339227
AUDITORIA_CANAL_040 = 1557007550996807711
CANAL_GERENCIA_040 = 1237393478414241854

# Apenas IDs reais de canal Discord são aceitos como identificadores numéricos.
ID_CANAL_040 = re.compile(r"^(?:<#(\d{15,22})>|(\d{15,22}))$")
ESPECIFICAR_INDIVIDUAL_040 = re.compile(
    r"(?is)^\s*(?:avisa|avise|avisar|manda\s+(?:uma\s+)?mensagem|"
    r"fala|diz)\s+(?:(?:o|a|pro|pra|para\s+o|para\s+a)\s+)"
    r"(?P<membro>.{2,75}?)\s+"
    r"(?:na|no)\s+(?:sala|canal)(?:\s+(?:de\s+meta(?:s)?|individual))?"
    r"\s+del[ea]\s+(?:que|sobre)\s+(?P<assunto>.+?)\s*$"
)
CANAL_EXPLICITO_040 = re.compile(
    r"(?is)^\s*(?:fala|avisa|avise|manda(?:\s+(?:uma\s+)?mensagem)?|"
    r"publica|poste|posta|escreve)\s+"
    r"(?:l[aá]\s+)?(?:no|na|pro|pra|para\s+o|para\s+a)\s+"
    r"(?P<canal><#\d{15,22}>|\d{15,22}|.{2,95}?)\s+"
    r"(?:(?:l[aá]|a[ií])[,;:]?\s+)?(?:que|sobre|avisando\s+que|dizendo\s+que)\s+"
    r"(?P<assunto>.+?)\s*$"
)
AVISO_GERAL_040 = re.compile(
    r"(?is)^\s*(?:faz|fa[cç]a|cria|escreve|prepara|manda|"
    r"publica)\s+(?:um\s+)?(?:aviso|comunicado|recado)"
    r"(?P<qualificador>.{0,110}?)\s+"
    r"(?:sobre|que|avisando\s+que)\s+(?P<assunto>.+?)\s*$"
)
PEDIDO_AVISO_SEM_ASSUNTO_040 = re.compile(
    r"(?is)^\s*(?:faz|fa[cç]a|cria|prepara|manda)\s+"
    r"(?:um\s+)?(?:aviso|comunicado)\s*(?:de\s+a[cç][oõ]es)?\s*$"
)
PADRAO_META_PENDENTE_040 = re.compile(
    r"(?i)\b(?:meta|d[ií]vida|pend[eê]ncia|deposit[oa])\b"
    r".{0,100}\b(?:atras|penden|venc|deven|falt|consequ[eê]ncia)|"
    r"\b(?:atras|penden|venc|deven|falt|consequ[eê]ncia)\w*"
    r".{0,100}\b(?:meta|d[ií]vida|deposit[oa])\b"
)


def normalizar_canal_040(valor):
    valor = unicodedata.normalize("NFKD", str(valor or ""))
    valor = "".join(c for c in valor if not unicodedata.combining(c))
    return " ".join(re.sub(r"[^a-z0-9]+", " ", valor.casefold()).split())


def interpretar_ordem_mensagem_040(pergunta):
    texto = str(pergunta or "").strip()[:1800]
    m = ESPECIFICAR_INDIVIDUAL_040.fullmatch(texto)
    if m:
        return "individual", m.group("membro").strip(), m.group("assunto").strip()
    m = CANAL_EXPLICITO_040.fullmatch(texto)
    if m:
        return "canal", m.group("canal").strip(), m.group("assunto").strip()
    m = AVISO_GERAL_040.fullmatch(texto)
    if m:
        qualificador = m.group("qualificador").casefold()
        destino = (
            "avisos_acoes" if re.search(r"a[cç][oõ]es|opera[cç][oõ]es", qualificador)
            else "avisos_gerais"
        )
        return destino, "", m.group("assunto").strip()
    if PEDIDO_AVISO_SEM_ASSUNTO_040.fullmatch(texto):
        return "sem_assunto", "", ""
    return None


async def preparar_auditoria_envios_040(pool):
    if pool is None:
        raise RuntimeError("PostgreSQL indisponível")
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_envios_040 (
                solicitacao_id BIGINT PRIMARY KEY,
                operacao_id UUID NOT NULL,
                guild_id BIGINT NOT NULL,
                proprietario_id BIGINT NOT NULL,
                canal_id BIGINT NOT NULL,
                membro_id BIGINT,
                categoria TEXT NOT NULL,
                conteudo TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'aguardando',
                mensagem_enviada_id BIGINT,
                mensagem_preview_id BIGINT,
                criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                executado_em TIMESTAMPTZ
            )
        """)
        await conn.execute("""
            ALTER TABLE vdr442_ia_envios_040
            ADD COLUMN IF NOT EXISTS mensagem_preview_id BIGINT
        """)


async def resolver_canal_040(guild, nome):
    """Nunca escolhe entre duas correspondências possíveis."""
    nome = str(nome or "").strip()
    if not nome:
        return None, "Não recebi o nome do canal, cria."
    numero = ID_CANAL_040.fullmatch(nome)
    if numero:
        cid = int(next(v for v in numero.groups() if v))
        canal = guild.get_channel(cid)
        if isinstance(canal, discord.TextChannel):
            return canal, None
        return None, "Esse ID não aponta para um canal de texto deste servidor."
    chave = normalizar_canal_040(nome)
    if chave in ("chat geral", "geral", "chat", "chat da galera"):
        # Canal geral precisa ser identificado pelo nome REAL, não por suposição.
        candidatos = [
            c for c in guild.text_channels
            if normalizar_canal_040(c.name) in ("chat geral", "geral")
        ]
    elif chave in ("avisos de acoes", "aviso de acoes", "acoes",
                   "avisos acoes", "aviso acoes"):
        canal = guild.get_channel(AVISOS_ACOES_040)
        candidatos = [canal] if isinstance(canal, discord.TextChannel) else []
    elif chave in ("avisos gerais", "avisos", "aviso geral",
                   "avisos vida rasa", "geral de avisos"):
        canal = guild.get_channel(AVISOS_GERAIS_040)
        candidatos = [canal] if isinstance(canal, discord.TextChannel) else []
    else:
        candidatos = [
            c for c in guild.text_channels
            if normalizar_canal_040(c.name) == chave
        ]
        if not candidatos:
            candidatos = [
                c for c in guild.text_channels
                if chave in normalizar_canal_040(c.name)
            ][:6]
    if len(candidatos) == 1:
        return candidatos[0], None
    if len(candidatos) > 1:
        nomes = ", ".join(f"#{c.name} (\`{c.id}\`)" for c in candidatos[:5])
        return None, (
            "Tem mais de uma sala com esse nome, cria. "
            f"Escolhe pelo ID ou marca o canal: {nomes}"
        )
    return None, "Não achei esse canal no servidor. Marca o #canal ou manda o ID."


async def buscar_sala_membro_040(guild, pool, membro):
    async with pool.acquire() as conn:
        registro = await conn.fetchrow(
            "SELECT canal_id FROM metas WHERE user_id=$1",
            str(membro.id)
        )
    if not registro or not registro["canal_id"]:
        return None, "Esse membro não tem sala individual de metas cadastrada."
    try:
        cid = int(registro["canal_id"])
    except (TypeError, ValueError):
        return None, "O cadastro da sala tem ID inválido; não vou adivinhar."
    canal = guild.get_channel(cid)
    if not isinstance(canal, discord.TextChannel):
        return None, "A sala cadastrada não existe mais no Discord."
    return canal, None


async def checar_meta_pendente_040(pool, membro_id):
    """Dívida confirmada no banco; não pressupõe atraso do ciclo atual."""
    async with pool.acquire() as conn:
        result = await conn.fetchrow("""
            SELECT COUNT(*) AS pendencias,
                   COALESCE(SUM(valor_divida),0) AS total
            FROM metas_dividas
            WHERE user_id=$1 AND pago=FALSE AND valor_divida>0
        """, str(membro_id))
    return int(result["pendencias"] or 0), int(result["total"] or 0)


def compor_aviso_040(categoria, assunto, nome=None, pendencia=None):
    texto = " ".join(str(assunto or "").strip().split())
    texto = discord.utils.escape_mentions(texto)
    texto = texto[:1250]
    if categoria == "individual":
        if pendencia:
            quantidade, total = pendencia
            # Nunca inventa penalidade: informa só o que está realmente no banco.
            return (
                f"👑 **VIDA RASA 442 • ATENÇÃO À SUA META**\n"
                f"Salve, {discord.utils.escape_markdown(nome or 'cria')}! "
                f"Constam **{quantidade} pendência(s) de meta ainda não paga(s)** "
                f"no registro da fac. Saldo registrado: **{total:,}**. "
                "Confere os valores no seu painel e conversa com a gerência "
                "sobre a regularização e as consequências previstas nas regras "
                "da organização. Não foi aplicada nenhuma punição por este aviso."
            )
        return (
            f"👑 **VIDA RASA 442 • RECADO DA DIREÇÃO**\n"
            f"Salve, {discord.utils.escape_markdown(nome or 'cria')}! {texto}"
        )[:1900]
    if categoria == "avisos_acoes":
        return (
            "📢 **VIDA RASA 442 • AVISO DE AÇÕES**\n"
            f"Rapaziada, atenção na visão: {texto}\n"
            "Fiquem ligados nos comunicados e orientações da liderança."
        )[:1900]
    return (
        "📢 **VIDA RASA 442 • COMUNICADO**\n"
        f"Salve, rapaziada! {texto}\n"
        "É nóis. Conto com a atenção de geral."
    )[:1900]


async def registrar_previa_040(pool, mensagem, canal, membro, categoria, texto):
    await preparar_auditoria_envios_040(pool)
    token = uuid.uuid4()
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO vdr442_ia_envios_040
                (solicitacao_id,operacao_id,guild_id,proprietario_id,canal_id,
                 membro_id,categoria,conteudo,status)
            VALUES($1,$2,$3,$4,$5,$6,$7,$8,'aguardando')
            ON CONFLICT(solicitacao_id) DO NOTHING
        """, mensagem.id, token, mensagem.guild.id,
            mensagem.author.id, canal.id, membro.id if membro else None,
            categoria, texto)
    return token


async def enviar_unico_040(pool, bot, solicitacao_id):
    """Claim atômico: duas instâncias não enviam o mesmo comunicado duas vezes.

    Se Discord falhar com resultado incerto, permanece 'indeterminado';
    nunca reenvia automaticamente.
    """
    async with pool.acquire() as conn:
        async with conn.transaction():
            registro = await conn.fetchrow("""
                SELECT * FROM vdr442_ia_envios_040
                WHERE solicitacao_id=$1 FOR UPDATE
            """, solicitacao_id)
            if registro is None or registro["status"] != "aguardando":
                return False, "Solicitação já enviada ou não disponível."
            await conn.execute("""
                UPDATE vdr442_ia_envios_040
                SET status='enviando' WHERE solicitacao_id=$1
            """, solicitacao_id)
    guild = bot.get_guild(int(registro["guild_id"]))
    canal = guild.get_channel(int(registro["canal_id"])) if guild else None
    if not isinstance(canal, discord.TextChannel):
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_envios_040 SET status='indeterminado'
                WHERE solicitacao_id=$1
            """, solicitacao_id)
        return False, "Canal ausente; não enviei a mensagem."
    if not guild.me or not canal.permissions_for(guild.me).send_messages:
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_envios_040 SET status='indeterminado'
                WHERE solicitacao_id=$1
            """, solicitacao_id)
        return False, "Bot sem permissão de enviar nesse canal."
    if registro["membro_id"] is not None:
        # Mudança de vínculo da sala após a prévia bloqueia envio à pessoa errada.
        async with pool.acquire() as conn:
            vinculo = await conn.fetchval(
                "SELECT canal_id FROM metas WHERE user_id=$1",
                str(registro["membro_id"])
            )
        if str(vinculo or "") != str(canal.id):
            async with pool.acquire() as conn:
                await conn.execute("""
                    UPDATE vdr442_ia_envios_040 SET status='indeterminado'
                    WHERE solicitacao_id=$1
                """, solicitacao_id)
            return False, "A sala do membro mudou depois da prévia. Não enviei."
    try:
        enviado = await canal.send(
            str(registro["conteudo"])[:1900],
            allowed_mentions=discord.AllowedMentions.none()
        )
    except Exception:
        log.exception("PATCH 040: falha no Discord; solicitação %s", solicitacao_id)
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_envios_040 SET status='indeterminado'
                WHERE solicitacao_id=$1
            """, solicitacao_id)
        return False, "Falha ao enviar; confira o canal antes de tentar de novo."
    try:
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_envios_040
                SET status='enviado', mensagem_enviada_id=$2,executado_em=NOW()
                WHERE solicitacao_id=$1
            """, solicitacao_id, enviado.id)
    except Exception:
        log.exception("PATCH 040: enviado, mas falhou auditoria %s", solicitacao_id)
    return True, f"Mensagem enviada em {canal.mention} (ID \`{enviado.id}\`)."


class ConfirmarEnvio040(discord.ui.View):
    def __init__(self, bot, pool, owner_id, guild_id, solicitacao_id):
        super().__init__(timeout=None)
        self.bot, self.pool = bot, pool
        self.owner_id, self.guild_id = owner_id, guild_id
        self.solicitacao_id = solicitacao_id
        self._lock = asyncio.Lock()
        for item in self.children:
            if isinstance(item, discord.ui.Button):
                item.custom_id = (
                    f"vdr040:{'send' if item.label == 'Enviar mensagem' else 'cancel'}:"
                    f"{solicitacao_id}"
                )

    async def interaction_check(self, interaction):
        if (interaction.guild_id != self.guild_id
                or interaction.user.id != self.owner_id
                or not eh_proprietario_442(interaction.user.id)):
            await interaction.response.send_message(
                "Só o proprietário pode confirmar esse envio.", ephemeral=True
            )
            return False
        return True

    @discord.ui.button(label="Enviar mensagem", emoji="📨",
                       style=discord.ButtonStyle.success)
    async def enviar(self, interaction, button):
        await interaction.response.defer(ephemeral=True, thinking=True)
        async with self._lock:
            try:
                ok, resposta = await enviar_unico_040(
                    self.pool, self.bot, self.solicitacao_id
                )
            except Exception:
                log.exception("PATCH 040: falha confirmando envio")
                ok, resposta = False, (
                    "Não consegui confirmar o resultado; verifique o canal e a auditoria."
                )
            self.stop()
            try:
                await interaction.message.edit(view=None)
            except discord.HTTPException:
                pass
            await interaction.followup.send(
                ("✅ " if ok else "⚠️ ") + resposta, ephemeral=True
            )

    @discord.ui.button(label="Cancelar", emoji="❌",
                       style=discord.ButtonStyle.secondary)
    async def cancelar(self, interaction, button):
        async with self._lock:
            async with self.pool.acquire() as conn:
                await conn.execute("""
                    UPDATE vdr442_ia_envios_040 SET status='cancelado'
                    WHERE solicitacao_id=$1 AND status='aguardando'
                """, self.solicitacao_id)
            self.stop()
        await interaction.response.edit_message(
            content="Fechou. Mensagem cancelada; nada foi enviado.",
            embed=None, view=None
        )


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÕES: registrar_assunto_pendente_041 / recuperar_assunto_pendente_041
# PATCH 041 — CONTINUAÇÃO SEGURA DE PEDIDOS DE AVISO SEM ASSUNTO
# ────────────────────────────────────────────────────────────────────────────────
async def registrar_assunto_pendente_041(pool, mensagem, categoria):
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_assuntos_pendentes_041 (
                guild_id BIGINT NOT NULL, canal_id BIGINT NOT NULL,
                proprietario_id BIGINT NOT NULL, categoria TEXT NOT NULL,
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id, canal_id, proprietario_id)
            )
        """)
        await conn.execute("""
            INSERT INTO vdr442_ia_assuntos_pendentes_041
                (guild_id, canal_id, proprietario_id, categoria)
            VALUES($1,$2,$3,$4)
            ON CONFLICT(guild_id,canal_id,proprietario_id)
            DO UPDATE SET categoria=EXCLUDED.categoria, atualizado_em=NOW()
        """, mensagem.guild.id, mensagem.channel.id,
            mensagem.author.id, categoria)


async def recuperar_assunto_pendente_041(pool, mensagem, pergunta):
    """Consome apenas resposta claramente iniciada por 'sobre' ou 'avisando'."""
    texto = str(pergunta or "").strip()
    m = re.match(
        r"(?is)^(?:(?:é|eh)\s+)?(?:sobre|avisando\s+que|"
        r"o\s+assunto\s+[eé])\s+(.{3,1200})$", texto
    )
    if not m:
        return None
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_assuntos_pendentes_041 (
                guild_id BIGINT NOT NULL, canal_id BIGINT NOT NULL,
                proprietario_id BIGINT NOT NULL, categoria TEXT NOT NULL,
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id, canal_id, proprietario_id)
            )
        """)
        async with conn.transaction():
            row = await conn.fetchrow("""
                DELETE FROM vdr442_ia_assuntos_pendentes_041
                WHERE guild_id=$1 AND canal_id=$2 AND proprietario_id=$3
                  AND atualizado_em >= NOW() - INTERVAL '2 minutes'
                RETURNING categoria
            """, mensagem.guild.id, mensagem.channel.id, mensagem.author.id)
    if row is None:
        return None
    categoria = row["categoria"]
    assunto = m.group(1).strip()
    if categoria == "avisos_gerais" and re.match(
        r"(?i)^(?:as?\s+)?a[cç][oõ]es\b", assunto
    ):
        categoria = "avisos_acoes"
    return categoria, "", assunto


async def executar_envio_inteligente_040(mensagem, bot, pool, pergunta):
    pedido = interpretar_ordem_mensagem_040(pergunta)
    if (pedido is None and pool is not None and mensagem.guild
            and eh_proprietario_442(mensagem.author.id)):
        try:
            pedido = await recuperar_assunto_pendente_041(pool, mensagem, pergunta)
        except Exception:
            log.exception("PATCH 041: falha recuperando continuação de aviso")
    if pedido is None:
        return False
    if not eh_proprietario_442(mensagem.author.id):
        await mensagem.reply(
            "Enviar mensagem em nome da organização é ordem exclusiva do proprietário.",
            allowed_mentions=discord.AllowedMentions.none(), mention_author=False
        )
        return True
    if not pool or not mensagem.guild:
        await mensagem.reply(
            "Banco ou servidor indisponível; não vou enviar no escuro.",
            allowed_mentions=discord.AllowedMentions.none(), mention_author=False
        )
        return True
    categoria, destino, assunto = pedido
    if categoria == "sem_assunto" or not assunto:
        try:
            tipo_pendente = (
                "avisos_acoes" if re.search(
                    r"(?i)\bde\s+a[cç][oõ]es\b", str(pergunta or "")
                ) else "avisos_gerais"
            )
            await registrar_assunto_pendente_041(pool, mensagem, tipo_pendente)
        except Exception:
            log.exception("PATCH 041: não foi possível registrar aviso incompleto")
            await mensagem.reply(
                "Não consegui guardar o pedido, cria. Manda o aviso com o assunto completo.",
                allowed_mentions=discord.AllowedMentions.none(), mention_author=False
            )
            return True
        await mensagem.reply(
            "Fechou, cria. Qual é o assunto do aviso? Responde começando com 'sobre ...'.",
            allowed_mentions=discord.AllowedMentions.none(), mention_author=False
        )
        return True
    guild = mensagem.guild
    membro = None
    if categoria == "individual":
        membro, opcoes, erro = await resolver_identidade_442(guild, pool, destino)
        if membro is None:
            msg = (
                "Achei mais de um com esse apelido: " +
                ", ".join(x.display_name for x in opcoes[:5]) +
                ". Manda o @ pra identificar certinho."
                if opcoes else erro or "Não encontrei esse membro."
            )
            await mensagem.reply(
                msg[:1900], allowed_mentions=discord.AllowedMentions.none(),
                mention_author=False
            )
            return True
        try:
            canal, erro = await buscar_sala_membro_040(guild, pool, membro)
        except Exception:
            log.exception("PATCH 040: falha buscando sala de membro")
            canal, erro = None, "Não consegui conferir a sala de metas no banco."
    elif categoria == "avisos_acoes":
        canal = guild.get_channel(AVISOS_ACOES_040)
        erro = None
    elif categoria == "avisos_gerais":
        canal = guild.get_channel(AVISOS_GERAIS_040)
        erro = None
    else:
        canal, erro = await resolver_canal_040(guild, destino)
    if not isinstance(canal, discord.TextChannel):
        await mensagem.reply(
            erro or "Não localizei o canal de destino. Nenhuma mensagem enviada.",
            allowed_mentions=discord.AllowedMentions.none(), mention_author=False
        )
        return True
    if (not guild.me or not canal.permissions_for(guild.me).send_messages
            or not canal.permissions_for(mensagem.author).view_channel):
        await mensagem.reply(
            "Não consigo enviar nesse canal ou você não tem acesso a ele.",
            allowed_mentions=discord.AllowedMentions.none(), mention_author=False
        )
        return True
    pendencia = None
    if membro and not canal.permissions_for(membro).view_channel:
        await mensagem.reply(
            "A sala está cadastrada, mas esse membro não tem acesso a ela. "
            "Não vou publicar um recado que ele não consegue ler.",
            allowed_mentions=discord.AllowedMentions.none(), mention_author=False
        )
        return True
    if membro and PADRAO_META_PENDENTE_040.search(assunto):
        if mensagem.channel.id != CANAL_GERENCIA_040:
            await mensagem.reply(
                "Pra avisar sobre dívida ou atraso de meta, faz o pedido na "
                "sala da gerência, cria. Os detalhes são privados.",
                allowed_mentions=discord.AllowedMentions.none(),
                mention_author=False
            )
            return True

        try:
            pendencia = await checar_meta_pendente_040(pool, membro.id)
        except Exception:
            log.exception("PATCH 040: falha conferindo pendência meta")
            pendencia = (0, 0)
        if not pendencia or pendencia[0] == 0:
            await mensagem.reply(
                "Não encontrei dívida de meta em aberto confirmada no banco "
                "para esse membro. Não vou afirmar atraso nem consequência "
                "sem registro. Posso enviar outro recado sem essa acusação.",
                allowed_mentions=discord.AllowedMentions.none(),
                mention_author=False
            )
            return True
    conteudo = compor_aviso_040(
        "individual" if membro else categoria, assunto,
        membro.display_name if membro else None,
        pendencia
    )
    try:
        await registrar_previa_040(
            pool, mensagem, canal, membro, categoria, conteudo
        )
        view = ConfirmarEnvio040(
            bot, pool, mensagem.author.id, guild.id, mensagem.id
        )
        preview = discord.Embed(
            title="👑 VIDA RASA 442 • REVISAR ENVIO",
            description=(
                f"**Destino:** {canal.mention}\n"
                f"**ID do canal:** \`{canal.id}\`\n"
                + (
                    f"**Membro:** {discord.utils.escape_markdown(membro.display_name)} "
                    f"(\`{membro.id}\`)\n"
                    if membro else ""
                )
                + f"\n**Mensagem:**\n{conteudo[:1750]}"
            )[:3900],
            color=discord.Color.gold()
        )
        preview.set_footer(
            text="Exclusivo do proprietário • confirmar antes de enviar • botões persistentes"
        )
        enviado_preview = await mensagem.reply(
            embed=preview, view=view,
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        async with pool.acquire() as conn:
            await conn.execute("""
                UPDATE vdr442_ia_envios_040
                SET mensagem_preview_id=$2
                WHERE solicitacao_id=$1 AND status='aguardando'
            """, mensagem.id, enviado_preview.id)
    except Exception:
        log.exception("PATCH 040: não conseguiu preparar prévia")
        await mensagem.reply(
            "Não consegui preparar o envio com auditoria. Nada foi enviado.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
    return True


async def restaurar_envios_pendentes_040(bot, pool, guild_id):
    """Restaura botões de confirmações pendentes depois de deploy/restart."""
    if not pool:
        return
    try:
        await preparar_auditoria_envios_040(pool)
        async with pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT solicitacao_id, proprietario_id, mensagem_preview_id
                FROM vdr442_ia_envios_040
                WHERE guild_id=$1 AND status='aguardando'
                  AND mensagem_preview_id IS NOT NULL
            """, guild_id)
        for row in rows:
            view = ConfirmarEnvio040(
                bot, pool, int(row["proprietario_id"]),
                guild_id, int(row["solicitacao_id"])
            )
            bot.add_view(view, message_id=int(row["mensagem_preview_id"]))
        log.info("PATCH 040: %d confirmações de envio restauradas",len(rows))
    except Exception:
        log.exception("PATCH 040: não foi possível restaurar confirmações")
