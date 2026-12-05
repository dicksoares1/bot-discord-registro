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



# ───────────────────────────────────────────────────────────────────────────────
# PATCH 027 — DIAGNÓSTICOS REAIS DE OPERAÇÃO (SEM EXPOR SEGREDOS)
# ───────────────────────────────────────────────────────────────────────────────
PADRAO_DIAGNOSTICO_442 = re.compile(
    r"\b(?:log(?:s)?|erro(?:s)?|falha(?:s)?|diagn[oó]stico|"
    r"motivo|por\s+que|porque|pq|n[aã]o\s+consegui\w*)\b", re.I
)
PADRAO_CONTEXTO_OPERACAO_442 = re.compile(
    r"\b(?:limp\w*|apag\w*|canal|sala|mensagen\w*|chat|"
    r"n[aã]o\s+consegui\w*|deu\s+erro|falhou|log(?:s)?)\b", re.I
)


def intencao_diagnostico_442(pergunta):
    """Identifica pedidos de explicação/registro, nunca como ordem de apagar."""
    texto = str(pergunta or "")[:1500]
    return bool(PADRAO_DIAGNOSTICO_442.search(texto) and
                PADRAO_CONTEXTO_OPERACAO_442.search(texto))


async def _tabela_diagnosticos_442(pool):
    if pool is None:
        return False
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_diagnosticos (
                id BIGSERIAL PRIMARY KEY,
                guild_id BIGINT NOT NULL,
                canal_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                operacao VARCHAR(40) NOT NULL,
                status VARCHAR(24) NOT NULL,
                motivo TEXT NOT NULL,
                criado_em TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
        """)
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_ia_diag_canal_442
            ON vdr442_ia_diagnosticos(guild_id,canal_id,criado_em DESC)
        """)
    return True


async def registrar_diagnostico_442(pool, mensagem, operacao, status, motivo):
    """Persiste apenas descrição operacional pública: jamais traceback ou credenciais."""
    if not pool or not getattr(mensagem, "guild", None):
        return False
    autor = getattr(mensagem, "author", None) or getattr(mensagem, "user", None)
    if autor is None or not getattr(mensagem, "channel", None):
        return False
    try:
        await _tabela_diagnosticos_442(pool)
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO vdr442_ia_diagnosticos
                    (guild_id,canal_id,user_id,operacao,status,motivo)
                VALUES ($1,$2,$3,$4,$5,$6)
            """, mensagem.guild.id, mensagem.channel.id, autor.id,
                 str(operacao)[:40], str(status)[:24], str(motivo)[:500])
        return True
    except Exception:
        logger.exception("442: falha gravando diagnóstico operacional")
        return False


async def consultar_diagnostico_442(mensagem, pool, cargo_01_id):
    """Somente os próprios registros no canal ou gerência do mesmo canal."""
    if not pool:
        return "Não consigo consultar o diagnóstico: banco indisponível. Nada foi alterado."
    canal = mensagem.channel
    usuario = mensagem.author
    if not getattr(mensagem, "guild", None):
        return "A consulta precisa ser feita no servidor."
    perms = canal.permissions_for(usuario)
    if not (perms.view_channel and perms.read_message_history):
        return "Você não possui acesso ao histórico deste canal."
    gerente = bool(perms.administrator or perms.manage_messages or
                   any(c.id == cargo_01_id for c in getattr(usuario, "roles", [])))
    try:
        await _tabela_diagnosticos_442(pool)
        async with pool.acquire() as conn:
            if gerente:
                rows = await conn.fetch("""
                    SELECT id,operacao,status,motivo,criado_em,user_id
                    FROM vdr442_ia_diagnosticos
                    WHERE guild_id=$1 AND canal_id=$2
                    ORDER BY criado_em DESC LIMIT 3
                """, mensagem.guild.id, canal.id)
            else:
                rows = await conn.fetch("""
                    SELECT id,operacao,status,motivo,criado_em,user_id
                    FROM vdr442_ia_diagnosticos
                    WHERE guild_id=$1 AND canal_id=$2 AND user_id=$3
                    ORDER BY criado_em DESC LIMIT 3
                """, mensagem.guild.id, canal.id, usuario.id)
    except Exception:
        logger.exception("442: falha consultando diagnósticos")
        return "Não consegui consultar os registros agora. Nada foi alterado."
    if not rows:
        return ("Não encontrei uma tentativa registrada para você neste canal. "
                "Não vou inventar um log. Se foi uma limpeza anterior a esta "
                "atualização, não havia diagnóstico persistente para recuperar. "
                "Você pode repetir a solicitação; a próxima tentativa ficará registrada.")
    linhas = ["**🔎 Diagnósticos registrados neste canal:**"]
    for row in rows:
        data = row["criado_em"].strftime("%d/%m/%Y %H:%M UTC")
        linhas.append(
            f"• **#{row['id']} | {row['operacao']} | {row['status']}** "
            f"({data})\n  Motivo: {row['motivo']}"
        )
    linhas.append("Registro operacional resumido; detalhes técnicos ficam no Railway.")
    return "\n".join(linhas)[:1850]


# ───────────────────────────────────────────────────────────────────────────────
# PATCH 027 — MEMÓRIA DURADOURA DE PREFERÊNCIAS EXPLÍCITAS
# ───────────────────────────────────────────────────────────────────────────────
PADRAO_MEMORIZAR_442 = re.compile(
    r"(?i)^\s*(?:lembre(?:-se)?|lembra|memorize|guarde)\s+"
    r"(?:de\s+)?que\s+(.{3,400})$"
)
PADRAO_SEGREDO_442 = re.compile(
    r"(?i)\b(?:senha|password|token|api[_ -]?key|secret|chave\s+pix|"
    r"cpf|rg|passaporte|telefone|endere[cç]o|email|e-mail|"
    r"cart[aã]o|n[uú]mero\s+de\s+conta|discord\s+id|steamhex|"
    r"permiss[aã]o|administrador|admin|cargo\s+0[123])\b"
)


def nota_memoria_442(pergunta):
    texto = str(pergunta or "").strip()
    achou = PADRAO_MEMORIZAR_442.match(texto)
    if not achou:
        return None
    nota = achou.group(1).strip().rstrip(".")
    if PADRAO_SEGREDO_442.search(nota) or "@" in nota or len(nota) > 250:
        return ""
    return nota


async def _tabela_perfil_442(pool):
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_perfil (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                notas TEXT NOT NULL DEFAULT '',
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (guild_id,user_id)
            )
        """)


async def guardar_nota_442(pool, guild_id, user_id, nota):
    if pool is None:
        return False
    await _tabela_perfil_442(pool)
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO vdr442_ia_perfil(guild_id,user_id,notas)
            VALUES ($1,$2,$3)
            ON CONFLICT(guild_id,user_id)
            DO UPDATE SET notas=RIGHT(
                vdr442_ia_perfil.notas || E'\\n' || EXCLUDED.notas, 1400
            ), atualizado_em=NOW()
        """,guild_id,user_id,nota)
    return True


async def ler_notas_442(pool, guild_id, user_id):
    if pool is None:
        return ""
    await _tabela_perfil_442(pool)
    async with pool.acquire() as conn:
        return (await conn.fetchval(
            "SELECT notas FROM vdr442_ia_perfil WHERE guild_id=$1 AND user_id=$2",
            guild_id,user_id
        )) or ""


async def apagar_notas_442(pool,guild_id,user_id):
    if not pool:
        return
    await _tabela_perfil_442(pool)
    async with pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM vdr442_ia_perfil WHERE guild_id=$1 AND user_id=$2",
            guild_id,user_id
        )



# ───────────────────────────────────────────────────────────────────────────────
# PATCH 027 — CONSULTAS SEGURAS E APRENDIZADO DE ESTILO
# ───────────────────────────────────────────────────────────────────────────────
PADRAO_STATUS_META_442 = re.compile(
    r"(?i)\b(?:minha\s+meta|meu\s+progresso|quanto\s+(?:j[aá]\s+)?"
    r"depositei|meus\s+dep[oó]sitos|minha\s+p[oó]lvora|"
    r"minha\s+d[ií]vida|minhas\s+pend[eê]ncias)\b"
)


def intencao_status_meta_442(pergunta):
    return bool(PADRAO_STATUS_META_442.search(str(pergunta or "")[:1500]))


async def consultar_status_meta_442(mensagem, pool):
    """Exibe somente dados do próprio membro e em sua sala privada cadastrada."""
    if not pool or not getattr(mensagem, "guild", None):
        return "Banco indisponível para consultar sua meta agora."
    canal = mensagem.channel
    usuario = mensagem.author
    permissoes = canal.permissions_for(usuario)
    if not (permissoes.view_channel and permissoes.read_message_history):
        return "Você não pode consultar o histórico desta sala."
    # Resposta é uma mensagem pública no canal: nunca publicar dados pessoais
    # se o canal for visível para o cargo padrão do servidor.
    publico = canal.permissions_for(mensagem.guild.default_role)
    if publico.view_channel:
        return ("Posso consultar seus valores na sua sala individual de metas, "
                "não em um canal público.")
    try:
        async with pool.acquire() as conn:
            row = await conn.fetchrow("""
                SELECT dinheiro, polvora_atual, polvora_total_semana,
                       saldo_excedente
                FROM metas
                WHERE user_id=$1 AND canal_id=$2
            """, str(usuario.id),str(canal.id))
            if row is None:
                return ("Esta não é a sala individual de metas cadastrada "
                        "para o seu usuário.")
            divida = await conn.fetchval("""
                SELECT COALESCE(SUM(valor_divida),0) FROM metas_dividas
                WHERE user_id=$1 AND pago=false
            """,str(usuario.id))
        def formatar(valor):
            return f"{int(valor or 0):,}".replace(",", ".")
        return (
            "📊 **Seu progresso registrado no sistema**\n"
            f"• Dinheiro depositado: **{formatar(row['dinheiro'])}**\n"
            f"• Pólvora atual: **{formatar(row['polvora_atual'])}**\n"
            f"• Pólvora na semana: **{formatar(row['polvora_total_semana'])}**\n"
            f"• Saldo excedente: **{formatar(row['saldo_excedente'])}**\n"
            f"• Dívida pendente registrada: **{formatar(divida)}**\n"
            "Valores obtidos do PostgreSQL. Consulte o painel para "
            "ver as regras e os objetivos vigentes."
        )
    except Exception:
        logger.exception("442: consulta segura de meta falhou")
        return "Falha ao consultar o banco. Nenhum valor foi inventado ou alterado."


async def _tabela_estilo_442(pool):
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_estilo (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                interacoes INTEGER NOT NULL DEFAULT 0,
                total_caracteres BIGINT NOT NULL DEFAULT 0,
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id,user_id)
            )
        """)


async def observar_estilo_442(pool, guild_id, user_id, pergunta):
    """Armazena só métricas agregadas de texto, nunca dados pessoais."""
    if pool is None:
        return
    await _tabela_estilo_442(pool)
    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO vdr442_ia_estilo(
                guild_id,user_id,interacoes,total_caracteres
            ) VALUES($1,$2,1,$3)
            ON CONFLICT(guild_id,user_id) DO UPDATE SET
                interacoes=vdr442_ia_estilo.interacoes+1,
                total_caracteres=vdr442_ia_estilo.total_caracteres+EXCLUDED.total_caracteres,
                atualizado_em=NOW()
        """, guild_id,user_id,min(len(str(pergunta)),1800))


async def tendencia_estilo_442(pool, guild_id, user_id):
    if pool is None:
        return ""
    await _tabela_estilo_442(pool)
    async with pool.acquire() as conn:
        row = await conn.fetchrow("""
            SELECT interacoes,total_caracteres FROM vdr442_ia_estilo
            WHERE guild_id=$1 AND user_id=$2
        """,guild_id,user_id)
    if not row or row["interacoes"] < 5:
        return ""
    media = row["total_caracteres"] / max(1,row["interacoes"])
    if media < 55:
        return "O membro costuma escrever mensagens curtas: priorize respostas diretas."
    if media >= 160:
        return "O membro costuma detalhar as perguntas: forneça explicações mais completas."
    return "O membro conversa de forma natural: varie entre respostas breves e explicações."


async def apagar_estilo_442(pool, guild_id, user_id):
    if pool is None:
        return
    await _tabela_estilo_442(pool)
    async with pool.acquire() as conn:
        await conn.execute(
            "DELETE FROM vdr442_ia_estilo WHERE guild_id=$1 AND user_id=$2",
            guild_id, user_id
        )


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
            await registrar_diagnostico_442(
                self.pool, interaction, "limpeza",
                "concluída" if not falhas else "parcial",
                f"Mensagens apagadas: {total}; protegidas: {protegidas}; falhas: {falhas}."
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
            if isinstance(erro, (PermissionError, RuntimeError)):
                # Exceções emitidas pelas validações deste módulo trazem somente
                # motivos operacionais, sem stack trace ou credenciais.
                motivo = str(erro)[:250]
            else:
                motivo = "Falha técnica não identificada; verifique o log do Railway."
            await registrar_diagnostico_442(
                self.pool, interaction, "limpeza", "falha", motivo
            )
            await interaction.followup.send(
                "⚠️ Não consegui concluir a limpeza. " + motivo,
                ephemeral=True
            )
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
    except RuntimeError as erro:
        logger.warning("442: limpeza não preparada na sala %s: %s", mensagem.channel.id, erro)
        return "⚠️ Não iniciei a limpeza: " + str(erro)[:250]
    except Exception:
        logger.exception("442: não conseguiu preparar limpeza da sala %s", mensagem.channel.id)
        return "⚠️ Não consegui verificar o painel da sala, então não apaguei nada."
