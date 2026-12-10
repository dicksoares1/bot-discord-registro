# ══════════════════════════════════════════════════════════════════════════════
# PATCH 029 — VIDA RASA 442: CONTEXTO REAL DE MEMBROS E CONVERSA CONTÍNUA
# Não altera cargos, canais, metas nem configurações de administração.
# ══════════════════════════════════════════════════════════════════════════════
import asyncio
import re
import time
import unicodedata
from collections import defaultdict

import discord
from vdr442_ia_identidades import resolver_identidade_442

# Sessão por usuário E canal: não captura conversa de outra pessoa.
# Persistência não é necessária: após reinício, exige nova invocação.
SESSAO_SEGUNDOS_442 = 2 * 60
_sessoes_442 = {}
_consultas_em_andamento_442 = defaultdict(asyncio.Lock)

PADRAO_ENCERRAR_442 = re.compile(
    r"(?i)^\s*(?:valeu(?:\s+442)?|flw(?:\s+442)?|"
    r"obrigad[oa](?:\s+442)?|falou(?:\s+442)?|"
    r"tamo\s+junto(?:\s+442)?|pode\s+parar|"
    r"encerra(?:\s+(?:o\s+)?papo)?|"
    r"para\s+de\s+responder|fim\s+da\s+conversa)"
    r"[\s!.]*$"
)

PADRAO_PERGUNTA_MEMBRO_442 = re.compile(
    r"(?i)\b(?:quem\s+e[hé]|quem\s+[ée]|"
    r"conhece|sabe\s+quem\s+[ée]|"
    r"qual(?:\s+[ée])?\s+(?:o\s+)?cargo\s+(?:do|da|de)|"
    r"qual\s+o\s+nick\s+(?:do|da|de))\b"
)
PADRAO_INICIO_PERGUNTA_442 = re.compile(
    r"(?i)^\s*(?:(?:quem\s+[ée]|quem\s+e[hé]|conhece|"
    r"sabe\s+quem\s+[ée])\s+|"
    r"qual(?:\s+[ée])?\s+(?:o\s+)?cargo\s+(?:do|da|de)\s+|"
    r"qual\s+o\s+nick\s+(?:do|da|de)\s+)"
)
PADRAO_ALVO_ID_442 = re.compile(r"<@!?(\d{15,22})>|\b(\d{15,22})\b")


def _normalizar_442(valor):
    valor = unicodedata.normalize("NFKD", str(valor or ""))
    valor = "".join(c for c in valor if not unicodedata.combining(c))
    valor = valor.casefold()
    return re.sub(r"\s+", " ", re.sub(r"[^a-z0-9 ]", " ", valor)).strip()


def _alvo_consulta_442(texto):
    if not PADRAO_PERGUNTA_MEMBRO_442.search(str(texto or "")):
        return None
    texto = str(texto or "").strip()
    id_match = PADRAO_ALVO_ID_442.search(texto)
    if id_match:
        return ("id", next(x for x in id_match.groups() if x))
    texto = PADRAO_INICIO_PERGUNTA_442.sub("", texto)
    texto = re.sub(r"(?i)^(?:o|a|um|uma|membro|jogador|player)\s+", "", texto)
    texto = re.sub(r"[?!.]+$", "", texto).strip()
    texto = re.sub(r"(?i)\s+(?:aqui|na\s+fac[cç][aã]o|no\s+servidor|no\s+discord)$", "", texto)
    return ("nome", texto.strip()) if len(texto.strip()) >= 2 else None


def _identidade_member_442(membro):
    valores = [
        getattr(membro, "display_name", ""),
        getattr(membro, "nick", ""),
        getattr(membro, "name", ""),
        getattr(membro, "global_name", "")
    ]
    return tuple(set(x for x in map(_normalizar_442, valores) if x))


def _buscar_membro_cache_442(guild, tipo, alvo):
    """Busca concreta entre membros disponíveis no cache do Discord."""
    if tipo == "id":
        obj = guild.get_member(int(alvo))
        return [obj] if obj is not None else []
    nome = _normalizar_442(alvo)
    if len(nome) < 2:
        return []
    # Primeiro exatidão, depois correspondência como termo ou substring.
    exatos, similares = [], []
    for membro in guild.members:
        valores = _identidade_member_442(membro)
        if nome in valores:
            exatos.append(membro)
        elif any(nome in valor for valor in valores):
            similares.append(membro)
    return (exatos or similares)[:8]


def _resumo_membro_442(membro, canal):
    # Somente informações expostas ao integrante neste servidor e canal.
    # Nunca mostra email, telefone, token, notas de moderação ou dados bancários.
    cargos = [
        cargo.name for cargo in getattr(membro, "roles", ())
        if not cargo.is_default() and not getattr(cargo, "managed", False)
    ]
    cargos = list(reversed(cargos))[:10]
    nick = discord.utils.escape_markdown(str(membro.display_name))
    nome = discord.utils.escape_markdown(str(membro.name))
    return {
        "nome": nick,
        "usuario": nome,
        "id": str(membro.id),
        "cargos": cargos,
        "mencao": membro.mention,
    }


async def consultar_membro_discord_442(mensagem, pergunta):
    """Devolve (consultou, texto_factual); não inventa pessoa ou hierarquia."""
    alvo = _alvo_consulta_442(pergunta)
    if alvo is None:
        return False, ""
    guild = mensagem.guild
    if guild is None:
        return True, "Tô sem acesso ao servidor nessa conversa."
    if not mensagem.channel.permissions_for(mensagem.author).view_channel:
        return True, "Não consigo consultar por esse canal."
    tipo, valor = alvo
    encontrados = _buscar_membro_cache_442(guild, tipo, valor)
    if not encontrados and tipo == "id":
        # Discord pode não ter carregado o membro no cache.
        try:
            obj = await guild.fetch_member(int(valor))
            encontrados = [obj] if obj else []
        except (discord.NotFound, discord.Forbidden, discord.HTTPException):
            pass
    if not encontrados and tipo == "nome":
        # Busca por prefixo no Discord quando o cache não tiver localizado.
        # O endpoint não oferece busca por substring; resultado pode ser incompleto.
        try:
            candidatos = await guild.query_members(query=valor[:32], limit=20)
            encontrados = [
                m for m in candidatos
                if _normalizar_442(valor) in " ".join(_identidade_member_442(m))
            ][:8]
        except (discord.HTTPException, discord.ClientException, AttributeError):
            pass
    if not encontrados:
        return True, (
            f"Mano, não achei **{discord.utils.escape_markdown(valor)}** "
            "nos membros que o Discord deixou eu consultar. Me manda "
            "o @ dele ou o ID pra eu conferir certinho, sem chutar."
        )
    if len(encontrados) > 1:
        opcoes = ", ".join(
            discord.utils.escape_markdown(m.display_name) for m in encontrados[:5]
        )
        return True, (
            f"Tem mais de um perfil batendo com **{discord.utils.escape_markdown(valor)}**: "
            f"{opcoes}. Qual deles é? Manda o @ que eu identifico na moral."
        )
    dados = _resumo_membro_442(encontrados[0], mensagem.channel)
    cargos = ", ".join(discord.utils.escape_markdown(c) for c in dados["cargos"])
    return True, (
        f"ACHEI NO DISCORD: {dados['nome']} (@{dados['usuario']}); "
        f"Discord ID {dados['id']}; cargos visíveis: {cargos or 'nenhum além de @everyone'}. "
        "Essa é a identidade cadastrada no servidor; não presuma nome civil, "
        "relacionamentos ou histórico de apelidos. "
        "Pode explicar quem é e o cargo da pessoa usando somente esses fatos."
    )



# ───────────────────────────────────────────────────────────────────────────────
# PATCH 029-B — PERFIL DE ATUAÇÃO COM PROVAS NO POSTGRESQL
# Só exibe atividades operacionais agregadas, nunca valores financeiros,
# dívidas, dados pessoais, detalhes de auditoria ou registros privados.
# ───────────────────────────────────────────────────────────────────────────────
async def perfil_atuacao_442(pool, membro):
    """Distingue QUANTIDADES produzidas de quantidades de LANÇAMENTOS.

    Produção de cápsulas: SUM(capsulas), nunca COUNT(*) como unidades.
    Entrada de insumos: SUM(quantidade), separada por tipo. Zero/sem dados
    são explicitados. Consultas somente-leitura e ligadas ao Discord ID.
    """
    if pool is None:
        return "Registros internos indisponíveis agora; cargos do Discord continuam visíveis."
    uid = str(membro.id)
    # Cada entrada tem SQL fixo, descrição e se é unidades ou registros.
    fontes = (
        ("vendas", """
            SELECT COUNT(*) FROM vendas
            WHERE user_id=$1 AND COALESCE(cancelado,FALSE)=FALSE
        """, "vendas cadastradas", "registros"),
        ("capsulas", """
            SELECT COUNT(*), COALESCE(SUM(capsulas),0)
            FROM producoes_finalizadas
            WHERE user_id=$1 AND data >= NOW() - INTERVAL '90 days'
        """, "cápsulas produzidas", "soma"),
        ("municao", """
            SELECT COUNT(*), COALESCE(SUM(municoes),0)
            FROM producao_municao
            WHERE produzido_por=$1 AND data >= NOW() - INTERVAL '90 days'
        """, "munições produzidas", "soma"),
        ("compras", """
            SELECT COUNT(*) FROM compras
            WHERE comprado_por=$1 AND data >= NOW() - INTERVAL '90 days'
        """, "compras registradas", "registros"),
        ("insumos", """
            SELECT tipo, COUNT(*) AS lancamentos,
                   COALESCE(SUM(quantidade),0) AS unidades
            FROM entrada_insumos
            WHERE registrado_por=$1 AND data >= NOW() - INTERVAL '90 days'
            GROUP BY tipo ORDER BY tipo LIMIT 12
        """, "insumos registrados", "tipos"),
        ("bau", """
            SELECT COUNT(*) FROM bau_movimentacoes
            WHERE membro=$1 AND data >= NOW() - INTERVAL '90 days'
        """, "movimentações de baú", "registros"),
    )
    atividades, indisponiveis = [], []
    for setor, consulta, descricao, modo in fontes:
        try:
            async with pool.acquire() as conn:
                if modo == "soma":
                    row = await asyncio.wait_for(
                        conn.fetchrow(consulta, uid), timeout=3.0
                    )
                    registros = int(row[0] or 0) if row else 0
                    unidades = int(row[1] or 0) if row else 0
                    if registros:
                        atividades.append(
                            f"{descricao}: {unidades:,} unidades em "
                            f"{registros} registros (90 dias)"
                        )
                elif modo == "tipos":
                    rows = await asyncio.wait_for(
                        conn.fetch(consulta, uid), timeout=3.0
                    )
                    for row in rows:
                        tipo = str(row["tipo"] or "sem tipo").strip()[:25]
                        atividades.append(
                            f"entrada de {tipo}: {int(row['unidades'] or 0):,} "
                            f"unidades em {int(row['lancamentos'] or 0)} "
                            "registros (90 dias)"
                        )
                else:
                    qtd = await asyncio.wait_for(
                        conn.fetchval(consulta, uid), timeout=3.0
                    )
                    if qtd is not None and int(qtd) > 0:
                        atividades.append(f"{descricao}: {int(qtd)} registros")
        except Exception:
            indisponiveis.append(setor)
    if not atividades:
        return (
            "Não consegui consultar as fontes de atividade."
            if len(indisponiveis) == len(fontes)
            else "Não achei atividade vinculada ao Discord ID nas fontes consultadas."
        )
    return (
        "ATIVIDADES CONFIRMADAS POR REGISTROS DO BANCO: "
        + "; ".join(atividades)
        + ". IMPORTANTE: quantidade de registros NÃO é quantidade de itens. "
          "As somas acima são unidades; nunca diga que '18 registros' são "
          "'18 cápsulas' ou '18 unidades de insumo'. "
        + (
            "Fontes não consultadas: " + ", ".join(indisponiveis) + "."
            if indisponiveis else ""
        )
    )[:1900]


async def consultar_perfil_membro_442(mensagem, pergunta, pool):
    """Consulta cargos atuais no Discord e atividade agregada da pessoa identificada."""
    alvo = _alvo_consulta_442(pergunta)
    if alvo is None:
        return False, ""
    guild = mensagem.guild
    if guild is None:
        return True, "Não consegui localizar o servidor."
    if not mensagem.channel.permissions_for(mensagem.author).view_channel:
        return True, "Não tenho como consultar esse canal."
    tipo, valor = alvo
    membro, opcoes, motivo = await resolver_identidade_442(
        guild, pool, valor
    )
    if membro is None:
        if opcoes:
            nomes = ", ".join(discord.utils.escape_markdown(m.display_name)
                              for m in opcoes[:5])
            return True, f"Tem mais de um membro com esse nome: {nomes}. Manda o @ certo."
        return True, motivo or "Não encontrei esse membro no Discord."
    dados = _resumo_membro_442(membro, mensagem.channel)
    cargos = ", ".join(discord.utils.escape_markdown(c) for c in dados["cargos"])
    atividades = await perfil_atuacao_442(pool, membro)
    return True, (
        "CONSULTA FATUAL — MEMBRO DO SERVIDOR\n"
        f"Apelido RP: {dados['nome']}\n"
        f"Usuário Discord: {dados['usuario']}\n"
        f"Discord ID: {dados['id']}\n"
        f"Cargos atuais: {cargos or 'sem outros cargos visíveis'}\n"
        f"{atividades}\n"
        "Responda à pessoa com linguagem natural de favela/RP, em 1 a 4 frases. "
        "Diga que ele é 02/03 somente se isso estiver explícito em um cargo atual. "
        "Não invente funções, atividades, amizades, apelidos antigos ou hierarquia. "
        "Não exponha valores de vendas, dívidas nem detalhes financeiros."
    )


def _chave_sessao_442(mensagem):
    return (mensagem.guild.id, mensagem.channel.id, mensagem.author.id)


def sessao_ativa_442(mensagem):
    chave = _chave_sessao_442(mensagem)
    limite = _sessoes_442.get(chave, 0.0)
    if limite < time.monotonic():
        _sessoes_442.pop(chave, None)
        return False
    return True


def iniciar_sessao_442(mensagem):
    _sessoes_442[_chave_sessao_442(mensagem)] = time.monotonic() + SESSAO_SEGUNDOS_442


def encerrar_sessao_442(mensagem):
    _sessoes_442.pop(_chave_sessao_442(mensagem), None)


def quer_encerrar_442(texto):
    return bool(PADRAO_ENCERRAR_442.fullmatch(str(texto or "").strip()))


def resposta_direta_ao_bot_442(mensagem, usuario_bot):
    """Replies ao próprio bot têm prioridade, inclusive sem prefixo 442."""
    referencia = getattr(mensagem, "reference", None)
    if not referencia or not usuario_bot:
        return False
    resolvida = getattr(referencia, "resolved", None)
    if isinstance(resolvida, discord.Message):
        return resolvida.author.id == usuario_bot.id
    return False


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: ativacao_continua_442
# PATCH 041 — RESPOSTA SOMENTE A CONTINUAÇÃO PLAUSÍVEL DA CONVERSA
# ────────────────────────────────────────────────────────────────────────────────
def ativacao_continua_442(mensagem, usuario_bot, chamada_explicita):
    """Evita sequestrar conversa geral; mantém follow-ups de quem chamou o 442."""
    if not mensagem.guild or not usuario_bot:
        return False
    texto = str(getattr(mensagem, "content", "") or "").strip()
    if not texto or texto.startswith(("!", "/", ".")):
        return False
    if chamada_explicita:
        return True
    if (getattr(mensagem, "mention_everyone", False)
            or re.search(r"(?i)@(everyone|here)\b", texto)):
        return False

    referencia = getattr(mensagem, "reference", None)
    respondida = getattr(referencia, "resolved", None) if referencia else None
    if isinstance(respondida, discord.Message):
        if respondida.author.id != usuario_bot.id:
            encerrar_sessao_442(mensagem)
            return False
        # Reply ao bot é endereçamento explícito, mesmo após expirar a sessão.
        return True

    # Qualquer menção a outra pessoa indica conversa com ela, não com o 442.
    if any(u.id != usuario_bot.id for u in getattr(mensagem, "mentions", ())):
        encerrar_sessao_442(mensagem)
        return False
    if not sessao_ativa_442(mensagem):
        return False

    # Só seguir perguntas, complementos, confirmações e pedidos conversacionais.
    # Uma frase solta para outra pessoa não é automaticamente uma ordem ao bot.
    if "?" in texto:
        return True
    if re.match(
        r"(?i)^(?:sim|não|nao|isso|esse|essa|aquele|aquela|"
        r"pode|pode\s+sim|faz|faça|manda|avisa|então|entao|"
        r"mas|e\s+(?:ele|ela|isso|se|qual|quando|como)|"
        r"sobre|era|quero|explica|me\s+(?:fala|diz|mostra)|"
        r"continua|beleza|fechou|certo|entendi|"
        r"o\s+assunto|a\s+mensagem)\b",
        texto,
    ):
        return True
    return False
