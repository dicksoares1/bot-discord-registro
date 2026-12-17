# =============================================================================
# PATCH 048 — ATIVIDADE SEMANAL REAL, IDENTIDADE POR NOME / VULGO / APELIDO
# Apenas SELECTs fixos; não inventa participação e não depende de @.
# =============================================================================
import asyncio
import logging
import re
import unicodedata
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import discord
from vdr442_ia_admin import eh_proprietario_442
from vdr442_ia_identidades import resolver_identidade_442, normalizar_identidade_442
from vdr442_ia_cerebro import (
    lembrar_assunto_cerebro_442, recuperar_assunto_cerebro_442,
)

log = logging.getLogger("vida_rasa_442_atividade_048")
TZ_048 = ZoneInfo("America/Bahia")
VERSAO_ATIVIDADE_048 = "PATCH 048"
INTENCAO_ATIVIDADE_048 = re.compile(
    r"(?i)\b(?:trabalh\w*|trampo|atividade|atuou|fez|fizeram|"
    r"vendas?|vende\w*|galp[oõ]es?|a[cç][oõ]es?|"
    r"dep[oó]sitos?|metas?|ba[uú]|movimenta\w*|produ\w*|"
    r"servi[cç]o|participou)\b"
)
RECORTE_048 = re.compile(
    r"(?i)\b(?:essa\s+semana|nesta\s+semana|semana\s+atual|"
    r"semana\s+passada|[uú]ltimos?\s+7\s+dias)\b"
)
ALVO_NOME_048 = re.compile(
    r"(?i)\b(?:se|saber\s+se|ver\s+se|confere\s+se)?\s*"
    r"(?:o|a|do|da)\s+"
    r"(?P<nome>[\wÀ-ÿ][\wÀ-ÿ ._|-]{1,65}?)"
    r"\s+(?:trabalh\w*|fez|vende\w*|produ\w*|participou|"
    r"teve|registrou|movimentou|depositou|atuou|"
    r"tem\s+(?:vendas?|atividade|registros?))\b"
)
NOME_APOS_048 = re.compile(
    r"(?i)\b(?:atividade|trabalho|vendas?|a[cç][oõ]es?|"
    r"dep[oó]sitos?|galp[oõ]es?|produ[cç][aã]o)\s+"
    r"(?:do|da|de)\s+(?P<nome>[\wÀ-ÿ][\wÀ-ÿ ._|-]{1,55}?)"
    r"(?:\s+(?:essa\s+semana|semana\s+passada|hoje|ontem|"
    r"nesta\s+semana)|[?.!,]|$)"
)
REFERENCIA_048 = re.compile(
    r"(?i)\b(?:ele|ela|dele|dela|"
    r"se\s+fez|fez\s+vendas?|fez\s+galp[oõ]es?|"
    r"fez\s+dep[oó]sitos?|isso|tudo\s+isso)\b"
)


def analisar_pedido_atividade_048(pergunta):
    """Identifica uma consulta de trabalho; extrai nome sem exigir @."""
    texto = str(pergunta or "").strip()[:600]
    if not texto or not INTENCAO_ATIVIDADE_048.search(texto):
        return None
    if re.search(
        r"(?i)\b(?:apaga|exclui|expulsa|deleta|"
        r"marca|menciona|manda\s+mensagem|"
        r"transfere|deposita\s+pra)\b", texto
    ):
        return None
    id_ = re.search(r"<@!?(\d{15,22})>", texto)
    if id_:
        return ("<@" + id_.group(1) + ">", texto)
    # "se fez vendas, ações e depósito de meta" é continuação: "meta"
    # é objeto da atividade, não o apelido do membro.
    if re.search(r"(?i)\bse\s+fez\b", texto) and not ALVO_NOME_048.search(texto):
        return ("", texto)
    for padrao in (ALVO_NOME_048, NOME_APOS_048):
        m = padrao.search(texto)
        if m:
            nome = m.group("nome").strip(" \t.,!?;:")
            nome = re.sub(r"(?i)^(?:o|a)\s+", "", nome).strip()
            if len(nome) >= 2 and nome.casefold() not in (
                "meta", "metas", "venda", "vendas", "galpão",
                "galpões", "acao", "ações", "atividade", "bau"
            ):
                return (nome, texto)
    if REFERENCIA_048.search(texto):
        return ("", texto)
    return None


def periodo_atividade_048(texto, agora=None):
    """Semana segunda-feira 00h até agora, no fuso da Bahia."""
    agora = agora or datetime.now(TZ_048)
    agora = agora.astimezone(TZ_048)
    segunda = (agora - timedelta(days=agora.weekday())).replace(
        hour=0, minute=0, second=0, microsecond=0
    )
    if re.search(r"(?i)semana\s+passada", texto):
        inicio = segunda - timedelta(days=7)
        fim = segunda
        rotulo = "semana passada"
    elif re.search(r"(?i)[uú]ltimos?\s+7\s+dias", texto):
        inicio = agora - timedelta(days=7)
        fim = agora
        rotulo = "últimos 7 dias"
    else:
        inicio = segunda
        fim = agora
        rotulo = "esta semana"
    # Colunas TIMESTAMP WITHOUT TIME ZONE no legado são gravadas em
    # horário local do bot; datas textuais de vendas usam DD/MM/AAAA.
    return inicio.replace(tzinfo=None), fim.replace(tzinfo=None), rotulo


# Cada fonte utiliza colunas confirmadas na estrutura atual do bot.py.
# Status do depósito precisa ser CONFIRMADO para contar como meta depositada.
SQL_ATIVIDADE_048 = (
    ("vendas", """
        SELECT COUNT(*) FROM vendas
        WHERE user_id=$1 AND COALESCE(cancelado,FALSE)=FALSE
          AND data ~ '^\\d{2}/\\d{2}/\\d{4}$'
          AND TO_DATE(data, 'DD/MM/YYYY') >= $2::date
          AND TO_DATE(data, 'DD/MM/YYYY') <= $3::date
    """),
    ("galpoes", """
        SELECT COUNT(*) FROM producoes_finalizadas
        WHERE user_id=$1 AND data >= $2 AND data <= $3
    """),
    ("acoes", """
        SELECT COUNT(DISTINCT pa.acao_id) FROM participantes_acoes pa
        JOIN acoes_semana a ON a.id=pa.acao_id
        WHERE pa.user_id=$1 AND a.data >= $2 AND a.data <= $3
    """),
    ("metas", """
        SELECT COUNT(*) FROM metas_confirmacoes
        WHERE user_id=$1 AND LOWER(status) IN ('confirmado','aprovado')
          AND data_confirmacao >= $2 AND data_confirmacao <= $3
    """),
    ("bau", """
        SELECT COUNT(*) FROM bau_movimentacoes
        WHERE membro=$1 AND data >= $2 AND data <= $3
    """),
    ("municoes", """
        SELECT COUNT(*) FROM producao_municao
        WHERE produzido_por=$1 AND data >= $2 AND data <= $3
    """),
)
NOMES_FONTES_048 = {
    "vendas": "Vendas registradas",
    "galpoes": "Galpões/produções finalizados",
    "acoes": "Ações com participação registrada",
    "metas": "Depósitos de meta confirmados",
    "bau": "Movimentações do baú vinculadas ao Discord ID",
    "municoes": "Registros de produção de munição",
}


async def consultar_atividade_registros_048(pool, discord_id, inicio, fim):
    """Retorna somente contagens confirmadas; falha de SQL não é zero."""
    if pool is None:
        return {}, [nome for nome, _ in SQL_ATIVIDADE_048]
    dados, falhas = {}, []
    async with pool.acquire() as conn:
        for nome, sql in SQL_ATIVIDADE_048:
            try:
                qtd = await asyncio.wait_for(
                    conn.fetchval(sql, str(discord_id), inicio, fim),
                    timeout=3.0
                )
                dados[nome] = int(qtd or 0)
            except Exception:
                log.exception("PATCH 048: falhou consulta de %s", nome)
                falhas.append(nome)
    return dados, falhas


def montar_resumo_atividade_048(membro, inicio, fim, periodo, dados, falhas):
    nome = discord.utils.escape_markdown(membro.display_name)
    cabecalho = (
        f"📊 **Atividade de {nome} — {periodo}**\n"
        f"Período: {inicio:%d/%m/%Y} a {fim:%d/%m/%Y}.\n"
    )
    linhas = [
        f"• {NOMES_FONTES_048.get(chave, chave)}: **{dados[chave]}**"
        for chave, _ in SQL_ATIVIDADE_048 if chave in dados
    ]
    if falhas:
        linhas.append(
            "⚠️ Fontes que não consegui consultar: "
            + ", ".join(NOMES_FONTES_048[x] for x in falhas)
            + "."
        )
    if dados:
        tem_registro = any(v > 0 for v in dados.values())
        conclusao = (
            "\n✅ Tem atividade registrada nas fontes consultadas."
            if tem_registro else
            "\nNão achei atividade nessas fontes neste período; "
            "**isso não prova que ele não trabalhou**."
        )
    else:
        conclusao = "\n⚠️ Não consegui confirmar atividade no banco agora."
    return (
        cabecalho + "\n".join(linhas) + conclusao
        + "\nSão registros do sistema, não presença no jogo ou trabalho fora dele."
    )[:1850]


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO: localizar_vulgo_registro_048
# Segunda fonte de identidade: cadastro de membros (vulgo/nome RP).
# O cadastro só indica candidato; o Discord confirma ID e presença no guild.
# ────────────────────────────────────────────────────────────────────────────────
async def localizar_vulgo_registro_048(guild, pool, nome):
    if pool is None or not guild:
        return None, [], ""
    alvo = normalizar_identidade_442(nome)
    if len(alvo) < 2:
        return None, [], ""
    try:
        async with pool.acquire() as conn:
            rows = await asyncio.wait_for(conn.fetch("""
                SELECT user_id, nome, vulgo FROM registros_historico
                WHERE COALESCE(vulgo, '') ILIKE $1
                   OR COALESCE(nome, '') ILIKE $1
                ORDER BY data_registro DESC LIMIT 60
            """, "%" + nome.strip() + "%"), timeout=3.0)
        ids = set()
        for row in rows:
            registro = (
                normalizar_identidade_442(row["vulgo"]),
                normalizar_identidade_442(row["nome"]),
            )
            # "abobrinha" bate com um vulgo, mas não com metade
            # de um nome civil ou campo administrativo.
            if not any(
                alvo == r or (len(alvo) >= 4 and alvo in r.split())
                for r in registro if r
            ):
                continue
            uid = str(row["user_id"] or "").strip()
            if uid.isdecimal() and 15 <= len(uid) <= 22:
                ids.add(int(uid))
        membros = []
        for uid in sorted(ids):
            membro = guild.get_member(uid)
            if membro is None:
                try:
                    membro = await guild.fetch_member(uid)
                except (discord.HTTPException, discord.Forbidden,
                        discord.NotFound):
                    membro = None
            if membro:
                membros.append(membro)
        if len(membros) == 1:
            return membros[0], [], ""
        if len(membros) > 1:
            return None, membros[:5], "Mais de um cadastro combina com esse vulgo."
        return None, [], ""
    except Exception:
        log.exception("PATCH 048: consulta opcional de vulgos indisponível")
        return None, [], ""


async def responder_atividade_semanal_048(mensagem, pool, pergunta):
    """Rota factual antes do modelo; nunca exige @ nem inventa logs."""
    pedido = analisar_pedido_atividade_048(pergunta)
    if pedido is None:
        return False
    if not mensagem.guild:
        return False
    # Relatório cruzado individual só é fornecido ao proprietário.
    if not eh_proprietario_442(mensagem.author.id):
        await mensagem.reply(
            "Esse resumo cruzado é reservado ao proprietário, cria.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True
    if pool is None:
        await mensagem.reply(
            "O banco está indisponível agora; não vou inventar registro.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False,
        )
        return True
    nome, texto = pedido
    membro = None
    if nome:
        membro, opcoes, erro = await resolver_identidade_442(
            mensagem.guild, pool, nome
        )
        if membro is None and not opcoes:
            # Cadastro interno complementa apelidos atuais e históricos
            # sem transformar nome de fantasia em Discord ID inventado.
            cadastrado, sugestoes, motivo_vulgo = await localizar_vulgo_registro_048(
                mensagem.guild, pool, nome
            )
            membro = cadastrado
            if membro is None and sugestoes:
                opcoes = sugestoes
                erro = motivo_vulgo
        if membro is None:
            if opcoes:
                alternativas = ", ".join(
                    discord.utils.escape_markdown(m.display_name)
                    for m in opcoes[:5]
                )
                resposta = (
                    f"Achei mais de um membro parecido com '{nome}': "
                    f"{alternativas}. Qual deles?"
                )
            else:
                resposta = erro or f"Não identifiquei '{nome}' no Discord."
            await mensagem.reply(
                resposta[:1800],
                allowed_mentions=discord.AllowedMentions.none(),
                mention_author=False,
            )
            return True
    else:
        ultimo_id = await recuperar_assunto_cerebro_442(pool, mensagem)
        if ultimo_id:
            membro = mensagem.guild.get_member(int(ultimo_id))
            if membro is None:
                try:
                    membro = await mensagem.guild.fetch_member(int(ultimo_id))
                except (discord.HTTPException, discord.Forbidden, discord.NotFound):
                    membro = None
        if membro is None:
            await mensagem.reply(
                "Tu tá falando de qual membro? Manda o nome ou apelido, "
                "não precisa marcar com @.",
                allowed_mentions=discord.AllowedMentions.none(),
                mention_author=False,
            )
            return True

    inicio, fim, periodo = periodo_atividade_048(texto)
    try:
        dados, falhas = await consultar_atividade_registros_048(
            pool, membro.id, inicio, fim
        )
        await lembrar_assunto_cerebro_442(pool, mensagem, membro.id, "atividade")
        log.info(
            "PATCH 048: consulta guild=%s solicitante=%s alvo=%s fontes_ok=%d falhas=%d",
            mensagem.guild.id, mensagem.author.id, membro.id, len(dados), len(falhas)
        )
        resposta = montar_resumo_atividade_048(
            membro, inicio, fim, periodo, dados, falhas
        )
    except Exception:
        log.exception("PATCH 048: erro no relatório")
        resposta = (
            "Não consegui consultar os registros agora. "
            "Não vou afirmar que o membro ficou parado sem conferir."
        )
    await mensagem.reply(
        resposta,
        allowed_mentions=discord.AllowedMentions.none(),
        mention_author=False
    )
    return True
