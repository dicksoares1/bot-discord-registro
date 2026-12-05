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


def ativacao_continua_442(mensagem, usuario_bot, chamada_explicita):
    """Só segue conversas que o próprio membro abriu, mesmo no chat geral."""
    if chamada_explicita:
        return True
    if not mensagem.guild or not usuario_bot:
        return False
    if not str(mensagem.content or "").strip():
        return False
    if str(mensagem.content).lstrip().startswith(("!", "/", ".")):
        return False
    # Se o membro responder a OUTRA pessoa, não sequestra a conversa.
    referencia = getattr(mensagem, "reference", None)
    respondida = getattr(referencia, "resolved", None) if referencia else None
    if isinstance(respondida, discord.Message):
        if respondida.author.id != usuario_bot.id:
            encerrar_sessao_442(mensagem)
            return False
        return True
    # Menções direcionadas a outras pessoas encerram a continuidade implícita.
    mencoes = getattr(mensagem, "mentions", ())
    if any(u.id != usuario_bot.id for u in mencoes):
        encerrar_sessao_442(mensagem)
        return False
    return sessao_ativa_442(mensagem)
