# =============================================================================
# PATCH 039 — CONVERSA DE RESENHA MAIS NATURAL / ORDENS SOCIAIS DE GTA RP
#
# Referência: ritmo e informalidade de drama urbano brasileiro, sem copiar
# falas de obras existentes. Não modifica permissões nem funções de gestão.
# =============================================================================
import logging
import re

import discord

from vdr442_ia_identidades import resolver_identidade_442

log = logging.getLogger("vida_rasa_442_dialogo_039")

# O apelido pode conter espaço; extração termina pela ação pedida.
ORDEM_SOCIAL_039 = re.compile(
    r"(?i)^\s*manda\s+(?:(?:o|a|pro|pra|para\s+o|para\s+a)\s+)?"
    r"(?P<nome>[\wÀ-ÿ][\wÀ-ÿ ._|\-]{1,72}?)\s+"
    r"(?P<acao>ir\s+trabalhar|procurar\s+ajuda|trabalhar)\s*[.!?]*$"
)
OLHAR_MEMBRO_039 = re.compile(
    r"(?i)^\s*(?:olha|olha\s+s[oó]|d[aá]\s+uma\s+olhada)\s+"
    r"(?:(?:o|a|pro|pra)\s+)?"
    r"(?P<nome>[\wÀ-ÿ][\wÀ-ÿ ._|\-]{1,72}?)"
    r"(?:\s+(?:a[ií]|aqui))?\s*[.!?]*$"
)
# Para resenha, evitar encaminhar ordem para pessoa mencionada implicitamente.
# O ping só ocorre em rota de menção explícita do PATCH 031/035.
OUTROS_COMANDOS_039 = re.compile(
    r"(?i)\b(?:expulsa|exclui|apaga|deleta|vende|transfere|paga|banir)\b"
)


def interpretar_resenha_social_039(pergunta):
    texto = str(pergunta or "").strip()[:250]
    if OUTROS_COMANDOS_039.search(texto):
        return None
    m = ORDEM_SOCIAL_039.fullmatch(texto)
    if m:
        return "mandar", m.group("nome").strip(), m.group("acao").casefold()
    m = OLHAR_MEMBRO_039.fullmatch(texto)
    if m:
        return "olhar", m.group("nome").strip(), ""
    return None


async def responder_resenha_social_039(mensagem, pool, pergunta):
    ordem = interpretar_resenha_social_039(pergunta)
    if not ordem or not mensagem.guild:
        return False
    tipo, nome, acao = ordem
    membro, opcoes, erro = await resolver_identidade_442(
        mensagem.guild, pool, nome
    )
    if membro is None:
        if opcoes:
            opcoes_str = ", ".join(discord.utils.escape_markdown(x.display_name)
                                   for x in opcoes[:4])
            texto = f"Tem mais de um com esse nome, cria: {opcoes_str}. Qual deles?"
        else:
            texto = (erro or "Não achei esse cria no servidor, mano.")[:500]
        await mensagem.reply(texto, allowed_mentions=discord.AllowedMentions.none(),
                             mention_author=False)
        return True
    apelido = discord.utils.escape_markdown(membro.display_name)
    if tipo == "olhar":
        texto = f"Tô vendo a {apelido} aí, cria. Qual foi a fita? Kkkkk."
    elif "ajuda" in acao:
        texto = f"Ô {apelido}, vai procurar uma ajuda, porra! Kkkkk. Tô só na resenha."
    else:
        texto = f"Ô {apelido}, bora trabalhar, cria! Tá de férias é? Kkkkk."
    await mensagem.reply(
        texto,
        allowed_mentions=discord.AllowedMentions.none(),
        mention_author=False
    )
    return True
