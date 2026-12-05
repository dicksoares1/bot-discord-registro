# =============================================================================
# PATCH 035 — RESENHA DIRIGIDA A MEMBRO COM MENÇÃO REAL
# Não usa o LLM para identificar pessoas nem inventar IDs.
# =============================================================================
import logging
import re
import time

import discord

from vdr442_ia_identidades import resolver_identidade_442

log = logging.getLogger("vida_rasa_442_resenha_mencao")

# Exige ordem dirigida a um indivíduo e as expressões expressamente solicitadas.
ORDEM_RESENHA_035 = re.compile(
    r"(?i)^\s*(?:fala|manda|diz|avisa)\s+"
    r"(?:(?:pro|pra|para\s+o|para\s+a|ao|à|a|o)\s+)"
    r"(?P<nome><@!?\d{15,22}>|\d{1,22}|[\wÀ-ÿ][\wÀ-ÿ ._-]{1,70}?)"
    r"\s+(?P<recado>(?:ir\s+)?se\s+foder|"
    r"(?:ir\s+)?tomar\s+no\s+cu|"
    r"cuidar\s+da\s+vida\s+del[ea]|"
    r"cuidar\s+da\s+(?:sua|pr[oó]pria)\s+vida)"
    r"(?:\s+e\s+cuidar\s+da\s+vida\s+del[ea])?"
    r"(?P<resto>.*?)\s*$"
)
ORDEM_MENCIONAR_035 = re.compile(
    r"(?i)\b(?:marc(?:a|ar)|mencion(?:a|ar)|"
    r"d[aá]\s+(?:um\s+)?@|pinga)\b"
)
BLOQUEIO_ALVO_035 = re.compile(r"(?i)^(?:everyone|here|todos?|geral|galera)$")
# Uma mensagem por usuário/alvo/canal num curto período para evitar ping repetido.
_ultimos_pings_035 = {}
INTERVALO_PING_035 = 45


def interpretar_resenha_035(pergunta):
    texto = str(pergunta or "").strip()[:350]
    match = ORDEM_RESENHA_035.fullmatch(texto)
    if not match:
        return None
    nome = match.group("nome").strip()
    resto = match.group("resto").strip(" ,.!?;:")
    if BLOQUEIO_ALVO_035.fullmatch(nome):
        return None
    # Se houver continuação, aceitar só palavras da ordem de mencionar.
    # Assim não encaminha arbitrariamente uma frase longa para outra pessoa.
    if resto and not re.fullmatch(
        r"(?i)(?:e\s+outra\s+)?(?:marc(?:a|ar)(?:\s+el[ea])?|"
        r"mencion(?:a|ar)(?:\s+el[ea])?|"
        r"pinga(?:\s+el[ea])?)(?:\s+aqui)?", resto
    ):
        return None
    recado = match.group("recado").lower()
    return nome, recado, bool(ORDEM_MENCIONAR_035.search(resto))


async def executar_resenha_dirigida_035(mensagem, pool, pergunta):
    """Uma menção real, só quando a ordem é nova e explícita."""
    ordem = interpretar_resenha_035(pergunta)
    if ordem is None:
        return False
    nome, recado, marcar = ordem
    if not mensagem.guild:
        return True
    membro, opcoes, erro = await resolver_identidade_442(
        mensagem.guild, pool, nome
    )
    if membro is None:
        if opcoes:
            alternativas = ", ".join(
                discord.utils.escape_markdown(m.display_name)
                for m in opcoes[:5]
            )
            resposta = f"Tem mais de um com esse nome, cria: {alternativas}. Manda o @ certo."
        else:
            resposta = erro or "Não achei esse mano. Me manda o @ ou o passaporte."
        await mensagem.reply(
            resposta, allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        return True
    if not mensagem.channel.permissions_for(membro).view_channel:
        await mensagem.reply(
            "Esse mano não vê essa sala, cria. Não vou mandar ping no vazio.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        return True
    chave = (mensagem.guild.id, mensagem.channel.id, mensagem.author.id, membro.id)
    agora = time.monotonic()
    # Coloca cooldown somente na menção, não em respostas normais.
    if marcar and agora - _ultimos_pings_035.get(chave, -1e9) < INTERVALO_PING_035:
        await mensagem.reply(
            "Já chamei esse mano agora há pouco, cria.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        return True
    if marcar:
        _ultimos_pings_035[chave] = agora
    if "tomar no cu" in recado:
        frase = "vai tomar no cu e cuidar da tua vida, porra. Kkkkk"
    elif "se foder" in recado:
        frase = "vai se foder e cuidar da tua vida, porra. Kkkkk"
    else:
        frase = "vai cuidar da tua vida, porra. Kkkkk"
    destino = membro.mention if marcar else discord.utils.escape_markdown(membro.display_name)
    await mensagem.reply(
        f"{destino}, {frase}",
        allowed_mentions=discord.AllowedMentions(
            everyone=False, roles=False,
            users=[membro] if marcar else [], replied_user=False
        ),
        mention_author=False
    )
    return True
