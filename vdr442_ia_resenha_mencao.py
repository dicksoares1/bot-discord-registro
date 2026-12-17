# =============================================================================
# PATCH 035 — RESENHA DIRIGIDA A MEMBRO COM MENÇÃO REAL
# Não usa o LLM para identificar pessoas nem inventar IDs.
# =============================================================================
import logging
import random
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
    r"\s+(?P<recado>(?:ir\s+)?se\s+f[ou]der|"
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


# =============================================================================
# PATCH 045 — INTERPRETAÇÃO AMPLIADA DE RESENHA DIRIGIDA
# O roteador legado do PATCH 035 permanece intacto para compatibilidade.
# Menções são verificadas pelo Discord; a IA nunca inventa IDs.
# =============================================================================
ALVO_RESENHA_045 = r"(?P<nome><@!?\d{15,22}>|\d{1,22}|[\wÀ-ÿ][\wÀ-ÿ ._|-]{1,70}?)"

ORDEM_RESENHA_045 = re.compile(
    r"(?i)^\s*(?:manda|fala|diz|avisa)\s+"
    r"(?:(?:o|a|pro|pra|para\s+o|para\s+a|ao|à)\s+)?"
    + ALVO_RESENHA_045 +
    r"\s+(?P<recado>(?:ir\s+)?se\s+ferrar|"
    r"(?:ir\s+)?se\s+f[ou]der|"
    r"(?:ir\s+)?tomar\s+no\s+cu|"
    r"ir\s+pra\s+porra|cuidar\s+da\s+vida\s+del[ea])"
    r"(?:\s+(?:e\s+)?(?:marca|marcar|menciona|mencionar|pinga)\s*(?:el[ea])?)?"
    r"\s*[.!?]*$"
)
PEDIDO_BRONCA_045 = re.compile(
    r"(?i)^\s*(?:por\s+favor\s+)?"
    r"(?:xing(?:a|ue|ar)|zoa|zoar|cobra|cobrar|"
    r"d[aá]\s+(?:uma\s+)?bronca|d[aá]\s+um\s+esporro)\s+"
    r"(?:(?:o|a|pro|pra|para\s+o|para\s+a|ao|à)\s+)?"
    + ALVO_RESENHA_045 +
    r"(?:\s+(?P<detalhe>(?:respeitosamente|sobre|por|porque|"
    r"pelas?|pelos?|a\s+respeito\s+de|marca|marcar|"
    r"menciona|mencionar|pinga)\b.*))?\s*[.!?]*$"
)

RESENHA_TEMA_045 = re.compile(
    r"(?i)\b(?:sobre|por|porque|pelas?|pelos?|a\s+respeito\s+de)\s+(.{4,125})"
)
PERGUNTA_HIPOTETICA_045 = re.compile(
    r"(?i)^\s*(?:como|por\s+que|porque|seria|poderia|"
    r"me\s+explica|eu\s+posso|queria\s+saber)\b"
)
BLOQUEIO_ADMIN_045 = re.compile(
    r"(?i)\b(?:expulsa|exclui|apaga|deleta|banir|"
    r"transfere|paga|envia\s+para\s+o\s+canal)\b"
)


def interpretar_resenha_contextual_045(pergunta):
    """(nome, acao, marcar, tema), somente ordens novas e inequívocas."""
    texto = str(pergunta or "").strip()[:340]
    if (not texto or PERGUNTA_HIPOTETICA_045.match(texto)
            or BLOQUEIO_ADMIN_045.search(texto)
            or "@everyone" in texto.casefold() or "@here" in texto.casefold()):
        return None
    m = ORDEM_RESENHA_045.fullmatch(texto)
    if m:
        nome = m.group("nome").strip()
        if BLOQUEIO_ALVO_035.fullmatch(nome):
            return None
        recado = m.group("recado").casefold()
        marcar = bool(re.fullmatch(r"<@!?\d{15,22}>", nome))
        marcar = marcar or bool(ORDEM_MENCIONAR_035.search(texto))
        return nome, ("se_ferrar" if "ferrar" in recado else
                      "cuidar" if "cuidar" in recado else "resenha_forte"), marcar, ""
    m = PEDIDO_BRONCA_045.fullmatch(texto)
    if not m:
        return None
    nome = m.group("nome").strip()
    if BLOQUEIO_ALVO_035.fullmatch(nome):
        return None
    detalhe = (m.group("detalhe") or "").strip()
    # Se o usuário já escolheu um @, esse é o alvo real. Palavras de
    # contexto livre não devem virar um ID, outra pessoa ou ordem.
    marcar = bool(re.fullmatch(r"<@!?\d{15,22}>", nome))
    marcar = marcar or bool(ORDEM_MENCIONAR_035.search(detalhe))
    tema = RESENHA_TEMA_045.search(detalhe)
    return nome, "bronca", marcar, (tema.group(1).strip()[:125] if tema else "")


def texto_resenha_contextual_045(membro, acao, tema):
    """Resenha curta, criativa e adequada ao RP; nunca inventar fatos."""
    nome = discord.utils.escape_markdown(membro.display_name)
    if acao == "se_ferrar":
        return random.choice((
            f"Ô {nome}, vai se ferrar, cria! Kkkkk. É resenha, pô.",
            f"Qual foi, {nome}? Vai se ferrar, rapaz! Kkkkk.",
            f"Ô {nome}, se ferra pra lá, porra! Kkkkk.",
        ))
    if acao == "cuidar":
        return random.choice((
            f"Ô {nome}, cuida da tua vida, porra! Kkkkk.",
            f"{nome}, vai cuidar das tuas parada, cria! Kkkkk.",
        ))
    if acao == "resenha_forte":
        return random.choice((
            f"Ô {nome}, vai tomar no cu, porra! Kkkkk.",
            f"Tá de sacanagem, {nome}? Vai pra porra, cria! Kkkkk.",
        ))
    tema = re.sub(r"<@!?\d{15,22}>|@everyone|@here", "", str(tema or "")).strip()
    tema = discord.utils.escape_mentions(discord.utils.escape_markdown(tema[:125]))
    if tema:
        return random.choice((
            f"Ô {nome}, qual foi, cria? Essa parada de {tema} "
            "tá precisando de atenção. Bora colocar as coisas em dia, pô!",
            f"Ei, {nome}, vamo acordar, porra! Sobre {tema}, "
            "é hora de organizar essa parada, sem caô!",
            f"{nome}, olha o papo: {tema}. "
            "Bora dar atenção nisso aí, cria. Tô cobrando na resenha!",
        ))
    return random.choice((
        f"Ô {nome}, tá vacilando, cria? Bora acordar pra vida, porra! Kkkkk.",
        f"{nome}, endireita esse rumo aí, cria! Que resenha é essa? Kkkkk.",
        f"Ô {nome}, se liga, porra! Tô te cobrando na resenha.",
    ))


# =============================================================================
# PATCH 045-B — ROTA DE MENÇÃO DISCORD REAL / DIAGNÓSTICO
# Lê IDs da mensagem entregue pelo Discord; não presume IDs a partir da tela.
# =============================================================================
ORDEM_REAL_045B = re.compile(
    r"(?is)^\s*(?:por\s+favor\s+)?"
    r"(?:manda|fala|diz|avisa)\s+"
    r"(?:(?:o|a|pro|pra|para\s+o|para\s+a|ao|à)\s+)?"
    r"(?P<nome><@!?\d{15,22}>)\s+"
    r"(?P<recado>(?:ir\s+)?se\s+ferrar|"
    r"(?:ir\s+)?se\s+f[ou]der|(?:ir\s+)?tomar\s+no\s+cu|"
    r"ir\s+pra\s+porra|cuidar\s+da\s+vida\s+del[ea])"
    r"\s*[.!?]*\s*$"
)
ORDEM_BRONCA_REAL_045B = re.compile(
    r"(?is)^\s*(?:por\s+favor\s+)?"
    r"(?:zoa|zoar|xing(?:a|ue|ar)|cobra|cobrar|"
    r"d[aá]\s+(?:uma\s+)?bronca|d[aá]\s+um\s+esporro)\s+"
    r"(?:(?:o|a|pro|pra|para\s+o|para\s+a|ao|à)\s+)?"
    r"(?P<nome><@!?\d{15,22}>)"
    r"(?:\s+(?P<detalhe>(?:respeitosamente|sobre|por|porque|"
    r"pelas?|pelos?|a\s+respeito\s+de)\b.{0,170}))?"
    r"\s*[.!?]*\s*$"
)
STATUS_RESENHA_045B = "PATCH 045-B"


def interpretar_resenha_mencao_real_045b(mensagem, pergunta, bot_user_id=None):
    """Interpreta @membro REAL em ordens curtas, sem recorrer ao Groq.

    Returns (nome, acao, marcar, tema) ou None; uma menção só por ordem.
    """
    texto = str(pergunta or "").strip()[:450]
    if (not texto or PERGUNTA_HIPOTETICA_045.match(texto)
            or BLOQUEIO_ADMIN_045.search(texto)
            or re.search(r"(?i)@(everyone|here)\b", texto)):
        return None
    mencoes = [
        u for u in getattr(mensagem, "mentions", ()) or ()
        if getattr(u, "id", None) != bot_user_id
    ]
    if len(mencoes) != 1:
        return None
    alvo = mencoes[0]
    uid = getattr(alvo, "id", None)
    if not isinstance(uid, int):
        return None
    tokens = (f"<@{uid}>", f"<@!{uid}>")
    if not any(token in texto for token in tokens):
        # O cliente Discord apresenta @apelido, mas o texto bruto normalmente
        # contém <@ID>. Se o cliente entregou outro formato, não inventar IDs.
        # Reconhecer somente @apelido EXATO pertencente ao membro mencionado.
        nomes = {
            str(getattr(alvo, attr, "") or "").strip()
            for attr in ("display_name", "nick", "global_name", "name")
        }
        nomes.discard("")
        substituido = False
        for nome in sorted(nomes, key=len, reverse=True):
            expressao = re.compile(r"(?i)@" + re.escape(nome) + r"(?=\s|[.!?]|$)")
            texto, vezes = expressao.subn(f"<@{uid}>", texto, count=1)
            if vezes:
                substituido = True
                break
        if not substituido:
            return None

    direta = ORDEM_REAL_045B.fullmatch(texto)
    if direta:
        token = direta.group("nome")
        if token not in tokens:
            return None
        recado = direta.group("recado").casefold()
        acao = ("se_ferrar" if "ferrar" in recado else
                "cuidar" if "cuidar" in recado else "resenha_forte")
        return token, acao, True, ""
    bronca = ORDEM_BRONCA_REAL_045B.fullmatch(texto)
    if bronca and bronca.group("nome") in tokens:
        detalhe = str(bronca.group("detalhe") or "")
        tema = RESENHA_TEMA_045.search(detalhe)
        return bronca.group("nome"), "bronca", True, (
            tema.group(1).strip()[:125] if tema else ""
        )
    return None


# ────────────────────────────────────────────────────────────────────────────────
# FUNÇÃO COMPLETA: executar_resenha_dirigida_035 — PATCH 045-B
# ────────────────────────────────────────────────────────────────────────────────
async def executar_resenha_dirigida_035(mensagem, pool, pergunta):
    """Resenha real com identificação canônica, sem vazamento a terceiros."""
    ordem_legada = interpretar_resenha_035(pergunta)
    if ordem_legada is not None:
        nome, recado, marcar = ordem_legada
        contextual = None
        origem = "035"
    else:
        contextual = interpretar_resenha_mencao_real_045b(
            mensagem, pergunta,
            getattr(getattr(mensagem, "guild", None), "me", None).id
            if getattr(getattr(mensagem, "guild", None), "me", None) else None
        )
        origem = "045-B"
        if contextual is None:
            contextual = interpretar_resenha_contextual_045(pergunta)
            origem = "045"
        if contextual is None:
            log.info(
                "442 RESENHA 045-B nao corresponde id=%s canal=%s mentions=%d",
                getattr(mensagem, "id", 0),
                getattr(getattr(mensagem, "channel", None), "id", 0),
                len(getattr(mensagem, "mentions", ()) or ())
            )
            return False
        nome, acao, marcar, tema = contextual
        recado = ""

    if not mensagem.guild:
        return True

    # O Discord precisa validar a identidade de quem foi citado.
    # O resolvedor existente também cobre nome RP e passaporte sem inventar IDs.
    membro, opcoes, erro = await resolver_identidade_442(
        mensagem.guild, pool, nome
    )
    if membro is None:
        log.warning(
            "442 RESENHA alvo nao encontrado id=%s origem=%s",
            getattr(mensagem, "id", 0), origem
        )
        if opcoes:
            alternativas = ", ".join(
                discord.utils.escape_markdown(m.display_name)
                for m in opcoes[:5]
            )
            resposta = f"Tem mais de um com esse nome, cria: {alternativas}. Manda o @ certo."
        else:
            resposta = erro or "Não achei esse mano. Me manda o @ ou o passaporte."
        await mensagem.reply(
            resposta,
            allowed_mentions=discord.AllowedMentions.none(),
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
    if marcar and agora - _ultimos_pings_035.get(chave, -1e9) < INTERVALO_PING_035:
        await mensagem.reply(
            "Já chamei esse mano agora há pouco, cria.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        return True

    if marcar:
        _ultimos_pings_035[chave] = agora

    if contextual is None:
        if "tomar no cu" in recado or "se foder" in recado or "se fuder" in recado:
            frase = "vai tomar no cu e cuidar da tua vida, porra. Kkkkk"
        else:
            frase = "vai cuidar da tua vida, porra. Kkkkk"
        destino = (
            membro.mention if marcar
            else discord.utils.escape_markdown(membro.display_name)
        )
        resposta = f"{destino}, {frase}"
    else:
        resposta = texto_resenha_contextual_045(membro, acao, tema)
        if marcar:
            resposta = resposta.replace(
                discord.utils.escape_markdown(membro.display_name),
                membro.mention, 1
            )

    log.info(
        "442 RESENHA 045-B concluida id=%s origem=%s alvo=%s mencionar=%s",
        getattr(mensagem, "id", 0), origem, membro.id, marcar
    )
    await mensagem.reply(
        resposta,
        allowed_mentions=discord.AllowedMentions(
            everyone=False, roles=False,
            users=[membro] if marcar else [], replied_user=False
        ),
        mention_author=False
    )
    return True
