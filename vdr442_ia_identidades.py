# =============================================================================
# PATCH 031 — IDENTIDADE CANÔNICA + MENÇÃO REAL DE MEMBROS
# Discord ID = chave permanente; apelidos e cargos são atributos mutáveis.
# NUNCA atribuir apelidos antigos a outras pessoas sem resolver ambiguidade.
# =============================================================================
import asyncio
import logging
import re
import unicodedata

import discord

log = logging.getLogger("vida_rasa_442_identidades")
CHAMAR_MEMBRO_442 = re.compile(
    r"(?i)^\s*(?:(?:pode|consegue|da\s+pra|dá\s+pra|por\s+favor)\s+)?"
    r"(?:cham(?:a|ar|e)|marc(?:a|ar|a\s+a[ií])|mencion(?:a|ar|e)|"
    r"d[aá]\s+um\s+salve\s+(?:pro|pra|para))\s+"
    r"(?:(?:aqui|a[ií])\s+)?(?:o|a|pro|pra|para|pelo|pela)?\s*"
    r"(?P<alvo><@!?\d{15,22}>|\d{15,22}|[\wÀ-ÿ][\wÀ-ÿ\s._-]{1,75}?)"
    r"(?:\s+(?:aqui|a[ií])(?:\s+(?:na|nessa)\s+(?:conversa|sala|chat))?"
    r"|\s+(?:na|nessa)\s+(?:conversa|sala|chat))?"
    r"\s*[.!?]*$"
)
# Em mensagens simples, só identificar uma menção com nome/ID de membro.
DISCORD_ID_442 = re.compile(r"^(?:<@!?(\d{15,22})>|(\d{15,22}))$")
PREFIXO_PASSAPORTE_442 = re.compile(r"^\s*\d{1,9}\s*[-–|:]\s*")


def normalizar_identidade_442(valor):
    texto = unicodedata.normalize("NFKD", str(valor or ""))
    texto = "".join(ch for ch in texto if not unicodedata.combining(ch))
    return " ".join(re.sub(r"[^a-z0-9 ]", " ", texto.casefold()).split())


def nomes_identidade_442(membro):
    """Aliases baseados em atributos reais, não em texto gerado pela IA."""
    valores = {
        str(getattr(membro, "display_name", "") or ""),
        str(getattr(membro, "nick", "") or ""),
        str(getattr(membro, "name", "") or ""),
        str(getattr(membro, "global_name", "") or ""),
    }
    for nome in list(valores):
        if nome and PREFIXO_PASSAPORTE_442.match(nome):
            valores.add(PREFIXO_PASSAPORTE_442.sub("", nome).strip())
    return sorted({normalizar_identidade_442(v) for v in valores
                   if len(normalizar_identidade_442(v)) >= 2})


async def preparar_identidades_442(pool):
    if pool is None:
        return False
    async with pool.acquire() as conn:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_identidade_031 (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                username TEXT NOT NULL DEFAULT '',
                apelido_atual TEXT NOT NULL DEFAULT '',
                nome_global TEXT NOT NULL DEFAULT '',
                atualizado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY (guild_id,user_id)
            )
        """)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS vdr442_ia_alias_031 (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                alias TEXT NOT NULL,
                ultimo_avistamento TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                PRIMARY KEY(guild_id,user_id,alias)
            )
        """)
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS ix_alias_031_nome
            ON vdr442_ia_alias_031(guild_id,alias)
        """)
    return True


async def atualizar_identidade_442(pool, membro):
    """Registra correlação pelo ID; atualização de apelido NÃO muda o ID."""
    if pool is None or not getattr(membro, "guild", None):
        return False
    try:
        await preparar_identidades_442(pool)
        async with pool.acquire() as conn:
            async with conn.transaction():
                await conn.execute("""
                    INSERT INTO vdr442_ia_identidade_031
                        (guild_id,user_id,username,apelido_atual,nome_global)
                    VALUES($1,$2,$3,$4,$5)
                    ON CONFLICT(guild_id,user_id) DO UPDATE SET
                        username=EXCLUDED.username,
                        apelido_atual=EXCLUDED.apelido_atual,
                        nome_global=EXCLUDED.nome_global,
                        atualizado_em=NOW()
                """, membro.guild.id, membro.id,
                     str(getattr(membro, "name", "") or "")[:100],
                     str(getattr(membro, "nick", "") or "")[:150],
                     str(getattr(membro, "global_name", "") or "")[:100])
                for alias in nomes_identidade_442(membro):
                    await conn.execute("""
                        INSERT INTO vdr442_ia_alias_031
                            (guild_id,user_id,alias)
                        VALUES($1,$2,$3)
                        ON CONFLICT(guild_id,user_id,alias) DO UPDATE SET
                            ultimo_avistamento=NOW()
                    """, membro.guild.id, membro.id, alias)
        return True
    except Exception:
        log.exception("PATCH 031: falha isolada atualizando identidade")
        return False


async def _buscar_aliases_salvos_442(pool, guild_id, nome):
    if pool is None:
        return []
    try:
        await preparar_identidades_442(pool)
        async with pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT DISTINCT user_id FROM vdr442_ia_alias_031
                WHERE guild_id=$1 AND alias=$2 LIMIT 12
            """, guild_id, nome)
        return [int(row["user_id"]) for row in rows]
    except Exception:
        log.exception("PATCH 031: falha consultando apelido histórico")
        return []


async def resolver_identidade_442(guild, pool, alvo):
    """Retorna (membro, candidatos, motivo).
    Identidade ativa tem prioridade; alias histórico pode ser ambíguo.
    """
    original = str(alvo or "").strip()
    identificado = DISCORD_ID_442.fullmatch(original)
    if identificado:
        id_ = int(next(x for x in identificado.groups() if x))
        membro = guild.get_member(id_)
        if not membro:
            try:
                membro = await guild.fetch_member(id_)
            except (discord.HTTPException, discord.Forbidden, discord.NotFound):
                pass
        if membro:
            await atualizar_identidade_442(pool, membro)
            return membro, [], None
        return None, [], "Não encontrei esse ID entre os membros atuais do servidor."

    nome = normalizar_identidade_442(original)
    if len(nome) < 2:
        return None, [], "Me passa um apelido ou o @ do membro, cria."
    # Primeiro procurar identidade atual: nomes e apelidos presentes no Discord.
    exatos = [m for m in guild.members if nome in nomes_identidade_442(m)]
    if len(exatos) == 1:
        await atualizar_identidade_442(pool, exatos[0])
        return exatos[0], [], None
    if len(exatos) > 1:
        return None, exatos[:6], "Mais de uma pessoa usa esse nome atualmente."

    # Histórico: se um apelido já pertenceu a mais de uma conta, NÃO presumir.
    antigos = await _buscar_aliases_salvos_442(pool, guild.id, nome)
    antigos_ativos = [guild.get_member(uid) for uid in antigos]
    antigos_ativos = [m for m in antigos_ativos if m is not None]
    if len(antigos_ativos) == 1:
        return antigos_ativos[0], [], None
    if len(antigos_ativos) > 1:
        return None, antigos_ativos[:6], "Esse apelido já foi usado por mais de uma conta."

    # Por fim, procurar trecho de nick, usando limites para não confundir pessoas.
    semelhantes = [
        m for m in guild.members
        if any(nome in alias for alias in nomes_identidade_442(m))
    ][:8]
    if len(semelhantes) == 1:
        await atualizar_identidade_442(pool, semelhantes[0])
        return semelhantes[0], [], None
    if semelhantes:
        return None, semelhantes[:6], "Achei mais de um membro com nome parecido."
    return None, [], "Não achei esse apelido. Manda o @ ou Discord ID pra eu conferir."


def pedido_mencao_442(pergunta):
    achou = CHAMAR_MEMBRO_442.fullmatch(str(pergunta or "").strip())
    return achou.group("alvo").strip() if achou else None


async def executar_mencao_442(mensagem, pool, pergunta):
    """Retorna True quando a menção já foi tratada.
    O ping só ocorre em resposta à solicitação explícita, nunca por geração da IA.
    """
    alvo = pedido_mencao_442(pergunta)
    if not alvo:
        return False
    if not mensagem.guild:
        return True
    membro, opcoes, erro = await resolver_identidade_442(
        mensagem.guild, pool, alvo
    )
    if not membro:
        if opcoes:
            nomes = ", ".join(discord.utils.escape_markdown(m.display_name)
                              for m in opcoes)
            retorno = f"Ô cria, {erro} Encontrei: {nomes}. Qual é? Manda o @."
        else:
            retorno = erro
        await mensagem.reply(retorno[:1900],
                             allowed_mentions=discord.AllowedMentions.none(),
                             mention_author=False)
        return True
    # Não marcar pessoas que não possam ver o canal.
    if not mensagem.channel.permissions_for(membro).view_channel:
        await mensagem.reply(
            "Esse mano não tem acesso a essa sala. Não vou marcar à toa.",
            allowed_mentions=discord.AllowedMentions.none(),
            mention_author=False
        )
        return True
    await mensagem.reply(
        f"Salve, {membro.mention}! Chega aí que tão te chamando, cria. 🤝",
        allowed_mentions=discord.AllowedMentions(
            everyone=False, roles=False, users=[membro], replied_user=False
        ),
        mention_author=False
    )
    return True




async def sincronizar_identidades_atuais_442(pool, guild):
    """Indexa membros já presentes no servidor sem bloquear o on_ready."""
    if pool is None or guild is None:
        return
    try:
        await preparar_identidades_442(pool)
        membros = list(guild.members)
        for indice in range(0, len(membros), 100):
            grupo = membros[indice:indice+100]
            perfis = [
                (guild.id, m.id, str(m.name or "")[:100],
                 str(m.nick or "")[:150], str(m.global_name or "")[:100])
                for m in grupo
            ]
            aliases = [
                (guild.id, m.id, nome)
                for m in grupo for nome in nomes_identidade_442(m)
            ]
            async with pool.acquire() as conn:
                async with conn.transaction():
                    await conn.executemany("""
                        INSERT INTO vdr442_ia_identidade_031
                            (guild_id,user_id,username,apelido_atual,nome_global)
                        VALUES($1,$2,$3,$4,$5)
                        ON CONFLICT(guild_id,user_id) DO UPDATE SET
                            username=EXCLUDED.username,
                            apelido_atual=EXCLUDED.apelido_atual,
                            nome_global=EXCLUDED.nome_global,
                            atualizado_em=NOW()
                    """, perfis)
                    if aliases:
                        await conn.executemany("""
                            INSERT INTO vdr442_ia_alias_031
                                (guild_id,user_id,alias)
                            VALUES($1,$2,$3)
                            ON CONFLICT(guild_id,user_id,alias) DO UPDATE SET
                                ultimo_avistamento=NOW()
                        """, aliases)
            await asyncio.sleep(0.15)
        log.info("PATCH 031: %s identidades verificadas no servidor %s",
                 len(membros), guild.id)
    except Exception:
        log.exception("PATCH 031: falha isolada na indexação inicial")

def registrar_observadores_identidade_442(bot, pool, guild_id):
    """Um registro de listeners por instância; acompanha mudanças sem polling."""
    if getattr(bot, "_vdr_identidades_listener_031", False):
        return
    async def _membro_alterado_442(before, after):
        if after.guild.id != guild_id:
            return
        if (before.nick != after.nick or before.name != after.name
                or before.global_name != after.global_name):
            # Guarda nome antigo sob o mesmo Discord ID antes de atualizar.
            await atualizar_identidade_442(pool, before)
            await atualizar_identidade_442(pool, after)

    async def _membro_entrou_442(member):
        if member.guild.id == guild_id:
            await atualizar_identidade_442(pool, member)

    bot.add_listener(_membro_alterado_442, "on_member_update")
    bot.add_listener(_membro_entrou_442, "on_member_join")
    bot._vdr_identidades_listener_031 = True
    guild = bot.get_guild(guild_id)
    if guild and pool:
        asyncio.create_task(
            sincronizar_identidades_atuais_442(pool, guild),
            name="vdr442_indexar_identidades_031"
        )
