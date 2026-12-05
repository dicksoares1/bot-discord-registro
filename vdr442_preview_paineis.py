# =============================================================================
# VIDA RASA 442 — SHOWROOM NATIVO DE PAINÉIS (SOMENTE DEMONSTRAÇÃO)
# Usa Discord Components V2, os mesmos objetos aceitos no Discord.
# NÃO substitui painéis existentes nem executa operações reais.
# =============================================================================
import discord

_ACOES_442 = (
    (("Relatório de Metas", discord.ButtonStyle.success),
     ("Depósitos Confirmados", discord.ButtonStyle.primary),
     ("Ver Dívidas", discord.ButtonStyle.secondary)),
    (("Trocar Tipo de Meta", discord.ButtonStyle.primary),
     ("Configurar Cargos", discord.ButtonStyle.secondary),
     ("Definir Meta Soldado", discord.ButtonStyle.primary)),
    (("Fechar Semana Anterior", discord.ButtonStyle.danger),
     ("Limpar Dívidas", discord.ButtonStyle.danger),
     ("Limpar Todas as Dívidas", discord.ButtonStyle.danger)),
)
_SECOES_442 = (
    ("📊 CONSULTAS E RELATÓRIOS", "Consulte metas, depósitos confirmados e dívidas."),
    ("⚙️ CONFIGURAÇÃO SEMANAL", "Ajuste o tipo de meta e as regras por cargo."),
    ("🔒 OPERAÇÕES SENSÍVEIS", "Fechamento e tratamento de dívidas exigem confirmação."),
)


def _linha_demo_442(indice_modelo, indice_secao):
    botoes = []
    for indice, (rotulo, estilo) in enumerate(_ACOES_442[indice_secao]):
        botao = discord.ui.Button(
            label=rotulo,
            style=estilo,
            custom_id=f"vdr442_preview_{indice_modelo}_{indice_secao}_{indice}"
        )
        async def explicar(interaction, nome=rotulo):
            await interaction.response.send_message(
                f"🎨 Prévia do painel: **{nome}**.\n"
                "Este botão é apenas uma demonstração visual e não executa operações.",
                ephemeral=True
            )
        botao.callback = explicar
        botoes.append(botao)
    return discord.ui.ActionRow(*botoes)


def _cabecalho_442(nome, resumo):
    return discord.ui.TextDisplay(
        f"# 👑 {nome}\n"
        "**VIDA RASA 442 • GERÊNCIA DE METAS**\n"
        f"{resumo}\n"
        "🟢 Sistema operacional   •   🔒 Acesso controlado"
    )


def montar_modelo_royal_442():
    view = discord.ui.LayoutView(timeout=600)
    painel = discord.ui.Container(accent_colour=discord.Colour(0x8B5CF6))
    painel.add_item(_cabecalho_442(
        "GERENCIAMENTO DE METAS",
        "Modelo A — **ROYAL** | Áreas separadas e instruções breves."
    ))
    for i, (titulo, descricao) in enumerate(_SECOES_442):
        painel.add_item(discord.ui.Separator())
        painel.add_item(discord.ui.TextDisplay(f"### {titulo}\n{descricao}"))
        painel.add_item(_linha_demo_442("a", i))
    painel.add_item(discord.ui.Separator())
    painel.add_item(discord.ui.TextDisplay(
        "-# 👑 Vida Rasa 442 • Todos os 9 controles permanecem visíveis."
    ))
    view.add_item(painel)
    return view


def montar_modelo_tatico_442():
    view = discord.ui.LayoutView(timeout=600)
    painel = discord.ui.Container(accent_colour=discord.Colour(0xE67E22))
    painel.add_item(_cabecalho_442(
        "CENTRAL DE METAS",
        "Modelo B — **TÁTICO** | Prioriza leitura rápida e organização operacional."
    ))
    painel.add_item(discord.ui.Separator())
    painel.add_item(discord.ui.TextDisplay(
        "### 01 — CONSULTAR\nRelatórios e acompanhamento semanal."
    ))
    painel.add_item(_linha_demo_442("b", 0))
    painel.add_item(discord.ui.TextDisplay(
        "### 02 — CONFIGURAR\nDefinição de regras e cargos."
    ))
    painel.add_item(_linha_demo_442("b", 1))
    painel.add_item(discord.ui.TextDisplay(
        "### 03 — ADMINISTRAR\nAções críticas identificadas em vermelho."
    ))
    painel.add_item(_linha_demo_442("b", 2))
    painel.add_item(discord.ui.TextDisplay(
        "-# Vida Rasa 442 • Painel operacional • Demonstração."
    ))
    view.add_item(painel)
    return view


def montar_modelo_minimal_442():
    view = discord.ui.LayoutView(timeout=600)
    cabecalho = discord.ui.Container(accent_colour=discord.Colour(0x5865F2))
    cabecalho.add_item(_cabecalho_442(
        "GERENCIAMENTO DE METAS",
        "Modelo C — **MODULAR** | Cada área tem seu próprio bloco visual."
    ))
    view.add_item(cabecalho)
    for i, (titulo, descricao) in enumerate(_SECOES_442):
        bloco = discord.ui.Container(
            accent_colour=discord.Colour(0xED4245 if i == 2 else 0x5865F2)
        )
        bloco.add_item(discord.ui.TextDisplay(f"### {titulo}\n{descricao}"))
        bloco.add_item(_linha_demo_442("c", i))
        view.add_item(bloco)
    return view


async def publicar_previews_442(ctx):
    """Somente em canal de teste; as três mensagens são componentes reais do Discord."""
    titulos = (
        ("A", "ROYAL — explicativo e simétrico", montar_modelo_royal_442),
        ("B", "TÁTICO — compacto e operacional", montar_modelo_tatico_442),
        ("C", "MODULAR — blocos separados", montar_modelo_minimal_442),
    )
    await ctx.send(
        "**👑 SHOWROOM VIDA RASA 442**\n"
        "A seguir estão **três mensagens reais em Components V2**. "
        "Os botões funcionam como demonstração e não alteram dados.\n"
        "Compare o mesmo sistema de metas em três estilos."
    )
    for letra, descricao, fabrica in titulos:
        await ctx.send(f"**MODELO {letra} — {descricao}**")
        await ctx.send(view=fabrica())
