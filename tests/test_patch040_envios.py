"""PATCH 040 — bateria única: destinatário, canal, regras, confirmação e segurança."""
import ast
import asyncio
import pathlib
import re
import types
import unicodedata
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]
MODULO = ROOT / "vdr442_ia_envios.py"


def carregar_funcoes():
    tree = ast.parse(MODULO.read_text(encoding="utf-8"))
    var_names = {
        "ESPECIFICAR_INDIVIDUAL_040", "CANAL_EXPLICITO_040",
        "AVISO_GERAL_040", "PEDIDO_AVISO_SEM_ASSUNTO_040",
        "ID_CANAL_040", "PADRAO_META_PENDENTE_040",
        "AVISOS_GERAIS_040", "AVISOS_ACOES_040"
    }
    func_names = {
        "normalizar_canal_040", "interpretar_ordem_mensagem_040",
        "resolver_canal_040"
    }
    selected = [
        n for n in tree.body
        if (isinstance(n, ast.Assign)
            and any(isinstance(t, ast.Name) and t.id in var_names
                    for t in n.targets))
        or (isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef))
            and n.name in func_names)
    ]
    class TextChannel:
        def __init__(self, id, name):
            self.id, self.name = id, name
    env = {
        "re": re, "unicodedata": unicodedata,
        "discord": types.SimpleNamespace(TextChannel=TextChannel)
    }
    exec(compile(ast.Module(body=selected, type_ignores=[]),
                 "patch040", "exec"), env)
    return env, TextChannel


class TestPatch040(unittest.TestCase):
    def test_sintaxe_modulos_principais(self):
        for path in ("vdr442_assistente.py", "vdr442_ia_envios.py",
                     "vdr442_ia_identidades.py", "vdr442_ia_admin.py",
                     "vdr442_ia_canais.py", "vdr442_ia_dedupe.py", "bot.py"):
            compile((ROOT / path).read_text(encoding="utf-8"),
                    path, "exec")

    def test_ordens_pedidas_pelo_proprietario(self):
        env, _ = carregar_funcoes()
        parse = env["interpretar_ordem_mensagem_040"]
        exemplos = {
            "avisa o dreck na sala dele que a meta dele atrasou, e das consequencias disso":
                ("individual", "dreck", "a meta dele atrasou, e das consequencias disso"),
            "manda mensagem pro 8343 na sala dele que precisa conversar":
                ("individual", "8343", "precisa conversar"),
            "fala no chat geral la que o pessoal precisa ter mais atenção":
                ("canal", "chat geral", "o pessoal precisa ter mais atenção"),
            "fala no chat-geral que precisa de atenção nas coisas":
                ("canal", "chat-geral", "precisa de atenção nas coisas"),
            "manda no <#1229526645342339075> que vai ter reunião":
                ("canal", "<#1229526645342339075>", "vai ter reunião"),
            "faz um aviso pra mim e manda para geral sobre ter mais atenção":
                ("avisos_gerais", "", "ter mais atenção"),
            "faz um aviso de ações sobre reunir a equipe no horário":
                ("avisos_acoes", "", "reunir a equipe no horário"),
            "faz um aviso de ações":
                ("sem_assunto", "", ""),
        }
        for frase, esperado in exemplos.items():
            with self.subTest(frase=frase):
                self.assertEqual(parse(frase), esperado)

    def test_nao_trata_perguntas_como_ordens_de_envio(self):
        env, _ = carregar_funcoes()
        parse = env["interpretar_ordem_mensagem_040"]
        for frase in (
            "como envio aviso no geral?", "quem é o Dreck?",
            "qual o valor da meta?", "exclui essa sala",
            "442 quem está online?", "ele mandou falar no geral que choveu"
        ):
            with self.subTest(frase=frase):
                self.assertIsNone(parse(frase))

    def test_canais_reais_e_ambiguos(self):
        env, T = carregar_funcoes()
        chat = T(111111111111111111, "chat-geral")
        outra = T(222222222222222222, "chat-producao")
        acoes = T(env["AVISOS_ACOES_040"], "avisos-acoes")
        geral = T(env["AVISOS_GERAIS_040"], "avisos-vida-rasa")
        canais = [chat, outra, acoes, geral]
        guild = types.SimpleNamespace(
            text_channels=canais,
            get_channel=lambda cid: next((c for c in canais if c.id == cid),None)
        )
        resolver = env["resolver_canal_040"]
        for consulta, esperado in (
            ("chat geral", chat), ("<#111111111111111111>", chat),
            ("111111111111111111", chat),
            ("avisos de ações", acoes), ("avisos gerais", geral),
            ("chat producao", outra)
        ):
            with self.subTest(consulta=consulta):
                canal, erro = asyncio.run(resolver(guild, consulta))
                self.assertIs(canal, esperado)
                self.assertIsNone(erro)
        canal, erro = asyncio.run(resolver(guild, "chat"))
        self.assertIs(canal, chat)  # Alias explícito de chat geral.
        canal, erro = asyncio.run(resolver(guild, "salas inexistentes"))
        self.assertIsNone(canal)
        self.assertTrue(erro)

    def test_garantias_de_protecao_e_persistencia(self):
        source = MODULO.read_text(encoding="utf-8")
        assis = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        self.assertIn("if not eh_proprietario_442(mensagem.author.id):", source)
        self.assertIn("not eh_proprietario_442(interaction.user.id)", source)
        self.assertIn("resolver_identidade_442(", source)
        self.assertIn("SELECT canal_id FROM metas WHERE user_id=$1", source)
        self.assertIn("FROM metas_dividas", source)
        self.assertIn("status='aguardando'", source)
        self.assertIn("FOR UPDATE", source)
        self.assertIn("UPDATE vdr442_ia_envios_040", source)
        self.assertIn("allowed_mentions=discord.AllowedMentions.none()", source)
        self.assertIn("timeout=None", source)
        self.assertIn("bot.add_view(view, message_id=", source)
        self.assertIn("restaurar_envios_pendentes_040(bot, pool, guild_id)", assis)
        self.assertIn("executar_envio_inteligente_040(mensagem, bot, pool, pergunta)", assis)
        self.assertLess(
            assis.index("await executar_envio_inteligente_040("),
            assis.index("await investigar_cerebro_442(")
        )
        self.assertNotIn("eval(", source)
        self.assertNotIn("await canal.delete(", source)


if __name__ == "__main__":
    unittest.main()
