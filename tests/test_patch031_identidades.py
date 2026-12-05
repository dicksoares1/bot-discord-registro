"""PATCH 031 — testes offline consolidados de identidade, menções e integrações."""
import ast
import asyncio
import pathlib
import re
import types
import unicodedata
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def carregar_puros():
    codigo = (ROOT / "vdr442_ia_identidades.py").read_text(encoding="utf-8")
    tree = ast.parse(codigo)
    variaveis = {
        "CHAMAR_MEMBRO_442", "FINALIDADE_MENCAO_442", "DISCORD_ID_442", "PREFIXO_PASSAPORTE_442"
    }
    funcoes = {"normalizar_identidade_442", "nomes_identidade_442", "pedido_mencao_442"}
    nodes = [
        n for n in tree.body
        if (isinstance(n, ast.Assign) and
            any(isinstance(t, ast.Name) and t.id in variaveis for t in n.targets))
        or (isinstance(n, ast.FunctionDef) and n.name in funcoes)
    ]
    env = {"re": re, "unicodedata": unicodedata}
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "identidades", "exec"), env)
    return env


class TestarPatch031(unittest.TestCase):
    def test_sintaxe_dos_modulos_atuais(self):
        for nome in (
            "bot.py", "vdr442_assistente.py", "vdr442_ia_contexto.py",
            "vdr442_ia_cerebro.py", "vdr442_ia_identidades.py",
            "vdr442_ia_admin.py", "vdr442_ia_acoes.py"
        ):
            compile((ROOT / nome).read_text(encoding="utf-8"), nome, "exec")

    def test_mencoes_em_linguagem_natural(self):
        pedir = carregar_puros()["pedido_mencao_442"]
        self.assertEqual(
            pedir("chama o abobrinha aqui na conversa"), "abobrinha"
        )
        self.assertEqual(pedir("marca o Abobrinha"), "Abobrinha")
        self.assertEqual(
            pedir("menciona o Leon Winchester"), "Leon Winchester"
        )
        self.assertEqual(
            pedir("chama <@467673818375389194>"),
            "<@467673818375389194>"
        )
        self.assertIsNone(pedir("quem é o abobrinha?"))
        self.assertIsNone(pedir("442 vendeu algo ontem?"))
        self.assertIsNone(pedir("@everyone"))

    def test_correlacao_id_e_apelido(self):
        env = carregar_puros()
        member = types.SimpleNamespace(
            id=820, nick="820 - Abobrinha", display_name="820 - Abobrinha",
            name="user_discord_820", global_name="Abo Brinha"
        )
        aliases = env["nomes_identidade_442"](member)
        self.assertIn("abobrinha", aliases)
        self.assertIn("820 abobrinha", aliases)
        self.assertIn("user discord 820", aliases)
        self.assertEqual(env["normalizar_identidade_442"]("ÁBOBRINHA"), "abobrinha")

    def test_id_do_membro_e_unico(self):
        codigo = (ROOT / "vdr442_ia_identidades.py").read_text(encoding="utf-8")
        self.assertIn("PRIMARY KEY (guild_id,user_id)", codigo)
        self.assertIn("PRIMARY KEY(guild_id,user_id,alias)", codigo)
        self.assertIn('bot.add_listener(_membro_alterado_442, "on_member_update")', codigo)
        self.assertIn('bot.add_listener(_membro_entrou_442, "on_member_join")', codigo)

    def test_mencao_real_e_unica_sem_everyone(self):
        codigo = (ROOT / "vdr442_ia_identidades.py").read_text(encoding="utf-8")
        assistente = (ROOT / "vdr442_assistente.py").read_text(encoding="utf-8")
        cerebro = (ROOT / "vdr442_ia_cerebro.py").read_text(encoding="utf-8")
        self.assertIn("users=[membro]", codigo)
        self.assertIn("everyone=False, roles=False", codigo)
        self.assertIn("mention_author=False", codigo)
        self.assertIn("permissions_for(membro).view_channel", codigo)
        self.assertIn("executar_mencao_442(mensagem, pool, pergunta)", assistente)
        self.assertIn("registrar_observadores_identidade_442(bot, pool, guild_id)", assistente)
        self.assertIn("resolver_identidade_442(msg.guild, pool, texto)", cerebro)
        self.assertNotIn("member.kick(", codigo)
        self.assertNotIn("eval(", codigo)

if __name__ == "__main__":
    unittest.main()
