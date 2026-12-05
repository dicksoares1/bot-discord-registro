"""PATCH 032 — regressão do problema 8343 - Abobrinha e menção com frase longa."""
import ast
import asyncio
import pathlib
import re
import types
import unicodedata
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[1]


def carregar_funcoes():
    code = (ROOT / "vdr442_ia_identidades.py").read_text(encoding="utf-8")
    tree = ast.parse(code)
    wanted_assign = {
        "CHAMAR_MEMBRO_442", "FINALIDADE_MENCAO_442",
        "DISCORD_ID_442", "PREFIXO_PASSAPORTE_442",
        "PASSAPORTE_EXATO_442",
    }
    wanted_func = {
        "normalizar_identidade_442", "nomes_identidade_442",
        "pedido_mencao_442", "_membros_disponiveis_442",
        "resolver_identidade_442",
    }
    nodes = [
        node for node in tree.body
        if ((isinstance(node, ast.Assign) and
             any(isinstance(t, ast.Name) and t.id in wanted_assign
                 for t in node.targets))
            or (isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
                and node.name in wanted_func))
    ]
    env = {
        "re": re, "unicodedata": unicodedata, "asyncio": asyncio,
        "discord": types.SimpleNamespace(
            HTTPException=RuntimeError, Forbidden=PermissionError,
            NotFound=LookupError, ClientException=ValueError,
        ),
    }
    exec(compile(ast.Module(body=nodes, type_ignores=[]), "identidades", "exec"), env)
    return env


class TestPatch032(unittest.TestCase):
    def test_sintaxe_integrada(self):
        for name in (
            "bot.py", "vdr442_ia_identidades.py", "vdr442_ia_contexto.py",
            "vdr442_ia_cerebro.py", "vdr442_assistente.py",
            "vdr442_ia_admin.py", "vdr442_ia_acoes.py",
        ):
            compile((ROOT / name).read_text(encoding="utf-8"), name, "exec")

    def test_extracao_frases_reais_do_print(self):
        extrair = carregar_funcoes()["pedido_mencao_442"]
        exemplos = {
            "chama e menciona o abobrinha ai pra falarmos com ele": "abobrinha",
            "chama e menciona o abobrinha aí pra falarmos com ele": "abobrinha",
            "chama o abobrinha aqui na conversa": "abobrinha",
            "chama o Abobrinha": "Abobrinha",
            "marca o 8343": "8343",
            "menciona o 8343 - Abobrinha": "8343 - Abobrinha",
            "chama a Ana Clara": "Ana Clara",
            "chama <@467673818375389194>": "<@467673818375389194>",
        }
        for frase, esperado in exemplos.items():
            with self.subTest(frase=frase):
                self.assertEqual(extrair(frase), esperado)
        self.assertIsNone(extrair("quem é o abobrinha?"))
        self.assertIsNone(extrair("vendi para o abobrinha"))

    def test_passaporte_nao_e_discord_id(self):
        env = carregar_funcoes()
        self.assertIsNone(env["DISCORD_ID_442"].fullmatch("8343"))
        self.assertTrue(env["PASSAPORTE_EXATO_442"].fullmatch("8343"))
        self.assertTrue(env["DISCORD_ID_442"].fullmatch("467673818375389194"))

    def test_apelido_e_passaporte_identificam_membro_certo(self):
        env = carregar_funcoes()
        member = types.SimpleNamespace(
            id=345678901234567890, nick="8343 - Abobrinha",
            display_name="8343 - Abobrinha", name="usuario_1",
            global_name=None,
        )
        other = types.SimpleNamespace(
            id=345678901234567891, nick="820 - Leon Winchester",
            display_name="820 - Leon Winchester", name="usuario_2",
            global_name=None,
        )
        guild = types.SimpleNamespace(
            members=[member, other], chunked=True, id=42,
            get_member=lambda uid: member if uid == member.id else
            (other if uid == other.id else None),
        )
        async def memorizar(*_args):
            return True
        async def historico(*_args):
            return []
        env["atualizar_identidade_442"] = memorizar
        env["_buscar_aliases_salvos_442"] = historico
        resolver = env["resolver_identidade_442"]
        for nome in ("abobrinha", "8343", "8343 - Abobrinha"):
            with self.subTest(nome=nome):
                encontrado, opcoes, erro = asyncio.run(
                    resolver(guild, None, nome)
                )
                self.assertIs(encontrado, member)
                self.assertEqual(opcoes, [])
                self.assertIsNone(erro)

    def test_apelido_duplicado_nao_marca_aleatorio(self):
        env = carregar_funcoes()
        a = types.SimpleNamespace(
            id=345678901234567890, nick="8343 - Abobrinha",
            display_name="8343 - Abobrinha", name="usuario_1", global_name=None,
        )
        b = types.SimpleNamespace(
            id=345678901234567891, nick="8344 - Abobrinha",
            display_name="8344 - Abobrinha", name="usuario_2", global_name=None,
        )
        guild = types.SimpleNamespace(members=[a, b], chunked=True, id=42)
        async def memorizar(*_args):
            return True
        env["atualizar_identidade_442"] = memorizar
        env["_buscar_aliases_salvos_442"] = memorizar
        found, options, reason = asyncio.run(
            env["resolver_identidade_442"](guild, None, "Abobrinha")
        )
        self.assertIsNone(found)
        self.assertEqual(len(options), 2)
        self.assertTrue(reason)

    def test_mencao_so_usuario_solicitado(self):
        src = (ROOT / "vdr442_ia_identidades.py").read_text(encoding="utf-8")
        self.assertIn("users=[membro]", src)
        self.assertIn("everyone=False, roles=False", src)
        self.assertIn("mention_author=False", src)
        self.assertIn("permissions_for(membro).view_channel", src)
        self.assertIn("CHAMAR_MEMBRO_442", src)


if __name__ == "__main__":
    unittest.main()
